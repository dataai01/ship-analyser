"""
Flask + AISStream Ship Tracking Analyser
----------------------------------------
A live Singapore Strait vessel tracker using the AISStream websocket.

What this does:
- Reads your AISStream API key from a local file or environment variable.
- Keeps the key on the Flask server only; it is never sent to the browser.
- Opens one websocket connection to AISStream.
- Stores recent vessel positions in memory.
- Lets the dashboard refresh from the local Flask cache every few seconds.
- Counts active vessels in the Singapore Strait box.
- Flags tankers, cargo/container vessels, slow/stopped vessels, and AIS gaps.

Install:
    python -m venv .venv
    source .venv/bin/activate        # Windows: .venv/Scripts/activate
    pip install flask websockets

API key options:
    Option 1: put the key in a file in the same folder, named one of:
        my_key_file.txt
        aisstream_api_key.txt
        api_key.txt
        .aisstream_key
        aisstream.key

    Option 2: specify the file name:
        export AISSTREAM_API_KEY_FILE="my_key_file.txt"

    Option 3: use an environment variable:
        export AISSTREAM_API_KEY="your-key-here"

Run:
    python app.py

Open:
    http://127.0.0.1:5000

Security note:
    Do not commit the API key file to git. Add it to .gitignore.
"""

from __future__ import annotations

import asyncio
import json
import os
import threading
import time
from collections import Counter, defaultdict, deque
from dataclasses import dataclass, asdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Deque, Dict, List, Optional

import websockets
from flask import Flask, jsonify, render_template_string, request

app = Flask(__name__)

AISSTREAM_URL = "wss://stream.aisstream.io/v0/stream"
APP_DIR = Path(__file__).resolve().parent

DEFAULT_ZONE = {
    "min_lat": 1.00,
    "max_lat": 1.60,
    "min_lon": 103.40,
    "max_lon": 104.20,
}

DEFAULT_STALE_MINUTES = 10
DEFAULT_GAP_MINUTES = 30
DEFAULT_SLOW_KNOTS = 3.0
MAX_POINTS_PER_MMSI = 500
POSITION_MESSAGE_TYPES = (
    "PositionReport",
    "StandardClassBPositionReport",
    "ExtendedClassBPositionReport",
)
STATIC_MESSAGE_TYPES = ("ShipStaticData",)

DATA_LOCK = threading.Lock()
VESSEL_TRACKS: Dict[str, Deque["AisPoint"]] = defaultdict(lambda: deque(maxlen=MAX_POINTS_PER_MMSI))
VESSEL_STATIC: Dict[str, Dict[str, Any]] = {}

STREAM_THREAD: Optional[threading.Thread] = None
STREAM_STOP = threading.Event()
STREAM_ZONE = DEFAULT_ZONE.copy()
STREAM_STATUS: Dict[str, Any] = {
    "running": False,
    "connected": False,
    "started_at_utc": None,
    "last_message_utc": None,
    "last_error": None,
    "messages_received": 0,
    "positions_stored": 0,
    "last_position_utc": None,
    "zone": STREAM_ZONE.copy(),
}


@dataclass
class AisPoint:
    mmsi: str
    timestamp: datetime
    lat: float
    lon: float
    sog: float
    cog: float
    ship_type: str
    name: str
    destination: str = ""


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def iso_utc(dt: Optional[datetime]) -> Optional[str]:
    if dt is None:
        return None
    return dt.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def to_float(value: Any, default: float = 0.0) -> float:
    try:
        if value is None or value == "":
            return default
        return float(value)
    except (TypeError, ValueError):
        return default


def get_zone_from_request() -> Dict[str, float]:
    return {
        "min_lat": to_float(request.args.get("min_lat"), DEFAULT_ZONE["min_lat"]),
        "max_lat": to_float(request.args.get("max_lat"), DEFAULT_ZONE["max_lat"]),
        "min_lon": to_float(request.args.get("min_lon"), DEFAULT_ZONE["min_lon"]),
        "max_lon": to_float(request.args.get("max_lon"), DEFAULT_ZONE["max_lon"]),
    }


def read_api_key() -> str:
    env_key = os.getenv("AISSTREAM_API_KEY", "").strip()
    if env_key:
        return env_key

    candidate_paths: List[Path] = []

    def add_candidate(path: Path) -> None:
        candidates = [path] if path.is_absolute() else [path, APP_DIR / path]
        for candidate in candidates:
            if candidate not in candidate_paths:
                candidate_paths.append(candidate)

    explicit_file = os.getenv("AISSTREAM_API_KEY_FILE", "").strip()
    if explicit_file:
        add_candidate(Path(explicit_file))

    for filename in (
        "my_key_file.txt",
        "aisstream_api_key.txt",
        "api_key.txt",
        ".aisstream_key",
        "aisstream.key",
    ):
        add_candidate(Path(filename))

    for path in candidate_paths:
        if not path.exists() or not path.is_file():
            continue

        text = path.read_text(encoding="utf-8", errors="replace").strip()
        if not text:
            continue

        # Supports plain key files, JSON files, and KEY=value files.
        if text.startswith("{"):
            try:
                data = json.loads(text)
                for key_name in ("APIKey", "api_key", "AISSTREAM_API_KEY", "key"):
                    value = str(data.get(key_name, "")).strip()
                    if value:
                        return value
            except json.JSONDecodeError:
                pass

        for line in text.splitlines():
            line = line.strip().strip('"').strip("'")
            if not line or line.startswith("#"):
                continue
            if "=" in line:
                name, value = line.split("=", 1)
                if name.strip() in {"APIKey", "api_key", "AISSTREAM_API_KEY", "key"}:
                    return value.strip().strip('"').strip("'")
            return line

    raise RuntimeError(
        "No AISStream API key found. Create my_key_file.txt, aisstream_api_key.txt, api_key.txt, "
        ".aisstream_key, aisstream.key, or set AISSTREAM_API_KEY."
    )


def make_subscription(api_key: str, zone: Dict[str, float]) -> Dict[str, Any]:
    return {
        "APIKey": api_key,
        "BoundingBoxes": [
            [
                [zone["min_lat"], zone["min_lon"]],
                [zone["max_lat"], zone["max_lon"]],
            ]
        ],
        "FilterMessageTypes": [*POSITION_MESSAGE_TYPES, *STATIC_MESSAGE_TYPES],
    }


def update_status(**kwargs: Any) -> None:
    with DATA_LOCK:
        STREAM_STATUS.update(kwargs)


def record_stream_message() -> None:
    with DATA_LOCK:
        STREAM_STATUS["messages_received"] = int(STREAM_STATUS.get("messages_received") or 0) + 1
        STREAM_STATUS["last_message_utc"] = iso_utc(utc_now())


def normalise_ship_type(value: Any) -> str:
    if value is None:
        return "Unknown"
    text = str(value).strip()
    if not text:
        return "Unknown"
    return text


def get_static_for_mmsi(mmsi: str) -> Dict[str, Any]:
    return VESSEL_STATIC.get(mmsi, {})


def store_position(report: Dict[str, Any]) -> None:
    mmsi = str(report.get("UserID", "")).strip()
    lat = to_float(report.get("Latitude"), default=float("nan"))
    lon = to_float(report.get("Longitude"), default=float("nan"))

    if not mmsi or lat != lat or lon != lon:
        return

    with DATA_LOCK:
        static = get_static_for_mmsi(mmsi)
        point = AisPoint(
            mmsi=mmsi,
            timestamp=utc_now(),
            lat=lat,
            lon=lon,
            sog=to_float(report.get("Sog", report.get("SpeedOverGround", 0.0))),
            cog=to_float(report.get("Cog", report.get("CourseOverGround", report.get("TrueHeading", 0.0)))),
            ship_type=normalise_ship_type(static.get("ship_type", report.get("ShipType", "Unknown"))),
            name=str(static.get("name", report.get("Name", f"MMSI {mmsi}"))).strip() or f"MMSI {mmsi}",
            destination=str(static.get("destination", report.get("Destination", ""))).strip(),
        )
        VESSEL_TRACKS[mmsi].append(point)
        STREAM_STATUS["positions_stored"] = int(STREAM_STATUS.get("positions_stored") or 0) + 1
        STREAM_STATUS["last_position_utc"] = iso_utc(point.timestamp)


def store_static_data(static_message: Dict[str, Any]) -> None:
    mmsi = str(static_message.get("UserID", static_message.get("Mmsi", ""))).strip()
    if not mmsi:
        return

    name = (
        static_message.get("Name")
        or static_message.get("ShipName")
        or static_message.get("VesselName")
        or static_message.get("CallSign")
        or f"MMSI {mmsi}"
    )
    ship_type = static_message.get("Type") or static_message.get("ShipType") or static_message.get("TypeName") or "Unknown"
    destination = static_message.get("Destination") or ""

    with DATA_LOCK:
        VESSEL_STATIC[mmsi] = {
            "name": str(name).strip() or f"MMSI {mmsi}",
            "ship_type": normalise_ship_type(ship_type),
            "destination": str(destination).strip(),
        }

        # Backfill the latest point display fields if we already have a position.
        if mmsi in VESSEL_TRACKS and VESSEL_TRACKS[mmsi]:
            latest = VESSEL_TRACKS[mmsi][-1]
            latest.name = VESSEL_STATIC[mmsi]["name"]
            latest.ship_type = VESSEL_STATIC[mmsi]["ship_type"]
            latest.destination = VESSEL_STATIC[mmsi]["destination"]


def handle_aisstream_message(message: Dict[str, Any]) -> None:
    message_type = message.get("MessageType")
    body = message.get("Message", {})

    if message_type in POSITION_MESSAGE_TYPES:
        report = body.get(message_type, {})
        store_position(report)
        return

    if message_type in STATIC_MESSAGE_TYPES:
        static_data = body.get(message_type, {})
        store_static_data(static_data)
        return

    error = message.get("Error") or message.get("error")
    if error:
        update_status(last_error=str(error))


def point_in_zone(point: AisPoint, zone: Dict[str, float]) -> bool:
    return (
        zone["min_lat"] <= point.lat <= zone["max_lat"]
        and zone["min_lon"] <= point.lon <= zone["max_lon"]
    )


def classify_direction(cog: float) -> str:
    cog = cog % 360
    if 45 <= cog < 135:
        return "Eastbound"
    if 225 <= cog < 315:
        return "Westbound"
    if 135 <= cog < 225:
        return "Southbound"
    return "Northbound"


def classify_ship_type(ship_type: str) -> str:
    text = str(ship_type or "").strip().lower()

    if text.isdigit():
        code = int(text)
        if 80 <= code <= 89:
            return "Tankers"
        if 70 <= code <= 79:
            return "Cargo/Container"
        if code in {31, 32, 52}:
            return "Service"

    if any(word in text for word in ("tanker", "lng", "lpg", "oil", "chemical")):
        return "Tankers"
    if any(word in text for word in ("cargo", "container", "bulk", "general cargo")):
        return "Cargo/Container"
    if any(word in text for word in ("tug", "pilot", "service", "supply")):
        return "Service"
    return "Other"


def build_gap_alerts(track: List[AisPoint], gap_minutes: int) -> List[Dict[str, Any]]:
    alerts: List[Dict[str, Any]] = []
    sorted_track = sorted(track, key=lambda p: p.timestamp)
    for before, after in zip(sorted_track, sorted_track[1:]):
        minutes = (after.timestamp - before.timestamp).total_seconds() / 60
        if minutes >= gap_minutes:
            alerts.append(
                {
                    "from": iso_utc(before.timestamp),
                    "to": iso_utc(after.timestamp),
                    "minutes": round(minutes, 1),
                }
            )
    return alerts


def analyse(zone: Dict[str, float], stale_minutes: int, gap_minutes: int, slow_knots: float) -> Dict[str, Any]:
    with DATA_LOCK:
        tracks_copy = {mmsi: list(track) for mmsi, track in VESSEL_TRACKS.items()}
        status_copy = dict(STREAM_STATUS)

    now = utc_now()
    latest_points: List[AisPoint] = [track[-1] for track in tracks_copy.values() if track]
    reference_time = max([p.timestamp for p in latest_points], default=now)

    vessels: List[Dict[str, Any]] = []
    for point in latest_points:
        age_minutes = (now - point.timestamp).total_seconds() / 60
        in_zone = point_in_zone(point, zone)
        stale = age_minutes > stale_minutes
        category = classify_ship_type(point.ship_type)
        direction = classify_direction(point.cog)
        gap_alerts = build_gap_alerts(tracks_copy.get(point.mmsi, []), gap_minutes)

        vessels.append(
            {
                **asdict(point),
                "timestamp": iso_utc(point.timestamp),
                "age_minutes": round(age_minutes, 1),
                "in_zone": in_zone,
                "stale": stale,
                "active": in_zone and not stale,
                "slow": in_zone and not stale and point.sog <= slow_knots,
                "category": category,
                "direction": direction,
                "gap_alerts": gap_alerts,
            }
        )

    active_vessels = [v for v in vessels if v["active"]]
    stale_in_zone = [v for v in vessels if v["in_zone"] and v["stale"]]
    slow_vessels = [v for v in active_vessels if v["slow"]]
    vessels_with_gaps = [v for v in vessels if v["gap_alerts"]]

    category_counts = Counter(v["category"] for v in active_vessels)
    direction_counts = Counter(v["direction"] for v in active_vessels)
    avg_speed = sum(v["sog"] for v in active_vessels) / len(active_vessels) if active_vessels else 0

    hourly_sets: Dict[str, set] = defaultdict(set)
    for mmsi, track in tracks_copy.items():
        for point in track:
            if point_in_zone(point, zone):
                hour = point.timestamp.replace(minute=0, second=0, microsecond=0)
                hourly_sets[iso_utc(hour)].add(mmsi)

    hourly_trend = [
        {"hour": hour, "unique_vessels": len(mmsis)}
        for hour, mmsis in sorted(hourly_sets.items())[-24:]
    ]

    vessels.sort(key=lambda v: (not v["in_zone"], v["stale"], -datetime.fromisoformat(v["timestamp"].replace("Z", "+00:00")).timestamp()))

    return {
        "summary": {
            "reference_time": iso_utc(reference_time),
            "server_time": iso_utc(now),
            "unique_vessels": len(vessels),
            "active_vessels_in_zone": len(active_vessels),
            "stale_vessels_in_zone": len(stale_in_zone),
            "tankers_active": category_counts.get("Tankers", 0),
            "cargo_container_active": category_counts.get("Cargo/Container", 0),
            "slow_or_stopped": len(slow_vessels),
            "ais_gap_alerts": len(vessels_with_gaps),
            "average_active_speed_knots": round(avg_speed, 2),
        },
        "stream": status_copy,
        "zone": zone,
        "counts": {
            "categories": dict(category_counts),
            "directions": dict(direction_counts),
        },
        "hourly_trend": hourly_trend,
        "vessels": vessels,
    }


async def aisstream_loop(zone: Dict[str, float], stop_event: threading.Event) -> None:
    api_key = read_api_key()
    subscription = make_subscription(api_key, zone)
    retry_seconds = 5

    while not stop_event.is_set():
        try:
            update_status(connected=False, last_error=None)
            async with websockets.connect(AISSTREAM_URL, ping_interval=20, ping_timeout=20) as websocket:
                await websocket.send(json.dumps(subscription))
                update_status(connected=True, last_error=None)

                while not stop_event.is_set():
                    try:
                        raw_message = await asyncio.wait_for(websocket.recv(), timeout=5)
                    except asyncio.TimeoutError:
                        continue

                    try:
                        message = json.loads(raw_message)
                        record_stream_message()
                        handle_aisstream_message(message)
                    except Exception as exc:
                        update_status(last_error=f"Message parse error: {exc}")

        except Exception as exc:
            update_status(connected=False, last_error=str(exc))
            if stop_event.is_set():
                break
            await asyncio.sleep(retry_seconds)

    update_status(running=False, connected=False)


def stream_thread_target(zone: Dict[str, float], stop_event: threading.Event) -> None:
    try:
        asyncio.run(aisstream_loop(zone, stop_event))
    except Exception as exc:
        update_status(running=False, connected=False, last_error=str(exc))


def start_stream(zone: Dict[str, float]) -> Dict[str, Any]:
    global STREAM_THREAD, STREAM_STOP, STREAM_ZONE

    stop_stream()
    STREAM_STOP = threading.Event()
    STREAM_ZONE = zone.copy()

    update_status(
        running=True,
        connected=False,
        started_at_utc=iso_utc(utc_now()),
        last_message_utc=None,
        last_error=None,
        messages_received=0,
        positions_stored=0,
        last_position_utc=None,
        zone=STREAM_ZONE.copy(),
    )

    STREAM_THREAD = threading.Thread(
        target=stream_thread_target,
        args=(STREAM_ZONE.copy(), STREAM_STOP),
        daemon=True,
        name="aisstream-listener",
    )
    STREAM_THREAD.start()
    return dict(STREAM_STATUS)


def stop_stream() -> Dict[str, Any]:
    global STREAM_THREAD

    if STREAM_THREAD and STREAM_THREAD.is_alive():
        STREAM_STOP.set()
        STREAM_THREAD.join(timeout=2)

    STREAM_THREAD = None
    update_status(running=False, connected=False)
    return dict(STREAM_STATUS)


@app.get("/")
def dashboard() -> str:
    return render_template_string(DASHBOARD_HTML, zone=DEFAULT_ZONE)


@app.get("/api/data")
def api_data():
    zone = get_zone_from_request()
    stale_minutes = int(to_float(request.args.get("stale_minutes"), DEFAULT_STALE_MINUTES))
    gap_minutes = int(to_float(request.args.get("gap_minutes"), DEFAULT_GAP_MINUTES))
    slow_knots = to_float(request.args.get("slow_knots"), DEFAULT_SLOW_KNOTS)
    return jsonify(analyse(zone, stale_minutes, gap_minutes, slow_knots))


@app.post("/api/stream/start")
def api_stream_start():
    zone = get_zone_from_request()
    try:
        status = start_stream(zone)
        return jsonify({"ok": True, "stream": status})
    except Exception as exc:
        update_status(running=False, connected=False, last_error=str(exc))
        return jsonify({"ok": False, "error": str(exc), "stream": dict(STREAM_STATUS)}), 500


@app.post("/api/stream/stop")
def api_stream_stop():
    return jsonify({"ok": True, "stream": stop_stream()})


@app.post("/api/clear")
def api_clear():
    with DATA_LOCK:
        VESSEL_TRACKS.clear()
        VESSEL_STATIC.clear()
    return jsonify({"ok": True})


@app.get("/health")
def health():
    with DATA_LOCK:
        status = dict(STREAM_STATUS)
    return jsonify({"ok": True, "time_utc": iso_utc(utc_now()), "stream": status})


DASHBOARD_HTML = """
<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Singapore Ship Tracking Analyser</title>
  <link rel="stylesheet" href="https://unpkg.com/leaflet@1.9.4/dist/leaflet.css">
  <style>
    :root { --bg:#f8fafc; --card:#fff; --ink:#0f172a; --muted:#64748b; --line:#e2e8f0; --accent:#0f172a; --good:#047857; --warn:#b45309; --bad:#be123c; }
    * { box-sizing:border-box; }
    body { margin:0; font-family:Inter, ui-sans-serif, system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif; background:var(--bg); color:var(--ink); }
    .wrap { max-width:1280px; margin:0 auto; padding:24px; }
    .hero { background:#020617; color:#fff; border-radius:28px; padding:32px; margin-bottom:20px; box-shadow:0 10px 30px rgba(15,23,42,.10); }
    .hero p { color:#cbd5e1; max-width:820px; }
    h1 { margin:0; font-size:44px; letter-spacing:-.04em; }
    h2 { margin:0 0 4px; font-size:20px; }
    p { margin:8px 0 0; }
    .grid { display:grid; gap:16px; }
    .stats { grid-template-columns:repeat(4,minmax(0,1fr)); }
    .main { grid-template-columns:1.2fr .8fr; margin-top:16px; }
    .three { grid-template-columns:repeat(3,minmax(0,1fr)); margin-top:16px; }
    .card { background:var(--card); border:1px solid var(--line); border-radius:24px; padding:20px; box-shadow:0 1px 4px rgba(15,23,42,.04); }
    .label { color:var(--muted); font-size:14px; }
    .value { font-size:36px; font-weight:750; margin-top:4px; }
    .hint, .muted { color:var(--muted); }
    .hint { font-size:12px; margin-top:4px; }
    label { display:block; font-size:13px; color:var(--muted); }
    input, button { font:inherit; }
    input[type="number"] { width:100%; border:1px solid var(--line); border-radius:12px; padding:10px 12px; margin-top:5px; background:#fff; }
    button { border:1px solid var(--line); background:#fff; color:var(--ink); border-radius:12px; padding:10px 14px; cursor:pointer; font-weight:650; }
    button.primary { background:var(--accent); color:#fff; border-color:var(--accent); }
    button.bad { background:#fff1f2; color:#9f1239; border-color:#fecdd3; }
    .controls { display:grid; grid-template-columns:repeat(2,minmax(0,1fr)); gap:12px; margin-top:16px; }
    .buttons { display:flex; gap:10px; flex-wrap:wrap; margin-top:16px; }
    .map-shell { position:relative; margin-top:14px; }
    .map { height:480px; border-radius:18px; border:1px solid var(--line); overflow:hidden; background:#dbeafe; }
    .leaflet-container { font:inherit; color:var(--ink); }
    .leaflet-popup-content { margin:10px 12px; line-height:1.45; }
    .leaflet-popup-content strong { display:block; margin-bottom:2px; }
    .leaflet-control-attribution { font-size:10px; }
    .vessel-marker { position:relative; width:22px; height:22px; }
    .vessel-marker .hull { position:absolute; left:6px; top:2px; width:10px; height:18px; background:#0f172a; border:2px solid #fff; clip-path:polygon(50% 0,100% 38%,100% 100%,0 100%,0 38%); box-shadow:0 2px 8px rgba(15,23,42,.35); transform:rotate(var(--heading, 0deg)); transform-origin:50% 50%; }
    .vessel-marker.slow .hull { background:#b45309; }
    .vessel-marker.stale .hull { background:#94a3b8; }
    .vessel-marker.tanker .hull { background:#be123c; }
    .vessel-marker.cargo .hull { background:#2563eb; }
    .legend { position:absolute; left:12px; bottom:12px; z-index:500; background:rgba(255,255,255,.9); border:1px solid var(--line); border-radius:12px; padding:8px 10px; font-size:12px; color:var(--muted); backdrop-filter:blur(6px); box-shadow:0 4px 16px rgba(15,23,42,.08); }
    .status-line { margin-top:10px; font-size:13px; color:var(--muted); line-height:1.45; }
    .dot { display:inline-block; width:9px; height:9px; border-radius:999px; background:#94a3b8; margin-right:6px; }
    .dot.good { background:#10b981; }
    .dot.warn { background:#f59e0b; }
    .dot.bad { background:#f43f5e; }
    table { width:100%; border-collapse:collapse; font-size:14px; min-width:980px; }
    th, td { text-align:left; padding:12px 10px; border-bottom:1px solid #f1f5f9; vertical-align:top; }
    th { color:var(--muted); font-weight:650; }
    .table-wrap { overflow:auto; margin-top:12px; }
    .pill { display:inline-flex; border-radius:999px; padding:4px 8px; font-size:12px; font-weight:650; background:#f1f5f9; color:#475569; }
    .pill.good { background:#d1fae5; color:#065f46; }
    .pill.warn { background:#fef3c7; color:#92400e; }
    .pill.bad { background:#ffe4e6; color:#9f1239; }
    .bar-row { margin-top:12px; }
    .bar-top { display:flex; justify-content:space-between; color:var(--muted); font-size:14px; margin-bottom:6px; }
    .bar-bg { height:9px; background:#f1f5f9; border-radius:999px; overflow:hidden; }
    .bar { height:100%; background:var(--accent); border-radius:999px; }
    .trend { height:150px; display:flex; gap:8px; align-items:flex-end; margin-top:16px; }
    .trend-col { flex:1; min-width:10px; display:flex; flex-direction:column; align-items:center; gap:6px; }
    .trend-bar { width:100%; background:var(--accent); border-radius:8px 8px 0 0; min-height:6px; }
    .trend-label { font-size:10px; color:var(--muted); white-space:nowrap; }
    .mono { font-family:ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; font-size:12px; }
    @media (max-width:1000px) { .stats, .main, .three { grid-template-columns:1fr; } h1 { font-size:34px; } }
  </style>
</head>
<body>
  <div class="wrap">
    <section class="hero">
      <div style="text-transform:uppercase; letter-spacing:.2em; color:#cbd5e1; font-size:13px; font-weight:750;">Flask + AISStream websocket</div>
      <h1>Singapore Ship Tracking Analyser</h1>
      <p>Flask reads your local API key file, opens one AISStream websocket, and the dashboard refreshes from the local server cache. Your key never appears in browser JavaScript.</p>
    </section>

    <section class="grid stats">
      <div class="card"><div class="label">Active vessels in zone</div><div class="value" id="activeCount">—</div><div class="hint">Not stale within threshold</div></div>
      <div class="card"><div class="label">Tankers active</div><div class="value" id="tankerCount">—</div><div class="hint">Includes tanker/LNG/LPG labels</div></div>
      <div class="card"><div class="label">Slow or stopped</div><div class="value" id="slowCount">—</div><div class="hint">Below configured speed</div></div>
      <div class="card"><div class="label">AIS gap alerts</div><div class="value" id="gapCount">—</div><div class="hint">Long reporting gaps by MMSI</div></div>
    </section>

    <section class="grid main">
      <div class="card">
        <h2>Monitoring zone</h2>
        <p class="muted">Latest cached AIS positions inside the configured Singapore Strait box.</p>
        <div class="map-shell">
          <div class="map" id="map"></div>
          <div class="legend" id="mapLegend">Loading…</div>
        </div>
      </div>

      <div class="card">
        <h2>Stream controls</h2>
        <p class="muted">Start or restart the server-side AISStream websocket with the current bounding box.</p>
        <div class="controls">
          <label>Min lat<input id="min_lat" type="number" step="0.01" value="{{ zone.min_lat }}"></label>
          <label>Max lat<input id="max_lat" type="number" step="0.01" value="{{ zone.max_lat }}"></label>
          <label>Min lon<input id="min_lon" type="number" step="0.01" value="{{ zone.min_lon }}"></label>
          <label>Max lon<input id="max_lon" type="number" step="0.01" value="{{ zone.max_lon }}"></label>
          <label>Stale minutes<input id="stale_minutes" type="number" step="1" value="10"></label>
          <label>Gap minutes<input id="gap_minutes" type="number" step="1" value="30"></label>
          <label>Slow knots<input id="slow_knots" type="number" step="0.1" value="3"></label>
          <label>Dashboard refresh seconds<input id="refresh_seconds" type="number" step="1" value="5"></label>
        </div>
        <div class="buttons">
          <button class="primary" onclick="startStream()">Start/restart stream</button>
          <button onclick="refreshData()">Refresh dashboard</button>
          <button id="autoBtn" onclick="toggleAuto()">Start dashboard auto-refresh</button>
          <button class="bad" onclick="stopStream()">Stop stream</button>
          <button onclick="clearCache()">Clear cache</button>
        </div>
        <div class="status-line" id="status">Loading…</div>
      </div>
    </section>

    <section class="grid three">
      <div class="card"><h2>Vessel types</h2><div id="categoryBars"></div></div>
      <div class="card"><h2>Direction estimate</h2><div id="directionBars"></div></div>
      <div class="card"><h2>Hourly traffic trend</h2><div class="trend" id="trend"></div></div>
    </section>

    <section class="card" style="margin-top:16px;">
      <h2>Vessel list</h2>
      <p class="muted" id="tableMeta">—</p>
      <div class="table-wrap"><table>
        <thead><tr><th>Status</th><th>Vessel</th><th>Type</th><th>MMSI</th><th>Position</th><th>Speed</th><th>Direction</th><th>Last AIS</th><th>Alerts</th></tr></thead>
        <tbody id="vesselRows"></tbody>
      </table></div>
    </section>
  </div>

<script src="https://unpkg.com/leaflet@1.9.4/dist/leaflet.js"></script>
<script>
let timer = null;
let leafletMap = null;
let vesselLayer = null;
let zoneLayer = null;
let lastZoneKey = "";

function queryParams() {
  const ids = ["min_lat", "max_lat", "min_lon", "max_lon", "stale_minutes", "gap_minutes", "slow_knots"];
  const p = new URLSearchParams();
  ids.forEach(id => p.set(id, document.getElementById(id).value));
  return p.toString();
}

async function startStream() {
  setStatus("Starting AISStream websocket on Flask server…");
  const res = await fetch(`/api/stream/start?${queryParams()}`, { method: "POST" });
  const data = await res.json();
  if (!data.ok) setStatus(`Stream start failed: ${data.error}`);
  await refreshData();
}

async function stopStream() {
  await fetch("/api/stream/stop", { method: "POST" });
  await refreshData();
}

async function clearCache() {
  await fetch("/api/clear", { method: "POST" });
  await refreshData();
}

async function refreshData() {
  try {
    const res = await fetch(`/api/data?${queryParams()}`);
    const data = await res.json();
    render(data);
  } catch (err) {
    setStatus(`Dashboard fetch failed: ${err.message}`);
  }
}

function toggleAuto() {
  const btn = document.getElementById("autoBtn");
  if (timer) {
    clearInterval(timer);
    timer = null;
    btn.textContent = "Start dashboard auto-refresh";
    return;
  }
  const seconds = Math.max(1, Number(document.getElementById("refresh_seconds").value || 5));
  refreshData();
  timer = setInterval(refreshData, seconds * 1000);
  btn.textContent = "Stop dashboard auto-refresh";
}

function setStatus(text) {
  document.getElementById("status").textContent = text;
}

function render(data) {
  const s = data.summary;
  const stream = data.stream || {};
  document.getElementById("activeCount").textContent = s.active_vessels_in_zone;
  document.getElementById("tankerCount").textContent = s.tankers_active;
  document.getElementById("slowCount").textContent = s.slow_or_stopped;
  document.getElementById("gapCount").textContent = s.ais_gap_alerts;

  const dotClass = stream.connected ? "good" : stream.running ? "warn" : "bad";
  const streamText = stream.connected ? "connected" : stream.running ? "connecting/retrying" : "stopped";
  const err = stream.last_error ? `<br>Error: ${escapeHtml(stream.last_error)}` : "";
  document.getElementById("status").innerHTML = `<span class="dot ${dotClass}"></span>Stream ${streamText} · Messages: ${stream.messages_received || 0} · Positions: ${stream.positions_stored || 0} · Last message: ${stream.last_message_utc || "none yet"}${err}`;

  document.getElementById("tableMeta").textContent = `Server time: ${s.server_time} · Reference AIS time: ${s.reference_time} · ${s.unique_vessels} unique vessels · avg active speed ${s.average_active_speed_knots} kn`;

  renderMap(data);
  renderBars("categoryBars", data.counts.categories);
  renderBars("directionBars", data.counts.directions);
  renderTrend(data.hourly_trend);
  renderTable(data.vessels);
}

function renderMap(data) {
  const z = data.zone;
  const vessels = data.vessels.filter(v => v.in_zone);

  if (!ensureMap(z)) {
    document.getElementById("mapLegend").textContent = "Map unavailable";
    return;
  }

  vesselLayer.clearLayers();

  if (zoneLayer) {
    zoneLayer.remove();
  }

  const bounds = L.latLngBounds([z.min_lat, z.min_lon], [z.max_lat, z.max_lon]);
  zoneLayer = L.rectangle(bounds, {
    color: "#0f172a",
    dashArray: "6 6",
    fillOpacity: 0.04,
    fillColor: "#0f172a",
    weight: 2,
  }).addTo(leafletMap);

  for (const v of vessels) {
    const markerClass = [
      "vessel-marker",
      v.stale ? "stale" : "",
      v.slow ? "slow" : "",
      v.category === "Tankers" ? "tanker" : "",
      v.category === "Cargo/Container" ? "cargo" : "",
    ].filter(Boolean).join(" ");
    const icon = L.divIcon({
      className: "",
      html: `<div class="${markerClass}" style="--heading:${Number(v.cog || 0)}deg"><span class="hull"></span></div>`,
      iconSize: [22, 22],
      iconAnchor: [11, 11],
      popupAnchor: [0, -12],
    });
    const popup = `
      <strong>${escapeHtml(v.name)}</strong>
      <span class="muted">${escapeHtml(v.category)} · ${Number(v.sog).toFixed(1)} kn · ${escapeHtml(v.direction)}</span><br>
      MMSI <span class="mono">${escapeHtml(v.mmsi)}</span><br>
      ${Number(v.lat).toFixed(5)}, ${Number(v.lon).toFixed(5)}<br>
      Last AIS ${escapeHtml(v.timestamp)}
    `;
    L.marker([v.lat, v.lon], { icon, title: `${v.name} · ${v.sog} kn` }).bindPopup(popup).addTo(vesselLayer);
  }

  const zoneKey = `${z.min_lat}:${z.max_lat}:${z.min_lon}:${z.max_lon}`;
  if (zoneKey !== lastZoneKey) {
    leafletMap.fitBounds(bounds, { padding: [26, 26] });
    lastZoneKey = zoneKey;
  }
  leafletMap.invalidateSize();

  const active = vessels.filter(v => v.active).length;
  document.getElementById("mapLegend").textContent = `${vessels.length} vessels plotted · ${active} active · lat ${z.min_lat}-${z.max_lat}, lon ${z.min_lon}-${z.max_lon}`;
}

function ensureMap(z) {
  if (typeof L === "undefined") {
    return false;
  }
  if (leafletMap) {
    return true;
  }

  leafletMap = L.map("map", {
    zoomControl: true,
    preferCanvas: true,
  }).setView([(z.min_lat + z.max_lat) / 2, (z.min_lon + z.max_lon) / 2], 11);

  L.tileLayer("https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png", {
    maxZoom: 19,
    attribution: "&copy; OpenStreetMap contributors",
  }).addTo(leafletMap);

  vesselLayer = L.layerGroup().addTo(leafletMap);
  setTimeout(() => leafletMap.invalidateSize(), 0);
  return true;
}

function renderBars(id, counts) {
  const target = document.getElementById(id);
  target.innerHTML = "";
  const entries = Object.entries(counts || {});
  if (!entries.length) {
    target.innerHTML = '<p class="muted">No active vessels in zone.</p>';
    return;
  }
  const max = Math.max(...entries.map(([,v]) => v), 1);
  for (const [label, value] of entries) {
    const row = document.createElement("div");
    row.className = "bar-row";
    row.innerHTML = `<div class="bar-top"><span>${escapeHtml(label)}</span><strong>${value}</strong></div><div class="bar-bg"><div class="bar" style="width:${Math.max(4, value / max * 100)}%"></div></div>`;
    target.appendChild(row);
  }
}

function renderTrend(trend) {
  const target = document.getElementById("trend");
  target.innerHTML = "";
  if (!trend || !trend.length) {
    target.innerHTML = '<p class="muted">No trend data inside zone.</p>';
    return;
  }
  const max = Math.max(...trend.map(t => t.unique_vessels), 1);
  for (const item of trend) {
    const hour = new Date(item.hour);
    const col = document.createElement("div");
    col.className = "trend-col";
    col.innerHTML = `<div class="trend-bar" title="${item.unique_vessels} vessels" style="height:${Math.max(6, item.unique_vessels / max * 130)}px"></div><div class="trend-label">${hour.getUTCHours()}:00Z</div>`;
    target.appendChild(col);
  }
}

function renderTable(vessels) {
  const body = document.getElementById("vesselRows");
  body.innerHTML = "";
  if (!vessels.length) {
    body.innerHTML = '<tr><td colspan="9" class="muted">No AIS positions cached yet. Start the stream and wait for messages.</td></tr>';
    return;
  }

  for (const v of vessels) {
    const status = v.active ? '<span class="pill good">Active</span>' : v.in_zone ? '<span class="pill warn">Stale</span>' : '<span class="pill">Outside</span>';
    const alerts = [];
    if (v.slow) alerts.push('<span class="pill warn">slow</span>');
    if (v.gap_alerts && v.gap_alerts.length) alerts.push('<span class="pill bad">AIS gap</span>');
    const tr = document.createElement("tr");
    tr.innerHTML = `
      <td>${status}</td>
      <td><strong>${escapeHtml(v.name)}</strong><br><span class="muted">${escapeHtml(v.destination || "No destination")}</span></td>
      <td>${escapeHtml(v.ship_type)}<br><span class="muted">${escapeHtml(v.category)}</span></td>
      <td class="mono">${escapeHtml(v.mmsi)}</td>
      <td class="mono">${Number(v.lat).toFixed(3)}, ${Number(v.lon).toFixed(3)}</td>
      <td>${Number(v.sog).toFixed(1)} kn</td>
      <td>${escapeHtml(v.direction)}<br><span class="muted">COG ${Number(v.cog).toFixed(0)}°</span></td>
      <td>${escapeHtml(v.timestamp)}<br><span class="muted">${v.age_minutes} min old</span></td>
      <td>${alerts.length ? alerts.join(" ") : '<span class="muted">—</span>'}</td>`;
    body.appendChild(tr);
  }
}

function escapeHtml(value) {
  return String(value ?? "").replace(/[&<>'"]/g, ch => ({"&":"&amp;","<":"&lt;",">":"&gt;","'":"&#39;",'"':"&quot;"}[ch]));
}

refreshData();
setInterval(refreshData, 10000);
</script>
</body>
</html>
"""


if __name__ == "__main__":
    # use_reloader=False prevents Flask debug mode from opening two websocket listeners.
    app.run(host="127.0.0.1", port=int(os.getenv("PORT", "5000")), debug=True, use_reloader=False)
