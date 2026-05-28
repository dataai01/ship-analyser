# Singapore Ship Tracking Analyser

A local Flask dashboard for analysing live AIS vessel traffic in the Singapore Strait.

The first idea was to monitor the Strait of Hormuz, but the selected area did not return reliable AIS signals through this setup. The project was moved to Singapore so the live stream, map, vessel cache, and alert logic could be tested with more consistent traffic.

## Features

- Server-side AISStream WebSocket connection
- Local API key loading from environment variable or ignored key file
- Leaflet map with OpenStreetMap tiles
- Configurable monitoring bounding box
- In-memory vessel track cache by MMSI
- Vessel category counts for tankers, cargo/container, service, and other ships
- Slow or stopped vessel detection
- AIS reporting gap alerts
- Hourly traffic trend

## Setup

Create and activate a virtual environment:

```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
```

Install dependencies:

```powershell
pip install -r requirements.txt
```

Add your AISStream API key using one of these options:

```powershell
$env:AISSTREAM_API_KEY = "your-key-here"
```

Or put the key in a local file named `my_key_file.txt`. Key files are ignored by Git.

## Run

```powershell
python app.py
```

Open:

```text
http://127.0.0.1:5000
```

## Default Zone

The current default monitoring zone is the Singapore Strait:

```text
Latitude:  1.00 to 1.60
Longitude: 103.40 to 104.20
```

You can change the bounding box in the dashboard and restart the stream.

## Article Draft

The project includes a developer article draft in `developerio_article.md`:

```text
From the Strait of Hormuz to Singapore: Building a Real-Time Ship Tracking Analyser
```

## Security

Do not commit AIS API keys, logs, virtual environments, or cache files. The included `.gitignore` excludes the common local key filenames used by this app.
