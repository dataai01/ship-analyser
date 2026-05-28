---
title: "From the Strait of Hormuz to Singapore: Building a Real-Time Ship Tracking Analyser"
published: false
description: "A small Flask and AISStream project for tracking vessels, analysing traffic, and learning from real-world data availability problems."
tags: python, flask, maritime, opensource
---

# From the Strait of Hormuz to Singapore: Building a Real-Time Ship Tracking Analyser

I started this project with a simple idea: build a small web application that could monitor ship movements around the Strait of Hormuz.

The Strait of Hormuz is one of the most important maritime chokepoints in the world, so it looked like an interesting place to analyse vessel movement, tanker activity, slow traffic, and possible AIS reporting gaps.

In practice, I ran into a very common real-world data problem: I could not get reliable AIS signals for the selected Hormuz area through my setup. The issue may have been coverage, provider limitations, my bounding box, message filters, or a combination of all of those. Instead of stopping the project there, I changed the target area to the Singapore Strait, where I was able to work with live vessel data more effectively.

This became a useful reminder: sometimes the hardest part of a data application is not the dashboard, the code, or the analysis logic. It is getting dependable data in the first place.

## What the Application Does

The app is a real-time ship tracking analyser built with Python, Flask, AISStream, WebSockets, and Leaflet.

At a high level, it:

- reads an AISStream API key from a local file or environment variable
- keeps the API key on the Flask server, not in browser JavaScript
- opens one server-side WebSocket connection to AISStream
- subscribes to AIS position and static vessel messages inside a configured bounding box
- stores recent vessel positions in memory by MMSI
- enriches position data with vessel names, ship types, and destinations when static messages arrive
- exposes a local `/api/data` endpoint for the dashboard
- renders a Leaflet map with OpenStreetMap tiles
- refreshes the browser dashboard from the local Flask cache

The current default monitoring zone is the Singapore Strait:

```text
Latitude:  1.00 to 1.60
Longitude: 103.40 to 104.20
```

The dashboard lets me change this bounding box from the browser, restart the stream, clear the cache, and adjust thresholds for stale vessels, AIS gaps, and slow-moving ships.

## Why I Moved From Hormuz to Singapore

The first version was meant for the Strait of Hormuz, but the stream did not return useful live signals for the area I selected.

Rather than hard-code assumptions or fake the data, I decided to move the experiment to Singapore. That gave me a more practical test area for building the application logic:

- live vessel positions appeared more consistently
- the map had enough traffic to make the UI useful
- the analyser could calculate real counts and trends
- slow/stopped vessel detection could be tested
- AIS gap logic could be exercised with actual cached tracks

This was also a good design pressure. I did not want the application to only work for one location, so the app uses configurable latitude and longitude boundaries. Singapore is the current default, but the underlying idea can still be reused for other maritime zones.

## Main Features

### Live Vessel Map

The dashboard uses Leaflet to show vessels inside the selected monitoring box. Each vessel is plotted by latitude and longitude, and the marker heading is based on the vessel course over ground.

The app also draws the active bounding box on the map, so I can immediately see which area the current stream is supposed to cover.

### Vessel Classification

The analyser groups vessels into simple categories:

- tankers
- cargo/container vessels
- service vessels
- other vessels

This is done from AIS ship type data when it is available. Numeric AIS type codes and text labels are both handled in a simple way.

### Traffic Summary

The dashboard shows the current state of the monitored area:

- active vessels in the zone
- active tankers
- slow or stopped vessels
- AIS gap alerts
- average active speed
- vessel direction estimates
- hourly traffic trend

The app defines a vessel as active when it is inside the zone and has reported recently enough to pass the stale threshold.

### Slow or Stopped Vessel Detection

Ships below a configurable speed threshold are marked as slow or stopped. The default threshold is 3 knots.

This is intentionally simple, but useful as a first signal. A more advanced version could compare speed against vessel type, anchorage zones, port boundaries, traffic separation schemes, or historical behaviour.

### AIS Gap Alerts

For each MMSI, the app keeps a short in-memory track history. If the time between two received positions is greater than the configured gap threshold, the dashboard flags that vessel with an AIS gap alert.

This does not automatically mean suspicious behaviour. AIS gaps can happen because of reception coverage, satellite or terrestrial limitations, provider filtering, transponder behaviour, or normal network issues. But it is still a useful indicator to inspect.

## Architecture

The application is intentionally small and local-first.

The backend is a Flask app. It starts a background thread for the AISStream listener, and that thread runs an async WebSocket loop. Incoming messages are parsed and written into in-memory dictionaries protected by a lock.

The browser does not connect directly to AISStream. It only talks to the Flask server:

```text
AISStream WebSocket
        |
        v
Flask background listener
        |
        v
In-memory vessel cache
        |
        v
Flask JSON API
        |
        v
Leaflet dashboard
```

This keeps the API key away from the frontend and gives the dashboard a simple polling model.

The main local endpoints are:

- `GET /` renders the dashboard
- `GET /api/data` returns the current analysis result
- `POST /api/stream/start` starts or restarts the AISStream listener
- `POST /api/stream/stop` stops the listener
- `POST /api/clear` clears cached vessel data
- `GET /health` returns basic server and stream status

## What I Learned

The biggest lesson was that live data projects need to be designed around uncertainty.

With historical or static data, it is easy to test the pipeline repeatedly. With a live AIS stream, the result depends on coverage, filters, vessel activity, provider behaviour, and the exact geographic box. When nothing appears, the bug may be in the code, the query area, the provider, the message type filters, or simply the current real-world traffic.

The second lesson was to keep the first version simple. I avoided a database, job queue, and complex frontend framework. For this prototype, a Flask server, one background listener, and an in-memory cache were enough to test the idea.

## Possible Improvements

There are several directions I am considering:

- store vessel tracks in SQLite or PostGIS instead of memory
- add historical playback for a selected time window
- improve vessel classification with a complete AIS type mapping
- add port, anchorage, and shipping lane overlays
- separate normal anchoring from unusual stopping behaviour
- add better retry and reconnect metrics for the WebSocket stream
- support multiple monitored regions at the same time
- compare current traffic against historical baselines
- export vessel events as CSV or GeoJSON
- add tests around message parsing and alert logic

## Question for Readers

I would like to hear your opinion.

If you were improving this ship tracking analyser, what would you focus on first?

Would you improve the data pipeline, add persistent storage, build better maritime analytics, enhance the map UI, or add another data source to make the signals more reliable?

I am especially interested in feedback from people who have worked with AIS data, maritime analytics, real-time dashboards, or geospatial applications.
