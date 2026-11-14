# AIS Stream — Maritime Data & Risk Dashboard

**Python · Flask · WebSockets · Vessel telemetry**

A development prototype for ingesting AIS vessel messages, inspecting vessel positions and exploring trajectory and collision-risk calculations through a web interface.

## What is included

- AIS position and ship-static message handling.
- Flask JSON APIs for vessel and risk data.
- Closest-point-of-approach calculations and trajectory views.
- Risk summaries and heatmap data.
- A history interface with example response data.
- Separate live and historical cloud-processing scripts.

The risk and trajectory components are prototype calculations and heuristics. This repository does not establish a validated navigation system or a benchmarked predictive model.

## Run locally

Create and activate a virtual environment, then install dependencies and start the development entry point:

~~~bash
python -m pip install -r requirements.txt
python app_demo.py
~~~

Open http://localhost:5000/. The development entry point also attempts to connect to AIS Stream; live ingestion requires AISSTREAM_TOKEN in the local environment.

Keep service tokens in environment variables or a local .env file. Do not commit credentials.

## HTTP interface

| Route | Purpose |
| --- | --- |
| / | Vessel dashboard |
| /history | History interface |
| /api/vessels | Vessel records |
| /api/collisions | Collision candidate data |
| /api/trajectories | Trajectory output |
| /api/risk_assessment | Risk summaries |
| /api/heatmap | Heatmap data |
| /api/status | Service status |

app.py also exposes additional compatibility and status routes. Example history responses in app_demo.py are fixtures rather than a complete historical-data service.

## Code map

| Path | Purpose |
| --- | --- |
| app.py, app_demo.py | Flask application entry points |
| ais_stream.py | AIS message ingestion and Pub/Sub publishing |
| cpa_utils.py, collision_dofn.py | Geometry and collision-processing helpers |
| pipeline_live.py | Live cloud-processing pipeline |
| pipeline_history.py | Historical processing pipeline |
| templates/, static/ | Dashboard interface |
| wsgi.py | WSGI entry point |

The optional cloud pipelines require their own Google Cloud resources and additional pipeline dependencies; the HTTP application's requirements file is not a complete cloud-deployment specification.

## Deployment entry point

The repository includes a WSGI entry point for a configured web environment:

~~~bash
gunicorn wsgi:app
~~~

Configuration, credentials and stream connectivity must be supplied by the hosting environment.

[Software engineering portfolio](https://github.com/rafayyqureshi/rafay-portfolio)
