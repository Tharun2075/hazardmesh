# hazardmesh-gateway

Condense custom app with "Expose HTTPs Server" (FastAPI). Reads Kafka and serves the UI one
Server-Sent Events stream, exactly as in the UI contract (`web/CONTRACT.md`). It also serves the dashboard
itself (the `web/` build, StaticFiles at `/`, mounted after the API routes so `/events`, `/sse`, `/health` and
`/demo/inject` always win): one public URL, `https://app.condense.io/<deployment-uuid>/`, for page and stream.

Bundle + build: Condense builds the uploaded app folder (Dockerfile at its root, no repo around it), so the UI is built
on the Mac: `tools/bundle_gateway.sh [out.tgz]` runs `npm ci && npm run build` in `web/`, copies `web/dist` into
`static/` (git-ignored) and writes the upload tarball (DEPLOY-RECIPE step 3). The image sets
`GATEWAY_STATIC_DIR=/app/static`. Local: `tools/bundle_gateway.sh && docker build -t hazardmesh-gateway services/gateway`.

- `GET /events` (alias `/sse`): `retry: 3000`, then `snapshot` (vans, hazards, road desk, last health,
  last accuracy), then live `van_position`, `latency_sample` (1/s), `hazard_cell`, `hazard_removed`,
  `roaddesk_row`, `advisory`, `topic_health` (1/s), `accuracy_stats` (10 s), `vehicle_alert` (1.7.0). `: ping` every 15 s.
  The snapshot also carries `alerts`, the last 20 fleet-health alerts, oldest first (1.7.0).
- `GET /health`: Kafka feed state, clients, counts, per-stage liveness, and (1.7.0) `fleet_health`
  `{alerts_last_10min, last_alert_ts}`.
- Fleet-health alerts (1.7.0) come from `GATEWAY_ALERTS_TOPIC` (default `norm-telemetry`, the live sandbox topic
  the fleet-health node writes to), read from the start like `hazard-state`; bad records count in `bad_records`.
- `GET /roaddesk.csv` and `GET /roaddesk.geojson` (1.6.0): confirmed cells (potholes and harsh-braking hotspots)
  for a city works portal, as Open311 GeoReport v2 fields (`service_request_id`, `service_code`, `service_name`,
  `description`, `lat`, `long`, `address`, `requested_datetime`, `updated_datetime`, `status` open/closed) plus
  `vans` and `data: synthetic`. CSV with a header row; GeoJSON is an RFC 7946 FeatureCollection of Points.
  Built from the cells the gateway already holds (no extra Kafka reads); suspect cells are left out.
- `POST /demo/inject` `{"scenario": "pothole"}` -> 202: three synthetic vans (VAN-901..903) report a
  shock at one road point 2.5 s apart on `<prefix>raw-telemetry`; the engine shows 1/3 -> 3/3. One per 10 s (else 429).
- CORS from `ALLOWED_ORIGINS` (comma list; default `*` is for local dev only, set the UI origin when deployed). Port from `portNumber` (set by Condense "Expose HTTPs"), else `PORT`, else 8080.

Kafka: `<prefix>hazard-state` and `<prefix>truth` are read from the start (a fresh browser and a
restarted gateway get the compacted state); `hazards-ui`, `roaddesk-queue`, `positions`, `advisories`,
`health`, `dlq` from now. A null value on `hazard-state` (tombstone) removes the cell (`hazard_removed`).
Topics missing at start are picked up within 30 s. Memory is bounded: vans (2000, dropped after 10 min
silent), cells (5000, expired cells purged 60 min after expiry), per-client queue 1000 (oldest dropped).

`topic_health` comes from the engine's `<prefix>health` record when it is fresh (< 10 s); otherwise
from what the gateway itself receives (`source` says which). Stages are `running` only on evidence
(sim + engine: positions arriving; engine / advisor: their health records; advisor: advisories),
`stale` after 15 s of silence, `unknown` if never seen. `all_stages_on_condense` is `null`: Kafka cannot tell.

Env: `KAFKA_BOOTSTRAP`, `KAFKA_USER`, `KAFKA_PASSWORD`, `TOPIC_PREFIX` (default `hazardmesh_`), `portNumber`.
Optional: `ALLOWED_ORIGINS` (`*`), `ROOT_PATH` (path prefix, e.g. `/<deployment-uuid>`; routes answer with and without it),
`SSE_MAX_CLIENTS` (50, 503 above), `GATEWAY_PING_S` (15), `GATEWAY_DEMO_INJECT` (0 = off, route answers 404),
`DEMO_TOKEN` (required when inject is on; send it as `X-Demo-Token`), `GATEWAY_INJECT_EVERY_S` (1),
`GATEWAY_STAGES`, `GATEWAY_STAGE_FRESH_S` (15), `GATEWAY_STATIC_DIR` (serve a UI build at `/`).

```
pip install -r requirements.txt -r requirements-test.txt && pytest          # no network (TestClient + fake feed)
portNumber=8080 python -m hazardmesh_gateway                                # live, env creds
curl -N localhost:8080/events
```

## Security
- `/events`, `/sse`, `/health`, `/roaddesk.csv`, `/roaddesk.geojson` are public and read-only on purpose: judges open the dashboard without a login,
  and all data is synthetic vans on OSM roads (no personal data). Limits: `SSE_MAX_CLIENTS`, and a bounded
  per-client queue (a client that falls behind is disconnected; the browser reconnects and gets a fresh snapshot).
- `POST /demo/inject` is off by default (404, not in OpenAPI). On: header `X-Demo-Token` must equal `DEMO_TOKEN`
  (constant-time compare; empty token = refused, 503). Body `{"scenario":"pothole"}` or `{"records":[...]}`:  <!-- guard-scan: allow -->
  1..50 records, each valid `schemas/raw.json` (copy bundled as `raw.schema.json`, a test keeps them equal),
  `vehicle_id` only VAN-901..903 (else 422); about 1 call per second (429).
