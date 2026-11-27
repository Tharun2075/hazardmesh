# hazardmesh-gateway

Condense custom app with "Expose HTTPs Server" (FastAPI). Reads Kafka and serves the UI one
Server-Sent Events stream, exactly as in the UI contract (`web-draft/CONTRACT.md`).

- `GET /events` (alias `/sse`): `retry: 3000`, then `snapshot` (vans, hazards, road desk, last health,
  last accuracy), then live `van_position`, `latency_sample` (1/s), `hazard_cell`, `hazard_removed`,
  `roaddesk_row`, `advisory`, `topic_health` (1/s), `accuracy_stats` (10 s). `: ping` every 15 s.
- `GET /health`: Kafka feed state, clients, counts, per-stage liveness.
- `POST /demo/inject` `{"scenario": "pothole"}` -> 202: three synthetic vans (VAN-901..903) report a
  shock at one road point 2.5 s apart on `<prefix>raw-telemetry`; the engine shows 1/3 -> 3/3. One per 10 s (else 429).
- CORS on (`GATEWAY_CORS_ORIGINS`, default `*`). Port from `portNumber` (set by Condense "Expose HTTPs"), else `PORT`, else 8080.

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
Optional: `GATEWAY_CORS_ORIGINS`, `GATEWAY_PING_S` (15), `GATEWAY_DEMO_INJECT` (1), `GATEWAY_INJECT_EVERY_S` (10),
`GATEWAY_STAGES`, `GATEWAY_STAGE_FRESH_S` (15), `GATEWAY_MAX_CLIENTS` (200), `GATEWAY_STATIC_DIR` (serve a UI build at `/`).

```
pip install -r requirements.txt -r requirements-test.txt && pytest          # no network (TestClient + fake feed)
portNumber=8080 python -m hazardmesh_gateway                                # live, env creds
curl -N localhost:8080/events
```
