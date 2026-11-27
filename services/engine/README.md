# hazardmesh-engine

Condense Custom Transform (Python). Condense has no Split / Data / Merge utilities or ksqlDB in our
library, so this one app does normalise, validate, DLQ, dedupe, watermark, windowing and routing.

```
<prefix>raw-telemetry --> normalise (schema fields only: vehicle id, no driver id; schema_version=1)
  --> validate (schemas/raw.json + Bengaluru box + 0<=speed<=150)      else --> <prefix>dlq (reason)
  --> dedupe by event_id (LRU, 200k)                                    duplicates dropped, counted
  --> event-time watermark, 30 s allowed lateness                       later --> <prefix>dlq reason=late
  --> <prefix>positions (key vehicle_id, schemas/position.json)
  --> shock: z_shock_g >= 0.45 g and speed >= 3 km/h  --> H3 res-10 cell (a hit within 30 m of an
      active cell's first hit joins that cell across a cell edge)
  --> sliding 15-min window per cell, distinct vans: suspect n/3, confirmed at 3 (stays confirmed),
      expired 60 min of event time after the last hit, tombstone on hazard-state 60 min later
  --> <prefix>hazards, <prefix>hazard-state (compacted), <prefix>hazards-ui (all),
      <prefix>roaddesk-queue (severity >= 2); key = cell_id, schemas/hazard.json
  --> <prefix>health about 1/s (schemas/health.json): msg/s per topic, dlq and dedupe counters
```
Severity 1..3: the spike divided by the speed factor (0.6 + min(speed, 50)/50), median over the
window, cut at 1.45 g and 2.25 g. Street name: nearest named OSM way (prebaked table, ODbL) to the
first hit. On start the engine rebuilds its cells from the compacted `hazard-state` topic
(`ENGINE_RESTORE=0` turns it off), so a redeploy does not duplicate hazards.

Env: `KAFKA_BOOTSTRAP`, `KAFKA_USER`, `KAFKA_PASSWORD` (SASL_PLAINTEXT, SCRAM-SHA-512), `TOPIC_PREFIX`
(default `hazardmesh_`), consumer group `<prefix>engine`. Optional: `ENGINE_OFFSET_RESET` (latest),
`ENGINE_SHOCK_G`, `ENGINE_VANS_REQUIRED`, `ENGINE_FUTURE_SKEW_S` (300; later events -> dlq future_ts), `ENGINE_WINDOW_S`, `ENGINE_LATENESS_S`, `ENGINE_TTL_S`,
`ENGINE_PURGE_S`, `ENGINE_SNAP_M`, `ENGINE_HEALTH_TOPIC` (`health`, empty = off), `ENGINE_HEALTH_S`.
`ENGINE_HEALTH_WINDOW_S` (900: the health record carries `dlq_window_count`, `dlq_window_by_reason`, `dedupe_window_count`
for this rolling wall-clock window next to the lifetime `dlq_count` / `dlq_by_reason` / `dedupe_count`; the dashboard chip shows the window).
`ENGINE_CATCHUP_LATENESS_S` (600): on a cold start the consumer may first drain a backlog (old committed offsets, partitions
read at different speeds). Until the first record within `ENGINE_LATENESS_S` of the wall clock arrives, the watermark starts
from those records (not from the restored hazard-state) and the allowed lateness is this value, so the backlog is not dumped
into the DLQ; backlog hits already counted in the restored state are skipped. The `future_ts` guard and the wall-clock clamp stay.

```
python3.12 -m venv .venv && . .venv/bin/activate                            # any python3.11+
pip install -r requirements.txt -r requirements-test.txt && pytest          # no network
(cd ../sim && pip install -r requirements.txt && python -m hazardmesh_sim --dry-run --fast --duration 900) > /tmp/sim.jsonl
python -m hazardmesh_engine.score /tmp/sim.jsonl                            # precision / recall
python -m hazardmesh_engine --stdin < /tmp/sim.jsonl > /tmp/engine.jsonl    # outputs as JSON lines
docker build -t hazardmesh-engine . && docker run --env-file <your env file> hazardmesh-engine
```
A good score line shows `"seeded": 3, "confirmed_cells": 3`, `"precision": 1.0`, `"recall": 1.0`. The sim's
`--fast` clock ends a minute before now, so no event lands past the `future_ts` guard; `score` reads the same
`ENGINE_*` env as `--stdin`.

`data/` holds copies of the repo's `data/box.json`, `data/osm-segments-blr.csv` and `schemas/raw.json`
so the build context is self-contained; a test checks they match.
