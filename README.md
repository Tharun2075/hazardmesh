<img src="docs/logo.svg" width="96" alt="HazardMesh">

# HazardMesh

**One van hits a pothole; every van behind it gets a warning within seconds.**

HazardMesh is a real-time road-hazard pipeline that runs on Condense (Zeliot's managed Kafka platform).
Delivery vans in Bengaluru send GPS, speed, braking and vertical shock once a second. When three
different vans feel a shock in the same small road cell (H3 resolution 10) within 15 minutes, the cell
becomes a confirmed hazard. Vans heading towards it get an advisory ("Hazard ahead 300 m, slow down").
A municipal road desk sees a queue of confirmed cells with street names, and a person reviews each one.
It is a prototype built in the Configure 2026 hackathon, not a certified product: advisory only, and a
human decides what happens next. All telemetry is **synthetic data**: simulated vans driving on real
OpenStreetMap roads in Bengaluru. No personal data is used.

- Live demo: `https://app.condense.io/7f649faa-f88e-4434-b7ce-8eb3beed2837/`
- Demo video (3:44): https://youtu.be/96zSXlEmSIA. At 1:06 the voice says "6 live nodes" (the core pipeline);
  the 7th node, fleet-health, is added at 1:33, and the versions card at 1:29 lists all 7.
  The video was recorded with fleet-health 1.0.1; 1.1.0 (own committing consumer group, E21) went live after. The lag card at 1:43 shows the 2 consumer groups of that time; docs/shots/kafka-lag.png shows all 3 (engine, archiver, fleet-health).
- Team: HazardMesh. Author: Dr. Tharun Reddy Kandukuri.
- Write-up: [docs/WRITEUP.md](docs/WRITEUP.md). Condense details: [docs/CONDENSE.md](docs/CONDENSE.md).
  Declarations (AI tools, licences, data): [DECLARATIONS.md](DECLARATIONS.md).

## Proof at a glance
| claim | evidence |
|---|---|
| Live on Condense: 7 nodes Running (sim 1.1.0, engine 1.3.0, advisor 1.1.0, gateway 1.7.0, archiver 1.1.0, fleet-health 1.1.0, Library Data Simulator) | [CONDENSE.md section 1](docs/CONDENSE.md#1-custom-applications-6-apps-and-one-library-node-7-nodes), [canvas shot](docs/shots/condense-canvas-7-running.png) |
| Tests: 177/177 pass on Python 3.11 and 3.12 (sim 15, engine 47, advisor 13, gateway 47, archiver 18, fleet-health 37) | [TEST-REPORT.md](docs/TEST-REPORT.md) |
| Kafka lag 0-30 messages (about 1 s), not growing, at 30 msg/s on `raw-telemetry`; 3 consumer groups (engine, archiver, fleet-health) | [CONDENSE.md 7a](docs/CONDENSE.md#7a-operating-numbers), [lag shot](docs/shots/kafka-lag.png) |

## Judges: check it yourself in 2 minutes
1. Open the public dashboard (no login): `https://app.condense.io/7f649faa-f88e-4434-b7ce-8eb3beed2837/`.
   Vans move, confirmed hazard cells appear, the health panel is green.
2. Add `health` to that URL: it returns JSON with `"status":"ok"`, the Kafka state and the record count;
   `fleet_health.alerts_last_10min` above 0 proves the seventh node (fleet-health) is alive.
   The dashboard's Vehicle health panel shows the same alerts (raised / cleared, reading vs limit).
   Add `roaddesk.csv` or `roaddesk.geojson` instead to download the road-desk queue for a city portal
   (Open311 CSV, RFC 7946 GeoJSON).
3. In the Condense console, workspace **HazardMesh** (the 2 organiser accounts are Environment Admin,
   see E9 in [docs/TEST-REPORT.md](docs/TEST-REPORT.md)): the pipeline canvas shows 7 nodes Running;
   click any node > Preview Logs to see its live count line.
4. Compare the node versions with the versions table in [docs/CONDENSE.md](docs/CONDENSE.md#2-pipeline-canvas).
5. In the event's Kafka dashboard (cluster Hackathon): Topics shows the `hazardmesh_` topics filling
   at about 30 msg/s; Consumer groups shows `hazardmesh_engine`, `hazardmesh_archiver` and `hazardmesh_fleet-health`,
   each with 1 consumer and lag near 0 (numbers in [docs/CONDENSE.md](docs/CONDENSE.md#7a-operating-numbers);
   screenshot: [docs/shots/kafka-lag.png](docs/shots/kafka-lag.png)).

![HazardMesh dashboard: live map of Bengaluru with moving vans, confirmed hazard cells, the van display and pipeline health](docs/shots/live-desktop-1440-dark.png)

## Architecture

![Architecture: simulator, Kafka topics, engine, advisor, gateway, archiver and fleet-health on Condense, then the browser and MongoDB Atlas](docs/architecture.svg)

Six custom apps and one Library node run in our Condense workspace pipeline. The apps talk to each
other only through Kafka topics with the team prefix `hazardmesh_`:

| Condense node | Type | Reads | Writes |
|---|---|---|---|
| `hazardmesh-sim` | Input Connector | (none) | `raw-telemetry`, `truth` |
| `hazardmesh-engine` | Transform | `raw-telemetry`, `hazard-state` (on start) | `dlq`, `positions`, `hazards`, `hazard-state` (compacted), `hazards-ui`, `roaddesk-queue`, `health` |
| `hazardmesh-advisor` | Transform | `hazard-state`, `hazards-ui`, `positions` | `advisories`, `health` |
| `hazardmesh-gateway` | Output Connector, Expose HTTPs Server | `positions`, `hazard-state`, `hazards-ui`, `roaddesk-queue`, `advisories`, `health`, `dlq`, `truth` | one Server-Sent Events stream, the dashboard, `/health` |
| `hazardmesh-archiver` | Output Connector | `roaddesk-queue`, `hazard-state` | MongoDB Atlas (free M0): collections `roaddesk` and `hazard_state`, one document per cell |
| `hazardmesh-fleet-health` | Transform | `bg-telemetry` | `norm-telemetry` (vehicle alerts), `dlq` |
| `hazardmesh-bg-sim` | Library: Data Simulator | (none) | `bg-telemetry` (1 message per 2 s; read by fleet-health for maintenance alerts) |

The archiver makes the road-desk queue durable: a conditional upsert per cell (only a same or newer
`event_ts_ms` replaces a document), a tombstone on `hazard-state` deletes the document, and Kafka
offsets are committed after the Mongo write, so a replay changes nothing. We chose Atlas for its free
tier and the per-cell document shape. The Library NATS to MongoDB connector was skipped: it needs an
external NATS JetStream server and only appends, with no upsert per cell.

What happens to one record:
1. **Validate**: fields and types against `schemas/raw.json`, inside the Bengaluru box, speed 0 to 150 km/h.
   Anything else goes to the dead-letter topic `dlq` with a reason (`bad_json`, `bad_type`,
   `missing_field`, `out_of_box`, `bad_speed`, `late`, `future_ts`), and the pipeline keeps flowing.
2. **Dedupe** by `event_id`; **watermark** on event time with 30 s allowed lateness.
3. **Cell**: a shock above the threshold is placed in an H3 resolution-10 cell and matched to the nearest
   named OpenStreetMap street.
4. **Window**: a sliding 15-minute window per cell counts distinct vans: suspect 1/3, 2/3, confirmed at 3.
   One van hitting the same spot three times stays at 1/3.
5. **TTL**: a confirmed cell expires 60 minutes of event time after its last corroborated hit (a hit with at least `ENGINE_REFRESH_VANS` = 2 distinct vans in the 15-minute window; a lone shock is recorded but does not extend the cell); the compacted
   `hazard-state` topic keeps the latest state per cell, so a restart or a page reload loses nothing.
6. **Advise**: the advisor joins van positions with confirmed cells and warns vans that are heading
   towards a cell within 500 m (one advisory per van and cell, repeated after 5 minutes at most).
7. **Show**: the gateway turns all topics into one SSE stream for the dashboard (map, van display,
   latency meter, pipeline health, accuracy against the simulator's ground truth, road-desk queue).

How each Condense feature is used (custom apps, topics and ACL prefix, the DLQ, the compacted state,
Expose HTTPs, canvas, logs and observability): [docs/CONDENSE.md](docs/CONDENSE.md).

## Repository layout
- `services/sim/` telemetry simulator (Condense Input Connector)
- `services/engine/` validate, DLQ, dedupe, watermark, H3 window, 3-van confirm, TTL, routing (Transform)
- `services/advisor/` positions x confirmed hazards -> advisories (Transform)
- `services/gateway/` FastAPI: Kafka -> one SSE stream, serves the dashboard, `/health`, and the city export
  `GET /roaddesk.csv` / `GET /roaddesk.geojson` (Open311 GeoReport v2 fields, RFC 7946 GeoJSON) (Output Connector)
- `services/archiver/` road-desk queue and hazard state -> MongoDB Atlas, upsert per cell (Output Connector)
- `services/fleet-health/` Condense Data Simulator telemetry -> per-vehicle maintenance alerts (Transform)
- `web/` the dashboard (Vite + TypeScript, MapLibre GL, deck.gl, h3-js); contract in `web/CONTRACT.md`
- `schemas/` JSON Schemas (draft 2020-12) for every topic; `samples/good` and `samples/bad` test records
- `pipeline/topics.yaml` every topic, key, schema, producer and config (prefix from `TOPIC_PREFIX`)
- `data/osm-segments-blr.csv` prebaked OpenStreetMap road points for the Bengaluru box (ODbL)
- `tools/` schema validator, Kafka check, gateway bundler, demo inject, guard scan
- `docs/` architecture, write-up, Condense notes, check reports, licences, screenshots

## Dependencies
- Python for the services, tested on Python 3.11 and 3.12 (the Condense IDE image is 3.12). Each has
  `requirements.txt` and `requirements-test.txt` (main packages:
  confluent-kafka, h3, jsonschema, FastAPI, uvicorn, PyYAML).
- Node.js 20+ and npm for the dashboard (`web/package.json`).
- A Kafka cluster with SASL. On Condense this is the event's shared cluster; our ACL allows only topics
  and consumer groups starting with `hazardmesh_`.
- Docker only if you want to build the service images locally (Condense builds them on Publish).
- Every licence is listed in [docs/LICENCES.md](docs/LICENCES.md).

## Configuration
All settings come from environment variables. No password, token or broker address is stored in this
repository. On Condense the values are set in each app's Environment Variables panel, and the password
field is masked.

Shared by every service:

| Variable | Meaning |
|---|---|
| `KAFKA_BOOTSTRAP` | broker host:port |
| `KAFKA_USER` | Kafka client user |
| `KAFKA_PASSWORD` | Kafka client password (Password type on Condense; never commit it) |
| `TOPIC_PREFIX` | topic and consumer-group prefix, default `hazardmesh_` |
| `KAFKA_SECURITY_PROTOCOL` | default `SASL_PLAINTEXT` |
| `KAFKA_SASL_MECHANISM` | default `SCRAM-SHA-512` |
| `LOG_LEVEL` | Python log level |

Per service (all optional; defaults are in each service README):

| Service | Variables |
|---|---|
| sim | `SIM_VANS`, `SIM_RATE`, `SIM_SEED`, `SIM_DURATION`, `SIM_VIA_POTHOLE`, `SIM_FALSE_SHOCK`, `SIM_DETECT`, `SIM_INJECT_LATE`, `SIM_LATE_BY_S`, `SIM_INJECT_DUP`, `SIM_INJECT_BAD`, `SIM_DRY_RUN`, `KAFKA_IDEMPOTENCE` |
| engine | `ENGINE_OFFSET_RESET`, `ENGINE_SHOCK_G`, `ENGINE_VANS_REQUIRED`, `ENGINE_REFRESH_VANS`, `ENGINE_WINDOW_S`, `ENGINE_LATENESS_S`, `ENGINE_CATCHUP_LATENESS_S`, `ENGINE_FUTURE_SKEW_S`, `ENGINE_TTL_S`, `ENGINE_PURGE_S`, `ENGINE_SNAP_M`, `ENGINE_RESTORE`, `ENGINE_HEALTH_TOPIC`, `ENGINE_HEALTH_S`, `ENGINE_HEALTH_WINDOW_S`, `ENGINE_DATA_DIR`, `ENGINE_STDIN` |
| advisor | `ADVISOR_RADIUS_M`, `ADVISOR_MIN_M`, `ADVISOR_CONE_DEG`, `ADVISOR_VALID_S`, `ADVISOR_REPEAT_S`, `ADVISOR_HEALTH_TOPIC`, `ADVISOR_HEALTH_S` |
| gateway | `portNumber` (set by Condense Expose HTTPs), `PORT`, `ROOT_PATH`, `ALLOWED_ORIGINS`, `SSE_MAX_CLIENTS`, `GATEWAY_PING_S`, `GATEWAY_STAGES`, `GATEWAY_STAGE_FRESH_S`, `GATEWAY_STATIC_DIR`, `GATEWAY_DEMO_INJECT`, `DEMO_TOKEN`, `GATEWAY_INJECT_EVERY_S` |
| archiver | `MONGO_HOST`, `MONGO_USER`, `MONGO_PASSWORD` (Password type on Condense), `MONGO_DB` (the four Condense settings; or `MONGO_URI` as a whole); optional `ARCHIVER_ROADDESK_COLLECTION`, `ARCHIVER_STATE_COLLECTION`, `ARCHIVER_BATCH_MAX`, `ARCHIVER_FLUSH_S` |
| web (build time) | `VITE_SSE_URL` (dev server only) |
| tools | `GATEWAY_URL`, `DEMO_TOKEN` (`tools/demo_inject.py`) |

## The data generator
`services/sim` drives N delivery vans (default 30) on shortest-path trips over the prebaked
OpenStreetMap roads of a Koramangala / HSR Layout / Indiranagar box at 1 Hz. Three potholes are seeded
from `--seed`; a van passing within about 10 m gets a vertical shock spike (severity x speed, with noise,
90% detection). Random shocks away from potholes (kerbs, speed bumps) produce false alarms on purpose.
The seeded potholes also go to the `truth` topic, which is used only to score accuracy. Flags can add
late, duplicate and malformed records to exercise the DLQ.

```
cd services/sim && pip install -r requirements.txt
python -m hazardmesh_sim --dry-run --fast --vans 5 --duration 10        # JSON lines on stdout, no Kafka
python -m hazardmesh_sim --vans 30 --rate 1                             # live, Kafka from env
python -m hazardmesh_sim --inject-late 0.02 --inject-dup 0.02 --inject-bad 0.02
```

## Harsh-braking hotspots (second hazard type)
Besides potholes, the simulator seeds 3 junction hotspots (at least 800 m from any pothole) where a
passing van brakes hard (`decel_g` 0.40 g or more) with probability `--harsh-p` (default 0.7), plus random
hard brakes anywhere (`--false-brake`, default 0.0005 per fix). The engine confirms a hotspot when
**3 distinct vans** brake hard in the same H3 resolution-10 cell within **15 minutes**; its records carry
`"type":"harsh_braking"` and live under keys `hb:<cell>`, so pothole records are byte-for-byte unchanged.
Approaching vans get "Harsh braking zone ahead"; the dashboard draws hotspots as their own layer and
colour, and the accuracy card reports each type separately. `--hotspots 0 --harsh-p 0 --false-brake 0`
turns the feature off and gives the old pothole stream exactly.

Why 3 vans and 15 minutes (measured on a 1-hour simulated run at the 0.40 g threshold): random
brakes never put more than 2 distinct vans in one cell in any window, so 3 gives no false confirms; and
15 minutes is the shortest window in which all three hotspots reach 3 distinct vans (best counts per
hotspot: 5 min 2/2/2, 10 min 3/2/2, 15 min 3/3/3, 30 min 4/4/4). It is also the pothole window, so both
types follow one rule.

Offline replay (path A, 15 simulated minutes): potholes 3/3, precision 1.0, recall 1.0 (unchanged);
harsh braking 1 of 3 confirmed, precision 1.0, recall 0.33, because 15 minutes of traffic is too little
for every hotspot. Over 60 simulated minutes (`--duration 3600`) braking scores precision 1.0 in three
seeds with recall 1.0, 0.67 and 1.0. The score command prints one line per type.

Why braking recall starts lower than pothole recall: harsh braking is sparse. A van that passes a
hotspot brakes hard only some of the time, so in the first 15 minutes fewer than 3 distinct vans may
brake in a hotspot cell, and that hotspot is not yet confirmed. Offline (default seed) braking is 1/3 at
15 simulated minutes and 3/3 at 60. Live on Condense, read from the public `/events` accuracy card every
10 min from 03:07Z to 04:09Z on 2026-11-28 (7 samples, 15-min scoring window, sim running since 02:14Z):
braking TP 2 FP 0 FN 1 (recall 0.667) in the first sample, then FN 0 and recall 1.0 in the other 6
(TP 3-4 cells, FP 0 in all 7); potholes recall 1.0 and FP 0 in all 7. TP counts cells, so it can exceed
the 3 hotspots.

Live, sampled every 5 min for 2 h: never more than 1 false cell at a time (none in 68% of samples), recall 100% (potholes, public dashboard; see [docs/TEST-REPORT.md](docs/TEST-REPORT.md)).

## Reproduce the demo

### A. Offline, no Kafka (about 5 minutes)
Needs Python 3.11 or newer (tested on Python 3.11 and 3.12; the Condense IDE image is 3.12), and Node 20+ for the dashboard step.
```
gh repo clone Tharun2075/hazardmesh && cd hazardmesh   # or: git clone https://github.com/Tharun2075/hazardmesh.git
python3.12 -m venv .venv && . .venv/bin/activate      # python3.11 works too
cd services/sim && pip install -r requirements.txt
python -m hazardmesh_sim --dry-run --fast --duration 900 > /tmp/sim.jsonl   # 15 simulated minutes, ~27,000 lines
cd ../engine && pip install -r requirements.txt
python -m hazardmesh_engine.score /tmp/sim.jsonl                            # precision / recall vs truth
python -m hazardmesh_engine --stdin < /tmp/sim.jsonl > /tmp/engine.jsonl    # engine outputs as JSON lines
grep '"state":"confirmed"' /tmp/engine.jsonl | head -3                      # confirmed hazard cells
cd ../../web && npm ci && npm run dev                                       # dashboard on mock data
```
A good run of the pothole score line prints `"seeded": 3, "confirmed_cells": 3, ... "precision": 1.0,
"recall": 1.0` (the suspect count varies); a second line, `harsh_braking`, scores the braking hotspots. `--fast` replays the 15 minutes on a virtual clock that ends
a minute before now, so the engine treats every event as on time; an explicit `--start-ms` overrides it.

`npm run dev` without `VITE_SSE_URL` runs the dashboard on built-in mock data at
`http://localhost:5173/`. Click "Inject pothole": the cell shows as suspect, then confirmed in about
30 seconds as mock vans drive over it.

### B. Locally against a Kafka cluster
```
export KAFKA_BOOTSTRAP=<host:port> KAFKA_USER=<user> KAFKA_PASSWORD=<client password> TOPIC_PREFIX=hazardmesh_
pip install -r requirements-dev.txt
tools/kafka-check.sh create && tools/kafka-check.sh topics     # creates every topic in pipeline/topics.yaml
(cd services/engine  && pip install -r requirements.txt && python -m hazardmesh_engine) &
(cd services/advisor && pip install -r requirements.txt && python -m hazardmesh_advisor) &
tools/bundle_gateway.sh /tmp/gateway.tgz                       # builds web/ into services/gateway/static
(cd services/gateway && pip install -r requirements.txt && GATEWAY_STATIC_DIR=static PORT=8080 python -m hazardmesh_gateway) &
(cd services/sim     && python -m hazardmesh_sim --vans 30)
```
Open `http://localhost:8080/`. Run only one engine per consumer group (`<prefix>engine`).
For a plain local Kafka without SASL set `KAFKA_SECURITY_PROTOCOL=PLAINTEXT`.

### C. On Condense
The full click path is in [docs/CONDENSE.md](docs/CONDENSE.md). In short, for each of sim, engine,
advisor, gateway, archiver and fleet-health:
1. Create topics once with `tools/kafka-check.sh create` (all names start with `hazardmesh_`).
2. Applications > Create Application (Python). Upload the service folder as a tarball (for the gateway,
   the output of `tools/bundle_gateway.sh`), unpack it with the Dockerfile at the workspace root, and
   make the files readable (`chmod -R a+rX .`).
3. Add the environment variables above (the password as type Password, no default). For the gateway,
   turn on Expose HTTPs Server first.
4. Publish Application (sim as Input Connector, engine, advisor and fleet-health as Transform, gateway and archiver
   as Output Connector). Condense builds the image from the Dockerfile.
5. Deploy with the env values; the node appears on the Pipelines canvas and starts Running.
6. The gateway's public URL is on its Connector Details > Environment Variables > Ingress Path.
   Open it with a trailing slash.
7. The archiver also needs a MongoDB Atlas free M0 cluster (outside Condense) and the four `MONGO_*`
   variables, the password as type Password.
8. Background feed for fleet-health: add the Library Data Simulator (telematics, interval 2000 ms) as a node
   writing to `bg-telemetry`.
9. Deploy `hazardmesh-fleet-health` (Transform) reading `bg-telemetry` and writing its alerts to
   `norm-telemetry` (`FLEET_ALERTS_TOPIC=norm-telemetry`).

Demo inject (optional, off by default): with `GATEWAY_DEMO_INJECT=1` and a `DEMO_TOKEN` on the gateway,
`GATEWAY_URL=https://app.condense.io/7f649faa-f88e-4434-b7ce-8eb3beed2837/ DEMO_TOKEN=<token> python3 tools/demo_inject.py` makes three synthetic demo
vans report the same pothole, and the cell goes 1/3, 2/3, confirmed on the map. The public page never
calls this route and holds no token.

## Tests
No network is needed; Kafka is faked. Run from the repo root inside the venv from path A; the loop
installs each service's requirements plus `requirements-test.txt` (pytest) before testing it. Expected:
sim 15, engine 47, advisor 13, gateway 47, archiver 18, fleet-health 37 passed (177 in total).
```
for s in sim engine advisor gateway archiver fleet-health; do (cd services/$s && pip install -r requirements.txt -r requirements-test.txt && pytest -q); done
python tools/validate_schemas.py samples/good/*.json samples/bad/*.json    # good valid, every bad rejected
cd web && npm ci && npm run build                                         # tsc --noEmit + vite build
tools/guard-scan.sh                                                       # no secrets, keys or IP literals
tools/guard-scan.sh phrases README.md docs                                # wording guardrails
```
Recorded results: [docs/S1-CHECK.md](docs/S1-CHECK.md), [docs/ENGINE-CHECK.md](docs/ENGINE-CHECK.md),
[docs/S4-CHECK.md](docs/S4-CHECK.md).

## What is simulated
- **Simulated**: the vans, their GPS, speed, braking and shock readings, and the potholes. These are
  synthetic vans on real OpenStreetMap roads in Bengaluru. The van display in the dashboard shows what
  an in-van screen would show; there is no real van and no driver app.
- **Real**: the streaming pipeline. Every stage runs as a deployed app on Condense, on the event's Kafka
  cluster, and the dashboard reads the live stream. The archive is a real MongoDB Atlas cluster. The
  Library Data Simulator's `bg-telemetry` records are synthetic and feed the fleet-health alerts.
- No personal data: records carry a vehicle ID only, never a driver ID or name (data minimisation in the
  spirit of the DPDP Act 2023).

## Limits
- Accuracy is measured only against the simulator's own ground truth, not real roads. Recall depends on
  traffic: a pothole that fewer than 3 distinct vans cross within 15 minutes is never confirmed.
- Harsh-braking hotspots are simulated junctions; real hard braking also comes from traffic and driving
  style, so the 3-van, 15-minute rule would need tuning on real fleet data.
- The false alarm rate grows with the rate of random shocks (kerbs, speed bumps); see
  [docs/ENGINE-CHECK.md](docs/ENGINE-CHECK.md). The thresholds are settings, not tuned on real data.
- One fixed Bengaluru box; a fixed 60-minute TTL, restarted only by a corroborated hit (no decay or repair flow).
- One replica per service; state lives in memory and in the compacted `hazard-state` topic.
- The durable road-desk store is a free Atlas M0 cluster fed by the archiver; the compacted
  `hazard-state` topic remains the source the engine restores from.
- Advisory only: HazardMesh never controls a vehicle. A human reviews every road-desk item;
  emergencies go to 112, a control room and the AIS-140 emergency button, never to this tool.
- No driver scoring: hazards belong to road cells, not to people.

## Licence
Code: MIT, see [LICENSE](LICENSE). Map data (c) OpenStreetMap contributors, ODbL 1.0
(`data/osm-segments-blr.csv` is a derived database under the same licence). Basemap tiles from
OpenFreeMap. Third-party licences: [docs/LICENCES.md](docs/LICENCES.md).
HazardMesh is an independent hackathon entry; it is not endorsed by Zeliot, Condense or Bosch.
