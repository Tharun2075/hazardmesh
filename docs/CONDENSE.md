# How HazardMesh uses Condense

Every stage of the HazardMesh pipeline (ingest, validation, processing, join, routing and serving)
runs as a deployed app in our Condense workspace, on the event's managed Kafka cluster. Only the
browser and the MongoDB Atlas database that the archiver writes to are outside. This page lists each
Condense feature we used and how. All data is synthetic.

**Judges: check it yourself in 2 minutes**
1. Public dashboard, no login: `https://app.condense.io/7f649faa-f88e-4434-b7ce-8eb3beed2837/` (section 6).
2. `/health` on the same URL: JSON with `"status":"ok"`, Kafka state and record count.
3. Condense console, workspace **HazardMesh** (the 2 organiser accounts are Environment Admin, E9 in
   [TEST-REPORT.md](TEST-REPORT.md)): canvas with 7 nodes Running; any node > Preview Logs shows its count line.
4. Versions on the canvas against the table in section 2.
5. Event Kafka dashboard (cluster Hackathon): Topics with the `hazardmesh_` prefix, and Consumer groups
   with lag near 0 (section 7a).

## 1. Custom applications (6 apps) and one Library node (7 nodes)
Our workspace Library offered five prebuilt connectors (Scania, Data Simulator, NATS to MongoDB,
NATS to Apache Kafka, Apache Kafka to NATS) and no prebuilt transform utilities (no Split, Merge,
Data Utility, Window or SQL stage). So each stage is a custom Python application, built and published
in Condense. The one Library connector we use is the Data Simulator (section 2b):

| App | Published as | Job | Resources |
|---|---|---|---|
| `hazardmesh-sim` | Input Connector | 30 synthetic vans at 1 Hz on OpenStreetMap roads, 3 seeded potholes | 200 m CPU, 512 MiB |
| `hazardmesh-engine` | Transform | validate + DLQ, dedupe, watermark, H3 window, 3-van confirm, TTL, routing | 200 m CPU, 512 MiB |
| `hazardmesh-advisor` | Transform | positions x confirmed cells -> advisories | 100 m CPU, 256 MiB |
| `hazardmesh-gateway` | Output Connector + Expose HTTPs Server | Kafka -> one SSE stream, serves the dashboard | 200 m CPU, 512 MiB |
| `hazardmesh-archiver` | Output Connector | `roaddesk-queue` + `hazard-state` -> MongoDB Atlas, one document per cell | 100 m CPU, 256 MiB |
| `hazardmesh-fleet-health` | Transform | 4 maintenance rules on `bg-telemetry` -> vehicle alerts on `norm-telemetry` (section 2c) | 100 m CPU, 256 MiB |

How an app gets onto Condense (same for all six):
1. **Applications > Create Application**, language Python. This opens the in-browser IDE (code-server).
2. The service folder is uploaded as a tarball and unpacked so the `Dockerfile` sits at the workspace
   root (Condense refuses to publish without one). Files are made readable for the non-root user in the
   image (`chmod -R a+rX .`).
3. **Add Variables** defines the app's environment: `KAFKA_BOOTSTRAP`, `KAFKA_USER` (String),
   `KAFKA_PASSWORD` (type **Password**, no default), `TOPIC_PREFIX`, plus the service's own settings.
   The archiver adds `MONGO_HOST`, `MONGO_USER`, `MONGO_PASSWORD` (also type **Password**) and
   `MONGO_DB`. Values are filled in per deployment; passwords stay masked in the console.
4. **Publish Application** with a version (`1.0.0`, `1.1.0`, ...). Condense builds the Docker image from
   the Dockerfile (BuildKit, about a minute) and shows the build log; the app's README becomes its
   documentation page.
5. **Deploy**: title, env values, replicas, CPU and RAM. The node appears on the Pipelines canvas.
6. **New code without a new URL**: Edit Application > upload > Publish Application > Update Existing
   with a new version, then on the node's Environment Variables tab pick the new version and save.
   The pod restarts in under a minute and the gateway's public path stays the same.

## 2. Pipeline canvas
The workspace canvas shows seven nodes, each Running. Five of the six custom apps are the hazard apps, wired sim -> engine -> advisor
-> gateway, with the archiver as a second output branch off the engine and the compacted state topic.
The Library bg-sim node (section 2b) feeds the seventh, `hazardmesh-fleet-health` (section 2c), on an
edge labelled with its topic. Each edge is
labelled with the Kafka topics that carry the data between the nodes (the apps read their topic names
from the environment; the canvas edges document the flow).

Deployments (the seven live nodes, as shown on the canvas):

| name | Condense type | version | built from commit |
|---|---|---|---|
| hazardmesh-sim | Input Connector | 1.1.0 | 867d044 |
| hazardmesh-engine | Transform | 1.3.0 | 867d044 |
| hazardmesh-advisor | Transform | 1.1.0 | 557a501 |
| hazardmesh-gateway | Output Connector, Expose HTTPs | 1.7.0 | cbe6f8a (vehicle_alert + /health fleet_health; road-desk export 726ed0b, wheels bundled) |
| hazardmesh-archiver | Output Connector | 1.1.0 | d054947 |
| hazardmesh-bg-sim | Library: Data Simulator (telemetry, 2000 ms) | managed by Condense | n/a |
| hazardmesh-fleet-health | Transform | 1.1.0 | 2a8593a (consumer group `hazardmesh_fleet-health`, offsets committed after processing) |

Engine 1.2.0 and gateway 1.3.0 were updated in place (same deployments, same public URL) after the live precision fix; see "Live accuracy" in [TEST-REPORT.md](TEST-REPORT.md). On 2026-11-28 all five services were updated in place again for harsh-braking hotspots (engine 1.3.0, advisor 1.1.0, gateway 1.4.0, archiver 1.1.0, sim 1.1.0), same deployments and same public URL. Gateway 1.5.0 (same deployment) then shipped the crisper map: DOM label pills, thin strokes and a calmer basemap. Fleet-health 1.0.0 was added on 2026-11-28 as a new seventh deployment; the other six nodes were not changed by that. The gateway later moved to 1.6.0 (road-desk export), fleet-health to 1.0.1 (clearer cleared-alert text), then the gateway to 1.7.0 (fleet-health alerts on the dashboard and in `/health`), then fleet-health to 1.1.0 (consumer group with committed offsets, so its lag shows in section 7a), each in place on the same deployment.


![Condense canvas, 7 nodes running](shots/condense-canvas-7-running.png)

## 2a. Archiver and MongoDB Atlas (road-desk store)
`hazardmesh-archiver` is an Output Connector that makes the road-desk queue durable. It reads
`roaddesk-queue` and `hazard-state` and writes to a free MongoDB Atlas M0 cluster, collections
`roaddesk` and `hazard_state`.
- One document per cell: `_id` is the H3 cell id. A tombstone on `hazard-state` deletes that cell's
  document.
- Writes are conditional upserts: a record replaces the stored one only when its `event_ts_ms` is the
  same or newer; an older record is counted as `stale` and dropped.
- Kafka offsets are committed after the Mongo write, so a replay writes the same documents again and
  changes nothing. Bad records are counted and skipped.
- If Mongo is down, the archiver backs off from 1 to 30 s and keeps its place in the topic.
- The consumer group is `<prefix>archiver`. An index on (`state`, `severity` descending, `last_seen_ms`
  descending) serves the road-desk view.
- Why Atlas: the cluster is free, it is hosted, and a document store with `_id` = cell id is the natural
  shape for "latest state per cell". It is the one part outside Condense; only the archiver holds its
  credentials, as Password-type variables.
- Why not the Library connector NATS to MongoDB: it needs an external NATS JetStream server (one more
  service to run outside Condense) and it only appends records, with no upsert per cell, so every
  state change would become a new document. The custom archiver does the upsert, the delete and the replay
  safety.

## 2b. Library node: Data Simulator (feeds fleet-health)
`hazardmesh-bg-sim` is the Library Data Simulator (telematics), set to one message every 2000 ms
(about 0.5 msg/s). It writes to `bg-telemetry` (3 partitions; full name `hazardmesh_bg-telemetry`).
Records have `vehicleId`, `timestamp` (seconds), `location`, `speed`, `rpm`, `fuelLevel`, `engineTemp`,
`tirePressure` and `ignition`. There is no accelerometer data, so it is not used for hazard detection. Our own
simulator (`hazardmesh-sim`) stays the source for all hazard detection. The fleet-health node
(section 2c) reads it for maintenance alerts.

## 2c. Fleet-health node: maintenance alerts from the Library simulator
`hazardmesh-fleet-health` (Transform, 1.1.0) reads `bg-telemetry` and raises per-vehicle maintenance
alerts. The vehicle data is synthetic: it comes from the Condense Data Simulator. Four rules:

| rule | raises when | basis |
|---|---|---|
| `low_tyre_pressure` | lowest tyre under 24 psi (25 % or more below a 32 psi placard) | FMVSS 138 (tyre pressure warning at 25 % below placard) |
| `tyre_imbalance` | left and right tyres on one axle differ by more than 3 psi | rule of thumb |
| `engine_overheat` | coolant above 105 C, ignition on | rule of thumb |
| `low_fuel` | fuel under 10 % | rule of thumb |

A rule raises only when its condition held in 3 of the vehicle's last 3 readings, and clears after 3
normal readings in a row, so a single odd reading does not alert. Each alert is keyed by vehicle and
follows `schemas/vehicle-alert.json` (rule, state raised or cleared, severity, value, threshold,
since and event time, a plain message). Bad records go to the existing `dlq` with a reason. All
thresholds and N/M are environment variables (`FLEET_*`, see the service README).

The Condense dashboard says: "User-role accounts can access up to 10 topics per cluster; our ACLs already expose 13, so a new topic is refused". So the alerts reuse the spare norm-telemetry topic; schema schemas/vehicle-alert.json.
The deployment sets `FLEET_ALERTS_TOPIC=norm-telemetry`; the code default is `vehicle-alerts`.

## 3. Kafka topics and the ACL prefix
The event cluster gives each team rights only on resources that start with the team prefix. All our
topics and consumer groups start with `hazardmesh_` (set once in `TOPIC_PREFIX`). Every topic, its key,
schema, producer and config is in `pipeline/topics.yaml`, and `tools/kafka-check.sh create` makes them.

| Topic | Key | Role |
|---|---|---|
| `raw-telemetry` | vehicle_id | sim output, 1 record per van per second |
| `truth` | hazard_id | seeded potholes, used only for accuracy scoring |
| `dlq` | event_id | dead letters with a reason |
| `positions` | vehicle_id | clean, deduped van positions with their H3 cell |
| `hazards` | cell_id | every hazard state change |
| `hazard-state` | cell_id | **compacted**: latest state per cell |
| `hazards-ui` | cell_id | all hazards for the dashboard and the advisor |
| `roaddesk-queue` | cell_id | severity 2 and 3 only, for the road desk |
| `advisories` | vehicle_id | warnings for vans heading towards a confirmed cell |
| `health` | stage | about 1 record per second per stage: msg/s per topic, DLQ and dedupe counters |
| `bg-telemetry` | vehicleId | Library Data Simulator output, 1 record per 2 s, read by fleet-health |
| `norm-telemetry` | vehicle_id | vehicle maintenance alerts from fleet-health (`schemas/vehicle-alert.json`) |

Topics have 3 partitions. `clean-telemetry` is also defined; it was meant for a prebuilt utility
stage, which our Library did not offer, so the engine does that work itself. `norm-telemetry` had
the same origin and now carries the vehicle alerts (section 2c).
Every Kafka client uses retries and reconnect backoff, as the event rules ask.

## 4. Dead-letter topic (DLQ)
The engine checks each raw record against `schemas/raw.json`, the Bengaluru box and a 0 to 150 km/h
speed range. A bad record never stops the stream: it goes to `hazardmesh_dlq` with a reason
(`bad_json`, `bad_type`, `missing_field`, `out_of_box`, `bad_speed`, `late`, `future_ts`). The engine's
health record carries a rolling 15-minute DLQ count by reason, and the dashboard shows it as
"DLQ n / 15 min".

## 5. Compacted state topic
`hazardmesh_hazard-state` has `cleanup.policy=compact`, keyed by H3 cell. It holds the latest state of
every cell (suspect, confirmed, expired) and a tombstone when an expired cell is purged.
- When the engine restarts or is redeployed, it rebuilds its cells from this topic, so no hazard is
  counted twice.
- The advisor and the gateway read it from the start, so a page reload shows the same hazards at once.

## 6. Expose HTTPs Server (the public dashboard)
The gateway is published with **Expose HTTPs Server** on. This adds the locked env `portNumber`; we set
it to 8080, the port the FastAPI app listens on. Condense then gives the deployment a public HTTPS path
of the form `https://app.condense.io/<deployment-id>/`, shown on the node's Connector Details >
Environment Variables > Ingress Path. The proxy strips the path prefix, so the app serves at `/`; the
dashboard uses only relative URLs, so it works under any prefix.
- Judges open the dashboard with no login (https://app.condense.io/7f649faa-f88e-4434-b7ce-8eb3beed2837/).
- One URL carries the page, the Server-Sent Events stream (`/events`, live, not buffered) and `/health`.
- The read routes are public by design (synthetic data only). Abuse limits: `SSE_MAX_CLIENTS`, bounded
  per-client queues, `ALLOWED_ORIGINS`. The only write route, `/demo/inject`, is off by default and
  needs a token.

## 7. Observability, logs and env management
- **Connector Details > Observability**: CPU, RAM, network and replicas per node.
- **Logs** (Preview Logs): each service logs a count line (records in, shocks, hazards, DLQ, dedupe,
  advisories) so the live state of each stage can be read in the console.
- **Environment Variables** tab: read-only view of a deployment's settings with the password masked;
  Edit changes values or the version and redeploys.

## 7a. Operating numbers
Measured with `tools/kafka-check.sh lag` (read-only: lists the `hazardmesh_` consumer groups, reads
committed offsets and high watermarks twice, 60 s apart). Engine and archiver, two runs about 3 minutes apart:

| window start (UTC) | group | members | lag start -> end | input msg/s |
|---|---|---|---|---|
| 2026-11-28 10:32:27 (+66 s) | hazardmesh_engine | 1 | 0 -> 0 | raw-telemetry 30.0 |
| 2026-11-28 10:32:27 (+66 s) | hazardmesh_archiver | 1 | 0 -> 0 | hazard-state 0.1, roaddesk-queue 0.0 |
| 2026-11-28 10:36:01 (+66 s) | hazardmesh_engine | 1 | 25 -> 25 | raw-telemetry 30.0 |
| 2026-11-28 10:36:01 (+66 s) | hazardmesh_archiver | 1 | 0 -> 0 | hazard-state 0.1, roaddesk-queue 0.0 |

After fleet-health 1.1.0 went live (node switched about 17:56Z), three groups, three runs about 2 minutes apart:

| window start (UTC) | group | members | lag start -> end | input msg/s |
|---|---|---|---|---|
| 2026-11-28 17:58:17 (+66 s) | hazardmesh_engine | 1 | 0 -> 0 | raw-telemetry 30.1 |
| 2026-11-28 17:58:17 (+66 s) | hazardmesh_archiver | 1 | 0 -> 0 | hazard-state 0.1, roaddesk-queue 0.0 |
| 2026-11-28 17:58:17 (+66 s) | hazardmesh_fleet-health | 1 | 0 -> 0 | bg-telemetry 0.5 |
| 2026-11-28 17:59:47 (+66 s) | hazardmesh_engine | 1 | 0 -> 0 | raw-telemetry 30.0 |
| 2026-11-28 17:59:47 (+66 s) | hazardmesh_archiver | 1 | 0 -> 0 | hazard-state 0.1, roaddesk-queue 0.0 |
| 2026-11-28 17:59:47 (+66 s) | hazardmesh_fleet-health | 1 | 0 -> 0 | bg-telemetry 0.5 |
| 2026-11-28 18:01:55 (+66 s) | hazardmesh_engine | 1 | 0 -> 0 | raw-telemetry 29.9 |
| 2026-11-28 18:01:55 (+66 s) | hazardmesh_archiver | 1 | 0 -> 0 | hazard-state 0.1, roaddesk-queue 0.0 |
| 2026-11-28 18:01:55 (+66 s) | hazardmesh_fleet-health | 1 | 0 -> 0 | bg-telemetry 0.5 |

- Lag stays under one second of input and does not grow (25 messages at 30 msg/s is the engine's
  auto-commit interval).
- Other topics in the same windows: positions 30.0 msg/s, health 1.2, bg-telemetry 0.5, the rest 0.0-0.1.
- Fleet-health (from 1.1.0) joins the group `hazardmesh_fleet-health`, starts at the end of
  `bg-telemetry` the first time, and commits each offset only after the record is processed, so a
  restart resumes where it stopped and its lag shows above.
- The advisor and the gateway still assign their partitions themselves and commit no offsets, so the
  broker holds no group for them. This is on purpose: both rebuild their state by reading the compacted
  `hazard-state` topic from the start on every boot, and read the live topics from the end, because a
  restarted dashboard or advisor wants the current picture, not a replay of what it missed. Their
  freshness shows in `/health` and on the dashboard health panel.
- `hazardmesh_s5check_engine`, an idle leftover group from an earlier read-only check of ours (0 members,
  not a pipeline consumer), was deleted on 2026-11-28 with the Kafka admin API.
- The Kafka dashboard shot below (2026-11-28 18:09Z) shows the same 3 groups; its 30 on the engine is
  one auto-commit interval of input, as above.

![Kafka dashboard, consumer groups for the hazardmesh_ prefix](shots/kafka-lag.png)

## 8. Within the event's limits
- 7 deployed nodes (6 custom apps and 1 Library node) out of the 10 allowed per workspace.
- One replica each; small CPU and RAM requests.
- No load tests; 30 vans at 1 Hz.
- No personal or confidential data on the shared cluster: vehicle IDs only, all synthetic.
- No credentials in the repository; they live only in the masked Condense env panel (Kafka and
  MongoDB passwords alike).
- Atlas stays on the free M0 tier; nothing is paid for.

## Not used
- Library NATS connectors (NATS to MongoDB, NATS to Apache Kafka, Apache Kafka to NATS): our data
  already moves on Kafka, and the one that fits our need (NATS to MongoDB) cannot upsert per cell
  (section 2a).
