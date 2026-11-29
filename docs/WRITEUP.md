# HazardMesh: submission write-up

Team HazardMesh. Author: Dr. Tharun Reddy Kandukuri. Configure 2026 (Condense mobility hackathon).
Live demo: `https://app.condense.io/7f649faa-f88e-4434-b7ce-8eb3beed2837/`. Demo video: https://youtu.be/96zSXlEmSIA (3:44). At 1:06 the voice says "6 live nodes" (the core pipeline); the 7th node, fleet-health, is added at 1:33, and the versions card at 1:29 lists all 7. The video was recorded with fleet-health 1.0.1; 1.1.0 (own committing consumer group, E21) went live after. The lag card at 1:43 shows the 2 consumer groups of that time; docs/shots/kafka-lag.png shows all 3 (engine, archiver, fleet-health). Repository commit judged: the full SHA given in the submission form (the latest commit on `main` at submission).

**Pitch:** one van hits a pothole; every van behind it gets a warning within seconds.

Every number below comes from a check report in this repository; the source file is named next to it.
All results are on simulated telemetry (synthetic data), not on real roads.

## Problem
In Bengaluru, delivery vans drive the same streets all day. When one van hits a fresh pothole, the
next vans on that road learn about it the same way: by hitting it. That costs tyres, suspensions,
parcels and sometimes a rider's balance. City road teams hear about potholes late, through complaints.
Fleets already stream telematics (GPS, speed, braking, a vertical accelerometer), so the evidence is
there; it is just not shared between vans in time.

## Users
- **Fleet safety manager** of a last-mile delivery fleet: sees vans, suspected and confirmed hazards,
  and which vans were warned.
- **Van driver** (through an in-van display, shown as a preview in the dashboard): gets "Hazard ahead
  300 m, slow down". Advisory only; the driver stays in charge of the vehicle.
- **Municipal road desk**: gets a queue of confirmed cells with street name and severity. A person
  reviews each item and decides whether to send a crew.

## Solution
A streaming pipeline on Condense crowd-confirms road hazards from shocks felt by different vans:
1. `hazardmesh-sim` streams 30 synthetic vans at 1 Hz on real OpenStreetMap roads, with 3 seeded potholes
   and random false shocks (kerbs, speed bumps).
2. `hazardmesh-engine` validates each record (bad ones go to a dead-letter topic with a reason), drops
   duplicates, orders by event time with a watermark (30 s lateness), places shocks in H3 resolution-10
   cells, counts **distinct vans** per cell in a sliding 15-minute window, confirms at 3, and expires a
   cell 60 minutes after its last corroborated hit (2 or more distinct vans in the window). State is kept in a compacted Kafka topic.
3. `hazardmesh-advisor` joins live van positions with confirmed cells and warns vans heading towards one.
   A second hazard type, **harsh-braking hotspots**, runs through the same stages: 3 distinct vans braking
   at 0.40 g or more in one cell within 15 minutes confirm a hotspot; vans approaching get "Harsh braking
   zone ahead", and the dashboard shows hotspots as a separate layer with their own accuracy row. Random
   hard brakes never reached 3 distinct vans in a cell in a simulated hour, which is why N is 3.
4. `hazardmesh-gateway` serves one live SSE stream and the dashboard at a public HTTPS path that
   Condense exposes.
5. `hazardmesh-fleet-health` reads the Condense Library Data Simulator's vehicle telemetry and raises
   per-vehicle maintenance alerts: low tyre pressure, tyre imbalance on an axle, engine overheating and
   low fuel. A rule raises only after 3 bad readings in a row and clears after 3 normal ones; bad
   records go to the same dead-letter topic ([CONDENSE.md](CONDENSE.md), section 2c).

Architecture: [architecture.svg](architecture.svg). Run and reproduce: [../README.md](../README.md).

## 1. Effective use of Condense (30)
Details: [CONDENSE.md](CONDENSE.md).
- **Consumer lag stays near 0 at 30 msg/s** on `raw-telemetry`: 0-30 messages (about 1 s of input), not
  growing; measured with `tools/kafka-check.sh lag` ([CONDENSE.md 7a](CONDENSE.md#7a-operating-numbers),
  [docs/shots/kafka-lag.png](shots/kafka-lag.png)).
- **Every stage runs on Condense**: six custom Python applications built in the Condense IDE, published
  through Condense's Docker build, and deployed as pipeline nodes: sim (Input Connector), engine and
  advisor and fleet-health (Transform), gateway and archiver (Output Connectors). The seventh node is the
  Library Data Simulator. Only the browser and the MongoDB Atlas database are outside Condense.
- **Archiver to MongoDB Atlas**: the archiver reads `roaddesk-queue` and `hazard-state` and keeps one
  document per cell in a free Atlas M0 cluster. A conditional upsert replaces a document only when the
  record is the same age or newer, a tombstone deletes it, and offsets are committed after the write,
  so a replay is a no-op. We picked Atlas for the free tier and the per-cell shape; the Library
  NATS to MongoDB connector needs an external NATS server and only appends, so we skipped it.
- **Library Data Simulator** (`bg-telemetry`, one message per 2 s): read by fleet-health, which raises
  per-vehicle maintenance alerts (tyres, engine heat, fuel) onto `norm-telemetry`.
- **Kafka on the managed cluster**: topics and consumer groups all carry our ACL prefix `hazardmesh_`;
  every topic has a JSON Schema and is declared in `pipeline/topics.yaml`. `pipeline/topics.yaml` declares 13
  topics; the S1 check found the 11 that existed then all carrying the prefix, with no unprefixed topics
  or groups (source: [S1-CHECK.md](S1-CHECK.md)), and the later E3 check saw 13 of 13 visible topics with
  the prefix ([TEST-REPORT.md](TEST-REPORT.md)).
- **Dead-letter topic** for bad, late and future records with a reason, shown live as "DLQ n / 15 min".
- **Compacted state topic** (`hazard-state`, keyed by cell): restart and redeploy restore state with no
  duplicate hazards; a page reload gets the same hazards at once.
- **Expose HTTPs Server** on the gateway: judges open the live dashboard with no login; the page,
  the SSE stream and `/health` share one URL.
- **Environment variables** with the Password type (masked) for the Kafka client and MongoDB
  passwords; nothing secret in the repository. **Observability and logs** per node, with a count line per service.
- **Versioned redeploys**: new code goes out as a new application version on the same deployment, so the
  public URL does not change.
- Prebuilt Library utilities (Split, Merge, Data Utility, SQL) were not in our workspace Library, so the
  engine does validation and routing itself; the seven nodes stay well inside the 10-connector limit.

## 2. Mobility relevance and impact (25)
- A clear mobility problem (road hazards on delivery routes) for named users: fleet safety manager, van
  driver, municipal road desk.
- Real Bengaluru geometry: OpenStreetMap roads of Koramangala, HSR Layout and Indiranagar; every hazard
  carries the nearest street name, so the road desk knows where to look.
- Two gains from one stream: vans behind are warned, and the city gets a confirmed, de-duplicated work
  queue instead of scattered complaints.
- Measured on the simulator, at the default noise level, the engine confirmed every pothole that 3 vans
  actually crossed within 15 minutes, with 0 false confirmations, over 20 seeds: 33 of 33 confirmable
  potholes, precision 1.000 (source: [ENGINE-CHECK.md](ENGINE-CHECK.md)). Recall over all seeded potholes
  was 0.567 with 30 vans and 0.867 with 60 vans, because recall depends on how many distinct vans pass a
  pothole (same source).
- Harsh-braking recall starts lower because hard braking is sparse: in the first 15 minutes fewer than
  3 distinct vans may brake in a hotspot cell. Offline (default seed) braking is 1/3 at 15 simulated
  minutes and 3/3 at 60. Live on Condense, 7 readings of the public accuracy card every 10 min,
  2026-11-28 03:07Z-04:09Z (15-min scoring window): braking recall 0.667 (TP 2, FN 1) in the first
  reading and 1.0 in the other 6, FP 0 in all 7; potholes recall 1.0, FP 0 in all 7.
- Vehicle health and predictive maintenance, one of the domains Bosch MPS and Zeliot name for Condense:
  the fleet-health node turns the same telemetry stream into per-vehicle alerts a fleet manager can act
  on before a breakdown (a tyre losing pressure, an engine running hot, a van about to run dry). The tyre
  limit follows FMVSS 138 (warn at 25 % below placard); the imbalance, overheating and fuel limits are
  rules of thumb and are configurable. This vehicle data is synthetic: it comes from the Condense Data
  Simulator, not from real vans.
- Human in the loop: the road desk reviews each cell; HazardMesh never dispatches crews, never controls
  a vehicle and never scores drivers. Emergencies stay with 112, a control room and the AIS-140
  emergency button.

### What the city gets
- Two downloads from the gateway: `GET /roaddesk.csv` and `GET /roaddesk.geojson` (RFC 7946). They list
  every cell that reached confirmed (`status` open while confirmed, closed once it expires; suspect cells
  never), using Open311 GeoReport v2 field names (`service_request_id`, `service_code`,
  `lat`/`long`, `address`, `requested_datetime`, `status`, ...), plus the number of confirming vans. A
  works portal or a GIS tool can import them without custom code. Every row is marked `data: synthetic`.
- How a desk would use it: each morning the ward engineer's desk downloads `/roaddesk.csv` and imports it into
  its Open311 / works-portal queue or a spreadsheet, then assigns crews. `service_request_id` is the cell ID, so
  the next day's import matches the same rows instead of adding duplicates.
- The road desk still decides. The file is a de-duplicated queue: one row per cell, not one row per
  complaint. For scale, BBMP recorded 16,940 potholes between April and 19 December 2024 and had fixed
  9,442 of them ([New Indian Express](https://www.newindianexpress.com/states/karnataka/2024/Dec/23/bbmp-fixes-9442-potholes-from-april-to-december-this-year-rs-42-crore-spent-annually-on-repairs)).
  Bengaluru jet-patcher repairs are estimated at Rs 1,448 per square metre
  ([Times of India](https://timesofindia.indiatimes.com/city/bengaluru/bengaluru-central-corporation-fixes-190-potholes-using-jet-patchers/articleshow/134946009.cms)).
- Cost-saved estimate for the fleet: damage per hit × hits avoided. This is an illustration, not a forecast.
  | input | value | source |
  |---|---|---|
  | hits after the pothole was confirmed, per confirmed pothole per hour | 14.7 (132 of 163 hits, 81%) | measured on the simulator: 30 vans, 1 simulated hour, seeds 42/7/99. This is an upper bound, because the simulator routes half of all trips past a seeded pothole |
  | share of warned drivers who avoid the hit | 50% | assumption |
  | share of hits that need a repair | 10% | assumption |
  | repair cost per damaged vehicle | Rs 10,000-30,000 | sedan figure from auto industry surveys ([India Today](https://www.indiatoday.in/business/story/pothole-accident-monsoon-bad-roads-loss-of-life-legal-remedy-lawyers-cases-government-compensation-2787044-2025-09-14)), used as a proxy for vans (assumption) |

  14.7 × 0.5 × 0.1 = 0.735 avoided repairs per confirmed pothole per simulated hour of 30-van traffic,
  or Rs 7,350-22,050. Change any input and the result scales linearly. We found no published per-hit repair
  cost for vans or two-wheelers in India.

## 3. Technical completeness (20)
- **Event-time processing**: watermark with 30 s allowed lateness; later records go to the DLQ as `late`;
  records more than 5 minutes ahead of the wall clock go to the DLQ as `future_ts` and never move the
  watermark; cold-start catch-up so a backlog is not dumped into the DLQ (source:
  [ENGINE-CHECK.md](ENGINE-CHECK.md), [S4-CHECK.md](S4-CHECK.md)).
- **No double counting**: dedupe by `event_id`; state keyed by cell on a compacted
  topic; restore on restart.
- **Join**: positions x confirmed cells with a heading cone and distance; one advisory per van and cell.
  In the S4 live run, six fixes of one test van towards a confirmed cell produced exactly 1 advisory
  (source: [S4-CHECK.md](S4-CHECK.md)).
- **Tests** (all offline, Kafka faked): sim 15, engine 47, advisor 13, gateway 47, archiver 18 and
  fleet-health 37 passed (run at this commit); schemas: 6 good records valid and
  10 bad records rejected ([S1-CHECK.md](S1-CHECK.md)).
- **Live runs on the Condense Kafka sandbox**: with injected bad, late and duplicate records, the engine
  sent 19 records to the DLQ (late 9, bad_type 4, missing_field 2, out_of_box 2, bad_json 2) and dropped
  15 duplicates, with no delivery failures (source: [ENGINE-CHECK.md](ENGINE-CHECK.md)). The sim sent 300
  of 300 expected records in a 5-van, 60-second run, 0 failed ([S1-CHECK.md](S1-CHECK.md)). In 22 s of
  the gateway's SSE stream the dashboard received 666 van positions, 3 hazard cells, 3 advisories and
  22 health ticks ([S4-CHECK.md](S4-CHECK.md)).
- **Robustness**: retries and reconnect backoff on every Kafka client; strict JSON out (no NaN);
  bounded memory; SSE client limit and bounded queues; the only write route is off by default and
  token-gated.
- **Latency**: the dashboard shows event-to-screen latency (p50 / p95) live. Measured p95 on the
  deployed pipeline: **p95 184 ms** (p50 41 ms, 61 samples over 60 s on the public gateway, 2026-11-27; event time to arrival in the browser stream; event to gateway alone is 46 ms). The end-to-end test (E4) gate is p95 <= 5 s and measured about 1 s to the Road desk row.

## 4. Innovation (15)
- **Crowd confirmation from different vans**: one van's shock is only a suspect (1/3); a hazard is
  confirmed only when 3 distinct vans feel it in the same cell within 15 minutes. A single van hitting
  the same kerb three times stays at 1/3. This turns noisy accelerometer spikes into a dependable signal
  without any camera.
- **Hazards belong to road cells, not people**: no driver scoring, no driver ID in the data (data
  minimisation in the spirit of the DPDP Act 2023), which protects worker rights by design and keeps the
  logic transparent (the rule is "3 distinct vans in 15 minutes", visible on the map as n/3).
- **Accuracy shown, not claimed**: the dashboard and the check report compare confirmed cells with the
  simulator's ground truth. The false alarm rate rises with the random-shock rate: 0 false confirmations
  at default noise, 5 at 2.5x and 27 at 6x across 20 seeds (source: [ENGINE-CHECK.md](ENGINE-CHECK.md)).
  Live, sampled every 5 min for 2 h: never more than 1 false cell at a time (none in 68% of samples), recall 100% (source: [TEST-REPORT.md](TEST-REPORT.md)).
  The thresholds (`ENGINE_VANS_REQUIRED`, `ENGINE_SHOCK_G`) are settings.
- **What fleet-health adds**: one Condense pipeline serves two buyers on the same Kafka cluster: road
  hazards for the city's road desk, and maintenance alerts for the fleet owner (low tyre, tyre imbalance,
  engine hot, low fuel). The same idea that guards against shock noise guards against sensor noise: an
  alert needs its rule to hold in 3 of the vehicle's last 3 readings and clears after 3 normal ones. The
  tyre limit follows FMVSS 138 (25 % below placard). Measured live (E20): alert on Kafka 2 ms median,
  3 ms p95 after the reading that completes the rule ([TEST-REPORT.md](TEST-REPORT.md)).

## 5. Presentation and clarity (10)
- One live URL for judges; dashboard with map, van display preview, pipeline health, DLQ chip, accuracy
  card and the road-desk tab; works on laptop and phone widths (screenshots in `docs/shots/`). All seven pipeline nodes Running on the Condense canvas: ![Condense canvas, 7 nodes running](shots/condense-canvas-7-running.png).
- README with setup, every config variable, the data generator, and three ways to reproduce (offline,
  local Kafka, Condense). Architecture diagram in light and dark themes. Demo video under 5 minutes.

## Stack
Condense (managed Kafka, custom applications, Expose HTTPs); Python (tested on 3.11 and 3.12; the Condense IDE image is 3.12) with confluent-kafka, h3,
jsonschema, FastAPI, uvicorn and pymongo; MongoDB Atlas (free M0); JSON Schema draft 2020-12; dashboard in TypeScript with Vite, MapLibre
GL, deck.gl and h3-js; OpenStreetMap data and OpenFreeMap tiles. Licences: [LICENCES.md](LICENCES.md).

## Challenges
- The Kafka client password is separate from the dashboard login; the first live test failed until we
  found it ([S1-CHECK.md](S1-CHECK.md)).
- No prebuilt Split, Merge or SQL utilities in our Library, so the engine does validation and routing
  in one app.
- After a restart, old committed offsets made on-time traffic look late. The engine now has a cold-start
  catch-up mode and rolling 15-minute DLQ counters ([S4-CHECK.md](S4-CHECK.md)).
- The public path has a per-deployment prefix; the gateway and dashboard use relative URLs so any
  prefix works.

## Limitations
- Synthetic data only: vans, shocks and potholes are simulated, and the fleet-health telemetry comes
  from the Condense Data Simulator; accuracy is measured against the
  simulator's ground truth, not real roads. It is a prototype, not a certified product.
- A pothole that fewer than 3 distinct vans cross within 15 minutes is never confirmed.
- One Bengaluru box; a fixed 60-minute TTL, restarted only by a corroborated hit (2 or more vans within 15 min, ENGINE_REFRESH_VANS default 2; no decay or repair flow); one replica per service; the Atlas archive is a single free M0 cluster.

## Next steps
- A road-desk view for operators that reads the Atlas archive directly.
- Pothole decay and a "repaired" signal from vans that pass with no shock.
- A shadow-mode trial on real, consented fleet data, with false alarm and miss rates measured before
  anyone relies on it.
- More cities and a per-city threshold, tuned on real data.
