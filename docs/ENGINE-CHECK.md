# ENGINE check (27 Nov 2026, UTC)

## Offline, all pass
- Current counts (27 Nov 2026, after the repro fix: sim `--fast` clock now ends before the wall clock): sim 12, engine 39, advisor 11, gateway 28, archiver 17 passed; the counts below are kept as recorded.
- `cd services/engine && pytest -q`: 35 passed, no network (fake emit, fake consumer, fake producer).
  Every record the engine writes is checked against its schema (hazard, dlq, position, health) and
  against strict JSON (no NaN / Infinity).
- Covered: 3 distinct vans -> confirmed; same van x3 -> stays 1/3; 15-min window; hit across a cell
  edge joins the active cell, a hit 120 m away is its own cell; duplicate event_id ignored (dict and
  bytes); 20 s late accepted, 31 s and 20 min late -> dlq `late`; dlq `bad_speed` (212, -1),
  `missing_field` (event_ts_ms, vehicle_id), `out_of_box`, `bad_type`, `bad_json`, and the pipeline
  keeps flowing after each; driver fields dropped by normalise; severity 1 not routed to the road desk;
  expiry exactly 60 min of event time after the last hit, tombstone 60 min later, fresh suspect after;
  restart restore from the state topic; run loop with fake Kafka; vendored data equals the repo copies.
- Security fixes (review findings): an event more than 5 min ahead of the wall clock -> dlq `future_ts`
  and never moves the watermark (a record 10 years ahead no longer expires every cell); `NaN` /
  `Infinity` in the JSON text -> dlq `bad_json`, non-finite numbers in a record -> dlq `bad_type`;
  every produce uses `allow_nan=False`.
- `docker build services/engine` + `--stdin` run in the container: OK.

## Accuracy: sim replay, 15 simulated minutes, scored vs the sim's ground truth
Command: `python -m hazardmesh_engine.score <sim --dry-run --fast --duration 900 output>`.
Re-run 27 Nov 2026 with the fresh-clone README path A (sim `--fast` default start = now - duration - 60 s): 3 of 3
confirmed, precision 1.0, recall 1.0. Before that fix a 900 s fast run ended 15 min ahead of the wall clock,
so the engine sent the last 10 min to the DLQ as `future_ts` and confirmed nothing.
A confirmed cell counts as a true positive when it is the seeded pothole's cell or touches it (H3 ring 1).
- Default (30 vans, seed 42, false_shock 0.0008): 3 of 3 potholes confirmed, 0 false confirmations,
  0 duplicate cells, precision 1.000, recall 1.000 (2 of 3 in the exact pothole cell, 1 in the next cell).
- 20 seeds x settings (precision over confirmed cells; recall over seeded potholes; "confirmable" =
  potholes that 3 or more distinct vans actually hit within 15 min per the ground truth):

| vans | false_shock | seeds | seeded | confirmable (truth: >=3 vans hit in 15 min) | found | false confirmations | duplicate cells | precision | recall | recall of confirmable |
|---|---|---|---|---|---|---|---|---|---|---|
| 30 | 0.0008 | 1-20 | 60 | 33 | 34 | 0 | 0 | 1.000 | 0.567 | 33/33 |
| 30 | 0.002 | 1-20 | 60 | 37 | 37 | 5 | 1 | 0.884 | 0.617 | 37/37 |
| 30 | 0.005 | 1-20 | 60 | 37 | 37 | 27 | 0 | 0.578 | 0.617 | 37/37 |
| 30 | 0.01 | 1-20 | 60 | 35 | 37 | 121 | 10 | 0.280 | 0.617 | 35/35 |
| 60 | 0.0008 | 1-20 | 60 | 52 | 52 | 1 | 0 | 0.981 | 0.867 | 52/52 |

Reading: at the default noise the engine confirms every pothole that 3 vans really hit, with no false
confirmation in 20 runs. Recall below 1 comes from the fleet, not the engine (with 30 vans many potholes
get fewer than 3 distinct vans in 15 min; 60 vans lifts recall to 0.87). False confirmations grow with
the random-shock rate (kerbs, speed bumps): 5 in 20 runs at 2.5x default, 27 at 6x. `ENGINE_VANS_REQUIRED`
and `ENGINE_SHOCK_G` are the knobs. Severity class matched the seeded severity for 32 of 34 found potholes
and the street name for 32 of 34 (20-seed default run).

## Live (Condense Kafka sandbox, engine as an external client for this test only): PASS
27 Nov 2026, 19:06:42-19:10:30 UTC. Engine started first (offset latest, health topic off because
`hazardmesh_health` is not in pipeline/topics.yaml yet), then `hazardmesh_sim --vans 10 --duration 180
--inject-bad 0.005 --inject-late 0.005 --inject-dup 0.005`: sent 1840, failed 0, exit 0.
Counts since the run start (`tools/kafka-check.sh count <topic> <T0>`):
| topic | records |
|---|---|
| raw-telemetry | 6274 (another producer was also writing to it during the run; our sim sent 1840) |
| positions | 6300 |
| hazards / hazard-state / hazards-ui | 9 / 9 / 9 (suspect cells from random shocks; no pothole pass by 3 vans in 3 min with 10 vans) |
| roaddesk-queue | 5 (severity >= 2) |
| dlq | 19 (late 9, bad_type 4, missing_field 2, out_of_box 2, bad_json 2) |
Engine log at the end: dedupe 15, no delivery failures. Password from the secret store, never printed.

## Open for the chair
- Add `health` (key = stage, delete, 1 day) to pipeline/topics.yaml and create it; the engine then emits
  `schemas/health.json` about 1/s (set `ENGINE_HEALTH_TOPIC=` to turn it off).
- pipeline/topics.yaml: `positions` should point at `schemas/position.json` (CONTRACT van_position has
  `cell_id`, no brake / z_shock).
- CONTRACT.md `dlq_last_reason` lists `late|out_of_box|bad_speed|missing_field`; the engine can also send
  `bad_type`, `bad_json`, `future_ts` (added to schemas/dlq.json and schemas/health.json).
- hazard-state gets a tombstone (null value) when an expired cell is purged; the gateway must skip nulls.
