# S1 check (27 Nov 2026, UTC)

## Offline, all pass
- Current counts (27 Nov 2026, after the repro fix: sim `--fast` clock now ends before the wall clock): sim 12, engine 39, advisor 11, gateway 28, archiver 17 passed; the counts below are kept as recorded.
- `cd services/sim && pytest -q`: 10 passed (sim output against schemas/raw.json + truth.json, inside box,
  1 Hz per van, unique event_ids, each of the 3 seeded potholes hit by >= 3 distinct vans in 15 simulated
  minutes with 30 vans, shocks only on hits/false shocks, deterministic per seed, inject dup/late/bad,
  vendored road data equals data/, topics.yaml has 11 topics with hazard-state compacted).
- `python tools/validate_schemas.py samples/good/*.json samples/bad/*.json`: 6 good valid, 10 bad rejected.
- `docker build services/sim` + `docker run -e SIM_DRY_RUN=1 hazardmesh-sim:dev --fast --vans 2 --duration 2`: OK.
- 15-min dry run, 30 vans, seed 42: 27,000 fixes; distinct vans per pothole PH-1 6, PH-2 4, PH-3 4.
- `tools/guard-scan.sh`: clean before every push.

## Live (Condense Kafka sandbox): PASS (27 Nov 2026, 18:56-18:58 UTC)
- First try failed (`invalid credentials`): the Kafka *dashboard* login is not the client password.
  The client password is separate: dashboard > Hackathon > Monitoring > Connection details
  ("Show password"). Stored as `condense-kafka-sandbox/hazardmesh-kafka`; never printed or committed.
- `list_topics`: OK, 2 brokers, 0 topics before we started.
- `tools/kafka-check.sh create`: all 11 topics from pipeline/topics.yaml created, 3 partitions each.
- `tools/kafka-check.sh topics`: 11 visible, all with prefix `hazardmesh_`; no unprefixed topics or groups.
- Sim `--vans 5 --duration 60` as an external Kafka client: 300 fixes, sent 303 (300 raw + 3 truth),
  failed 0, unflushed 0, exit 0.
- Consume back since run start: `hazardmesh_raw-telemetry` 300 of 300 expected (5 vans x 60 s),
  `hazardmesh_truth` 3 (the seeded-pothole announcements). `tail` shows valid raw fixes keyed by vehicle_id.
- No pothole hits in this short 5-van run (expected; the 15-min, 30-van dry run shows >= 4 vans per pothole).

## Repeat
```
export KAFKA_BOOTSTRAP=<bootstrap from the dashboard> KAFKA_USER=hazardmesh
export KAFKA_PASSWORD="$(secret-get condense-kafka-sandbox hazardmesh-kafka)"
tools/kafka-check.sh create && tools/kafka-check.sh topics
T0=$(date +%s000); (cd services/sim && python -m hazardmesh_sim --vans 5 --duration 60)
tools/kafka-check.sh count raw-telemetry $T0     # expect 300
tools/kafka-check.sh count truth $T0             # expect >= 3
tools/kafka-check.sh tail raw-telemetry 3
```
