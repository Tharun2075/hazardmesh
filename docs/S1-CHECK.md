# S1 check (27 Nov 2026, UTC)

## Offline, all pass
- `cd services/sim && pytest -q`: 10 passed (sim output against schemas/raw.json + truth.json, inside box,
  1 Hz per van, unique event_ids, each of the 3 seeded potholes hit by >= 3 distinct vans in 15 simulated
  minutes with 30 vans, shocks only on hits/false shocks, deterministic per seed, inject dup/late/bad,
  vendored road data equals data/, topics.yaml has 11 topics with hazard-state compacted).
- `python tools/validate_schemas.py samples/good/*.json samples/bad/*.json`: 6 good valid, 10 bad rejected.
- `docker build services/sim` + `docker run -e SIM_DRY_RUN=1 hazardmesh-sim:dev --fast --vans 2 --duration 2`: OK.
- 15-min dry run, 30 vans, seed 42: 27,000 fixes; distinct vans per pothole PH-1 6, PH-2 4, PH-3 4.
- `tools/guard-scan.sh`: clean before every push.

## Live (Condense Kafka sandbox): BLOCKED
- Client: bootstrap from env, user `hazardmesh`, SASL_PLAINTEXT, password from the secret store (never printed).
- Result: TCP connects, SASL handshake OK, then `SASL authentication error: invalid credentials` with
  SCRAM-SHA-512 (and SCRAM-SHA-256 tried once). The S0 smoke test hit the same error independently.
- The stored password is the Kafka *dashboard* login; it does not work for a Kafka client.
- Not done yet because of this: topic creation (`tools/kafka-check.sh create`), 60 s live sim run at
  `--vans 5`, consume-back count.
- Sim behaviour with bad creds: it logs the auth errors, does not hang, and exits non-zero after flush
  timeout (unflushed > 0), so a platform restart policy applies.

## To finish when a working client password (or SCRAM user) arrives
```
export KAFKA_BOOTSTRAP=... KAFKA_USER=hazardmesh KAFKA_PASSWORD="$(secret-get ...)"
tools/kafka-check.sh create && tools/kafka-check.sh topics
T0=$(date +%s000); (cd services/sim && python -m hazardmesh_sim --vans 5 --duration 60)
tools/kafka-check.sh count raw-telemetry $T0     # expect ~300 (5 vans x 60 s)
tools/kafka-check.sh count truth $T0              # expect >= 3 (seeded announcements)
tools/kafka-check.sh tail raw-telemetry 3
```
