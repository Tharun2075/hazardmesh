# hazardmesh-fleet-health

Condense Custom Transform (Python). Per-vehicle maintenance alerts from the Condense Data Simulator
telematics stream (synthetic data).

```
<prefix>bg-telemetry (live, timestamp = epoch seconds; ms tolerated)
   per vehicle, 4 rules (defaults):
     low_tyre_pressure  lowest wheel < 24 psi (25 % under a 32 psi placard, FMVSS 138 warning level)
     tyre_imbalance     left/right difference on one axle > 3 psi
     engine_overheat    coolant > 105 C, only with ignition on
     low_fuel           fuel < 10 %
   raise when the rule held in N of the vehicle's last M readings (3 of 3)
   clear after C normal readings in a row (3)
   --> <prefix>${FLEET_ALERTS_TOPIC:-vehicle-alerts} (live sandbox: norm-telemetry, 10-topic cap), key vehicle_id, schemas/vehicle-alert.json (state raised / cleared)
   bad record --> <prefix>dlq, schemas/dlq.json, reason bad_json / missing_field / bad_type /
                  out_of_range / future_ts
```
Duplicate or out-of-order readings for a vehicle are counted and ignored. Memory is bounded (LRU of
vehicles). Decision support only.

Env: `KAFKA_BOOTSTRAP`, `KAFKA_USER`, `KAFKA_PASSWORD` (SASL_PLAINTEXT, SCRAM-SHA-512), `TOPIC_PREFIX`
(default `hazardmesh_`), consumer group `<prefix>fleet-health` (joins the group, starts at the end the
first time, commits each offset after the record is processed; `FLEET_GROUP_ID` and `FLEET_OFFSET_RESET` override).
Optional: `FLEET_PLACARD_PSI` (32), `FLEET_LOW_TYRE_PCT` (25), `FLEET_IMBALANCE_PSI` (3),
`FLEET_OVERHEAT_C` (105), `FLEET_LOW_FUEL_PCT` (10), `FLEET_N` (3), `FLEET_M` (3), `FLEET_CLEAR_N` (3),
`FLEET_FUTURE_SKEW_S` (300), `FLEET_MAX_VEHICLES` (50000).

```
pip install -r requirements.txt -r requirements-test.txt && pytest          # no network
python -m hazardmesh_fleet_health                                           # live, env creds
docker build -t hazardmesh-fleet-health . && docker run --env-file <your env file> hazardmesh-fleet-health
```
