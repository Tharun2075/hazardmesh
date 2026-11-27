# hazardmesh-sim

Synthetic telemetry for HazardMesh: N delivery vans (default 30) drive shortest-path trips on
OpenStreetMap roads (Koramangala / HSR Layout / Indiranagar, Bengaluru) at 1 Hz. Three potholes
are seeded from `--seed`; a van passing within ~10 m gets a vertical shock spike (severity x speed,
with noise, 90% detection). Random non-pothole shocks (kerbs, speed bumps) model false alarms.

Topics: `<prefix>raw-telemetry` (key vehicle_id, `schemas/raw.json`) and `<prefix>truth`
(key hazard_id, `schemas/truth.json`, used only for accuracy scoring).

```
python -m hazardmesh_sim --dry-run --fast --vans 5 --duration 10      # JSON lines, no Kafka
python -m hazardmesh_sim --vans 30 --rate 1                           # live, env creds
python -m hazardmesh_sim --inject-late 0.02 --inject-dup 0.02 --inject-bad 0.02   # DLQ tests
```
Env: `KAFKA_BOOTSTRAP`, `KAFKA_USER`, `KAFKA_PASSWORD`, `TOPIC_PREFIX` (default `hazardmesh_`);
every flag also reads `SIM_<FLAG>`. Locally: `KAFKA_PASSWORD="$(secret-get condense-kafka-sandbox hazardmesh-kafka)"`
(the Kafka client password, not the dashboard login); on Condense set it in the masked ENV panel. SASL_PLAINTEXT + SCRAM-SHA-512, retries and reconnect backoff.
Tests: `pip install -r requirements.txt -r requirements-test.txt && pytest` (no network).

`data/` is a copy of the repo's `data/` (OpenStreetMap, ODbL) so the build context is
self-contained; a test checks that both copies match.
