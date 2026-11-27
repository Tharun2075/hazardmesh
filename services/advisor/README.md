# hazardmesh-advisor

Condense Custom Transform (Python). Stream-table join: van positions x confirmed hazard cells.

```
<prefix>hazard-state (compacted, read from the start: the table survives a restart)
<prefix>hazards-ui (live)        --> table of confirmed, unexpired cells (tombstone / suspect / expired removes a cell)
<prefix>positions (live)         --> van within 500 m whose heading points at the cell (+/- 45 deg), not already on it (15 m)
                                 --> <prefix>advisories, key vehicle_id, schemas/advisory.json
                                     "Hazard ahead 300 m, slow down" (distance rounded to 50 m, valid 60 s)
                                     one advisory per (van, cell); the same pair again only after 300 s
<prefix>health every 5 s, key hazardmesh-advisor (schemas/health.json): advisories/s, dedupe count
```
Memory is bounded (cells and (van, cell) pairs are capped and swept). Decision support only.

Env: `KAFKA_BOOTSTRAP`, `KAFKA_USER`, `KAFKA_PASSWORD` (SASL_PLAINTEXT, SCRAM-SHA-512), `TOPIC_PREFIX`
(default `hazardmesh_`), consumer group `<prefix>advisor` (partitions assigned by the app, no commits).
Optional: `ADVISOR_RADIUS_M` (500), `ADVISOR_MIN_M` (15), `ADVISOR_CONE_DEG` (45), `ADVISOR_VALID_S` (60),
`ADVISOR_REPEAT_S` (300), `ADVISOR_HEALTH_TOPIC` (`health`, empty = off), `ADVISOR_HEALTH_S` (5).

```
pip install -r requirements.txt -r requirements-test.txt && pytest          # no network
python -m hazardmesh_advisor                                                # live, env creds
docker build -t hazardmesh-advisor . && docker run --env-file <your env file> hazardmesh-advisor
```
