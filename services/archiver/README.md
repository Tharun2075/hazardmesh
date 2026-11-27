# hazardmesh-archiver

Condense custom Output Connector (Python). Durable road-desk store: Kafka -> MongoDB Atlas (M0 free tier).

```
<prefix>roaddesk-queue  --> collection roaddesk      one document per cell, _id = cell_id
<prefix>hazard-state    --> collection hazard_state  one document per cell, _id = cell_id; a tombstone deletes it
                            each document = the Kafka record + archived_ms + kafka {topic, partition, offset}
                            index desk_view (state, severity -1, last_seen_ms -1)
```
Idempotent: a document is replaced only by a record with the same or a newer `event_ts_ms`
(conditional upsert; an older record hits a duplicate key and counts as `stale`). Offsets are committed
only after the Mongo write succeeded, so a crash or rebalance replays records, and the replay changes nothing.
Bad records (bad JSON, bad cell_id, key mismatch, no event_ts_ms) are counted and skipped, never retried forever.
A Mongo outage keeps the batch pending and retries with backoff (1 s .. 30 s); no offsets move meanwhile.

Env: `KAFKA_BOOTSTRAP`, `KAFKA_USER`, `KAFKA_PASSWORD` (SASL_PLAINTEXT, SCRAM-SHA-512), `TOPIC_PREFIX`
(default `hazardmesh_`), consumer group `<prefix>archiver` (manual commits).
Mongo: `MONGO_HOST` (Atlas SRV host), `MONGO_USER`, `MONGO_PASSWORD` (Condense Password variable), `MONGO_DB`
(default `hazardmesh`); or `MONGO_URI` as a whole. The password never reaches a log line.
Optional: `ARCHIVER_ROADDESK_COLLECTION` (`roaddesk`), `ARCHIVER_STATE_COLLECTION` (`hazard_state`),
`ARCHIVER_BATCH_MAX` (500 cells), `ARCHIVER_FLUSH_S` (1.0).

```
pip install -r requirements.txt -r requirements-test.txt && pytest          # no network
python -m hazardmesh_archiver                                               # live, env creds
docker build -t hazardmesh-archiver . && docker run --env-file <your env file> hazardmesh-archiver
```
