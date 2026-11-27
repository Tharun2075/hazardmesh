# S4 check: advisor + gateway (27 Nov 2026, UTC)

## Offline, all pass (no network)
- Current counts (27 Nov 2026, after the repro fix: sim `--fast` clock now ends before the wall clock): sim 12, engine 39, advisor 11, gateway 28, archiver 17 passed; the counts below are kept as recorded.
- `cd services/advisor && pytest -q`: 11 passed. Geometry (distance, bearing, cone), advisory valid vs
  `schemas/advisory.json` (no "safe"), heading away / sideways / too far / already on the cell -> none,
  dedupe per (van, cell) with repeat after 300 s, only confirmed and unexpired cells, tombstone removes,
  nearest hazard wins, bad input counted, bounded memory, health record valid vs `schemas/health.json`,
  run loop with fake consumer and sink.
- `cd services/gateway && pytest -q`: 19 passed. van_position / hazard_cell / advisory valid vs the
  schemas; field names equal to `web-draft/CONTRACT.md` (parsed from the file); hazard dedupe across
  topics, older record ignored, road desk = severity >= 2; tombstone -> `hazard_removed`; topic_health
  from engine health when fresh, gateway fallback otherwise, stages `unknown` until evidence, `stale`
  after 15 s, `all_stages_on_condense` null; accuracy vs truth; bounded memory + sweep; demo inject
  records valid raw in the box; HTTP via TestClient + FakeFeed: `/health`, CORS preflight, SSE
  snapshot first then live events, reload gets the same hazards, `: ping`, topic_health ticks,
  503 when too many clients, `/demo/inject` 400 / 202 / 429 / 503.
- Security round (coordinator review, same day): gateway tests now 25 passed. Added: inject off by default -> 404 and
  not in OpenAPI; wrong or missing `X-Demo-Token` -> 401 (hmac.compare_digest vs `DEMO_TOKEN`; empty token -> 503);
  `{"records":[...]}` only VAN-901..903, 1..50 records, each valid `schemas/raw.json` -> else 422; ~1 call/s -> 429;
  `ALLOWED_ORIGINS` (other origins get no CORS header); `SSE_MAX_CLIENTS` default 50 -> 503 above; a client whose
  bounded queue fills is disconnected (not buffered); `ROOT_PATH` prefix: `/<uuid>/health` and `/<uuid>/events` work,
  unprefixed routes still work, a wrong prefix is 404. Bundled `raw.schema.json` equals `schemas/raw.json` (test).
- `cd services/engine && pytest -q`: 36 passed (unchanged, run as a regression check).
- `docker build services/advisor` and `services/gateway`: OK. Gateway container with `portNumber=9099`
  answered `/health` on 9099 (Kafka unreachable on purpose: `"kafka":{"state":"starting"}`, no crash).
  Advisor container without env exits with `missing env: KAFKA_BOOTSTRAP, KAFKA_USER, KAFKA_PASSWORD`.
- `tools/guard-scan.sh secrets`: clean (93 files).

## Live: Condense Kafka sandbox, advisor + gateway as local clients, 20:24-20:26 UTC: PASS
Real traffic at the time: sim on Condense (raw-telemetry ~30/s) and an engine writing positions
(~30/s) and hazard-state. Password from `secret-get condense-kafka-sandbox hazardmesh-kafka`, never printed.
Synthetic test data only: one confirmed cell `8a61892ed877fff` ("S4 synthetic test", 12.962, 77.630)
on hazard-state + hazards-ui, and six fixes of `VAN-801` driving north at it (400 m -> 250 m).
Script: synthetic producer (hazard | positions | tombstone), kept out of the repo.

```
cd services/advisor && python -m hazardmesh_advisor &
cd services/gateway && portNumber=18480 python -m hazardmesh_gateway &
curl -s localhost:18480/health      # kafka.state ok, vans 30, cells 27, 4/4 stages running
curl -s -N --max-time 22 localhost:18480/events > sse1.txt &  ;  inject hazard ; inject positions
```
Observed in 22 s of SSE: snapshot 1, van_position 666, latency_sample 19, topic_health 22,
hazard_cell 3, roaddesk_row 2, advisory 3, accuracy_stats 2.
- advisor -> `hazardmesh_advisories` -> gateway SSE, end to end:
  `{"vehicle_id":"VAN-801","cell_id":"8a61892ed877fff","distance_m":400,"severity":2,"message":"Hazard ahead 400 m, slow down",...}`
- dedupe: 1 advisory for VAN-801 on that cell from 6 fixes. Advisor log at stop:
  `positions 2617, hazards 63, advisories 6, deduped 98` (the other advisories were real vans, e.g.
  VAN-03 500 m from a real engine-confirmed cell).
- reload: a new `curl /events` snapshot had vans 31, hazards 30, roaddesk 17, the synthetic cell present.
- tombstone on hazard-state -> `event: hazard_removed` `{"cell_id":"8a61892ed877fff",...}`; next snapshot: cell absent.
- keep-alive: `curl -N --max-time 17 /events | grep -c '^: ping'` = 1.
- CORS: `OPTIONS /events` with Origin -> `200`, `access-control-allow-origin: *`.
- topic_health (source `gateway`): positions 29.96 msg/s, stages_running 4 / stages_total 4 (each on
  evidence), `dedupe_count: null`, `all_stages_on_condense: null`.
- `hazardmesh_health` existed by the time of the run: the advisor wrote its health records with no
  delivery warning and the gateway assigned the topic.

## Repo changes beside the two services
- `pipeline/topics.yaml`: `positions` -> `schemas/position.json`; new `health` topic (key stage, schemas/health.json).
- `web-draft/CONTRACT.md` (UI repo draft, not in this repo): SSE path `/events`; DLQ reasons `bad_type`,
  `bad_json`, `future_ts`; `dlq_count` / `dedupe_count` / `all_stages_on_condense` may be null (unknown);
  new `stages` list and `source` in topic_health; new `hazard_removed` event.

## Public by design
`/events`, `/sse` and `/health` stay public and read-only: judges must open the dashboard without a login, and all
data is synthetic vans on OSM roads (no personal data). Abuse limits: `SSE_MAX_CLIENTS`, bounded per-client queues,
`ALLOWED_ORIGINS` set to the UI origin when deployed. The only write route (`/demo/inject`) is off by default and token-gated.

## Open issues
1. Engine health not yet seen live: the running engine had its health topic off, so topic_health used the
   gateway fallback (`dedupe_count` null). Rerun once the engine runs with `ENGINE_HEALTH_TOPIC=health`.
2. DONE (web/, 27 Nov): `src/types.ts` accepts the nullable fields, `stages`, `source` and `hazard_removed`.
3. `all_stages_on_condense` stays null: nothing on Kafka proves where a stage runs. A Condense API read
   (or a per-stage runtime flag in health.json) is needed before it can be true.
4. Accuracy: truth is read from the start of `hazardmesh_truth`, so seeds from every sim run in the last
   day count; match radius 150 m. Live it showed tp 4 / fp 0 / fn 0, not yet cross-checked (S5).
5. `/demo/inject` tested offline only (and now off by default); live it writes 3 raw records that the engine turns into a real
   (synthetic) confirmed cell on the compacted state topic. Prove it at deploy time.
6. Condense "Expose HTTPs" public URL format is still unproven (DEPLOY-RECIPE); deploy is the next step.
7. Synthetic rows left on Kafka from this test: 1 hazard on hazards-ui (1-day retention), 6 VAN-801
   positions, VAN-801 advisories; the hazard-state cell was tombstoned.
8. DONE (web/, 27 Nov): the page no longer calls inject at all (tools/demo_inject.py does). Was: UI `web-draft/src/source.ts` built the inject URL with `new URL('/demo/inject', url)`: that drops a path prefix
   and sends no `X-Demo-Token`. The UI owner must follow the updated CONTRACT.md line (relative URL, token asked at click).
   The SSE URL itself is fine if `VITE_SSE_URL` is the full prefixed URL.

## S5 polish (27 Nov 2026)
- DLQ chip showed `DLQ 4261 · late`: a one-off replay at engine start (restored state newer than the consumer's first
  records). Engine now: catch-up mode on cold start (watermark from the backlog itself, 10 min lateness until live,
  no double count of restored hits) and rolling 15 min counters (`dlq_window_count`, `dlq_window_by_reason`,
  `dedupe_window_count`, `window_s`) beside the lifetime totals; gateway passes them through (fallback: own window by
  `dlq_ts_ms`); chip shows `DLQ n / 15 min`, lifetime and per-reason in the tooltip.
- Map: 1/3 suspects drawn as small faint dots without labels; 2/3 and confirmed unchanged; labels placed in screen space
  (same text nearby merges into `2 x CONFIRMED 3/3`, else next free slot, kept inside the map edge).
- MapLibre zoom / compass / attribution use the theme tokens (dark mode no longer white).
- Local live run: gateway + new engine code on real `hazardmesh_raw-telemetry` (group `hazardmesh_s5check_engine`, the
  local engine wrote nothing to Kafka; its health went straight into the local gateway). ~5000 records, DLQ 0.
  Shots: `docs/shots/live-*.png` (new), `docs/shots/s5-before-desktop-1440-dark.png` (before).
- Licences: `docs/LICENCES.md`.
