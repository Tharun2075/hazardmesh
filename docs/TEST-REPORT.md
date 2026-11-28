# TEST REPORT: PLAN section 8 (E1-E21) and section 9 against the live pipeline

Run: 2026-11-27, 20:25Z to 20:40Z. Target: the real Condense sandbox (sim, engine, advisor, gateway, public dashboard `<uuid>`). Credentials came from the vault into env vars and are never printed. Injected test traffic uses reserved ids VAN-911..913, VAN-920, VAN-930 and VAN-940, event ids prefixed `e2e-`, consumer groups `hazardmesh_e2e_*`, and every injected hazard cell is tombstoned after its trial.

Totals for E1-E21: 21 PASS, 0 FAIL, 0 PENDING.

Python 3.12.14: 177/177 pass (sim 15, engine 47, advisor 13, gateway 47, archiver 18, fleet-health 37), re-run 2026-11-28; Python 3.11.13: the same 177/177 (throwaway venvs, `pytest -q` in each `services/<name>`).

| id | command (short) | observed | result |
|---|---|---|---|
| E1 | `cd services/engine && pytest -q` | 47 passed (39 at the first run; 2 added by the precision fix 708a7e3, 6 by the harsh-braking commits; includes 2 vans no hazard, 3rd van confirms, same van x3 stays 1/3, duplicate event_id ignored, 30 s lateness window, late goes to dlq). Regression after 708a7e3 (2026-11-27): sim 12, advisor 11, gateway 29, archiver 17 passed. After the harsh-braking commits (2026-11-28): engine 47, sim 15, advisor 13, gateway 32, archiver 18 passed (now gateway 47, fleet-health 37). | PASS |
| E2 | `python tools/validate_schemas.py samples/good/*.json samples/bad/*.json` | every good sample valid, every bad sample rejected with its reason, "0 unexpected result(s)" | PASS |
| E3 | `tools/kafka-check.sh topics` | 13 of 13 visible topics start with `hazardmesh_`; consumer groups `hazardmesh_engine`, `hazardmesh_s5check_engine`; no stray names. Tool fixed first, see note 1. | PASS |
| E4 | `python tools/e2e.py --scenario pothole --trials 10 --ui <uuid>` run 3 times in a row | 10/10 trials each run. Event to Road desk row in the real UI DOM, p95 1074 / 357 / 1052 ms (max the same); to van toast p95 1079 / 947 / 1038 ms. Gate p95 <= 5000, max <= 10000. Gateway stages 4/4 running. Proof: `proof/e2e-20261127T202738Z.json`, `...T202835Z.json`, `...T202932Z.json` and the PNG beside each (map hexes, toast and "4/4 stages running" visible). | PASS |
| E5 | `python tools/e2e.py --scenario late-dup` | 1 dlq record reason=late, 1 position for the duplicated event_id, no hazard from the late point, cell count 125 -> 125, dedupe counter +1 | PASS |
| E6 | `python tools/e2e.py --scenario bad-input --n 5` | 5/5 dlq records with reasons bad_speed, missing_field, out_of_box, bad_type, bad_json; a valid fix behind them reached positions in 1038 ms | PASS |
| E7 | rolling restart of the engine deployment in the Condense console mid-run (2026-11-27) | Dashboard stayed at 4/4 stages running throughout. Heartbeat gap 5.9 s, recovery about 7.6 s. 0 duplicate hazards after the restart (66 live cells before, 10 new after, none repeated). The engine restored its state from `hazard-state`. | PASS |
| E8 | `python tools/score.py --minutes 15` | 3 potholes in scope (3 confirmable), 5 confirmed cells, TP 5, FP 0, FN 0, false-alarm rate 0.0 %, recall 100.0 % (54 injected e2e cells left out). Same figures shown in the UI accuracy panel. Printed, no threshold. | PASS |
| E9 | organisers listed in workspace members (console members page) | The 2 organiser accounts are Environment Admin in workspace HazardMesh (the role that lets them see and edit the pipeline). No organiser email address appears anywhere in the repo. | PASS |
| E10 | `gitleaks detect --source . --no-banner`; grep for broker host and password value | 0 leaks after allowlisting 1 false positive (README placeholder `KAFKA_PASSWORD=<client password>`, fingerprint in `.gitleaksignore`); broker host: 0 matches in tree and in git history; password value: 0 files | PASS |
| E11 | `tools/guard-scan.sh README.md docs video/SCRIPT.md web/src` | 0 STAY-AWAY hits; all 9 required MUST-ACKNOWLEDGE sets hit; 2 optional sets (EV, consent) not hit, informational. The video script exists at `video/SCRIPT.md` in the contest folder, outside this repo, so it is not scanned from a repo checkout. Tool changed, see note 2. | PASS |
| E12 | `git log --reverse --format=%cI \| head -1` | 2026-11-27T19:32:35+01:00 = 18:32:35Z, after 18:30Z | PASS |
| E13 | `ffprobe ... video/v6/hazardmesh-v6-4k.mp4` | final video: 3:44 (224.27 s), 3840x2160 H.264 + AAC 30 fps, -16.0 LUFS; version card 7 nodes (gateway 1.7.0, fleet-health 1.0.1) and live Vehicle health shot; uploaded unlisted (https://youtu.be/96zSXlEmSIA), logged-out check: 2160p, en captions; frames checked every 1 s over the changes and seams: no emails, no uuid, no clipped text | PASS |
| E14 | clean clone, README only (path A), hazard on UI within 15 min | First run FAIL: `sim --fast` ran ahead of the wall clock, so the engine's watermark treated the replayed points as late. Fixed in e69e72b (`--fast` offline mode only). Re-run on a clean `gh` clone following README path A: seeded 3, confirmed 3, precision 1.0, recall 1.0. | PASS after fix e69e72b |
| E15 | npm: `license-checker --production --excludePrivatePackages --onlyAllow ...` in `web/`; python: `pip-licenses` in a scratch venv with all service `requirements.txt` | Re-run 2026-11-27 20:38Z: npm exit 0; python exit 0 with PSF-2.0, 0BSD and Zlib on the allow list (chair-accepted, see `docs/LICENCES.md`). | PASS |
| E16 | page-probe at 390 and 1440 px, plus `brand-check` | Re-run 2026-11-27 20:38Z after `tabindex=0`, `role=region` and `aria-label` on `.hm-health` and `.hm-table-wrap`: axe passes at 390, 1440 and 390-dark. `brand-check web --lock ...BRAND.lock`: PASS (0 colour literals). Only residual probe errors come from the static preview having no gateway (404 on `/events`), not from the UI. | PASS |
| E17 | fleet-health 1.0.0 live: `kafka_tool.py count <topic> --since-ms <11:18Z>`; Condense List view; `pytest -q` in `services/fleet-health` | Run 2026-11-28: 7 nodes Running, 0 Error; 6.7 min after start: 11 alerts on `hazardmesh_norm-telemetry` (about 1.6 per minute), dlq +0, 203 telemetry readings in; 31 unit tests passed. Alerts reuse the spare norm-telemetry topic (10-topic sandbox cap). | PASS |
| E18 | gateway 1.6.0 live: `curl` on `/roaddesk.csv`, `/roaddesk.geojson`, `/health`, `/events` (25 s); Condense node versions; 20 timed requests per route | Run 2026-11-28 ~12:00Z: CSV 200 `text/csv`, Open311 header + 7 rows; GeoJSON 200 `application/geo+json`, FeatureCollection of 7 Points; 7 = confirmed hazards in the `/events` snapshot. `/health` same keys as baseline, 4/4 stages running; `/events` same event types. Dashboard bundle hash changed. SSE latency p95 48 ms (baseline 46-48 ms); HTTP p95 0.44 s from the Mac for both `/health` and `/roaddesk.csv`. 7 nodes Running, versions as in `docs/CONDENSE.md`. Shot: `docs/shots/condense-canvas-gw16.png`. | PASS |
| E19 | gateway 1.7.0 live (fleet-health alerts): `curl` on `/health`, `/events` (40 s), `/roaddesk.csv`, `/roaddesk.geojson`; Condense node versions; SSE latency | Run 2026-11-28 ~16:08Z: `/health` keeps every old key and adds `fleet_health` with `alerts_last_10min` 16; `/events` carried `vehicle_alert` within 40 s, old event types unchanged; CSV and GeoJSON 200; SSE latency p95 46 ms (n=39, gate 2x 48 ms); HTTP `/health` 0.44 s; 7 nodes Running, 0 error; dashboard Vehicle health panel lists raised and cleared tyre alerts. Gateway suite 47 passed (41 old + 6 new: alert parse, bad record ignored, `/health` field, snapshot alerts). | PASS |
| E20 | fleet-health alert latency, read only: `kafka_tool.read_range` over the last 30 min of `hazardmesh_bg-telemetry` and `hazardmesh_norm-telemetry` (fresh read group, no writes); each `vehicle_alert` matched to the reading that completed its 3-of-3 rule (vehicle ID + `event_ts_ms`) | Run 2026-11-28 17:03-17:33Z: 47 alerts (24 raised, 23 cleared), all 47 matched. Completing reading on bg-telemetry to alert on norm-telemetry, both Kafka broker timestamps (ms): median 2 ms, p95 3 ms, max 3 ms (n=47). Raised alerts, first bad reading of the 3 to the alert: median 13.7 s, p95 46.6 s, max 50.7 s (n=24); this is mostly the vehicle's own reading interval, since 3 readings are needed. The simulator stamps whole epoch seconds, so this second figure has 1 s resolution. Under the 60 s target. | PASS |
| E21 | fleet-health 1.1.0 live (consumer group `hazardmesh_fleet-health`, offsets committed after processing): `kafka_tool.py lag` in 4 windows; alert count on `hazardmesh_norm-telemetry` before and after; gateway `/health`; Condense node versions; Kafka dashboard consumer groups | Run 2026-11-28 17:56-18:10Z: lag table lists 3 groups (fleet-health, engine, archiver), each 1 member, lag 0 -> 0 in windows 17:58:17Z, 17:59:47Z, 18:01:55Z, 18:06:31Z. Alerts 1.8/min on 1.0.1 (18 in 10 min) and 2.2/min on 1.1.0 (21 in 9.7 min); gateway `/health` ok with `alerts_last_10min` 22; DLQ total 12, unchanged. 7 nodes Running, 0 failed. Fleet-health suite 37 passed (35 old + 2 new: group config, offset stored only after processing); image built with `docker build --network none`. Shot: `docs/shots/kafka-lag.png`. | PASS |

Fix lines:
- E15: fixed 20:38Z (see row above).
- E16: fixed 20:38Z (see row above).
- E14: first run FAIL, fixed in e69e72b, re-run PASS (see row above).

Other findings (not in E1-E21):
- Sim unit test (12 vs 13 topics): fixed in 85f6953 and b35d5e2, the sim tests now expect the 13 prefixed topics. Re-run at freeze: sim 12 passed (now 15).
- `tools/guard-scan.sh` secrets mode flags on the archiver test fixtures: fixed before the archiver was committed. Re-run at freeze: `guard-scan secrets: clean (151 files)`.
- Section 9: A1 PASS (E4 three runs in a row), A3 PASS (event to Road desk row p95 about 1 s against the 5 s gate; public stream event to browser p95 184 ms over 61 samples, 2026-11-27), A4 PASS (E5, E6 and E7 pass), A5 PASS (E15 fixed), A2 PASS (Condense canvas screenshot `docs/shots/condense-canvas-6-running.png`), A6 and A7 pending (video, repo public and organiser access at submit; the clean-clone README run is E14, PASS).

## Live accuracy (precision fix, 2026-11-27, commit 708a7e3)

What went wrong: after the end-to-end run, the public dashboard's 15-minute card showed a precision of only 22-29 % at its worst (7 true cells, about 20-25 false ones). The simulator was not the cause: in 2 hours its random kerb shocks never confirmed a single cell, so the 3-van rule worked. Three problems of ours caused it:
1. The live end-to-end test (`tools/e2e.py`) deliberately confirms test cells with reserved test vans (47 of the 51 false cells).
2. The gateway also reads the advisor's copy of each cell. That copy arrived after the cell's tombstone, found nothing to compare against, and brought the removed cell back.
3. In the engine, any single later shock restarted the 60-minute TTL of a confirmed cell, so one stray kerb hit kept a test cell alive for another hour (4 cells).

Fix: engine 1.2.0 restarts a confirmed cell's TTL only on a hit with at least 2 distinct vans in 15 minutes (`ENGINE_REFRESH_VANS`, default 2); gateway 1.3.0 remembers tombstoned cells, so a late copy with the same or an older `last_seen` is ignored. The simulator, the 3-van rule and the 150 m truth radius are unchanged. Tests added: engine 41 passed, gateway 29 passed (sim 12, advisor 11, archiver 17 unchanged). Both services were updated in place on the same deployments and public URL.

Before / after on the public dashboard (15-minute window):

| time (UTC) | true | false | missed | precision | recall |
|---|---|---|---|---|---|
| before the fix, worst | 7 | about 20-25 | 0 | 0.22-0.29 | 1.0 |
| 21:43, after test cells aged out | 7 | 3 | 0 | 0.70 | 1.0 |
| 22:07-22:23, after the fix | 7 | 1 | 0 | 0.875 | 1.0 |
| 22:24 | 7 | 0 | 0 | 1.0 | 1.0 |

The single false cell seen between 22:07 and 22:23 was not traced; it was gone at 22:24. Live, sampled every 5 min for 2 h: never more than 1 false cell at a time (none in 68% of samples), recall 100% (potholes, public dashboard card, 25 samples 2026-11-27 23:27Z to 2026-11-28 01:35Z). The offline replay (README path A) still gives precision 1.0 and recall 1.0. Accuracy is measured against the simulator's own ground truth only.

Notes on tool changes (the pass criteria were not changed):
1. `tools/kafka_tool.py`: the consumer-group listing used a temporary admin client that was destroyed before the result came back, so it always printed "none". It now keeps the client and raises on listing errors. Also added `read_range()`, used by `tools/e2e.py` and `tools/score.py`.
2. `tools/guard-scan.sh` accepts the PLAN E11 form `guard-scan.sh PATH...` (before it needed the word `phrases`).
3. `license-checker` reports the project's own `private: true` package as UNLICENSED, so the command gets `--excludePrivatePackages` (its package.json declares MIT). `pip-licenses` is run in a scratch venv, not the repo venv.
4. E4 timing: latency is measured from the event time of the third hit, with the observer van's fix phase randomised over the 1 Hz reporting cycle. Hit points are chosen at least 450 m apart and away from live cells, so a repeat advisory is never deduped. The hazard position is matched within 150 m because the engine snaps hits to the nearest street. The headless browser needs software GL (`OWN_BROWSER_GL=1`) or the map does not render. "All stages Running" is evidenced by the on-screen "4/4 stages running" pill (gateway `/health`), not by the Condense console canvas (see A2).

## Harsh-braking hotspots (2026-11-28, commits 867d044..8ea5a54)

Test plan: `research/BRAKE-TESTS.md` (outside the repo). Unit tests, no network:

| service | before | after |
|---|---|---|
| sim | 12 | 15 passed |
| engine | 41 | 47 passed |
| advisor | 11 | 13 passed |
| gateway | 29 | 32 passed (now 47) |
| archiver | 17 | 18 passed |
| fleet-health | 0 | 31 passed (now 35) |

Web: `npm run build` passes; `brand-check` passes (new colour is the existing `--chart-4` token).

Offline replay (README path A, default seed, 15 simulated minutes):

| type | seeded | confirmed | TP | FP | FN | precision | recall |
|---|---|---|---|---|---|---|---|
| pothole | 3 | 3 | 3 | 0 | 0 | 1.0 | 1.0 |
| harsh braking | 3 | 1 | 1 | 0 | 2 | 1.0 | 0.33 |

60 simulated minutes, harsh braking: seed default 3/3 (P 1.0, R 1.0), seed 42 2/3 (P 1.0, R 0.67),
seed 7 3/3 (P 1.0, R 1.0). Pothole truth with braking switched off (`--hotspots 0 --harsh-p 0
--false-brake 0`) is identical to the old stream (sim test `test_braking_off_leaves_pothole_truth_unchanged`).

Live on Condense after the in-place update (2026-11-28, sim switched 02:14Z, public dashboard card):
5 min potholes TP 4 FP 0 FN 0, braking TP 0 FN 3 (4 suspect); 10 min potholes 4/0/0, braking TP 1 FP 0 FN 2;
20 min potholes 4/0/0, braking TP 2 FP 0 FN 1 (recall 66.7%, no false braking cell).
Read-only 60-min watch, 7 samples of `/events` accuracy_stats every 10 min, 03:07Z-04:09Z: braking 2/0/1 (recall 0.667) at 03:07Z, then 3/0/0 x4 and 4/0/0 x2 (recall 1.0); potholes 5/0/0 x3 then 4/0/0 x4 (raw: `research/condense-live/braking-60min.csv`, outside the repo).
