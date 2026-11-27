# TEST REPORT: PLAN section 8 (E1-E16) and section 9 against the live pipeline

Run: 2026-11-27, 20:25Z to 20:40Z. Target: the real Condense sandbox (sim, engine, advisor, gateway, public dashboard `<uuid>`). Credentials came from the vault into env vars and are never printed. Injected test traffic uses reserved ids VAN-911..913, VAN-920, VAN-930 and VAN-940, event ids prefixed `e2e-`, consumer groups `hazardmesh_e2e_*`, and every injected hazard cell is tombstoned after its trial.

Totals for E1-E16: 10 PASS, 2 FAIL, 4 PENDING.

| id | command (short) | observed | result |
|---|---|---|---|
| E1 | `cd services/engine && pytest -q` | 39 passed in 2.7 s (includes 2 vans no hazard, 3rd van confirms, same van x3 stays 1/3, duplicate event_id ignored, 30 s lateness window, late goes to dlq). Regression: advisor 11, gateway 28, archiver 17 passed. | PASS |
| E2 | `python tools/validate_schemas.py samples/good/*.json samples/bad/*.json` | every good sample valid, every bad sample rejected with its reason, "0 unexpected result(s)" | PASS |
| E3 | `tools/kafka-check.sh topics` | 13 of 13 visible topics start with `hazardmesh_`; consumer groups `hazardmesh_engine`, `hazardmesh_s5check_engine`; no stray names. Tool fixed first, see note 1. | PASS |
| E4 | `python tools/e2e.py --scenario pothole --trials 10 --ui <uuid>` run 3 times in a row | 10/10 trials each run. Event to Road desk row in the real UI DOM, p95 1074 / 357 / 1052 ms (max the same); to van toast p95 1079 / 947 / 1038 ms. Gate p95 <= 5000, max <= 10000. Gateway stages 4/4 running. Proof: `proof/e2e-20261127T202738Z.json`, `...T202835Z.json`, `...T202932Z.json` and the PNG beside each (map hexes, toast and "4/4 stages running" visible). | PASS |
| E5 | `python tools/e2e.py --scenario late-dup` | 1 dlq record reason=late, 1 position for the duplicated event_id, no hazard from the late point, cell count 125 -> 125, dedupe counter +1 | PASS |
| E6 | `python tools/e2e.py --scenario bad-input --n 5` | 5/5 dlq records with reasons bad_speed, missing_field, out_of_box, bad_type, bad_json; a valid fix behind them reached positions in 1038 ms | PASS |
| E7 | redeploy engine in console mid-run | needs the Condense console (human step); not run | PENDING |
| E8 | `python tools/score.py --minutes 15` | 3 potholes in scope (3 confirmable), 5 confirmed cells, TP 5, FP 0, FN 0, false-alarm rate 0.0 %, recall 100.0 % (54 injected e2e cells left out). Same figures shown in the UI accuracy panel. Printed, no threshold. | PASS |
| E9 | organisers listed as Viewer in workspace members | needs console members page and organiser go; not run | PENDING |
| E10 | `gitleaks detect --source . --no-banner`; grep for broker host and password value | 0 leaks after allowlisting 1 false positive (README placeholder `KAFKA_PASSWORD=<client password>`, fingerprint in `.gitleaksignore`); broker host: 0 matches in tree and in git history; password value: 0 files | PASS |
| E11 | `tools/guard-scan.sh README.md docs video/script.md web/src` | 0 STAY-AWAY hits; all 9 required MUST-ACKNOWLEDGE sets hit; 2 optional sets (EV, consent) not hit, informational. `video/script.md` does not exist yet, so the video script is not scanned. Tool changed, see note 2. | PASS |
| E12 | `git log --reverse --format=%cI \| head -1` | 2026-11-27T19:32:35+01:00 = 18:32:35Z, after 18:30Z | PASS |
| E13 | `ffprobe ... video/hazardmesh.mp4` | video not built yet (S8) | PENDING |
| E14 | clean clone, README only, hazard on UI within 15 min | needs a fresh worker after the README is final | PENDING |
| E15 | npm: `license-checker --production --excludePrivatePackages --onlyAllow ...` in `web/`; python: `pip-licenses` in a scratch venv with all five `requirements.txt` | npm PASS (150 packages, all on the allow list; one `MIT OR GPL-3.0-or-later` package is taken under MIT). Python FAIL: `typing_extensions 4.16.0` is PSF-2.0, not on the allow list (everything else MIT, BSD, Apache, ISC). See note 3. | FAIL |
| E16 | page-probe at 390 and 1440 px, plus `brand-check` | no overflow, no clipped text, no broken words, no console errors; map, toast and table readable at 1440 and 390. Hard fail: axe `scrollable-region-focusable` (serious) on `.hm-health` and `.hm-table-wrap` at 390 px. `brand-check`: STOP, the project has no `BRAND.lock` (chair-only `brand-kit init`). | FAIL |

Fix lines:
- E15: Fix: add `PSF-2.0` to the SELL allow list (it is OSI permissive, it comes in through FastAPI/pydantic and cannot be removed) in `docs/LICENCES.md` and in the E15 command in `PLAN.md`; this is an owner decision, so the pass criterion was not changed here. With PSF-2.0 allowed the pip-licenses run exits 0.
- E16: Fix: in `web/src/ui.ts` give the scroll containers `tabindex="0"` plus an `aria-label` (`.hm-health` "Pipeline health topics", `.hm-table-wrap` "Road desk queue"), then re-run page-probe. For `brand-check`: the chair runs `brand-kit init` once for this project (needs the owner's colour pick), then `brand-check . --exclude node_modules --exclude .venv --exclude dist`.

Other findings (not in E1-E16):
- Sim unit test fails: `services/sim/tests/test_sim.py::test_topics_yaml_has_the_12_prefixed_topics` asserts 12 topics, `pipeline/topics.yaml` now lists 13 because of the uncommitted `bg-telemetry` entry. Fix: change the expected count to 13 (or exempt `bg-telemetry`) in `services/sim/tests/test_sim.py`.
- `tools/guard-scan.sh` in secrets mode flags the new uncommitted `services/archiver/tests/test_archiver.py` lines 43, 209 and 211 (test fixtures that look like credentials). Fix: add a `guard-scan: allow` comment to those lines or use obviously fake values, before the archiver is committed.
- Section 9: A1 PASS (E4 three runs in a row), A3 PASS (p95 about 1 s against 5 s), A4 partial (E5 and E6 pass, E7 pending), A5 not clean until E15 is fixed, A2 stage canvas screenshot, A6 and A7 pending (video, clean-clone README run, repo public and organiser access at submit).

Notes on tool changes (the pass criteria were not changed):
1. `tools/kafka_tool.py`: the consumer-group listing used a temporary admin client that was destroyed before the result came back, so it always printed "none". It now keeps the client and raises on listing errors. Also added `read_range()`, used by `tools/e2e.py` and `tools/score.py`.
2. `tools/guard-scan.sh` accepts the PLAN E11 form `guard-scan.sh PATH...` (before it needed the word `phrases`).
3. `license-checker` reports the project's own `private: true` package as UNLICENSED, so the command gets `--excludePrivatePackages` (its package.json declares MIT). `pip-licenses` is run in a scratch venv, not the repo venv.
4. E4 timing: latency is measured from the event time of the third hit, with the observer van's fix phase randomised over the 1 Hz reporting cycle. Hit points are chosen at least 450 m apart and away from live cells, so a repeat advisory is never deduped. The hazard position is matched within 150 m because the engine snaps hits to the nearest street. The headless browser needs software GL (`OWN_BROWSER_GL=1`) or the map does not render. "All stages Running" is evidenced by the on-screen "4/4 stages running" pill (gateway `/health`), not by the Condense console canvas (see A2).
