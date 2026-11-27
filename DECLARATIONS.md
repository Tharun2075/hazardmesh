# Declarations

Team HazardMesh (one member): Dr. Tharun Reddy Kandukuri. Configure 2026 mobility hackathon.

## 1. AI tools
We used AI coding tools, as the rules allow when disclosed. A person directed the work, and every
output was checked by tests, builds and live runs (below).

**Claude Code (Anthropic)** wrote, under our direction:
- the backend: `services/sim`, `services/engine`, `services/advisor`, `services/gateway`, `services/archiver`, their tests and
  Dockerfiles; `schemas/`, `samples/`, `pipeline/topics.yaml`; `tools/`; the OSM bake script;
- the integration: the deploy steps on Condense, the join of the dashboard to the gateway's SSE stream;
- in the dashboard (`web/`): `CONTRACT.md`, `src/types.ts`, `src/source.ts`, `src/main.ts`, and hand
  repairs of the Gemini drafts (a duplicated half-file, broken generics, an auto-linked URL), map
  readability fixes, the health strip, lazy map chunks;
- the documentation (README, `docs/`, this file).

**Google Gemini (web app)** wrote first drafts of parts of the dashboard frontend:
- `web/src/map.ts`, `web/src/ui.ts`, `web/src/styles.css` (Gemini 3 Pro);
- `web/src/mock.ts` (mock data source; another Gemini model).
These drafts were then repaired and extended by Claude Code as listed above. No credentials, event data
or other teams' material were given to any AI tool.

`web/src/tokens.css` (colours) comes unchanged from our own brand kit.

**How the output was checked**
- Unit tests, all offline: sim 12, engine 41, advisor 11, gateway 29, archiver 17 passing; schema samples: good valid,
  bad rejected ([docs/S1-CHECK.md](docs/S1-CHECK.md), [docs/ENGINE-CHECK.md](docs/ENGINE-CHECK.md),
  [docs/S4-CHECK.md](docs/S4-CHECK.md)).
- Live runs on the Condense Kafka sandbox, with counts read back from the topics (same reports).
- Accuracy replay against the simulator's ground truth ([docs/ENGINE-CHECK.md](docs/ENGINE-CHECK.md)).
- Dashboard: `tsc --noEmit` and `vite build` pass; headless browser runs at 1440 px and 390 px wide, light
  and dark, with no console errors and no horizontal scroll; screenshots in `docs/shots/`.
- `tools/guard-scan.sh`: no secrets, keys or IP literals in the repository; wording guardrails (no safety
  or certification claims).

## 2. Frontend prepared before the build window
The dashboard draft (`web/`) was started before the build window, on mock data only, with no backend
and no Condense connection. The rules allow a prebuilt frontend when disclosed. All backend and pipeline
code (`services/`, `schemas/`, `pipeline/`, `tools/`) was written inside the build window; the
repository history starts in the window.

## 3. Reused code, libraries and licences
HazardMesh is MIT licensed ([LICENSE](LICENSE)). We reused no other project's backend code. We used
these open-source libraries, unchanged, as dependencies:
- Python: confluent-kafka (Apache-2.0, bundles librdkafka BSD-2-Clause), h3 (Apache-2.0), jsonschema
  (MIT), FastAPI (MIT), Starlette (BSD-3-Clause), uvicorn (BSD-3-Clause), pydantic (MIT), PyYAML (MIT),
  pymongo (Apache-2.0), dnspython (ISC), pytest (MIT, tests only), and their dependencies.
- Service: MongoDB Atlas, free M0 tier (outside Condense), used as the road-desk archive through pymongo.
  No paid plan is used.
- Dashboard: MapLibre GL JS (BSD-3-Clause), deck.gl (MIT), h3-js (Apache-2.0), Vite (MIT, build only),
  TypeScript (Apache-2.0, build only); Geist and Geist Mono fonts (OFL-1.1).
- Full list with versions and the few licences flagged for a human look (none restricts use):
  [docs/LICENCES.md](docs/LICENCES.md). No GPL, AGPL or non-commercial licence is used.

## 4. Data
- **Synthetic telemetry**: every van, GPS fix, speed, brake and shock reading, and every pothole is made
  by our simulator (`services/sim`). No real vehicle, driver or person is involved, and no personal data
  is used. Records carry a vehicle ID only (data minimisation).
- **Background telemetry**: the `bg-telemetry` topic is filled by Condense's own Library Data Simulator
  (synthetic vehicle records, about one every 2 s). Nothing in HazardMesh reads it.
- **OpenStreetMap**: road geometry and street names in `data/osm-segments-blr.csv` come from
  OpenStreetMap via the Overpass API. Map data (c) OpenStreetMap contributors, available under the Open
  Database License (ODbL) 1.0, https://www.openstreetmap.org/copyright . The file is a derived database
  under the same licence. Restricted features (military land use and similar) are not included.
- **Basemap tiles**: OpenFreeMap, with OpenStreetMap data; attribution is shown on the map and in the
  page footer.

## 5. Outside help
- No outside help: no person outside the team wrote code, designed the system or edited this entry.
- No mentor wrote any code. Organiser material used: the rules and the Condense platform itself.

## 6. Other
- HazardMesh is an independent hackathon prototype. It is not endorsed by Zeliot, Condense or Bosch,
  and it is not a certified product. It gives advisories only; a human decides.
