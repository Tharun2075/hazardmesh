# Declarations

Team HazardMesh (one member): Dr. Tharun Reddy Kandukuri. Configure 2026 mobility hackathon.

## 1. AI tools
As the rules allow when disclosed, the developer used AI coding assistants: Claude Code (Anthropic) for
code, tests and documentation, and the Google Gemini web app for first drafts of some dashboard UI files
(`web/src/map.ts`, `ui.ts`, `styles.css`, `mock.ts`). The developer designed the system, directed the
work and reviewed the output. No credentials, event data or other teams' material were given to any AI
tool. `web/src/tokens.css` (colours) comes unchanged from our own brand kit.

**How the output was checked**
- Unit tests, all offline: sim 15, engine 47, advisor 13, gateway 47, archiver 18, fleet-health 35 passing (re-run 2026-11-28); schema samples: good valid,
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
  (synthetic vehicle records, about one every 2 s). The fleet-health node reads it and raises
  per-vehicle maintenance alerts onto `norm-telemetry`.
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
