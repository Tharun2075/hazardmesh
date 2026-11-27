# Licences of HazardMesh dependencies

Checked 27 Nov 2026 (S5). HazardMesh itself is MIT (`LICENSE`).

**Verdict: no GPL, AGPL or non-commercial licence is in use.** One package offers GPL only as an option
(jszip, "MIT OR GPL-3.0-or-later"); HazardMesh takes it under MIT. A few permissive licences are outside the
MIT / Apache-2.0 / BSD / ISC / MPL list and are flagged below for a human look; none restricts commercial use.

## Allowed list (SELL)
MIT, Apache-2.0, BSD-2/3-Clause, ISC, MPL-2.0, plus three accepted by the chair on 27 Nov 2026: 0BSD (public-domain-like, `tslib`), Zlib (`pako`, MIT AND Zlib), and PSF-2.0 (`typing_extensions`, a transitive FastAPI/pydantic dependency: permissive, OSI-approved, commercial use allowed, same licence family as Python itself).

## Web dashboard (`web/`, production dependencies)
Command: `cd web && npx license-checker --production --summary` (153 packages, incl. transitive).

| Licence | Packages |
|---|---|
| MIT | 112 |
| ISC | 14 |
| BSD-3-Clause | 12 |
| Apache-2.0 | 7 |
| BSD-2-Clause | 3 (`@mapbox/tiny-sdf`, `@mapbox/unitbezier` x2) |
| MIT OR Apache-2.0 | 1 (`@maplibre/mlt`) |
| MIT OR GPL-3.0-or-later | 1 (`jszip` 3.10.2, via `@deck.gl/geo-layers` -> `@loaders.gl/3d-tiles` -> `@loaders.gl/zip`; used under MIT) |
| MIT AND Zlib | 1 (`pako` 1.0.11) - Zlib, allowed |
| 0BSD | 1 (`tslib` 2.9.1) - 0BSD, allowed |
| UNLICENSED | 1 (`hazardmesh-web` itself: `private: true` makes the checker say so; `package.json` says MIT) |

Direct dependencies: `@deck.gl/core|layers|geo-layers|mapbox` 9.4.2 (MIT), `h3-js` 4.5.0 (Apache-2.0),
`maplibre-gl` 5.24.1 (BSD-3-Clause). Dev only (not shipped): `typescript` (Apache-2.0), `vite` (MIT).

## Python services (engine, advisor, gateway, sim, archiver) and tests
Source: `services/*/requirements*.txt`, `requirements-dev.txt`; licences read from the installed package metadata
(`importlib.metadata`, one venv with every service installed).

| Package | Version | Licence |
|---|---|---|
| annotated-doc | 0.0.7 | MIT |
| annotated-types | 0.8.0 | MIT |
| anyio | 4.16.0 | MIT |
| attrs | 26.1.0 | MIT |
| cachetools | 6.2.0 | MIT License |
| certifi | 2026.11.20 | Mozilla Public License 2.0 (MPL 2.0) |
| click | 8.5.1 | BSD-3-Clause |
| confluent-kafka | 2.16.2 | Apache Software License |
| dnspython | 2.9.2 | ISC |
| fastapi | 0.165.0 | MIT |
| h11 | 0.16.0 | MIT License |
| h3 | 4.5.1 | Apache Software License |
| httpcore | 1.0.9 | BSD-3-Clause |
| httpx | 0.29.0 | BSD-3-Clause |
| idna | 3.20 | BSD-3-Clause |
| iniconfig | 2.3.1 | MIT |
| jsonschema | 4.26.0 | MIT |
| jsonschema-specifications | 2025.9.1 | MIT |
| opentelemetry-api | 1.45.2 | Apache-2.0 |
| packaging | 26.4 | Apache-2.0 OR BSD-2-Clause |
| pluggy | 1.7.0 | MIT License |
| pydantic | 2.14.4 | MIT |
| pydantic_core | 2.50.5 | MIT |
| Pygments | 2.21.0 | BSD-2-Clause |
| pymongo | 4.20.2 | Apache-2.0 |
| pytest | 9.2.0 | MIT |
| PyYAML | 6.0.4 | MIT License |
| referencing | 0.37.0 | MIT |
| rpds-py | 2026.9.1 | MIT |
| starlette | 1.10.0 | BSD-3-Clause |
| typing-inspection | 0.4.5 | MIT |
| typing_extensions | 4.16.0 | PSF-2.0 |
| uvicorn | 0.54.0 | BSD-3-Clause |

`pymongo` (Apache-2.0) and `dnspython` (ISC, needed for `mongodb+srv` addresses) serve the archiver. The service runs
against MongoDB Atlas, a hosted free M0 cluster; no server software is distributed.
Allowed: `typing_extensions` (PSF-2.0, permissive; pulled in by pydantic / fastapi).
`confluent-kafka` wheels bundle librdkafka (BSD-2-Clause) and its permissive dependencies (OpenSSL Apache-2.0,
zlib, zstd, lz4, cyrus-sasl BSD-style). `certifi` is MPL-2.0 (allowed). `pytest`, `pluggy`, `iniconfig`,
`Pygments`, `httpx` are test-only.

## Data and map tiles (not code)
- Basemap: OpenStreetMap data (ODbL), credited on the map; tiles and styles from OpenFreeMap.
- `services/engine/data/osm-segments-blr.csv`: street names from OpenStreetMap (ODbL).
- All vans and hazards are synthetic (the HazardMesh simulator).
