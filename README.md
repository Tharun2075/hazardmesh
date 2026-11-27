# HazardMesh

One van hits a pothole; every van behind it is warned in under 5 seconds.

HazardMesh is a streaming prototype for the Configure 2026 mobility hackathon, built on Condense
(Kafka). Delivery vans report GPS, speed, braking and vertical shock; when three distinct vans
feel a shock in the same road cell within 15 minutes, the cell becomes a confirmed hazard and vans
heading towards it get an advisory. A municipal road desk sees a queue of confirmed cells for
human review.

Status: work in progress. Prototype on simulated telemetry (synthetic data, no personal data);
decision support only, not a certified product. Road geometry from OpenStreetMap (ODbL).

## Layout
- `schemas/` JSON Schemas (draft 2020-12) for raw telemetry, hazards, advisories and DLQ records
- `pipeline/topics.yaml` Kafka topics (prefix from `TOPIC_PREFIX`, default `hazardmesh_`)
- `services/sim/` telemetry simulator (Condense custom input connector or external Kafka client)
- `services/advisor/` positions x confirmed hazards -> advisories (Condense custom transform)
- `services/gateway/` FastAPI: Kafka -> one SSE stream for the UI, `/health`, `/demo/inject`
- `data/osm-segments-blr.csv` prebaked OpenStreetMap road points (ODbL)
- `tools/` schema validation, Kafka check, guard scan

## Configuration
All connection settings come from the environment only: `KAFKA_BOOTSTRAP`, `KAFKA_USER`,
`KAFKA_PASSWORD`, `TOPIC_PREFIX`. Nothing secret is stored in this repository.

## Licence
Code: MIT (see `LICENSE`). Map data: (c) OpenStreetMap contributors, ODbL 1.0.
