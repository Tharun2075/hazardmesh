# HazardMesh UI contract (SSE, v1)

The dashboard reads ONE Server-Sent Events stream from the gateway (`hazardmesh-gateway`, FastAPI).
The backend must emit exactly these event names and JSON fields. All field names are snake_case.
Times are Unix epoch milliseconds (UTC) as integers. Coordinates are WGS84 decimal degrees.
TypeScript mirror: `src/types.ts` (keep both in sync; this file wins on conflict).

## Transport
- `GET events` -> `text/event-stream` (gateway path `/events`, alias `/sse`). The UI is served by the same gateway, so it
  opens the RELATIVE url `new URL('events', document.baseURI)`: it works under any path prefix
  (`https://app.condense.io/<deployment-uuid>/events`). `VITE_SSE_URL` overrides it for a dev server; `?mock` in the
  page URL (or `npm run dev` without `VITE_SSE_URL`) uses the mock source. Each message: `event: <name>\ndata: <one JSON object>\n\n`.
- The gateway sends `snapshot` first on every (re)connect, then live events. A reload must show the
  same hazards again (state comes from the compacted `hazardmesh_hazard-state` topic).
- Heartbeat: a comment line `: ping` every 15 s (the UI ignores it).
- Demo inject: `POST demo/inject` (same prefix), JSON `{"scenario": "pothole"}`, header `X-Demo-Token: <token>` -> `202`.
  Off by default -> `404`. `401` bad token, `429` more than ~1 call/s, `503` inject on but not configured.
  The public page NEVER calls it and no token ships in the bundle: the demo inject is `tools/demo_inject.py`
  (reads `DEMO_TOKEN` from env). The page shows an "Inject pothole" button only in mock mode (local, no network).
- `schema_version` is `1` on every event.

## Events

### `snapshot` (first event after connect)
| field | type | note |
|---|---|---|
| schema_version | int | 1 |
| server_ts_ms | int | gateway clock |
| vans | `van_position[]` | latest per vehicle |
| hazards | `hazard_cell[]` | all non-purged cells, incl. expired in last 60 min |
| roaddesk | `roaddesk_row[]` | current queue |
| health | `topic_health` or null | |
| accuracy | `accuracy_stats` or null | |
| alerts | `vehicle_alert[]` | last 20 fleet-health alerts, oldest first |

### `van_position` (topic `hazardmesh_positions`, key = vehicle)
| field | type | note |
|---|---|---|
| schema_version | int | 1 |
| event_id | string | unique per GPS fix (dedupe key) |
| vehicle_id | string | e.g. `VAN-07`; no driver id (data minimisation) |
| lat | float | |
| lon | float | |
| heading_deg | float | 0 = north, clockwise, 0..360 |
| speed_kmh | float | 0..150 |
| cell_id | string | H3 res-10 cell of the fix (15 hex chars) |
| event_ts_ms | int | device event time |
| gateway_ts_ms | int | time the gateway pushed it |

### `hazard_cell` (topic `hazardmesh_hazards-ui`, key = cell)
| field | type | note |
|---|---|---|
| schema_version | int | 1 |
| cell_id | string | H3 res 10 |
| state | `"suspect"` \| `"confirmed"` \| `"expired"` | suspect = 1..2 distinct vans in 15 min; confirmed = >= 3; expired = TTL 60 min passed with no new hit |
| vans_confirming | int | distinct vans in the window (the `n` of "n/3") |
| vans_required | int | 3 |
| severity | int | 1 (minor) .. 3 (severe), from shock magnitude |
| street_name | string | nearest OSM segment name, `""` if unknown |
| lat | float | cell centre |
| lon | float | cell centre |
| first_seen_ms | int | |
| last_seen_ms | int | |
| expires_at_ms | int | last_seen_ms + TTL |
| event_ts_ms | int | event time of the hit that changed the cell |
| type | string, optional | `"harsh_braking"` for a harsh-braking hotspot (UI key `"hb:"+cell_id`, own layer, never on the road desk); absent for potholes |
| gateway_ts_ms | int | |

### `hazard_removed` (tombstone on `hazardmesh_hazard-state`)
| field | type | note |
|---|---|---|
| schema_version | int | 1 |
| cell_id | string | the cell is purged (expired more than 60 min ago); remove it from the map and the road desk |
| gateway_ts_ms | int | |

### `advisory` (topic `hazardmesh_advisories`, key = vehicle)
| field | type | note |
|---|---|---|
| schema_version | int | 1 |
| vehicle_id | string | |
| cell_id | string | hazard cell ahead |
| distance_m | int | rounded to 50 m |
| severity | int | 1..3 |
| message | string | e.g. `"Hazard ahead 300 m, slow down"`. The word "safe" is never used |
| event_ts_ms | int | |
| valid_until_ms | int | UI hides the advisory after this |
| type | string, optional | `"harsh_braking"` for "Harsh braking zone ahead"; absent for potholes |

### `latency_sample`
| field | type | note |
|---|---|---|
| schema_version | int | 1 |
| event_id | string | the raw telemetry event measured |
| event_ts_ms | int | sim event time |
| gateway_ts_ms | int | gateway push time |
The UI computes `ui_receive_ms - event_ts_ms` for each sample and shows p50/p95 over the last 200.
The UI also measures this for every `van_position` and `hazard_cell`.

### `topic_health` (about 1 per second)
| field | type | note |
|---|---|---|
| schema_version | int | 1 |
| ts_ms | int | |
| topics | `{topic: string, msg_per_s: float}[]` | full topic names, prefix `hazardmesh_` |
| dlq_count | int \| null | total records in `hazardmesh_dlq` since start (engine counter; null = unknown) |
| dlq_last_reason | string | `late` \| `out_of_box` \| `bad_speed` \| `missing_field` \| `bad_type` \| `bad_json` \| `future_ts` \| `""` |
| dedupe_count | int \| null | duplicates dropped by event_id (null = engine health not available) |
| dlq_window_count | int \| null | DLQ records in the last `window_s` seconds (wall clock); null = unknown |
| dlq_window_by_reason | `{reason: int}` \| null | `dlq_window_count` by reason (zero reasons left out) |
| dedupe_window_count | int \| null | duplicates dropped in the last `window_s` seconds (null = engine health not available) |
| window_s | int \| null | length of the rolling window, default 900 (15 min) |
| stages_running | int | stages with a sign of life in the last 15 s (see `stages`) |
| stages_total | int | stages the gateway watches |
| all_stages_on_condense | bool \| null | true when every stage runs on Condense; null = unknown (Kafka cannot tell where a stage runs, the gateway never guesses) |
| stages | `{stage: string, state: "running" \| "stale" \| "unknown", last_seen_ms: int \| null}[]` | per stage; `unknown` = never seen, `stale` = seen, then silent > 15 s |
| source | `"engine"` \| `"gateway"` | `engine` = counters from the engine's `hazardmesh_health` record; `gateway` = fallback from what the gateway receives |

### `roaddesk_row` (topic `hazardmesh_roaddesk-queue`, severity >= 2)
| field | type | note |
|---|---|---|
| schema_version | int | 1 |
| cell_id | string | |
| street_name | string | |
| severity | int | 2..3 |
| state | `"suspect"` \| `"confirmed"` \| `"expired"` | |
| vans_confirming | int | |
| first_seen_ms | int | |
| last_seen_ms | int | |

### `accuracy_stats` (every 10 s, vs `hazardmesh_truth`)
| field | type | note |
|---|---|---|
| schema_version | int | 1 |
| ts_ms | int | |
| window_min | int | e.g. 15 |
| true_positives | int | confirmed cells that match a seeded hazard |
| false_positives | int | confirmed cells with no seeded hazard |
| false_negatives | int | seeded hazards not confirmed |
| false_alarm_rate | float | fp / (tp + fp), 0..1, null-safe: 0 when no confirmed cells |
| recall | float | tp / (tp + fn), 0..1 |
| braking | object, optional | same tp/fp/fn/false_alarm_rate/recall fields for harsh-braking hotspots; present once the sim seeds them. Top-level fields stay potholes only |

### `vehicle_alert` (topic `hazardmesh_norm-telemetry`, from fleet-health)
Fields from `schemas/vehicle-alert.json`; the gateway passes them through and adds `gateway_ts_ms`.
| field | type | note |
|---|---|---|
| schema_version | int | 1 |
| alert_id | string | |
| vehicle_id | string | |
| rule | `"low_tyre_pressure"` \| `"tyre_imbalance"` \| `"engine_overheat"` \| `"low_fuel"` | |
| state | `"raised"` \| `"cleared"` | |
| severity | int | 1..3 |
| value | float | reading |
| threshold | float | limit |
| unit | `"psi"` \| `"C"` \| `"pct"` | |
| where | string, optional | tyre position |
| readings | int | abnormal readings needed to raise |
| window | int | readings the rule looks at |
| since_ts_ms | int | first breaking reading |
| event_ts_ms | int | telemetry time |
| emitted_ms | int | fleet-health wall clock |
| message | string | plain-words line |
| gateway_ts_ms | int | gateway receive clock |

## Mock source
`src/mock.ts` emits the same events for 40 vans around Koramangala / HSR Layout / Indiranagar
(Bengaluru), 3 seeded potholes plus one on "Inject pothole". It persists hazards in
`sessionStorage` so a reload keeps them (mirrors the compacted state topic).
`src/source.ts` is the only switch: production build -> real `EventSource` on the relative `events` url
(or `VITE_SSE_URL`); `?mock` or the dev server without `VITE_SSE_URL` -> mock. Mock mode says "Mock data" in the
health strip and never claims Condense stages.
