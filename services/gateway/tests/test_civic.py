"""Civic export (/roaddesk.geojson, /roaddesk.csv) and pins on the /health and /events contract."""
import csv
import io
import time

from fastapi.testclient import TestClient

from hazardmesh_gateway import civic
from hazardmesh_gateway.app import Settings, create_app
from hazardmesh_gateway.feed import FakeFeed
from hazardmesh_gateway.state import Config, State
from test_gateway import CELL, T0, Clock, brake, hazard, j, parse_sse, position

HEADER = ["service_request_id", "service_code", "service_name", "description", "lat", "long", "address",
          "requested_datetime", "updated_datetime", "status", "vans", "data"]
CELL2 = "8a618925a357fff"


def make_at(clock, **kw):
    feed = FakeFeed()
    app = create_app(Config(), Settings(**{"health_s": 3600, **kw}), feed=feed, producer=lambda t, k, v: None, clock=clock)
    return app, feed


def rows(s):
    return civic.requests(s.cells, s.confirmed_at, s.now_ms())


def check_rfc7946(fc):
    assert fc["type"] == "FeatureCollection" and isinstance(fc["features"], list) and fc["data"] == "synthetic"
    for f in fc["features"]:
        assert f["type"] == "Feature" and isinstance(f["properties"], dict)
        assert f["geometry"]["type"] == "Point"
        lon, lat = f["geometry"]["coordinates"]                    # RFC 7946: [longitude, latitude]
        assert -180 <= lon <= 180 and -90 <= lat <= 90
        assert (lon, lat) == (f["properties"]["long"], f["properties"]["lat"])
        assert "crs" not in fc and "crs" not in f                  # RFC 7946 dropped crs; WGS 84 only


# ---- rows from State -----------------------------------------------------------------------------
def test_empty_state_has_no_rows():
    assert rows(State(Config(), clock=Clock())) == []


def test_one_pothole_row():
    s = State(Config(), clock=Clock())
    s.ingest("hazardmesh_hazard-state", CELL.encode(), j(hazard("suspect", 1)))
    assert rows(s) == []                                            # suspect cells are never exported
    s.ingest("hazardmesh_hazard-state", CELL.encode(), j(hazard("confirmed", 3, T0 + 5000)))
    s.ingest("hazardmesh_hazard-state", CELL.encode(), j(hazard("confirmed", 4, T0 + 9000)))
    (r,) = rows(s)
    assert list(r) == HEADER
    assert r == {"service_request_id": CELL, "service_code": "pothole", "service_name": "Pothole",
                 "description": "Pothole on 80 Feet Road, confirmed by 4 vans, severity 2",
                 "lat": 12.9514, "long": 77.6214, "address": "80 Feet Road",
                 "requested_datetime": civic.iso(T0 + 5000),            # first confirm, not the latest hit
                 "updated_datetime": civic.iso(T0 + 9000), "status": "open", "vans": 4, "data": "synthetic"}
    assert r["requested_datetime"].endswith("Z") and "T" in r["requested_datetime"]


def test_one_braking_row():
    s = State(Config(), clock=Clock())
    s.ingest("hazardmesh_hazard-state", b"hb:c", j(brake("confirmed", 3)))
    (r,) = rows(s)
    assert r["service_request_id"] == "hb:" + CELL
    assert (r["service_code"], r["service_name"], r["vans"]) == ("harsh_braking", "Harsh braking hotspot", 3)


def test_ttl_passed_is_closed_and_engine_expired_is_closed_then_absent():
    clock = Clock()
    s = State(Config(), clock=clock)
    s.ingest("hazardmesh_hazard-state", CELL.encode(), j(hazard("confirmed", 3, expires=T0 + 60_000)))
    s.ingest("hazardmesh_hazard-state", b"x", j(hazard("expired", 3, T0 + 1000, cell=CELL2, expires=T0 + 2000)))
    s.ingest("hazardmesh_hazard-state", b"y", j(hazard("expired", 1, T0 + 1000, cell="8a618925a367fff")))
    assert [(r["service_request_id"], r["status"]) for r in rows(s)] == [(CELL, "open"), (CELL2, "closed")]
    clock.t += 61                                                   # TTL passed, engine not yet told us
    assert {r["status"] for r in rows(s)} == {"closed"}
    s.ingest("hazardmesh_hazard-state", CELL.encode(), None)        # tombstone: purged cell leaves the export
    assert [r["service_request_id"] for r in rows(s)] == [CELL2] and CELL not in s.confirmed_at


def test_csv_guards_formula_cells():
    out = civic.to_csv([dict(zip(HEADER, ["=1+1", "pothole", "Pothole", "-x", 1.0, 2.0, "@a", "t", "t", "open", 3,
                                          "synthetic"]))])
    row = list(csv.reader(io.StringIO(out)))[1]
    assert row[0] == "'=1+1" and row[3] == "'-x" and row[6] == "'@a" and row[4] == "1.0"


# ---- HTTP ----------------------------------------------------------------------------------------
def test_routes_empty_state():
    app, _ = make_at(Clock())
    with TestClient(app) as c:
        g = c.get("/roaddesk.geojson", headers={"Origin": "https://ui.example"})
        assert g.status_code == 200 and g.headers["content-type"].startswith("application/geo+json")
        assert g.headers["access-control-allow-origin"] == "*"
        assert g.json() == {"type": "FeatureCollection", "data": "synthetic", "features": []}
        r = c.get("/roaddesk.csv", headers={"Origin": "https://ui.example"})
        assert r.status_code == 200 and r.headers["content-type"] == "text/csv; charset=utf-8"
        assert r.headers["content-disposition"] == 'attachment; filename="hazardmesh-roaddesk.csv"'
        assert r.headers["access-control-allow-origin"] == "*"
        assert r.text == ",".join(HEADER) + "\r\n"


def test_routes_pothole_and_braking():
    app, feed = make_at(Clock())
    with TestClient(app) as c:
        feed.push("hazardmesh_hazard-state", CELL.encode(), j(hazard("confirmed", 3)))
        feed.push("hazardmesh_hazard-state", b"hb:c", j(brake("confirmed", 3, cell=CELL2, lat=12.96, lon=77.64)))
        feed.push("hazardmesh_hazard-state", b"s", j(hazard("suspect", 1, cell="8a618925a367fff")))
        deadline = time.time() + 2
        while len(app.state.state.cells) < 3 and time.time() < deadline:   # the feed thread delivers async
            time.sleep(0.01)
        fc = c.get("/roaddesk.geojson").json()
        text = c.get("/roaddesk.csv").text
    check_rfc7946(fc)
    assert sorted(f["properties"]["service_code"] for f in fc["features"]) == ["harsh_braking", "pothole"]
    assert {f["id"] for f in fc["features"]} == {CELL, "hb:" + CELL2}
    table = list(csv.DictReader(io.StringIO(text)))
    assert list(table[0]) == HEADER and len(table) == 2
    assert {r["service_request_id"] for r in table} == {CELL, "hb:" + CELL2}
    assert {r["data"] for r in table} == {"synthetic"}


# ---- /health and /events contract pins (must not change with the export) --------------------------
def test_health_keys_pinned():
    app, _ = make_at(Clock())
    with TestClient(app) as c:
        h = c.get("/health").json()
    assert set(h) == {"status", "service", "server_ts_ms", "kafka", "clients", "clients_dropped", "vans", "cells",
                      "bad_records", "stages", "fleet_health"}      # 1.7.0 adds fleet_health only


def test_events_snapshot_keys_and_cells_pinned():
    app, feed = make_at(Clock(), max_events=1)
    with TestClient(app) as c:
        feed.push("hazardmesh_hazard-state", CELL.encode(), j(hazard("confirmed", 3)))
        feed.push("hazardmesh_positions", b"VAN-07", j(position()))
        time.sleep(0.2)
        body = c.get("/events").text
    evs = parse_sse(body)
    assert evs[0][0] == "snapshot"
    snap = evs[0][1]
    assert set(snap) == {"accuracy", "hazards", "health", "roaddesk", "schema_version", "server_ts_ms", "vans",
                         "alerts"}                                     # 1.7.0 adds alerts only
    assert set(snap["hazards"][0]) == {"schema_version", "cell_id", "state", "vans_confirming", "vans_required",
                                       "severity", "street_name", "lat", "lon", "first_seen_ms", "last_seen_ms",
                                       "expires_at_ms", "event_ts_ms", "gateway_ts_ms"}
