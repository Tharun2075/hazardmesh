"""Gateway logic and HTTP/SSE, no network: State with fake records, FastAPI TestClient with a FakeFeed."""
import asyncio
import json
import pathlib
import re
import threading
import time

import pytest
from fastapi.testclient import TestClient
from jsonschema import Draft202012Validator

from hazardmesh_gateway import state as st
from hazardmesh_gateway.app import Settings, create_app
from hazardmesh_gateway.demo import ROAD_POINTS, pothole_records
from hazardmesh_gateway.feed import FakeFeed
from hazardmesh_gateway.state import Config, State

REPO = pathlib.Path(__file__).resolve().parents[3]
CONTRACT = next((p for p in (REPO / "web" / "CONTRACT.md", REPO.parent / "web-draft" / "CONTRACT.md") if p.exists()),
                REPO / "web" / "CONTRACT.md")
T0 = 1_795_800_000_000
CELL = "8a618925a347fff"


def schema(name):
    return Draft202012Validator(json.loads((REPO / "schemas" / f"{name}.json").read_text()))


class Clock:
    def __init__(self, t=T0 / 1000):
        self.t = t

    def __call__(self):
        return self.t


def hazard(state="suspect", n=1, last=T0, severity=2, cell=CELL, expires=None):
    return {"schema_version": 1, "cell_id": cell, "state": state, "vans_confirming": n, "vans_required": 3,
            "severity": severity, "street_name": "80 Feet Road", "lat": 12.9514, "lon": 77.6214,
            "first_seen_ms": T0 - 60_000, "last_seen_ms": last, "expires_at_ms": expires or last + 3_600_000,
            "event_ts_ms": last}


def position(vid="VAN-07", ts=T0):
    return {"schema_version": 1, "event_id": f"ev-{vid}-{ts}", "vehicle_id": vid, "lat": 12.95, "lon": 77.62,
            "heading_deg": 90.0, "speed_kmh": 30.0, "cell_id": CELL, "event_ts_ms": ts}


def advisory():
    return {"schema_version": 1, "vehicle_id": "VAN-08", "cell_id": CELL, "distance_m": 300, "severity": 2,
            "message": "Hazard ahead 300 m, slow down", "event_ts_ms": T0, "valid_until_ms": T0 + 60_000}


def engine_health(ts=T0):
    return {"schema_version": 1, "ts_ms": ts, "stage": "hazardmesh-engine",
            "topics": [{"topic": "hazardmesh_positions", "msg_per_s": 30.0}, {"topic": "hazardmesh_dlq", "msg_per_s": 0.1}],
            "dlq_count": 19, "dlq_last_reason": "bad_type", "dedupe_count": 15}


def j(v):
    return json.dumps(v).encode()


# ---- State ------------------------------------------------------------------------------------
def test_position_event_matches_schema_and_contract():
    s = State(Config(), clock=Clock())
    ev = s.ingest("hazardmesh_positions", b"VAN-07", j(position()))
    names = [e[0] for e in ev]
    assert names == ["van_position", "latency_sample"]
    van = ev[0][1]
    assert not list(schema("position").iter_errors(van)), van
    assert van["gateway_ts_ms"] == T0
    assert ev[1][1] == {"schema_version": 1, "event_id": van["event_id"], "event_ts_ms": T0, "gateway_ts_ms": T0}
    # latency samples are throttled to 1/s
    assert [e[0] for e in s.ingest("hazardmesh_positions", b"VAN-08", j(position("VAN-08")))] == ["van_position"]


def test_hazard_upsert_dedupe_order_and_roaddesk():
    s = State(Config(), clock=Clock())
    ev = s.ingest("hazardmesh_hazard-state", CELL.encode(), j(hazard()))
    assert [e[0] for e in ev] == ["hazard_cell", "roaddesk_row"]
    assert not list(schema("hazard").iter_errors(ev[0][1])), ev[0][1]
    # the same record from hazards-ui is not sent twice
    assert s.ingest("hazardmesh_hazards-ui", CELL.encode(), j(hazard())) == []
    # newer record wins, older one is ignored
    assert s.ingest("hazardmesh_hazards-ui", CELL.encode(), j(hazard("confirmed", 3, T0 + 5000)))[0][1]["state"] == "confirmed"
    assert s.ingest("hazardmesh_hazard-state", CELL.encode(), j(hazard("suspect", 2, T0 + 1000))) == []
    assert s.cells[CELL]["vans_confirming"] == 3
    # severity 1 is not a road-desk row
    ev = s.ingest("hazardmesh_hazards-ui", b"x", j(hazard(cell="8a618925a357fff", severity=1)))
    assert [e[0] for e in ev] == ["hazard_cell"]
    snap = s.snapshot()
    assert [c["cell_id"] for c in snap["roaddesk"]] == [CELL]
    assert set(snap["roaddesk"][0]) == set(st.ROADDESK_FIELDS)


def test_tombstone_on_hazard_state_removes_cell():
    s = State(Config(), clock=Clock())
    s.ingest("hazardmesh_hazard-state", CELL.encode(), j(hazard("expired", 3)))
    ev = s.ingest("hazardmesh_hazard-state", CELL.encode(), None)
    assert ev == [("hazard_removed", {"schema_version": 1, "cell_id": CELL, "gateway_ts_ms": T0})]
    assert CELL not in s.cells and s.snapshot()["hazards"] == []
    assert s.ingest("hazardmesh_hazard-state", CELL.encode(), None) == []   # unknown cell: nothing
    assert s.ingest("hazardmesh_positions", b"VAN-01", None) == []          # tombstone elsewhere: ignored


def test_late_copy_cannot_revive_a_tombstoned_cell():
    s = State(Config(), clock=Clock())
    s.ingest("hazardmesh_hazard-state", CELL.encode(), j(hazard("confirmed", 3)))
    s.ingest("hazardmesh_hazard-state", CELL.encode(), None)
    # the advisor's hazards-ui copy of the same record lands after the tombstone
    assert s.ingest("hazardmesh_hazards-ui", CELL.encode(), j(hazard("confirmed", 3))) == []
    assert CELL not in s.cells
    # a genuinely new hit after the tombstone brings the cell back
    ev = s.ingest("hazardmesh_hazards-ui", CELL.encode(), j(hazard("confirmed", 3, last=T0 + 1000)))
    assert ev and ev[0][0] == "hazard_cell" and CELL in s.cells


def test_bad_records_are_counted_not_crashing():
    s = State(Config(), clock=Clock())
    assert s.ingest("hazardmesh_hazards-ui", b"k", b"{not json") == []
    assert s.ingest("hazardmesh_hazards-ui", b"k", b'{"cell_id": "x", "lat": NaN}') == []
    assert s.ingest("hazardmesh_positions", b"k", j({"vehicle_id": "VAN-01"})) == []
    assert s.ingest("hazardmesh_advisories", b"k", b"[1,2]") == []
    assert s.bad == 4


def test_advisory_passthrough_matches_schema():
    s = State(Config(), clock=Clock())
    [(name, data)] = s.ingest("hazardmesh_advisories", b"VAN-08", j(advisory()))
    assert name == "advisory" and not list(schema("advisory").iter_errors(data))


def test_topic_health_from_engine_when_fresh_else_gateway_and_never_invented():
    clock = Clock()
    s = State(Config(), clock=clock)
    h = s.topic_health()
    assert h["source"] == "gateway" and h["dedupe_count"] is None and h["all_stages_on_condense"] is None
    states = {x["stage"]: x["state"] for x in h["stages"]}
    assert states == {"hazardmesh-sim": "unknown", "hazardmesh-engine": "unknown",
                      "hazardmesh-advisor": "unknown", "hazardmesh-gateway": "running"}
    assert (h["stages_running"], h["stages_total"]) == (1, 4)
    s.ingest("hazardmesh_health", b"hazardmesh-engine", j(engine_health()))
    s.ingest("hazardmesh_positions", b"VAN-07", j(position()))
    h = s.topic_health()
    assert h["source"] == "engine" and h["dlq_count"] == 19 and h["dlq_last_reason"] == "bad_type"
    assert h["dedupe_count"] == 15 and h["stages_running"] == 3
    rates = {t["topic"]: t["msg_per_s"] for t in h["topics"]}
    assert rates["hazardmesh_positions"] == 30.0
    clock.t += 20   # 20 s without news: engine health no longer used, stages go stale
    s.ingest("hazardmesh_dlq", b"e", j({"reason": "late"}))
    h = s.topic_health()
    assert h["source"] == "gateway" and h["dlq_count"] == 1 and h["dlq_last_reason"] == "late"
    assert {x["stage"]: x["state"] for x in h["stages"]}["hazardmesh-engine"] == "stale"
    assert h["stages_running"] == 1


def test_dlq_window_from_engine_and_gateway_fallback():
    clock = Clock()
    s = State(Config(), clock=clock)
    s.ingest("hazardmesh_health", b"hazardmesh-engine", j(dict(
        engine_health(), dlq_window_count=2, dlq_window_by_reason={"late": 2}, dedupe_window_count=1, window_s=900)))
    h = s.topic_health()
    assert (h["dlq_count"], h["dlq_window_count"], h["dlq_window_by_reason"]) == (19, 2, {"late": 2})
    assert h["dedupe_window_count"] == 1 and h["window_s"] == 900
    s2 = State(Config(), clock=clock)
    s2.ingest("hazardmesh_health", b"hazardmesh-engine", j(engine_health()))   # older engine: unknown
    assert s2.topic_health()["dlq_window_count"] is None
    clock.t += 20
    now = int(clock.t * 1000)
    s.ingest("hazardmesh_dlq", b"e", j({"reason": "late", "dlq_ts_ms": now - 3_600_000}))   # replayed, old
    s.ingest("hazardmesh_dlq", b"e", j({"reason": "bad_type", "dlq_ts_ms": now - 1000}))
    h = s.topic_health()
    assert h["source"] == "gateway" and h["dlq_count"] == 2 and h["dlq_window_count"] == 1
    assert h["dlq_window_by_reason"] == {"bad_type": 1} and h["window_s"] == 900


def test_accuracy_vs_truth():
    s = State(Config(), clock=Clock())
    assert s.accuracy() is None
    s.ingest("hazardmesh_truth", b"H1", j({"kind": "hazard_seeded", "hazard_id": "H1", "lat": 12.9514, "lon": 77.6214}))
    s.ingest("hazardmesh_truth", b"H2", j({"kind": "hazard_seeded", "hazard_id": "H2", "lat": 12.97, "lon": 77.64}))
    s.ingest("hazardmesh_hazard-state", b"c", j(hazard("confirmed", 3)))
    s.ingest("hazardmesh_hazard-state", b"c", j(dict(hazard("confirmed", 3, cell="8a618925a357fff"), lat=12.93, lon=77.60)))
    a = s.accuracy()
    assert (a["true_positives"], a["false_positives"], a["false_negatives"]) == (1, 1, 1)
    assert a["false_alarm_rate"] == 0.5 and a["recall"] == 0.5


def test_memory_is_bounded_and_swept():
    clock = Clock()
    s = State(Config(max_vans=5, max_cells=3), clock=clock)
    for i in range(20):
        s.ingest("hazardmesh_positions", b"k", j(position(f"VAN-{i:03d}")))
        s.ingest("hazardmesh_hazards-ui", b"k", j(hazard(cell=f"8a6189{i:09d}", last=T0 + i)))
    assert len(s.vans) == 5 and len(s.cells) == 3
    s.ingest("hazardmesh_hazards-ui", b"k", j(hazard("expired", 3, cell="8a618925a399fff", last=T0 + 99,
                                                      expires=T0 + 1000)))
    clock.t += 2 * 3600
    ev = s.sweep()
    assert len(s.vans) == 0 and "8a618925a399fff" not in s.cells
    assert ("hazard_removed" in [e[0] for e in ev])


@pytest.mark.skipif(not CONTRACT.exists(), reason="web-draft/CONTRACT.md not next to the repo")
def test_field_names_match_contract():
    text = CONTRACT.read_text()

    def fields(section):
        block = text.split(f"### `{section}`")[1].split("###")[0]
        return [m for m in re.findall(r"^\| ([a-z_]+) \|", block, re.M) if m != "field"]

    assert set(fields("hazard_cell")) == set(st.HAZARD_FIELDS) | {"gateway_ts_ms"}
    assert set(fields("van_position")) == set(st.VAN_FIELDS) | {"gateway_ts_ms"}
    assert set(fields("advisory")) == set(st.ADVISORY_FIELDS)
    assert set(fields("roaddesk_row")) == set(st.ROADDESK_FIELDS)
    s = State(Config(), clock=Clock())
    contract_health = set(fields("topic_health"))
    assert contract_health <= set(s.topic_health())
    assert set(fields("snapshot")) == set(s.snapshot())


# ---- demo inject records ------------------------------------------------------------------------
def test_pothole_records_are_valid_raw_in_box():
    raw = schema("raw")
    box = json.loads((REPO / "data" / "box.json").read_text())
    for lat, lon, _ in ROAD_POINTS:
        assert box["min_lat"] <= lat <= box["max_lat"] and box["min_lon"] <= lon <= box["max_lon"]
    where, recs = pothole_records(T0)
    assert len({r["vehicle_id"] for r in recs}) == 3 and len({r["event_id"] for r in recs}) == 3
    for r in recs:
        assert not list(raw.iter_errors(r)), r
        assert r["z_shock_g"] >= 0.45 and r["speed_kmh"] >= 3       # above the engine's shock threshold


# ---- HTTP / SSE -------------------------------------------------------------------------------
def make(**kw):
    feed = FakeFeed()
    sent = []
    settings = Settings(**{"health_s": 3600, "inject_gap_s": 0.01, **kw})
    app = create_app(Config(), settings, feed=feed, producer=lambda t, k, v: sent.append((t, k, v)))
    return app, feed, sent


def parse_sse(text):
    out = []
    for block in text.split("\n\n"):
        ev = dict(line.split(": ", 1) for line in block.splitlines() if ": " in line and not line.startswith(":"))
        if "event" in ev:
            out.append((ev["event"], json.loads(ev["data"])))
    return out


def push_when_connected(app, feed, records, delay=0.05):
    def go():
        deadline = time.time() + 5
        while len(app.state.bc) == 0 and time.time() < deadline:
            time.sleep(0.01)
        time.sleep(delay)
        for r in records:
            feed.push(*r)
    threading.Thread(target=go, daemon=True).start()


def test_health_endpoint_and_cors():
    app, feed, _ = make()
    with TestClient(app) as c:
        r = c.get("/health", headers={"Origin": "https://ui.example"})
        assert r.status_code == 200 and r.json()["status"] == "ok" and r.json()["kafka"]["state"] == "ok"
        assert r.headers["access-control-allow-origin"] == "*"
        pre = c.options("/events", headers={"Origin": "https://ui.example", "Access-Control-Request-Method": "GET"})
        assert pre.status_code == 200


def test_sse_snapshot_first_then_live_events():
    app, feed, _ = make(max_events=4)
    with TestClient(app) as c:
        feed.push("hazardmesh_hazard-state", CELL.encode(), j(hazard("confirmed", 3)))   # before connect
        push_when_connected(app, feed, [("hazardmesh_positions", b"VAN-07", j(position())),
                                        ("hazardmesh_advisories", b"VAN-08", j(advisory()))])
        with c.stream("GET", "/events") as r:
            assert r.headers["content-type"].startswith("text/event-stream")
            body = "".join(r.iter_text())
    evs = parse_sse(body)
    assert evs[0][0] == "snapshot"
    snap = evs[0][1]
    assert [h["cell_id"] for h in snap["hazards"]] == [CELL] and snap["roaddesk"][0]["cell_id"] == CELL
    assert [e[0] for e in evs[1:]] == ["van_position", "latency_sample", "advisory"]


def test_sse_reload_gets_same_hazards():
    app, feed, _ = make(max_events=1)
    with TestClient(app) as c:
        feed.push("hazardmesh_hazard-state", CELL.encode(), j(hazard("confirmed", 3)))
        a = parse_sse(c.get("/events").text)
        b = parse_sse(c.get("/sse").text)
    assert a[0][1]["hazards"] == b[0][1]["hazards"] and len(a[0][1]["hazards"]) == 1


def test_sse_keepalive_ping():
    app, feed, _ = make(max_events=2, ping_s=0.05)
    with TestClient(app) as c:
        push_when_connected(app, feed, [("hazardmesh_advisories", b"VAN-08", j(advisory()))], delay=0.3)
        body = c.get("/events").text
    assert ": ping\n\n" in body and body.index(": ping") < body.index("event: advisory")


def test_sse_topic_health_ticks():
    app, feed, _ = make(max_events=3, health_s=0.05)
    with TestClient(app) as c:
        body = c.get("/events").text
    evs = parse_sse(body)
    assert [e[0] for e in evs] == ["snapshot", "topic_health", "topic_health"]
    assert evs[1][1]["all_stages_on_condense"] is None


def test_too_many_clients_is_503():
    app, feed, _ = make(max_clients=1, max_events=10_000)
    with TestClient(app) as c:
        held = app.state.bc                   # occupy the one slot directly, as a connected client would
        loop = asyncio.new_event_loop()
        try:
            q = loop.run_until_complete(_add(held))
            assert len(app.state.bc) == 1
            assert c.get("/events").status_code == 503
            held.remove(q)
        finally:
            loop.close()


async def _add(bc):
    return bc.add()


TOKEN = {"X-Demo-Token": "test-token-not-secret"}  # guard-scan: allow (fake test token / header read, not a secret)


def make_inject(**kw):
    return make(inject_enabled=True, demo_token="test-token-not-secret", **kw)  # guard-scan: allow (fake test token / header read, not a secret)


def wait_sent(sent, n):
    deadline = time.time() + 2
    while len(sent) < n and time.time() < deadline:
        time.sleep(0.02)


def test_demo_inject_scenario():
    app, feed, sent = make_inject(inject_every_s=60)
    with TestClient(app) as c:
        assert c.post("/demo/inject", json={"scenario": "other"}, headers=TOKEN).status_code == 400
        r = c.post("/demo/inject", json={"scenario": "pothole"}, headers=TOKEN)
        assert r.status_code == 202 and r.json()["accepted"] is True
        assert c.post("/demo/inject", json={"scenario": "pothole"}, headers=TOKEN).status_code == 429
        wait_sent(sent, 3)
    assert [s[0] for s in sent] == ["hazardmesh_raw-telemetry"] * 3
    assert [s[1] for s in sent] == ["VAN-901", "VAN-902", "VAN-903"]
    raw = schema("raw")
    assert all(not list(raw.iter_errors(s[2])) for s in sent)


def test_demo_inject_off_by_default_is_404_and_not_advertised():
    app = create_app(Config(), Settings(health_s=3600), feed=FakeFeed(), producer=lambda *a: None)
    with TestClient(app) as c:
        assert c.post("/demo/inject", json={"scenario": "pothole"}, headers=TOKEN).status_code == 404
        assert "/demo/inject" not in c.get("/openapi.json").json()["paths"]
    assert Settings.from_env({}).inject_enabled is False and Settings.from_env({}).max_clients == 50


def test_demo_inject_token_wrong_missing_or_unset():
    app, feed, sent = make_inject()
    with TestClient(app) as c:
        assert c.post("/demo/inject", json={"scenario": "pothole"}).status_code == 401
        assert c.post("/demo/inject", json={"scenario": "pothole"}, headers={"X-Demo-Token": "nope"}).status_code == 401
    app, feed, sent = make(inject_enabled=True, demo_token="")      # on but no DEMO_TOKEN: refused  # guard-scan: allow (fake test token / header read, not a secret)
    with TestClient(app) as c:
        assert c.post("/demo/inject", json={"scenario": "pothole"}, headers={"X-Demo-Token": ""}).status_code == 503
    app = create_app(Config(), Settings(health_s=3600, inject_enabled=True, demo_token="test-token-not-secret"),  # guard-scan: allow (fake test token / header read, not a secret)
                     feed=FakeFeed(), producer=None)
    with TestClient(app) as c:
        assert c.post("/demo/inject", json={"scenario": "pothole"}, headers=TOKEN).status_code == 503
    assert sent == []


def test_demo_inject_records_demo_ids_only_schema_and_cap():
    app, feed, sent = make_inject(inject_every_s=0)
    _, recs = pothole_records(T0)
    with TestClient(app) as c:
        bad_id = dict(recs[0], vehicle_id="VAN-07")
        assert c.post("/demo/inject", json={"records": [bad_id]}, headers=TOKEN).status_code == 422
        bad_schema = {k: v for k, v in recs[0].items() if k != "lat"}
        assert c.post("/demo/inject", json={"records": [bad_schema]}, headers=TOKEN).status_code == 422
        assert c.post("/demo/inject", json={"records": [recs[0]] * 51}, headers=TOKEN).status_code == 422
        assert c.post("/demo/inject", json={"records": []}, headers=TOKEN).status_code == 422
        assert sent == []
        r = c.post("/demo/inject", json={"records": recs}, headers=TOKEN)
        assert r.status_code == 202 and r.json()["records"] == 3
        wait_sent(sent, 3)
    assert [s[2] for s in sent] == recs


def test_bundled_raw_schema_equals_repo_schema():
    pkg = REPO / "services" / "gateway" / "hazardmesh_gateway" / "raw.schema.json"
    assert json.loads(pkg.read_text()) == json.loads((REPO / "schemas" / "raw.json").read_text())


def test_allowed_origins_from_env():
    s = Settings.from_env({"ALLOWED_ORIGINS": "https://a.example, https://b.example"})
    assert s.cors_origins == ["https://a.example", "https://b.example"]
    app = create_app(Config(), s, feed=FakeFeed())
    with TestClient(app) as c:
        assert c.get("/health", headers={"Origin": "https://a.example"}).headers["access-control-allow-origin"] == "https://a.example"
        assert "access-control-allow-origin" not in c.get("/health", headers={"Origin": "https://evil.example"}).headers


def test_slow_client_is_dropped_not_buffered():
    from hazardmesh_gateway.app import DROP, Broadcaster

    async def go():
        bc = Broadcaster(queue_max=3, max_clients=5)
        q = bc.add()
        for _ in range(5):
            bc.publish([("van_position", {"i": 1})])
        await asyncio.sleep(0.01)
        return bc, q
    bc, q = asyncio.run(go())
    assert len(bc) == 0 and bc.dropped == 1 and q.qsize() == 1 and q.get_nowait() == DROP


def test_root_path_prefix():
    app, feed, _ = make(root_path="/3f9c-deploy-uuid", max_events=1)
    with TestClient(app) as c:
        assert c.get("/3f9c-deploy-uuid/health").json()["status"] == "ok"
        assert c.get("/health").status_code == 200
        assert parse_sse(c.get("/3f9c-deploy-uuid/events").text)[0][0] == "snapshot"
        assert c.get("/other-prefix/health").status_code == 404
    assert Settings.from_env({"ROOT_PATH": "/x/"}).root_path == "/x"


def test_static_ui_under_prefix_routes_win(tmp_path):
    (tmp_path / "assets").mkdir()
    (tmp_path / "index.html").write_text('<!doctype html><script type="module" src="./assets/app.js"></script>')
    (tmp_path / "assets" / "app.js").write_text("console.log(1)")
    app, feed, _ = make(root_path="/3f9c-deploy-uuid", static_dir=str(tmp_path), max_events=1)
    with TestClient(app) as c:
        for p in ("/3f9c-deploy-uuid/", "/"):   # local ROOT_PATH and an ingress that strips the prefix
            r = c.get(p)
            assert r.status_code == 200 and "text/html" in r.headers["content-type"] and "./assets/app.js" in r.text
        assert c.get("/3f9c-deploy-uuid/assets/app.js").text == "console.log(1)"
        ev = c.get("/3f9c-deploy-uuid/events")
        assert ev.headers["content-type"].startswith("text/event-stream")
        assert parse_sse(ev.text)[0][0] == "snapshot"
        assert c.get("/3f9c-deploy-uuid/health").json()["status"] == "ok"
        assert c.get("/3f9c-deploy-uuid/nope.js").status_code == 404


def test_dockerfile_ships_static_ui():
    src = (REPO / "services" / "gateway" / "Dockerfile").read_text()
    assert "COPY static/ static/" in src and "GATEWAY_STATIC_DIR=/app/static" in src


def test_port_from_portNumber(monkeypatch):
    src = (REPO / "services" / "gateway" / "hazardmesh_gateway" / "__main__.py").read_text()
    assert 'os.environ.get("portNumber")' in src and "8080" in src


# ---- harsh-braking hotspots (second hazard type) ----------------------------------------------------
def brake(state="confirmed", n=3, cell=CELL, lat=12.9514, lon=77.6214):
    return dict(hazard(state, n, severity=2, cell=cell), type="harsh_braking", lat=lat, lon=lon)


def test_brake_cell_has_own_key_and_no_roaddesk_row():
    s = State(Config(), clock=Clock())
    ev = s.ingest("hazardmesh_hazard-state", b"c", j(hazard("confirmed", 3)))
    evb = s.ingest("hazardmesh_hazard-state", b"hb:c", j(brake()))
    assert [e for e, _ in evb] == ["hazard_cell"]                # no roaddesk_row for braking
    assert evb[0][1]["type"] == "harsh_braking"
    assert "type" not in ev[0][1]                                # pothole record unchanged
    assert len(s.snapshot()["hazards"]) == 2                     # same cell, two layers
    assert len(s.snapshot()["roaddesk"]) == 1
    s.ingest("hazardmesh_hazard-state", b"hb:" + CELL.encode(), j(dict(brake(), state="expired")))
    assert len(s.snapshot()["hazards"]) == 2                     # expired stays visible, same "hb:" entry
    gone = s.ingest("hazardmesh_hazard-state", b"hb:" + CELL.encode(), None)   # engine tombstone key
    assert gone[0][1]["cell_id"] == "hb:" + CELL
    assert len(s.snapshot()["hazards"]) == 1 and "type" not in s.snapshot()["hazards"][0]


def test_brake_advisory_passthrough_keeps_type():
    s = State(Config(), clock=Clock())
    a = dict(advisory(), type="harsh_braking", message="Harsh braking zone ahead 300 m, slow down")
    ev = s.ingest("hazardmesh_advisories", b"VAN-08", j(a))
    assert ev[0][1]["type"] == "harsh_braking" and ev[0][1]["message"].startswith("Harsh braking zone ahead")
    ev = s.ingest("hazardmesh_advisories", b"VAN-08", j(advisory()))
    assert "type" not in ev[0][1]


def test_accuracy_per_type_keeps_pothole_numbers():
    s = State(Config(), clock=Clock())
    s.ingest("hazardmesh_truth", b"H1", j({"kind": "hazard_seeded", "hazard_id": "H1", "lat": 12.9514, "lon": 77.6214}))
    s.ingest("hazardmesh_hazard-state", b"c", j(hazard("confirmed", 3)))
    assert "braking" not in s.accuracy()
    s.ingest("hazardmesh_truth", b"B1", j({"kind": "brake_seeded", "hazard_id": "B1", "lat": 12.9514, "lon": 77.6214}))
    s.ingest("hazardmesh_truth", b"B2", j({"kind": "brake_seeded", "hazard_id": "B2", "lat": 12.97, "lon": 77.64}))
    s.ingest("hazardmesh_hazard-state", b"hb:c", j(brake()))
    a = s.accuracy()
    assert (a["true_positives"], a["false_positives"], a["false_negatives"], a["recall"]) == (1, 0, 0, 1.0)
    b = a["braking"]
    assert (b["true_positives"], b["false_positives"], b["false_negatives"], b["recall"]) == (1, 0, 1, 0.5)


# ---- fleet-health vehicle alerts (gateway 1.7.0) -------------------------------------------------
ALERTS = "hazardmesh_norm-telemetry"
OLD_HEALTH_KEYS = {"status", "service", "server_ts_ms", "kafka", "clients", "clients_dropped", "vans", "cells",
                   "bad_records", "stages"}


def sample(name, kind="good"):
    return json.loads((REPO / "samples" / kind / f"{name}.json").read_text())


def alert_at(ms, **kw):
    a = sample("vehicle-alert-1")
    a.update({"alert_id": f"al-{ms}", "event_ts_ms": ms - 500, "emitted_ms": ms, **kw})
    return a


def test_vehicle_alert_parse_matches_schema_and_contract():
    s = State(Config(), clock=Clock())
    valid = schema("vehicle-alert")
    for name in ("vehicle-alert-1", "vehicle-alert-2-cleared"):
        rec = sample(name)
        [(ev, a)] = s.ingest(ALERTS, rec["vehicle_id"].encode(), j(rec))
        assert ev == "vehicle_alert" and a["gateway_ts_ms"] == T0
        assert not list(valid.iter_errors({k: v for k, v in a.items() if k != "gateway_ts_ms"}))
        assert (a["vehicle_id"], a["state"], a["value"], a["threshold"]) == \
            (rec["vehicle_id"], rec["state"], rec["value"], rec["threshold"])
    block = CONTRACT.read_text().split("### `vehicle_alert`")[1].split("###")[0]
    contract = {m for m in re.findall(r"^\| ([a-z_]+) \|", block, re.M) if m != "field"}
    assert contract == set(st.ALERT_FIELDS) | {"gateway_ts_ms"}
    assert s.bad == 0 and [a["state"] for a in s.snapshot()["alerts"]] == ["raised", "cleared"]


def test_bad_vehicle_alerts_are_ignored_and_counted():
    s = State(Config(), clock=Clock())
    bad = [sample("vehicle-alert-missing-vehicle", "bad"), {**sample("vehicle-alert-1"), "state": "open"},
           {**sample("vehicle-alert-1"), "value": "hot"}, {**sample("vehicle-alert-1"), "event_ts_ms": None}]
    for rec in bad:
        assert s.ingest(ALERTS, b"k", j(rec)) == []
    assert s.ingest(ALERTS, b"k", b"{nope") == []
    assert s.bad == len(bad) + 1 and s.snapshot()["alerts"] == []
    assert s.fleet_health() == {"alerts_last_10min": 0, "last_alert_ts": None}


def test_snapshot_keeps_last_n_alerts_oldest_first():
    s = State(Config(max_alerts=5), clock=Clock())
    for i in range(12):
        s.ingest(ALERTS, b"k", j(alert_at(T0 - 12_000 + i * 1000)))
    got = s.snapshot()["alerts"]
    assert [a["alert_id"] for a in got] == [f"al-{T0 - 12_000 + i * 1000}" for i in range(7, 12)]


def test_fleet_health_counts_last_10_min_and_alerts_topic_from_env(monkeypatch):
    clock = Clock()
    s = State(Config(), clock=clock)
    for ms in (T0 - 11 * 60_000, T0 - 9 * 60_000, T0 - 1000):
        s.ingest(ALERTS, b"k", j(alert_at(ms)))
    assert s.fleet_health() == {"alerts_last_10min": 2, "last_alert_ts": T0 - 1000}
    clock.t += 590                                         # window now starts at T0 - 10 s
    assert s.fleet_health()["alerts_last_10min"] == 1
    monkeypatch.setenv("GATEWAY_ALERTS_TOPIC", "vehicle-alerts")
    cfg = Config.from_env()
    assert cfg.alerts_topic == "vehicle-alerts" and Config().alerts_topic == "norm-telemetry"
    s2 = State(cfg, clock=Clock())
    assert s2.ingest("hazardmesh_vehicle-alerts", b"k", j(alert_at(T0)))[0][0] == "vehicle_alert"
    assert s2.ingest(ALERTS, b"k", j(alert_at(T0))) == []        # not the alerts topic here: ignored as before


def test_health_keeps_old_keys_and_adds_fleet_health():
    app, feed, _ = make()
    with TestClient(app) as c:
        h = c.get("/health").json()
        assert set(h) == OLD_HEALTH_KEYS | {"fleet_health"}
        assert h["fleet_health"] == {"alerts_last_10min": 0, "last_alert_ts": None}
        feed.push(ALERTS, b"48213907", j(alert_at(int(time.time() * 1000))))
        deadline = time.time() + 5
        while c.get("/health").json()["fleet_health"]["alerts_last_10min"] == 0 and time.time() < deadline:
            time.sleep(0.02)
        h = c.get("/health").json()
        assert set(h) == OLD_HEALTH_KEYS | {"fleet_health"} and h["fleet_health"]["alerts_last_10min"] == 1
        assert isinstance(h["fleet_health"]["last_alert_ts"], int)


def test_sse_event_types_are_pinned_and_vehicle_alert_is_live():
    app, feed, _ = make(max_events=3)
    with TestClient(app) as c:
        feed.push(ALERTS, b"48213907", j(alert_at(T0 - 5000)))                             # before connect
        push_when_connected(app, feed, [(ALERTS, b"48213907", j(alert_at(T0, state="cleared"))),
                                        ("hazardmesh_positions", b"VAN-07", j(position()))])
        with c.stream("GET", "/events") as r:
            body = "".join(r.iter_text())
    evs = parse_sse(body)
    assert evs[0][0] == "snapshot" and [a["state"] for a in evs[0][1]["alerts"]] == ["raised"]
    assert [e[0] for e in evs[1:]] == ["vehicle_alert", "van_position"]
    assert evs[1][1]["state"] == "cleared"
    src = (REPO / "services" / "gateway" / "hazardmesh_gateway" / "state.py").read_text() + \
        (REPO / "services" / "gateway" / "hazardmesh_gateway" / "app.py").read_text()
    contract = set(re.findall(r"^### `([a-z_]+)`", CONTRACT.read_text(), re.M))
    assert {"snapshot", "van_position", "latency_sample", "advisory", "hazard_cell", "roaddesk_row", "hazard_removed",
            "topic_health", "accuracy_stats", "vehicle_alert"} <= contract
    for ev in ("van_position", "latency_sample", "advisory", "hazard_cell", "roaddesk_row", "hazard_removed",
               "topic_health", "accuracy_stats", "vehicle_alert", "snapshot"):
        assert f'"{ev}"' in src, ev
