"""Advisor join logic, no network: fake emit, fake consumer, fake sink."""
import json
import math
import pathlib

import pytest
from jsonschema import Draft202012Validator

from hazardmesh_advisor.advisor import Advisor, Config, angle_diff, bearing_deg, distance_m, round50
from hazardmesh_advisor.app import run

REPO = pathlib.Path(__file__).resolve().parents[3]
T0 = 1_795_800_000_000
CELL = "8a618925a347fff"
HLAT, HLON = 12.9600, 77.6400
M_PER_DEG_LAT = 111_195.0


def schema(name):
    return Draft202012Validator(json.loads((REPO / "schemas" / f"{name}.json").read_text()))


def hazard(state="confirmed", cell=CELL, lat=HLAT, lon=HLON, severity=2, expires=T0 + 3_600_000):
    return {"schema_version": 1, "cell_id": cell, "state": state, "vans_confirming": 3, "vans_required": 3,
            "severity": severity, "street_name": "Test Road", "lat": lat, "lon": lon, "first_seen_ms": T0 - 60_000,
            "last_seen_ms": T0, "expires_at_ms": expires, "event_ts_ms": T0}


def pos(vid="VAN-07", south_m=300.0, heading=0.0, ts=T0 + 1000, east_m=0.0):
    """A van `south_m` metres south of the hazard (heading 0 = driving north, towards it)."""
    lat = HLAT - south_m / M_PER_DEG_LAT
    lon = HLON + east_m / (M_PER_DEG_LAT * math.cos(math.radians(HLAT)))
    return {"schema_version": 1, "event_id": f"e-{vid}-{ts}", "vehicle_id": vid, "lat": lat, "lon": lon,
            "heading_deg": heading, "speed_kmh": 30.0, "cell_id": "8a618925a34ffff", "event_ts_ms": ts}


@pytest.fixture
def adv():
    out = []
    a = Advisor(Config(), lambda t, k, v: out.append((t, k, v)), clock=lambda: (T0 + 2000) / 1000)
    a.on_hazard(hazard())
    return a, out


def test_geometry_helpers():
    assert distance_m(HLAT, HLON, HLAT + 300 / M_PER_DEG_LAT, HLON) == pytest.approx(300, abs=1)
    assert bearing_deg(HLAT, HLON, HLAT + 0.01, HLON) == pytest.approx(0, abs=0.01)
    assert bearing_deg(HLAT, HLON, HLAT, HLON + 0.01) == pytest.approx(90, abs=0.1)
    assert angle_diff(350, 10) == pytest.approx(20)
    assert round50(301) == 300 and round50(326) == 350 and round50(10) == 50


def test_van_heading_at_hazard_gets_valid_advisory(adv):
    a, out = adv
    got = a.on_position(pos())
    assert got is not None and len(out) == 1
    topic, key, value = out[0]
    assert topic == "hazardmesh_advisories" and key == "VAN-07"
    assert not list(schema("advisory").iter_errors(value)), value
    assert value["distance_m"] == 300 and value["severity"] == 2 and value["cell_id"] == CELL
    assert value["message"] == "Hazard ahead 300 m, slow down" and "safe" not in value["message"].lower()
    assert value["valid_until_ms"] == value["event_ts_ms"] + 60_000


def test_heading_away_or_sideways_gets_nothing(adv):
    a, out = adv
    assert a.on_position(pos(heading=180)) is None
    assert a.on_position(pos(heading=90)) is None
    assert a.on_position(pos(heading=40)) is not None      # inside the 45 degree cone
    assert len(out) == 1


def test_too_far_or_on_the_cell_gets_nothing(adv):
    a, out = adv
    assert a.on_position(pos(south_m=650)) is None
    assert a.on_position(pos(south_m=5)) is None
    assert out == []


def test_dedupe_per_van_and_hazard(adv):
    a, out = adv
    for i in range(5):
        a.on_position(pos(south_m=300 - 10 * i, ts=T0 + 1000 * (i + 1)))
    assert len(out) == 1 and a.counts["deduped"] == 4
    a.on_position(pos(vid="VAN-08"))                       # another van: advised
    assert len(out) == 2
    a.on_hazard(hazard(cell="8a618925a357fff", lat=HLAT + 100 / M_PER_DEG_LAT))   # another cell further on
    a.on_position(pos(south_m=200, ts=T0 + 9000))
    assert len(out) == 3 and out[-1][2]["cell_id"] == "8a618925a357fff"
    # after repeat_s the same pair may be advised again
    a.on_position(pos(south_m=250, ts=T0 + 1000 + 300_000))
    assert len(out) == 4


def test_only_confirmed_unexpired_cells_count():
    out = []
    a = Advisor(Config(), lambda t, k, v: out.append(v))
    a.on_hazard(hazard(state="suspect"))
    assert a.on_position(pos()) is None
    a.on_hazard(hazard(state="confirmed"))
    a.on_hazard(hazard(state="expired"))                    # confirmed -> expired removes it
    assert a.on_position(pos()) is None
    a.on_hazard(hazard(expires=T0 + 500))                   # TTL already passed at the fix time
    assert a.on_position(pos(ts=T0 + 1000)) is None
    assert out == []


def test_tombstone_removes_cell(adv):
    a, out = adv
    a.on_hazard(None, key=CELL)
    assert CELL not in a.cells and a.on_position(pos()) is None


def test_nearest_hazard_wins_and_bad_input_is_counted(adv):
    a, out = adv
    a.on_hazard(hazard(cell="8a618925a357fff", lat=HLAT - 100 / M_PER_DEG_LAT, severity=3))
    got = a.on_position(pos())
    assert got["cell_id"] == "8a618925a357fff" and got["distance_m"] == 200 and got["severity"] == 3
    a.on_position(b"not json")
    a.on_position({"vehicle_id": "VAN-01", "lat": float("nan"), "lon": 1, "heading_deg": 0, "event_ts_ms": 1})
    a.on_hazard(b"{]")
    assert a.counts["bad"] == 3


def test_bounded_memory():
    a = Advisor(Config(max_cells=3, max_pairs=2), lambda *x: None, clock=lambda: (T0 + 400_000) / 1000)
    for i in range(10):
        a.on_hazard(hazard(cell=f"8a618925a3{i:02d}fff", lat=HLAT + i * 1e-5))
    assert len(a.cells) == 3
    for i in range(5):
        a.on_position(pos(vid=f"VAN-{i + 10:02d}"))
    assert len(a.pairs) == 2
    a.sweep()
    assert len(a.pairs) == 0


def test_health_record_matches_schema(adv):
    a, out = adv
    a.on_position(pos())
    a.emit_health()
    topic, key, value = out[-1]
    assert topic == "hazardmesh_health" and key == "hazardmesh-advisor"
    assert not list(schema("health").iter_errors(value)), value


class FakeMsg:
    def __init__(self, topic, key, value):
        self._t, self._k, self._v = topic, key, value

    def topic(self): return self._t
    def key(self): return self._k
    def value(self): return self._v
    def error(self): return None


class FakeConsumer:
    def __init__(self, msgs):
        self.msgs, self.closed = list(msgs), False

    def poll(self, timeout):
        return self.msgs.pop(0) if self.msgs else None

    def close(self):
        self.closed = True


class FakeSink:
    def __init__(self):
        self.out = []

    def send(self, topic, key, value): self.out.append((topic, key, value))
    def poll(self): pass
    def flush(self, timeout=10): return 0


def test_run_loop_with_fake_kafka():
    cfg = Config(health_topic="")
    sink = FakeSink()
    a = Advisor(cfg, sink.send)
    msgs = [FakeMsg("hazardmesh_hazard-state", CELL.encode(), json.dumps(hazard()).encode()),
            FakeMsg("hazardmesh_positions", b"VAN-07", json.dumps(pos()).encode()),
            FakeMsg("hazardmesh_hazard-state", CELL.encode(), None),
            FakeMsg("hazardmesh_positions", b"VAN-09", json.dumps(pos(vid="VAN-09")).encode())]
    c = FakeConsumer(msgs)
    run(a, cfg, c, sink, health_s=0, max_idle_polls=2)
    assert c.closed
    assert [o[1] for o in sink.out] == ["VAN-07"]           # VAN-09 came after the tombstone


def brake(state="confirmed", cell=CELL, **kw):
    return {**hazard(state=state, cell=cell, severity=1, **kw), "type": "harsh_braking"}


def test_harsh_braking_zone_gets_its_own_text_and_type():
    out = []
    a = Advisor(Config(), lambda t, k, v: out.append((t, k, v)), clock=lambda: (T0 + 2000) / 1000)
    a.on_hazard(brake())
    value = a.on_position(pos())
    assert value["message"] == "Harsh braking zone ahead 300 m, slow down" and value["type"] == "harsh_braking"
    assert value["cell_id"] == CELL and not list(schema("advisory").iter_errors(value)), value


def test_pothole_and_braking_on_one_cell_stay_apart(adv):
    a, out = adv
    a.on_hazard(brake())
    assert set(a.cells) == {CELL, "hb:" + CELL}
    assert "type" not in a.on_position(pos())                  # nearest-first tie: the pothole
    a.on_hazard(None, key="hb:" + CELL)                         # braking tombstone leaves the pothole
    assert set(a.cells) == {CELL}
    a.on_hazard(brake())
    a.on_hazard(brake(state="expired"))
    assert set(a.cells) == {CELL}
