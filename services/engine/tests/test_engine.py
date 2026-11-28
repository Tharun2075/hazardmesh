"""hazardmesh-engine tests. No network: fake emit / fake consumer / fake producer."""
from __future__ import annotations

import io
import json
import pathlib
import sys

import h3
import jsonschema
import pytest

from hazardmesh_engine.app import run
from hazardmesh_engine.engine import Config, Engine
from hazardmesh_engine.score import replay, score
from hazardmesh_engine.streets import StreetIndex

HERE = pathlib.Path(__file__).resolve().parent
ENGINE = HERE.parent
REPO = ENGINE.parent.parent
T0 = 1_780_000_000_000
NOW = T0 + 24 * 3_600_000          # wall clock in tests: a day after the first event
P = "hazardmesh_"
# a road point on 80 Feet Road (Koramangala), inside the box
LAT, LON = 12.951406, 77.621420
CELL = h3.latlng_to_cell(LAT, LON, 10)


def validator(name: str) -> jsonschema.Draft202012Validator:
    return jsonschema.Draft202012Validator(json.loads((REPO / "schemas" / f"{name}.json").read_text()))


V = {n: validator(n) for n in ("hazard", "dlq", "position", "health")}
TOPIC_SCHEMA = {"hazards": "hazard", "hazard-state": "hazard", "hazards-ui": "hazard", "roaddesk-queue": "hazard",
                "dlq": "dlq", "positions": "position", "health": "health"}


@pytest.fixture(scope="session")
def streets():
    return StreetIndex.from_csv()


class Rec:
    def __init__(self):
        self.out: list[tuple[str, str | None, object]] = []

    def __call__(self, topic, key, value):
        # every record we write must match its schema exactly
        if value is not None:
            name = TOPIC_SCHEMA[topic[len(P):]]
            errs = [e.message for e in V[name].iter_errors(value)]
            assert not errs, (topic, errs, value)
            json.dumps(value, allow_nan=False)   # every produce must be strict JSON
        self.out.append((topic, key, value))

    def on(self, name):
        return [(k, v) for t, k, v in self.out if t == P + name]


@pytest.fixture
def eng(streets):
    rec = Rec()
    e = Engine(Config(), rec, streets=streets, clock=lambda: NOW / 1000)
    e.rec = rec
    return e


_seq = [0]


def fix(vid="VAN-01", ts=T0, lat=LAT, lon=LON, z=0.1, speed=30.0, eid=None, **extra):
    _seq[0] += 1
    r = {"schema_version": 1, "event_id": eid or f"{vid}-{ts}-{_seq[0]:07d}", "vehicle_id": vid, "event_ts_ms": ts,
         "lat": lat, "lon": lon, "speed_kmh": speed, "heading_deg": 90.0, "brake": False, "z_shock_g": z}
    r.update(extra)
    return r


SEV2_Z = 2.16   # base 1.8 g x speed factor 1.2 at 30 km/h


def last_hazard(e, cell=CELL):
    hs = [v for k, v in e.rec.on("hazards") if k == cell]
    return hs[-1] if hs else None


# ---- window / state ---------------------------------------------------------------------------
def test_three_distinct_vans_confirm(eng):
    for i, vid in enumerate(["VAN-01", "VAN-02", "VAN-03"]):
        eng.process(fix(vid, T0 + i * 60_000, z=SEV2_Z))
        h = last_hazard(eng)
        assert h["vans_confirming"] == i + 1 and h["vans_required"] == 3
        assert h["state"] == ("confirmed" if i == 2 else "suspect")
    h = last_hazard(eng)
    assert h["severity"] == 2 and h["street_name"] == "80 Feet Road"
    assert h["expires_at_ms"] == h["last_seen_ms"] + 3_600_000 and h["first_seen_ms"] == T0
    # same record goes to hazards, compacted state and UI; severity >= 2 also to the road desk queue
    for name in ("hazard-state", "hazards-ui", "roaddesk-queue"):
        assert eng.rec.on(name)[-1] == (CELL, h)


def test_same_van_three_times_stays_one_of_three(eng):
    for i in range(3):
        eng.process(fix("VAN-07", T0 + i * 60_000, z=SEV2_Z))
    h = last_hazard(eng)
    assert h["state"] == "suspect" and h["vans_confirming"] == 1


def test_window_is_fifteen_minutes(eng):
    eng.process(fix("VAN-01", T0, z=SEV2_Z))
    eng.process(fix("VAN-02", T0 + 10 * 60_000, z=SEV2_Z))
    eng.process(fix("VAN-03", T0 + 16 * 60_000, z=SEV2_Z))   # VAN-01 left the 15-min window
    h = last_hazard(eng)
    assert h["state"] == "suspect" and h["vans_confirming"] == 2


def test_severity_one_not_routed_to_roaddesk(eng):
    eng.process(fix("VAN-01", T0, z=1.1 * 1.2))
    assert last_hazard(eng)["severity"] == 1
    assert eng.rec.on("roaddesk-queue") == [] and len(eng.rec.on("hazards-ui")) == 1


def test_small_bumps_are_not_shocks(eng):
    for i in range(50):
        eng.process(fix(f"VAN-{i % 5 + 1:02d}", T0 + i * 1000, z=0.4))
    assert eng.rec.on("hazards") == [] and len(eng.rec.on("positions")) == 50


def _edge_points():
    """Two points 20 m apart on either side of a cell edge, east of LAT/LON."""
    step = 2 / (111_320 * 0.974)                       # 2 m of longitude at 13 deg N
    k = 0
    while h3.latlng_to_cell(LAT, LON + k * step, 10) == CELL:
        k += 1
    return (LAT, LON + (k - 6) * step), (LAT, LON + (k + 4) * step)


def test_hit_across_cell_edge_joins_active_cell(eng):
    (alat, alon), (blat, blon) = _edge_points()
    assert h3.latlng_to_cell(blat, blon, 10) != CELL
    eng.process(fix("VAN-01", T0, lat=alat, lon=alon, z=SEV2_Z))
    eng.process(fix("VAN-02", T0 + 1000, lat=blat, lon=blon, z=SEV2_Z))
    eng.process(fix("VAN-03", T0 + 2000, lat=blat, lon=blon, z=SEV2_Z))
    assert last_hazard(eng)["state"] == "confirmed"
    assert {k for k, _ in eng.rec.on("hazards")} == {CELL}


def test_far_neighbour_hit_is_its_own_cell(eng):
    nb = next(iter(h3.grid_ring(CELL, 1)))
    nlat, nlon = h3.cell_to_latlng(nb)               # cell centres are ~120 m apart: beyond the 30 m snap
    eng.process(fix("VAN-01", T0, z=SEV2_Z))
    eng.process(fix("VAN-02", T0 + 1000, lat=nlat, lon=nlon, z=SEV2_Z))
    assert {k for k, _ in eng.rec.on("hazards")} == {CELL, nb}
    assert all(v["state"] == "suspect" for _, v in eng.rec.on("hazards"))


def test_expiry_after_sixty_minutes_event_time(eng):
    for i, vid in enumerate(["VAN-01", "VAN-02", "VAN-03"]):
        eng.process(fix(vid, T0 + i * 1000, z=SEV2_Z))
    last = T0 + 2000
    eng.process(fix("VAN-09", last + 59 * 60_000, lat=12.93, lon=77.62))   # far away, no shock
    assert last_hazard(eng)["state"] == "confirmed"
    eng.process(fix("VAN-09", last + 60 * 60_000, lat=12.93, lon=77.62))
    h = last_hazard(eng)
    assert h["state"] == "expired" and h["event_ts_ms"] == last + 3_600_000 == h["expires_at_ms"]
    # purge an hour later: tombstone on the compacted state topic only
    eng.process(fix("VAN-09", last + 120 * 60_000, lat=12.93, lon=77.62))
    assert eng.rec.on("hazard-state")[-1] == (CELL, None) and CELL not in eng.cells
    # a new hit after expiry starts a fresh suspect cell
    eng.process(fix("VAN-04", last + 121 * 60_000, z=SEV2_Z))
    h = last_hazard(eng)
    assert h["state"] == "suspect" and h["vans_confirming"] == 1 and h["first_seen_ms"] == last + 121 * 60_000


def test_lone_shock_does_not_keep_confirmed_cell_alive(eng):
    for i, vid in enumerate(["VAN-01", "VAN-02", "VAN-03"]):
        eng.process(fix(vid, T0 + i * 1000, z=SEV2_Z))
    last = T0 + 2000
    eng.process(fix("VAN-07", last + 40 * 60_000, z=SEV2_Z))   # one kerb hit 40 min later
    h = last_hazard(eng)
    assert h["state"] == "confirmed" and h["expires_at_ms"] == last + 3_600_000
    eng.process(fix("VAN-09", last + 60 * 60_000, lat=12.93, lon=77.62))
    assert last_hazard(eng)["state"] == "expired"


def test_corroborated_hits_keep_confirmed_cell_alive(eng):
    for i, vid in enumerate(["VAN-01", "VAN-02", "VAN-03"]):
        eng.process(fix(vid, T0 + i * 1000, z=SEV2_Z))
    t = T0 + 40 * 60_000
    eng.process(fix("VAN-07", t, z=SEV2_Z))
    eng.process(fix("VAN-08", t + 60_000, z=SEV2_Z))           # a second van in the window: still a pothole
    h = last_hazard(eng)
    assert h["state"] == "confirmed" and h["expires_at_ms"] == t + 60_000 + 3_600_000
    eng.process(fix("VAN-09", T0 + 70 * 60_000, lat=12.93, lon=77.62))
    assert last_hazard(eng)["state"] == "confirmed"


# ---- dedupe / lateness / DLQ ------------------------------------------------------------------
def test_duplicate_event_id_ignored(eng):
    r = fix("VAN-01", T0, z=SEV2_Z)
    eng.process(r)
    eng.process(dict(r))
    eng.process(json.dumps(r).encode())
    assert eng.counts["dedupe"] == 2 and len(eng.rec.on("hazards")) == 1 and len(eng.rec.on("positions")) == 1
    assert eng.rec.on("dlq") == []


def test_late_within_30s_counted_beyond_goes_to_dlq(eng):
    eng.process(fix("VAN-01", T0 + 20 * 60_000))
    eng.process(fix("VAN-02", T0 + 20 * 60_000 - 20_000, z=SEV2_Z))      # 20 s late: accepted
    assert last_hazard(eng)["vans_confirming"] == 1
    eng.process(fix("VAN-03", T0 + 20 * 60_000 - 31_000, z=SEV2_Z))      # 31 s late
    eng.process(fix("VAN-04", T0, z=SEV2_Z))                               # 20 min late
    d = eng.rec.on("dlq")
    assert [v["reason"] for _, v in d] == ["late", "late"]
    assert d[0][1]["stage"] == "hazardmesh-engine" and d[0][1]["source_topic"] == P + "raw-telemetry"
    assert last_hazard(eng)["vans_confirming"] == 1 and eng.counts["late"] == 2


@pytest.mark.parametrize("bad,reason", [
    (fix(speed=212.0), "bad_speed"),
    (fix(speed=-1.0), "bad_speed"),
    ({k: v for k, v in fix().items() if k != "event_ts_ms"}, "missing_field"),
    ({k: v for k, v in fix().items() if k != "vehicle_id"}, "missing_field"),
    (fix(lat=13.20, lon=77.40), "out_of_box"),
    (fix(lat="12.95"), "bad_type"),
    ('{"vehicle_id": "VAN-01", "lat": 12.9', "bad_json"),
    ("[1, 2]", "bad_json"),
])
def test_bad_input_goes_to_dlq(eng, bad, reason):
    eng.process(json.dumps(bad) if isinstance(bad, dict) else bad)
    d = eng.rec.on("dlq")
    assert len(d) == 1 and d[0][1]["reason"] == reason
    assert eng.rec.on("positions") == [] and eng.counts["dlq"] == 1
    # the pipeline keeps flowing after a bad record
    eng.process(fix())
    assert len(eng.rec.on("positions")) == 1


def test_future_event_time_goes_to_dlq_and_keeps_watermark(eng):
    eng.process(fix("VAN-09", NOW + 6 * 60_000, z=SEV2_Z))             # 6 min ahead of the wall clock
    d = eng.rec.on("dlq")
    assert [v["reason"] for _, v in d] == ["future_ts"] and eng.max_ts is None
    eng.process(fix("VAN-08", NOW + 4 * 60_000, lat=12.93, lon=77.62))  # 4 min ahead: inside the skew, accepted
    for i, vid in enumerate(["VAN-01", "VAN-02", "VAN-03"]):            # normal records still confirm
        eng.process(fix(vid, NOW + 4 * 60_000 - 10_000 + i * 1000, z=SEV2_Z))
    assert last_hazard(eng)["state"] == "confirmed" and len(eng.rec.on("dlq")) == 1


def test_early_record_inside_skew_does_not_make_on_time_traffic_late(eng):
    eng.process(fix("VAN-09", NOW + 4 * 60_000, lat=12.93, lon=77.62))  # 4 min early: accepted
    assert eng.rec.on("dlq") == [] and len(eng.rec.on("positions")) == 1 and eng.max_ts == NOW
    for i, vid in enumerate(["VAN-01", "VAN-02", "VAN-03"]):            # on time, right after it
        eng.process(fix(vid, NOW - 5_000 + i * 1000, z=SEV2_Z))
    assert eng.rec.on("dlq") == [] and eng.counts["late"] == 0
    assert last_hazard(eng)["state"] == "confirmed"


def test_far_future_record_cannot_expire_everything(streets):
    rec = Rec()
    e = Engine(Config(), rec, streets=streets, clock=lambda: (T0 + 60_000) / 1000)
    for i, vid in enumerate(["VAN-01", "VAN-02", "VAN-03"]):
        e.process(fix(vid, T0 + i * 1000, z=SEV2_Z))
    e.process(fix("VAN-09", T0 + 10 * 365 * 86_400_000))               # ten years ahead
    e.process(fix("VAN-04", T0 + 5000, z=SEV2_Z))
    e.rec = rec
    assert last_hazard(e)["state"] == "confirmed" and last_hazard(e)["vans_confirming"] == 4
    assert [v["reason"] for _, v in rec.on("dlq")] == ["future_ts"]


@pytest.mark.parametrize("raw", [
    '{"schema_version":1,"event_id":"VAN-01-x-0000001","vehicle_id":"VAN-01","event_ts_ms":1780000000000,'
    '"lat":12.95,"lon":77.62,"speed_kmh":NaN,"heading_deg":90.0,"brake":false,"z_shock_g":0.1}',
    '{"schema_version":1,"event_id":"VAN-01-x-0000002","vehicle_id":"VAN-01","event_ts_ms":1780000000000,'
    '"lat":Infinity,"lon":77.62,"speed_kmh":30,"heading_deg":90.0,"brake":false,"z_shock_g":0.1}',
])
def test_nan_and_infinity_text_go_to_dlq(eng, raw):
    eng.process(raw.encode())
    d = eng.rec.on("dlq")
    assert len(d) == 1 and d[0][1]["reason"] == "bad_json" and "non-finite" in d[0][1]["detail"]
    assert eng.rec.on("positions") == []


@pytest.mark.parametrize("field,val", [("speed_kmh", float("nan")), ("lat", float("inf")),
                                       ("heading_deg", float("nan")), ("z_shock_g", float("-inf"))])
def test_non_finite_numbers_in_objects_go_to_dlq(eng, field, val):
    eng.process(fix(**{field: val}))
    d = eng.rec.on("dlq")
    assert len(d) == 1 and d[0][1]["reason"] in ("bad_type", "bad_speed") and eng.rec.on("positions") == []


def test_normalise_drops_driver_id(eng):
    eng.process(fix(driver_id="D-123", driver_name="x"))
    assert eng.rec.on("dlq") == []
    k, pos = eng.rec.on("positions")[0]
    assert k == "VAN-01" and "driver_id" not in pos and pos["cell_id"] == CELL


def test_health_counters(eng):
    eng.process(fix("VAN-01", T0, z=SEV2_Z))
    eng.process(fix(speed=500.0))
    eng.emit_health()
    k, h = eng.rec.out[-1][1], eng.rec.out[-1][2]
    assert k == "hazardmesh-engine" and h["dlq_count"] == 1 and h["dlq_last_reason"] == "bad_speed"
    assert h["cells_suspect"] == 1 and {t["topic"] for t in h["topics"]} >= {P + "raw-telemetry", P + "dlq"}


def test_restore_from_state_topic(streets):
    rec = Rec()
    e1 = Engine(Config(), rec, streets=streets, clock=lambda: NOW / 1000)
    for i, vid in enumerate(["VAN-01", "VAN-02"]):
        e1.process(fix(vid, T0 + i * 1000, z=SEV2_Z))
    state = rec.on("hazard-state")[-1][1]
    rec2 = Rec()
    e2 = Engine(Config(), rec2, streets=streets, clock=lambda: NOW / 1000)
    e2.rec = rec2
    e2.restore(state)
    e2.process(fix("VAN-03", T0 + 5000, z=SEV2_Z))
    h = last_hazard(e2)
    assert h["state"] == "confirmed" and h["first_seen_ms"] == T0 and len(rec2.on("hazards")) == 1


def test_cold_start_backlog_is_not_dumped_into_dlq(streets):
    """Restored state is newer than the consumer's first (old) records: those start the watermark."""
    rec = Rec()
    e = Engine(Config(), rec, streets=streets, clock=lambda: NOW / 1000)
    e.rec = rec
    e.restore({"schema_version": 1, "cell_id": "8a61892ed877fff", "state": "suspect", "vans_confirming": 1,
               "vans_required": 3, "severity": 2, "street_name": "", "lat": 12.962, "lon": 77.630,
               "first_seen_ms": NOW - 60_000, "last_seen_ms": NOW - 60_000, "expires_at_ms": NOW + 3_540_000,
               "event_ts_ms": NOW - 60_000})
    e.start_catchup()
    old = NOW - 3 * 3_600_000                                          # backlog three hours old
    for i, vid in enumerate(["VAN-01", "VAN-02", "VAN-03"]):
        e.process(fix(vid, old + i * 1000, z=SEV2_Z))
    e.process(fix("VAN-04", old - 5 * 60_000))                         # slower partition, 5 min behind: kept
    assert rec.on("dlq") == [] and e.counts["late"] == 0 and last_hazard(e)["state"] == "confirmed"
    e.process(fix("VAN-05", old - 20 * 60_000))                        # beyond catch-up lateness: late
    assert [v["reason"] for _, v in rec.on("dlq")] == ["late"]
    e.process(fix("VAN-06", NOW - 1000))                               # live traffic: catch-up ends
    assert e.catchup is False
    e.process(fix("VAN-07", NOW - 40_000))                             # normal 30 s lateness again
    assert [v["reason"] for _, v in rec.on("dlq")] == ["late", "late"]


def test_backlog_hit_already_in_restored_state_is_not_counted_twice(streets):
    rec = Rec()
    e1 = Engine(Config(), rec, streets=streets, clock=lambda: NOW / 1000)
    first = [fix(vid, T0 + i * 1000, z=SEV2_Z) for i, vid in enumerate(["VAN-01", "VAN-02"])]
    for r in first:
        e1.process(r)
    rec2 = Rec()
    e2 = Engine(Config(), rec2, streets=streets, clock=lambda: NOW / 1000)
    e2.rec = rec2
    e2.restore(rec.on("hazard-state")[-1][1])
    e2.start_catchup()
    for r in first:                                                    # the same records, replayed
        e2.process(r)
    assert rec2.on("hazards") == [] and e2.counts["replayed_hits"] == 2


def test_health_window_counts_age_out_lifetime_stays(streets):
    t = {"now": NOW / 1000}
    rec = Rec()
    e = Engine(Config(), rec, streets=streets, clock=lambda: t["now"])
    e.process(fix(speed=500.0))
    r = fix("VAN-01", NOW)
    e.process(r)
    e.process(dict(r))
    e.emit_health()
    h = rec.out[-1][2]
    assert h["dlq_window_count"] == 1 and h["dlq_window_by_reason"] == {"bad_speed": 1}
    assert h["dedupe_window_count"] == 1 and h["window_s"] == 900
    t["now"] += 16 * 60                                                # 16 min later
    e.process(fix("VAN-02", NOW + 16 * 60_000, speed=-1.0))
    e.emit_health()
    h = rec.out[-1][2]
    assert h["dlq_window_count"] == 1 and h["dlq_count"] == 2 and h["dedupe_window_count"] == 0
    assert h["dlq_by_reason"] == {"bad_speed": 2} and h["dedupe_count"] == 1


# ---- Kafka loop with fakes --------------------------------------------------------------------
class FakeMsg:
    def __init__(self, topic, value):
        self._t, self._v = topic, value

    def error(self):
        return None

    def topic(self):
        return self._t

    def value(self):
        return self._v


class FakeConsumer:
    def __init__(self, values):
        self.q = [FakeMsg(P + "raw-telemetry", v) for v in values]
        self.subscribed, self.closed = None, False

    def subscribe(self, topics):
        self.subscribed = topics

    def poll(self, timeout):
        return self.q.pop(0) if self.q else None

    def close(self):
        self.closed = True


class FakeProducer:
    def __init__(self):
        self.out, self.flushed = [], False

    def send(self, topic, key, value):
        self.out.append((topic, key, value))

    def poll(self):
        pass

    def flush(self, timeout=30.0):
        self.flushed = True
        return 0


def test_run_loop_with_fake_consumer_and_producer(streets):
    vals = [json.dumps(fix(v, T0 + i * 1000, z=SEV2_Z)).encode() for i, v in enumerate(["VAN-01", "VAN-02", "VAN-03"])]
    vals += [b"not json"]
    c, p = FakeConsumer(vals), FakeProducer()
    e = Engine(Config(), p.send, streets=streets)
    run(e, c, p, P + "raw-telemetry", health_s=0, max_idle_polls=2)
    assert c.subscribed == [P + "raw-telemetry"] and c.closed and p.flushed
    states = [v["state"] for t, k, v in p.out if t == P + "hazards"]
    assert states == ["suspect", "suspect", "confirmed"]
    assert [v["reason"] for t, k, v in p.out if t == P + "dlq"] == ["bad_json"]


# ---- replay of the simulator -----------------------------------------------------------------
def sim_lines(seed=42, vans=30, minutes=15, **flags):
    sys.path.insert(0, str(ENGINE.parent / "sim"))
    from hazardmesh_sim.kafka_io import StdoutSink
    from hazardmesh_sim.sim import Simulator, parse_args

    argv = ["--dry-run", "--fast", "--vans", str(vans), "--duration", str(minutes * 60), "--seed", str(seed),
            "--start-ms", str(T0)]
    for k, v in flags.items():
        argv += ["--" + k.replace("_", "-"), str(v)]
    buf = io.StringIO()
    Simulator(parse_args(argv), StdoutSink(buf)).run()
    return buf.getvalue().splitlines()


def test_replay_sim_confirms_all_seeded_potholes_no_false_confirmations():
    eng, outs, seeded = replay(sim_lines())
    s = score(eng, seeded)
    assert s["seeded"] == 3 and s["hazards_found"] == 3 and s["false_positives"] == 0, s
    assert s["duplicate_cells"] == 0


def test_replay_with_injected_dup_late_bad_still_clean():
    lines = sim_lines(minutes=5, inject_dup=0.02, inject_late=0.02, inject_bad=0.02)
    eng, outs, seeded = replay(lines)
    reasons = {v["reason"] for t, k, v in outs if t == P + "dlq"}
    assert eng.counts["dedupe"] > 0 and "late" in reasons and len(reasons) >= 4
    assert score(eng, seeded)["false_positives"] == 0


# ---- packaging --------------------------------------------------------------------------------
@pytest.mark.parametrize("vendored,original", [
    ("data/box.json", "data/box.json"), ("data/osm-segments-blr.csv", "data/osm-segments-blr.csv"),
    ("data/raw.json", "schemas/raw.json")])
def test_vendored_files_match_repo(vendored, original):
    assert (ENGINE / vendored).read_bytes() == (REPO / original).read_bytes()


# ---- harsh braking (second hazard type, separate cells) -----------------------------------------
def last_brake(e, cell=CELL):
    hs = [v for k, v in e.rec.on("hazards") if k == "hb:" + cell]
    return hs[-1] if hs else None


def test_three_vans_braking_hard_confirm_a_hotspot(eng):
    for i, vid in enumerate(["VAN-01", "VAN-02", "VAN-03"]):
        eng.process(fix(vid, T0 + i * 60_000, decel_g=0.6))
        h = last_brake(eng)
        assert h["state"] == ("confirmed" if i == 2 else "suspect") and h["vans_required"] == 3
    assert h["type"] == "harsh_braking" and h["severity"] == 1
    assert validator("hazard").is_valid(h)
    # own cells: no pothole record, nothing for the road desk, the state key is prefixed
    assert last_hazard(eng) is None and eng.rec.on("roaddesk-queue") == []
    assert eng.rec.on("hazard-state")[-1] == ("hb:" + CELL, h)
    assert eng.health()["brake_cells_confirmed"] == 1 and eng.health()["cells_confirmed"] == 0


def test_noise_brakes_do_not_confirm(eng):
    # one van braking at the same spot three times, two vans, or brakes outside the window stay suspect
    for i in range(3):
        eng.process(fix("VAN-07", T0 + i * 60_000, decel_g=0.7))
    eng.process(fix("VAN-08", T0 + 200_000, decel_g=0.7))
    assert last_brake(eng)["state"] == "suspect" and last_brake(eng)["vans_confirming"] == 2
    eng.process(fix("VAN-09", T0 + 200_000 + 16 * 60_000, decel_g=0.7))   # 16 min later: the others left the window
    assert last_brake(eng)["state"] == "suspect"


def test_normal_braking_and_old_records_are_ignored(eng):
    eng.process(fix("VAN-01", T0, decel_g=0.3))          # below 0.40 g: ordinary stop
    eng.process(fix("VAN-02", T0 + 1000))                # pre-braking record without decel_g is still valid
    eng.process(fix("VAN-03", T0 + 2000, decel_g=0.9, speed=1.0))   # parking manoeuvre
    assert last_brake(eng) is None and eng.rec.on("dlq") == []


def test_pothole_and_brake_on_same_cell_stay_apart(eng):
    for i, vid in enumerate(["VAN-01", "VAN-02", "VAN-03"]):
        eng.process(fix(vid, T0 + i * 60_000, z=SEV2_Z, decel_g=0.6))
    p, b = last_hazard(eng), last_brake(eng)
    assert "type" not in p and p["severity"] == 2 and b["type"] == "harsh_braking"
    assert {k for k, _ in eng.rec.on("roaddesk-queue")} == {CELL}   # braking never goes to the road desk


def test_brake_restore_and_tombstone(streets):
    rec = Rec()
    e1 = Engine(Config(), rec, streets=streets, clock=lambda: NOW / 1000)
    e1.rec = rec
    for i, vid in enumerate(["VAN-01", "VAN-02"]):
        e1.process(fix(vid, T0 + i * 1000, decel_g=0.6))
    rec2 = Rec()
    e2 = Engine(Config(), rec2, streets=streets, clock=lambda: NOW / 1000)
    e2.rec = rec2
    e2.restore(rec.on("hazard-state")[-1][1])
    assert CELL in e2.brakes and CELL not in e2.cells
    e2.process(fix("VAN-03", T0 + 5000, decel_g=0.6))
    assert last_brake(e2)["state"] == "confirmed"
    e2.process(fix("VAN-04", T0 + 5000 + 2 * 3_600_000 + 60_000, lat=12.99, lon=77.60))   # TTL + purge pass
    assert [v["state"] for k, v in rec2.on("hazards") if k == "hb:" + CELL][-1] == "expired"
    assert all(k.startswith("hb:") for k, v in rec2.on("hazard-state") if v and v.get("type"))


def test_replay_sim_confirms_braking_hotspots():
    from hazardmesh_engine.score import replay, score
    # seed 42: 2 of 3 hotspots see 3 distinct vans in 30 min; seed 7: all 3. Noise never confirms.
    for seed, found in [(42, 2), (7, 3)]:
        eng, _, seeded = replay(sim_lines(seed=seed, minutes=30))
        assert score(eng, seeded)["recall"] == 1.0 and score(eng, seeded)["precision"] == 1.0
        s = score(eng, eng.seeded_brake, eng.brakes)
        assert s["seeded"] == 3 and s["hazards_found"] == found and s["false_positives"] == 0, s
