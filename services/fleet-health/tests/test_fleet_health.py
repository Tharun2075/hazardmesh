import json
import pathlib

import pytest
from jsonschema import Draft202012Validator

from hazardmesh_fleet_health.app import run
from hazardmesh_fleet_health.health import Config, FleetHealth

REPO = pathlib.Path(__file__).resolve().parents[3]
NOW = 1_795_867_200.0   # fixed wall clock, epoch seconds


def schema(name):
    return Draft202012Validator(json.loads((REPO / "schemas" / f"{name}.json").read_text()))


ALERT, DLQ = schema("vehicle-alert"), schema("dlq")


def rec(vid="48213907", ts=NOW, fuel=50.0, temp=90.0, tyres=(32, 32, 32, 32), ignition="on", **extra):
    r = {"vehicleId": vid, "timestamp": ts, "location": {"lat": 12.97, "lon": 77.59}, "speed": 40, "rpm": 2000,
         "fuelLevel": fuel, "engineTemp": temp,
         "tirePressure": dict(zip(("frontLeft", "frontRight", "rearLeft", "rearRight"), tyres)), "ignition": ignition}
    r.update(extra)
    return r


@pytest.fixture
def fh():
    out = []
    f = FleetHealth(Config(), lambda t, k, v: out.append((t, k, v)), clock=lambda: NOW)
    f.out = out
    return f


def feed(f, records):
    for r in records:
        f.on_record(json.dumps(r).encode())


def alerts(f):
    return [v for t, _, v in f.out if t == "hazardmesh_vehicle-alerts"]


def dlqs(f):
    return [v for t, _, v in f.out if t == "hazardmesh_dlq"]


def test_normal_data_gives_no_alert(fh):
    feed(fh, [rec(ts=NOW - 100 + i * 8) for i in range(12)])
    assert fh.out == [] and fh.counts["readings"] == 12


def test_overheat_needs_three_in_a_row(fh):
    feed(fh, [rec(ts=NOW - 30, temp=112), rec(ts=NOW - 20, temp=113)])
    assert alerts(fh) == []
    feed(fh, [rec(ts=NOW - 10, temp=114)])
    (a,) = alerts(fh)
    assert a["rule"] == "engine_overheat" and a["state"] == "raised" and a["severity"] == 3
    assert a["since_ts_ms"] == int((NOW - 30) * 1000) and a["event_ts_ms"] == int((NOW - 10) * 1000)
    assert not list(ALERT.iter_errors(a))


def test_single_spike_never_fires(fh):
    feed(fh, [rec(ts=NOW - 60 + i * 8, temp=115 if i % 2 else 90) for i in range(7)])
    assert alerts(fh) == []


def test_n_of_m_two_of_three():
    out = []
    f = FleetHealth(Config(n=2, m=3), lambda t, k, v: out.append(v), clock=lambda: NOW)
    feed(f, [rec(ts=NOW - 30, fuel=5), rec(ts=NOW - 20, fuel=50), rec(ts=NOW - 10, fuel=6)])
    assert [a["rule"] for a in out] == ["low_fuel"] and out[0]["readings"] == 2 and out[0]["window"] == 3


def test_raised_once_while_active(fh):
    feed(fh, [rec(ts=NOW - 100 + i * 8, fuel=4) for i in range(10)])
    assert [a["state"] for a in alerts(fh)] == ["raised"]


def test_clear_after_three_normal_readings(fh):
    feed(fh, [rec(ts=NOW - 100 + i * 8, fuel=4) for i in range(3)])
    feed(fh, [rec(ts=NOW - 60 + i * 8, fuel=60) for i in range(2)])
    assert [a["state"] for a in alerts(fh)] == ["raised"]
    feed(fh, [rec(ts=NOW - 40, fuel=60)])
    raised, cleared = alerts(fh)
    assert cleared["state"] == "cleared" and cleared["severity"] == 1 and cleared["since_ts_ms"] == raised["since_ts_ms"]
    assert cleared["message"].startswith("Back to normal") and not list(ALERT.iter_errors(cleared))


def test_raises_again_after_clear(fh):
    feed(fh, [rec(ts=NOW - 200 + i * 8, fuel=4 if i < 3 or i >= 6 else 60) for i in range(9)])
    assert [a["state"] for a in alerts(fh)] == ["raised", "cleared", "raised"]


def test_per_vehicle_keying(fh):
    feed(fh, [rec(vid="11111111", ts=NOW - 30, temp=112), rec(vid="22222222", ts=NOW - 25, temp=112),
              rec(vid="11111111", ts=NOW - 20, temp=112), rec(vid="22222222", ts=NOW - 15, temp=90),
              rec(vid="11111111", ts=NOW - 10, temp=112)])
    a = alerts(fh)
    assert [x["vehicle_id"] for x in a] == ["11111111"]
    assert [k for t, k, _ in fh.out] == ["11111111"]   # Kafka key = vehicle_id


def test_seconds_timestamp_becomes_ms(fh):
    feed(fh, [rec(ts=int(NOW) - 30 + i * 10, fuel=3) for i in range(3)])
    (a,) = alerts(fh)
    assert a["event_ts_ms"] == (int(NOW) - 10) * 1000 and a["event_ts_ms"] > 10 ** 12


def test_millisecond_timestamp_tolerated(fh):
    feed(fh, [rec(ts=int((NOW - 30 + i * 10) * 1000), fuel=3) for i in range(3)])
    (a,) = alerts(fh)
    assert a["event_ts_ms"] == int((NOW - 10) * 1000)


def test_stale_and_duplicate_readings_ignored(fh):
    feed(fh, [rec(ts=NOW - 30, temp=112), rec(ts=NOW - 30, temp=112), rec(ts=NOW - 40, temp=112),
              rec(ts=NOW - 20, temp=112)])
    assert alerts(fh) == [] and fh.counts["stale"] == 2


def test_low_tyre_25_percent_below_placard(fh):
    feed(fh, [rec(ts=NOW - 30 + i * 10, tyres=(32, 32, 23.5, 23.0)) for i in range(3)])
    rules = {a["rule"]: a for a in alerts(fh)}
    assert rules["low_tyre_pressure"]["threshold"] == 24.0 and rules["low_tyre_pressure"]["where"] == "rearRight"
    assert "tyre_imbalance" not in rules   # 0.5 psi apart on the rear axle


def test_tyre_imbalance_names_the_axle(fh):
    feed(fh, [rec(ts=NOW - 30 + i * 10, tyres=(30.0, 34.5, 32, 32)) for i in range(3)])
    (a,) = alerts(fh)
    assert a["rule"] == "tyre_imbalance" and a["where"] == "front" and a["value"] == 4.5


def test_overheat_ignored_with_ignition_off(fh):
    feed(fh, [rec(ts=NOW - 30 + i * 10, temp=115, ignition="off") for i in range(3)])
    assert alerts(fh) == []


@pytest.mark.parametrize("raw,reason", [
    (b"{not json", "bad_json"),
    (b"[1, 2]", "bad_json"),
    (json.dumps({k: v for k, v in rec().items() if k != "vehicleId"}).encode(), "missing_field"),
    (json.dumps({k: v for k, v in rec().items() if k != "timestamp"}).encode(), "missing_field"),
    (json.dumps(rec(fuel="low")).encode(), "bad_type"),
    (json.dumps(rec(vid=48213907)).encode(), "bad_type"),
    (json.dumps(rec(ts="2026-11-28")).encode(), "bad_type"),
    (json.dumps(rec(fuel=140)).encode(), "out_of_range"),
    (json.dumps(rec(tyres=(32, 32, 32, -1))).encode(), "out_of_range"),
    (json.dumps(rec(ts=NOW + 3600)).encode(), "future_ts"),
    (json.dumps(rec(ignition="maybe")).encode(), "bad_type"),
])
def test_bad_record_goes_to_dlq(fh, raw, reason):
    fh.on_record(raw)
    (d,) = dlqs(fh)
    assert d["reason"] == reason and d["stage"] == "hazardmesh-fleet-health"
    assert d["source_topic"] == "hazardmesh_bg-telemetry"
    assert not list(DLQ.iter_errors(d)), list(DLQ.iter_errors(d))
    assert alerts(fh) == []


def test_bad_record_does_not_break_the_window(fh):
    feed(fh, [rec(ts=NOW - 30, fuel=3), rec(ts=NOW - 20, fuel=3)])
    fh.on_record(b"garbage")
    feed(fh, [rec(ts=NOW - 10, fuel=3)])
    assert [a["rule"] for a in alerts(fh)] == ["low_fuel"] and len(dlqs(fh)) == 1


def test_lru_bounds_vehicle_memory():
    f = FleetHealth(Config(max_vehicles=3), lambda *a: None, clock=lambda: NOW)
    feed(f, [rec(vid=str(10_000_000 + i), ts=NOW - 10) for i in range(10)])
    assert len(f.vehicles) == 3 and "10000009" in f.vehicles


def test_config_from_env():
    c = Config.from_env({"TOPIC_PREFIX": "x_", "FLEET_N": "2", "FLEET_M": "4", "FLEET_OVERHEAT_C": "110"})
    assert (c.n, c.m, c.overheat_c, c.t("vehicle-alerts"), c.low_tyre_psi) == (2, 4, 110.0, "x_vehicle-alerts", 24.0)
    with pytest.raises(SystemExit):
        Config.from_env({"FLEET_N": "4", "FLEET_M": "3"})


def test_every_alert_on_random_stream_is_schema_valid(fh):
    import random
    rnd = random.Random(7)
    for i in range(600):
        fh.on_record(json.dumps(rec(vid=str(10_000_000 + i % 5), ts=NOW - 6000 + i * 8, fuel=rnd.uniform(0, 100),
                                    temp=rnd.uniform(70, 119),
                                    tyres=[rnd.uniform(30, 35) for _ in range(4)])).encode())
    a = alerts(fh)
    assert a and all(not list(ALERT.iter_errors(x)) for x in a)
    for vid in {x["vehicle_id"] for x in a}:   # per vehicle and rule, raised and cleared alternate
        for rule in {x["rule"] for x in a}:
            states = [x["state"] for x in a if x["vehicle_id"] == vid and x["rule"] == rule]
            assert all(s == ("raised" if j % 2 == 0 else "cleared") for j, s in enumerate(states))


class FakeMsg:
    def __init__(self, value, topic="hazardmesh_bg-telemetry"):
        self._v, self._t = value, topic

    def error(self): return None
    def value(self): return self._v
    def key(self): return None
    def topic(self): return self._t


class FakeConsumer:
    def __init__(self, msgs): self.msgs, self.closed = list(msgs), False
    def poll(self, _t): return self.msgs.pop(0) if self.msgs else None
    def close(self): self.closed = True


class FakeSink:
    def __init__(self): self.sent, self.flushed = [], False
    def send(self, t, k, v): self.sent.append((t, k, v))
    def poll(self): pass
    def flush(self): self.flushed = True; return 0


def test_run_loop_end_to_end():
    sink = FakeSink()
    f = FleetHealth(Config(), sink.send, clock=lambda: NOW)
    msgs = [FakeMsg(json.dumps(rec(ts=NOW - 30 + i * 10, temp=112)).encode()) for i in range(3)] + [FakeMsg(b"x")]
    cons = FakeConsumer(msgs)
    run(f, Config(), cons, sink, max_idle_polls=2)
    assert [t for t, _, _ in sink.sent] == ["hazardmesh_vehicle-alerts", "hazardmesh_dlq"]
    assert cons.closed and sink.flushed


def test_alerts_topic_from_env_routes_alerts():
    c = Config.from_env({"FLEET_ALERTS_TOPIC": "norm-telemetry"})
    assert Config.from_env({}).alerts_topic == "vehicle-alerts"
    out = []
    f = FleetHealth(c, lambda t, k, v: out.append((t, k, v)), clock=lambda: NOW)
    feed(f, [rec(temp=118, ts=NOW - 30 + i) for i in range(3)])
    assert [t for t, _, _ in out] == ["hazardmesh_norm-telemetry"]


@pytest.mark.parametrize("bad, good, text", [
    (dict(temp=112), dict(temp=70), "Back to normal: engine temperature 70 C (limit 105 C)"),
    (dict(fuel=4), dict(fuel=60), "Back to normal: fuel at 60.0 % (limit 10 %)"),
    (dict(tyres=(32, 32, 23.5, 23.0)), dict(tyres=(33, 33, 32.5, 32)), "Back to normal: tyre rearRight at 32.0 psi (limit 24.0 psi)"),
    (dict(tyres=(30.0, 34.5, 32, 32)), dict(tyres=(32, 32.5, 32, 32)), "Back to normal: front axle tyres differ by 0.5 psi (limit 3.0 psi)"),
])
def test_cleared_message_names_value_and_limit(fh, bad, good, text):
    feed(fh, [rec(ts=NOW - 100 + i * 8, **(bad if i < 3 else good)) for i in range(6)])
    raised, cleared = alerts(fh)
    assert raised["state"] == "raised" and cleared["state"] == "cleared"
    assert cleared["message"] == text and "above" not in text and "under" not in text
    assert not list(ALERT.iter_errors(cleared))


def test_group_conf_joins_committing_group():
    from hazardmesh_fleet_health.kafka_io import group_conf
    c = group_conf("hazardmesh_fleet-health", "hazardmesh-fleet-health", env={})
    assert c["group.id"] == "hazardmesh_fleet-health" and c["auto.offset.reset"] == "latest"
    assert c["enable.auto.commit"] is True and c["auto.commit.interval.ms"] == 2000
    assert c["enable.auto.offset.store"] is False   # offsets stored only after processing
    assert group_conf("g", "c", env={"FLEET_GROUP_ID": "other"})["group.id"] == "other"


class StoringConsumer(FakeConsumer):
    def __init__(self, msgs, sink):
        super().__init__(msgs)
        self.sink, self.stored = sink, []
    def store(self, msg): self.stored.append((msg, len(self.sink.sent)))


def test_run_stores_offset_after_each_record_is_processed():
    sink = FakeSink()
    f = FleetHealth(Config(), sink.send, clock=lambda: NOW)
    msgs = [FakeMsg(json.dumps(rec(ts=NOW - 30 + i * 10, temp=112)).encode()) for i in range(3)] + [FakeMsg(b"x")]
    cons = StoringConsumer(msgs, sink)
    run(f, Config(), cons, sink, max_idle_polls=2)
    assert [m for m, _ in cons.stored] == msgs
    assert [n for _, n in cons.stored] == [0, 0, 1, 2]   # alert / dlq sent before the offset is stored
