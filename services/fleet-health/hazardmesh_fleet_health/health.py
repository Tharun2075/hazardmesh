"""HazardMesh fleet-health core (no Kafka here, so it is fully testable).

Reads Condense Data Simulator telemetry (topic <prefix>bg-telemetry, timestamp = epoch SECONDS) and
raises per-vehicle maintenance alerts: low tyre pressure, tyre imbalance on an axle, engine overheating,
low fuel. A rule raises only when its condition held in N of the vehicle's last M readings (default 3 of 3),
and clears after C normal readings in a row (default 3). Bad records go to the dlq with a reason.
Every output goes through one callback: emit(topic, key, value).
"""
from __future__ import annotations

import json
import math
import os
import time
from collections import Counter, OrderedDict, deque
from dataclasses import dataclass
from typing import Callable

SCHEMA_VERSION = 1
STAGE = "hazardmesh-fleet-health"
WHEELS = ("frontLeft", "frontRight", "rearLeft", "rearRight")
RULES = ("low_tyre_pressure", "tyre_imbalance", "engine_overheat", "low_fuel")
MS_CUTOFF = 100_000_000_000   # a timestamp above this is already in milliseconds


@dataclass
class Config:
    prefix: str = "hazardmesh_"
    alerts_topic: str = "vehicle-alerts"  # name after the prefix; the live sandbox uses norm-telemetry (10-topic cap)
    placard_psi: float = 32.0         # cold inflation pressure the tyres should have
    low_tyre_pct: float = 25.0        # FMVSS 138: warn at 25 % or more below placard
    imbalance_psi: float = 3.0        # left/right difference on one axle
    overheat_c: float = 105.0         # coolant above the normal 90-105 C band
    low_fuel_pct: float = 10.0        # typical low-fuel lamp level
    n: int = 3                        # raise when the condition held in n ...
    m: int = 3                        # ... of the last m readings of that vehicle
    clear_n: int = 3                  # clear after this many normal readings in a row
    future_skew_s: int = 300          # reading this far past the wall clock -> dlq future_ts
    max_vehicles: int = 50_000

    @classmethod
    def from_env(cls, env=None) -> "Config":
        e = (env if env is not None else os.environ).get
        cfg = cls(
            prefix=e("TOPIC_PREFIX", "hazardmesh_"),
            alerts_topic=e("FLEET_ALERTS_TOPIC", "vehicle-alerts"),
            placard_psi=float(e("FLEET_PLACARD_PSI", 32)),
            low_tyre_pct=float(e("FLEET_LOW_TYRE_PCT", 25)),
            imbalance_psi=float(e("FLEET_IMBALANCE_PSI", 3)),
            overheat_c=float(e("FLEET_OVERHEAT_C", 105)),
            low_fuel_pct=float(e("FLEET_LOW_FUEL_PCT", 10)),
            n=int(e("FLEET_N", 3)),
            m=int(e("FLEET_M", 3)),
            clear_n=int(e("FLEET_CLEAR_N", 3)),
            future_skew_s=int(e("FLEET_FUTURE_SKEW_S", 300)),
            max_vehicles=int(e("FLEET_MAX_VEHICLES", 50_000)),
        )
        if not 1 <= cfg.n <= cfg.m or cfg.clear_n < 1:
            raise SystemExit("need 1 <= FLEET_N <= FLEET_M and FLEET_CLEAR_N >= 1")
        return cfg

    def t(self, name: str) -> str:
        return self.prefix + name

    @property
    def low_tyre_psi(self) -> float:
        return round(self.placard_psi * (1 - self.low_tyre_pct / 100.0), 2)


class BadRecord(Exception):
    def __init__(self, reason: str, detail: str):
        super().__init__(detail)
        self.reason, self.detail = reason, detail


def _num(rec: dict, path: str, lo: float, hi: float) -> float:
    cur = rec
    for part in path.split("."):
        if not isinstance(cur, dict) or part not in cur:
            raise BadRecord("missing_field", f"{path} missing")
        cur = cur[part]
    if isinstance(cur, bool) or not isinstance(cur, (int, float)) or not math.isfinite(cur):
        raise BadRecord("bad_type", f"{path} is not a finite number")
    if not lo <= cur <= hi:
        raise BadRecord("out_of_range", f"{path}={cur} outside {lo}..{hi}")
    return float(cur)


def parse(rec, now_s: float, future_skew_s: int) -> dict:
    """Checks one bg-telemetry record; returns the fields the rules need or raises BadRecord."""
    if not isinstance(rec, dict):
        raise BadRecord("bad_json", "not a JSON object")
    vid = rec.get("vehicleId")
    if vid is None:
        raise BadRecord("missing_field", "vehicleId missing")
    if not isinstance(vid, str) or not 1 <= len(vid) <= 64:
        raise BadRecord("bad_type", "vehicleId must be a string of 1-64 chars")
    ts = rec.get("timestamp")
    if ts is None:
        raise BadRecord("missing_field", "timestamp missing")
    if isinstance(ts, bool) or not isinstance(ts, (int, float)) or not math.isfinite(ts) or ts <= 0:
        raise BadRecord("bad_type", "timestamp must be epoch seconds")
    ts_s = ts / 1000.0 if ts > MS_CUTOFF else float(ts)   # tolerate milliseconds, store seconds
    if ts_s > now_s + future_skew_s:
        raise BadRecord("future_ts", f"timestamp {int(ts_s - now_s)} s ahead of the wall clock")
    out = {"vehicle_id": vid, "ts_s": ts_s,
           "fuel": _num(rec, "fuelLevel", 0, 100),
           "temp": _num(rec, "engineTemp", -60, 200),
           "tyres": {w: _num(rec, "tirePressure." + w, 0, 150) for w in WHEELS}}
    ign = rec.get("ignition", "on")
    if ign not in ("on", "off"):
        raise BadRecord("bad_type", "ignition must be 'on' or 'off'")
    out["ignition"] = ign
    return out


class RuleState:
    __slots__ = ("window", "active", "normal_run", "since_s")

    def __init__(self, m: int):
        self.window: deque = deque(maxlen=m)
        self.active = False
        self.normal_run = 0
        self.since_s = 0.0


class FleetHealth:
    def __init__(self, cfg: Config, emit: Callable[[str, str | None, dict], None], clock: Callable[[], float] = time.time):
        self.cfg, self.emit, self.clock = cfg, emit, clock
        self.vehicles: OrderedDict[str, dict] = OrderedDict()   # vehicle_id -> {"last_s", rule -> RuleState}
        self.counts = Counter()

    # ---- rules: each returns (abnormal?, value, threshold, unit, detail) or None when the rule does not apply
    def _rules(self, r: dict) -> dict:
        c, ty = self.cfg, r["tyres"]
        low_w = min(WHEELS, key=lambda w: ty[w])
        front, rear = abs(ty["frontLeft"] - ty["frontRight"]), abs(ty["rearLeft"] - ty["rearRight"])
        axle, diff = ("front", front) if front >= rear else ("rear", rear)
        out = {
            "low_tyre_pressure": (ty[low_w] < c.low_tyre_psi, ty[low_w], c.low_tyre_psi, "psi", low_w),
            "tyre_imbalance": (diff > c.imbalance_psi, round(diff, 2), c.imbalance_psi, "psi", axle),
            "low_fuel": (r["fuel"] < c.low_fuel_pct, r["fuel"], c.low_fuel_pct, "pct", ""),
        }
        if r["ignition"] == "on":   # coolant temperature only means something with the engine running
            out["engine_overheat"] = (r["temp"] > c.overheat_c, r["temp"], c.overheat_c, "C", "")
        return out

    def on_record(self, raw, key=None, source_topic: str = "") -> None:
        self.counts["in"] += 1
        try:
            rec = json.loads(raw) if isinstance(raw, (bytes, bytearray, str)) else raw
        except (ValueError, UnicodeDecodeError) as e:
            return self.dlq("bad_json", raw, f"not JSON: {e}", source_topic)
        try:
            r = parse(rec, self.clock(), self.cfg.future_skew_s)
        except BadRecord as e:
            return self.dlq(e.reason, rec, e.detail, source_topic)
        v = self._vehicle(r["vehicle_id"])
        if r["ts_s"] <= v["last_s"]:
            self.counts["stale"] += 1     # duplicate or out of order for this vehicle: ignored, not an error
            return
        v["last_s"] = r["ts_s"]
        self.counts["readings"] += 1
        for rule, (bad, value, thr, unit, where) in self._rules(r).items():
            self._step(r, v[rule], rule, bad, value, thr, unit, where)

    def _vehicle(self, vid: str) -> dict:
        v = self.vehicles.get(vid)
        if v is None:
            v = {"last_s": 0.0, **{rule: RuleState(self.cfg.m) for rule in RULES}}
            self.vehicles[vid] = v
            while len(self.vehicles) > self.cfg.max_vehicles:
                self.vehicles.popitem(last=False)
        else:
            self.vehicles.move_to_end(vid)
        return v

    def _step(self, r, st: RuleState, rule, bad, value, thr, unit, where) -> None:
        st.window.append((bool(bad), r["ts_s"]))
        if bad:
            st.normal_run = 0
            if not st.active and sum(1 for b, _ in st.window if b) >= self.cfg.n:
                st.active = True
                st.since_s = next(ts for b, ts in st.window if b)
                self._alert(r, rule, "raised", value, thr, unit, where, st.since_s)
        else:
            st.normal_run += 1
            if st.active and st.normal_run >= self.cfg.clear_n:
                st.active = False
                st.window.clear()
                self._alert(r, rule, "cleared", value, thr, unit, where, st.since_s)

    def _alert(self, r, rule, state, value, thr, unit, where, since_s) -> None:
        self.counts[f"{state}_{rule}"] += 1
        self.counts[state] += 1
        vid, ts_ms = r["vehicle_id"], int(round(r["ts_s"] * 1000))
        if state == "cleared":
            msg = "Back to normal: " + {
                "low_tyre_pressure": f"tyre {where} at {value:.1f} psi (limit {thr:.1f} psi)",
                "tyre_imbalance": f"{where} axle tyres differ by {value:.1f} psi (limit {thr:.1f} psi)",
                "engine_overheat": f"engine temperature {value:.0f} C (limit {thr:.0f} C)",
                "low_fuel": f"fuel at {value:.1f} % (limit {thr:.0f} %)",
            }[rule]
        else:
            msg = {
                "low_tyre_pressure": f"Tyre {where} at {value:.1f} psi, under {thr:.1f} psi",
                "tyre_imbalance": f"{where.capitalize()} axle tyres differ by {value:.1f} psi (limit {thr:.1f})",
                "engine_overheat": f"Engine temperature {value:.0f} C, above {thr:.0f} C",
                "low_fuel": f"Fuel at {value:.1f} %, under {thr:.0f} %",
            }[rule]
        alert = {
            "schema_version": SCHEMA_VERSION, "alert_id": f"{vid}-{rule}-{ts_ms}", "vehicle_id": vid,
            "rule": rule, "state": state, "severity": 1 if state == "cleared" else (3 if rule == "engine_overheat" else 2),
            "value": round(float(value), 2), "threshold": float(thr), "unit": unit, "readings": self.cfg.n,
            "window": self.cfg.m, "since_ts_ms": int(round(since_s * 1000)), "event_ts_ms": ts_ms,
            "emitted_ms": int(self.clock() * 1000), "message": msg,
        }
        if where:
            alert["where"] = where
        self.emit(self.cfg.t(self.cfg.alerts_topic), vid, alert)

    def dlq(self, reason: str, original, detail: str, source_topic: str = "") -> None:
        self.counts["dlq"] += 1
        self.counts["dlq_" + reason] += 1
        if isinstance(original, (bytes, bytearray)):
            original = original.decode("utf-8", "replace")
        if isinstance(original, str):
            original = original[:2000]
        elif not isinstance(original, dict):
            original = repr(original)[:2000]
        try:
            json.dumps(original, allow_nan=False)
        except (TypeError, ValueError):
            original = repr(original)[:2000]
        self.emit(self.cfg.t("dlq"), None, {
            "schema_version": SCHEMA_VERSION, "event_id": None, "reason": reason, "detail": detail[:500],
            "stage": STAGE, "source_topic": source_topic or self.cfg.t("bg-telemetry"),
            "dlq_ts_ms": int(self.clock() * 1000), "original": original})
