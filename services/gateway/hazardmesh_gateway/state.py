"""Gateway state: pure logic (no Kafka, no HTTP), so it is fully testable.

ingest(topic, key, value) folds one Kafka record into bounded in-memory state and returns the SSE
events it causes, as (event_name, data) pairs. Event names and fields follow web-draft/CONTRACT.md.
"""
from __future__ import annotations

import json
import math
import os
import threading
import time
from collections import Counter, OrderedDict, deque
from dataclasses import dataclass, field
from typing import Callable

SCHEMA_VERSION = 1
GATEWAY_STAGE = "hazardmesh-gateway"
HAZARD_TOPICS = ("hazard-state", "hazards-ui", "hazards", "roaddesk-queue")
STATE_RANK = {"suspect": 0, "confirmed": 1, "expired": 2}
HAZARD_FIELDS = ("schema_version", "cell_id", "state", "vans_confirming", "vans_required", "severity", "street_name",
                 "lat", "lon", "first_seen_ms", "last_seen_ms", "expires_at_ms", "event_ts_ms", "type")
BRAKE = "harsh_braking"   # second hazard type; its cells are keyed "hb:"+cell_id (same as the engine's state key)
VAN_FIELDS = ("schema_version", "event_id", "vehicle_id", "lat", "lon", "heading_deg", "speed_kmh", "cell_id",
              "event_ts_ms")
ADVISORY_FIELDS = ("schema_version", "vehicle_id", "cell_id", "distance_m", "severity", "message", "event_ts_ms",
                   "valid_until_ms", "type")
ROADDESK_FIELDS = ("schema_version", "cell_id", "street_name", "severity", "state", "vans_confirming",
                   "first_seen_ms", "last_seen_ms")
ALERT_FIELDS = ("schema_version", "alert_id", "vehicle_id", "rule", "state", "severity", "value", "threshold", "unit",
                "where", "readings", "window", "since_ts_ms", "event_ts_ms", "emitted_ms", "message")
ALERT_STATES = ("raised", "cleared")
EARTH_M = 6_371_000.0


@dataclass
class Config:
    prefix: str = "hazardmesh_"
    max_vans: int = 2_000
    van_stale_ms: int = 10 * 60_000
    max_cells: int = 5_000
    purge_ms: int = 60 * 60_000          # an expired cell stays visible this long after expires_at_ms
    max_seeded: int = 1_000
    latency_every_ms: int = 1_000
    stage_fresh_ms: int = 15_000         # a stage with no sign of life for this long is "stale"
    health_fresh_ms: int = 10_000        # engine health older than this is not used
    dlq_window_ms: int = 15 * 60_000     # rolling window of the fallback DLQ counter
    accuracy_match_m: float = 150.0      # ~ H3 res-10 ring 1, as in hazardmesh_engine.score
    accuracy_window_min: int = 15
    # Fleet-health vehicle alerts (schemas/vehicle-alert.json). The live sandbox writes them to norm-telemetry
    # (10-topic cap); the fleet-health code default is vehicle-alerts, so local runs set GATEWAY_ALERTS_TOPIC.
    alerts_topic: str = "norm-telemetry"
    max_alerts: int = 20                 # last N alerts kept for the snapshot
    alerts_window_ms: int = 10 * 60_000  # /health fleet_health.alerts_last_10min
    # Stages the gateway looks for, and the evidence it uses (see stage_states()).
    stages: tuple = ("hazardmesh-sim", "hazardmesh-engine", "hazardmesh-advisor", GATEWAY_STAGE)

    @classmethod
    def from_env(cls, env=None) -> "Config":
        e = (env if env is not None else os.environ).get
        stages = tuple(s.strip() for s in e("GATEWAY_STAGES", ",".join(cls.stages)).split(",") if s.strip())
        return cls(prefix=e("TOPIC_PREFIX", "hazardmesh_"), max_vans=int(e("GATEWAY_MAX_VANS", 2000)),
                   max_cells=int(e("GATEWAY_MAX_CELLS", 5000)), stages=stages,
                   alerts_topic=e("GATEWAY_ALERTS_TOPIC", "norm-telemetry"),
                   stage_fresh_ms=int(float(e("GATEWAY_STAGE_FRESH_S", 15)) * 1000))

    def t(self, name: str) -> str:
        return self.prefix + name


def _num(v) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)


def _int(v) -> bool:
    return isinstance(v, int) and not isinstance(v, bool)


def _reject_constant(name: str):
    raise ValueError(f"non-finite number {name}")


def _parse(value):
    """bytes/str/dict -> dict; None for anything else (NaN / Infinity refused, as in the engine)."""
    if isinstance(value, dict):
        return value
    try:
        obj = json.loads(value, parse_constant=_reject_constant)
    except (ValueError, TypeError, UnicodeDecodeError):
        return None
    return obj if isinstance(obj, dict) else None


def distance_m(lat1, lon1, lat2, lon2) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    a = math.sin((p2 - p1) / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(math.radians(lon2 - lon1) / 2) ** 2
    return 2 * EARTH_M * math.asin(min(1.0, math.sqrt(a)))


@dataclass
class State:
    cfg: Config = field(default_factory=Config)
    clock: Callable[[], float] = time.time

    def __post_init__(self):
        self.lock = threading.RLock()
        self.vans: OrderedDict[str, dict] = OrderedDict()
        self.cells: dict[str, dict] = {}
        self.removed: OrderedDict = OrderedDict()   # cell_id -> last_seen_ms at its tombstone
        self.confirmed_at: dict[str, int] = {}      # cell key -> event_ts_ms of its first confirmed record (civic export)
        self.seeded: OrderedDict[str, tuple] = OrderedDict()   # hazard_id -> (lat, lon)
        self.seeded_brake: OrderedDict[str, tuple] = OrderedDict()   # harsh-braking hotspots, same shape
        self.stage_seen: dict[str, int] = {}
        self.stage_health: dict[str, tuple[int, dict]] = {}    # stage -> (received ms, record)
        self.rx = Counter()                                    # records received per full topic name
        self.dlq_count = 0
        self.dlq_last_reason = ""
        self.dlq_recent: deque = deque(maxlen=20_000)   # (dlq_ts_ms or receive time, reason)
        self.bad = 0
        self._last_latency = 0
        self._rate_mark = (self.clock(), Counter())
        self.last_health: dict | None = None
        self.last_accuracy: dict | None = None
        self.alerts: deque = deque(maxlen=self.cfg.max_alerts)   # newest last
        self.alert_times: deque = deque(maxlen=10_000)           # emitted_ms of recent alerts (10-min count)

    def now_ms(self) -> int:
        return int(self.clock() * 1000)

    # ---- ingest --------------------------------------------------------------------------------
    def ingest(self, topic: str, key, value) -> list[tuple[str, dict]]:
        name = topic[len(self.cfg.prefix):] if topic.startswith(self.cfg.prefix) else topic
        key = key.decode("utf-8", "replace") if isinstance(key, bytes) else key
        with self.lock:
            self.rx[topic] += 1
            if value is None:   # tombstone (engine removes a purged cell from hazard-state)
                return self._remove_cell(key) if name in HAZARD_TOPICS and key else []
            rec = _parse(value)
            if rec is None:
                self.bad += 1
                return []
            if name == "positions":
                return self._on_position(rec)
            if name in HAZARD_TOPICS:
                return self._on_hazard(rec)
            if name == "advisories":
                return self._on_advisory(rec)
            if name == "health":
                return self._on_health(rec)
            if name == "dlq":
                return self._on_dlq(rec)
            if name == "truth":
                return self._on_truth(rec)
            if name == self.cfg.alerts_topic:
                return self._on_alert(rec)
            return []

    def _on_position(self, rec: dict) -> list:
        if not isinstance(rec.get("vehicle_id"), str) or not all(_num(rec.get(k)) for k in ("lat", "lon")) \
                or not _int(rec.get("event_ts_ms")):
            self.bad += 1
            return []
        now = self.now_ms()
        van = {k: rec.get(k) for k in VAN_FIELDS}
        van["schema_version"] = SCHEMA_VERSION
        van["gateway_ts_ms"] = now
        vid = van["vehicle_id"]
        self.vans[vid] = van
        self.vans.move_to_end(vid)
        while len(self.vans) > self.cfg.max_vans:
            self.vans.popitem(last=False)
        # positions are written by the engine from the sim's raw telemetry: both stages are alive
        self.stage_seen["hazardmesh-engine"] = now
        self.stage_seen["hazardmesh-sim"] = now
        events = [("van_position", van)]
        if now - self._last_latency >= self.cfg.latency_every_ms and isinstance(van.get("event_id"), str):
            self._last_latency = now
            events.append(("latency_sample", {"schema_version": SCHEMA_VERSION, "event_id": van["event_id"],
                                              "event_ts_ms": van["event_ts_ms"], "gateway_ts_ms": now}))
        return events

    @staticmethod
    def _order(c: dict) -> tuple:
        return (c["last_seen_ms"], STATE_RANK[c["state"]], c["vans_confirming"], c["event_ts_ms"])

    def _on_hazard(self, rec: dict) -> list:
        ok = (isinstance(rec.get("cell_id"), str) and rec.get("state") in STATE_RANK
              and all(_num(rec.get(k)) for k in ("lat", "lon"))
              and all(_int(rec.get(k)) for k in ("vans_confirming", "severity", "first_seen_ms", "last_seen_ms",
                                                 "expires_at_ms", "event_ts_ms")))
        if not ok:
            self.bad += 1
            return []
        cell = {k: rec.get(k) for k in HAZARD_FIELDS}
        cell["schema_version"] = SCHEMA_VERSION
        cell["street_name"] = cell["street_name"] if isinstance(cell["street_name"], str) else ""
        cell["vans_required"] = cell["vans_required"] if _int(cell["vans_required"]) else 3
        if cell["type"] != BRAKE:
            del cell["type"]                   # pothole records stay exactly as before
        cid = "hb:" + cell["cell_id"] if cell.get("type") == BRAKE else cell["cell_id"]
        gone = self.removed.get(cid)
        if gone is not None:
            if cell["last_seen_ms"] <= gone:   # a copy from another topic landing after the tombstone
                return []
            del self.removed[cid]              # a new hit after the tombstone: the cell is back
        old = self.cells.get(cid)
        if old is not None:
            same = all(old.get(k) == cell.get(k) for k in HAZARD_FIELDS)
            if same or self._order(cell) < self._order(old):   # duplicate from another topic, or older
                return []
        now = self.now_ms()
        cell["gateway_ts_ms"] = now
        self.cells[cid] = cell
        if cell["state"] == "confirmed":
            self.confirmed_at.setdefault(cid, cell["event_ts_ms"])
        self._cap_cells()
        events = [("hazard_cell", cell)]
        if cell["severity"] >= 2 and "type" not in cell:   # road desk gets potholes only
            events.append(("roaddesk_row", self._roaddesk_row(cell)))
        return events

    def _remove_cell(self, cid: str) -> list:
        old = self.cells.pop(cid, None)
        self.confirmed_at.pop(cid, None)
        if old is None:
            return []
        self.removed[cid] = old["last_seen_ms"]
        self.removed.move_to_end(cid)
        while len(self.removed) > self.cfg.max_cells:
            self.removed.popitem(last=False)
        return [("hazard_removed", {"schema_version": SCHEMA_VERSION, "cell_id": cid, "gateway_ts_ms": self.now_ms()})]

    def _cap_cells(self) -> None:
        if len(self.cells) > self.cfg.max_cells:
            for cid in sorted(self.cells, key=lambda c: self.cells[c]["last_seen_ms"])[:len(self.cells) - self.cfg.max_cells]:
                del self.cells[cid]
                self.confirmed_at.pop(cid, None)

    @staticmethod
    def _roaddesk_row(cell: dict) -> dict:
        return {k: cell[k] for k in ROADDESK_FIELDS}

    def _on_advisory(self, rec: dict) -> list:
        if not isinstance(rec.get("vehicle_id"), str) or not isinstance(rec.get("cell_id"), str) \
                or not isinstance(rec.get("message"), str) or not _int(rec.get("event_ts_ms")):
            self.bad += 1
            return []
        self.stage_seen["hazardmesh-advisor"] = self.now_ms()
        adv = {k: rec.get(k) for k in ADVISORY_FIELDS}
        adv["schema_version"] = SCHEMA_VERSION
        if adv["type"] != BRAKE:
            del adv["type"]
        return [("advisory", adv)]

    def _on_health(self, rec: dict) -> list:
        stage = rec.get("stage")
        if not isinstance(stage, str) or not isinstance(rec.get("topics"), list):
            self.bad += 1
            return []
        now = self.now_ms()
        self.stage_seen[stage] = now
        self.stage_health[stage] = (now, rec)
        while len(self.stage_health) > 32:
            self.stage_health.pop(next(iter(self.stage_health)))
        return []

    def _on_dlq(self, rec: dict) -> list:
        self.dlq_count += 1
        r = rec.get("reason")
        self.dlq_last_reason = r if isinstance(r, str) else ""
        ts = rec.get("dlq_ts_ms")   # when the engine wrote it, so a replay of an old DLQ is not "recent"
        self.dlq_recent.append((ts if _int(ts) else self.now_ms(), self.dlq_last_reason))
        return []

    def _dlq_window(self, now: int) -> tuple[int, dict]:
        lo = now - self.cfg.dlq_window_ms
        by = Counter(r for t, r in self.dlq_recent if t >= lo and r)
        return sum(1 for t, _ in self.dlq_recent if t >= lo), dict(by)

    def _on_truth(self, rec: dict) -> list:
        seeded = {"hazard_seeded": self.seeded, "brake_seeded": self.seeded_brake}.get(rec.get("kind"))
        if seeded is not None and isinstance(rec.get("hazard_id"), str) \
                and _num(rec.get("lat")) and _num(rec.get("lon")):
            seeded[rec["hazard_id"]] = (float(rec["lat"]), float(rec["lon"]))
            seeded.move_to_end(rec["hazard_id"])
            while len(seeded) > self.cfg.max_seeded:
                seeded.popitem(last=False)
        return []

    def _on_alert(self, rec: dict) -> list:
        ok = (isinstance(rec.get("vehicle_id"), str) and rec["vehicle_id"] and isinstance(rec.get("rule"), str)
              and rec.get("state") in ALERT_STATES and _num(rec.get("value")) and _num(rec.get("threshold"))
              and _int(rec.get("event_ts_ms")) and isinstance(rec.get("message"), str))
        if not ok:
            self.bad += 1
            return []
        alert = {k: rec.get(k) for k in ALERT_FIELDS if k in rec}
        alert["schema_version"] = SCHEMA_VERSION
        now = self.now_ms()
        alert["gateway_ts_ms"] = now
        # emitted_ms is the fleet-health wall clock, so a replay from the start of the topic is not "recent"
        self.alert_times.append(rec["emitted_ms"] if _int(rec.get("emitted_ms")) else now)
        self.alerts.append(alert)
        return [("vehicle_alert", alert)]

    def fleet_health(self) -> dict:
        with self.lock:
            lo = self.now_ms() - self.cfg.alerts_window_ms
            return {"alerts_last_10min": sum(1 for t in self.alert_times if t >= lo),
                    "last_alert_ts": max(self.alert_times) if self.alert_times else None}

    # ---- periodic ------------------------------------------------------------------------------
    def sweep(self) -> list[tuple[str, dict]]:
        """Bounded memory: drop vans not seen for a while and expired cells past the purge time."""
        with self.lock:
            now = self.now_ms()
            for vid in [v for v, r in self.vans.items() if now - r["gateway_ts_ms"] > self.cfg.van_stale_ms]:
                del self.vans[vid]
            events = []
            for cid in [c for c, r in self.cells.items()
                        if r["state"] == "expired" and now > r["expires_at_ms"] + self.cfg.purge_ms]:
                events += self._remove_cell(cid)
            return events

    def stage_states(self) -> list[dict]:
        """Per stage: running (sign of life within stage_fresh_ms), stale (seen before, not lately),
        unknown (never seen). Evidence: sim + engine = positions arriving; engine/advisor = their
        records on <prefix>health; advisor = advisories; gateway = this process."""
        now = self.now_ms()
        out = []
        for s in self.cfg.stages:
            seen = now if s == GATEWAY_STAGE else self.stage_seen.get(s)
            state = "unknown" if seen is None else "running" if now - seen <= self.cfg.stage_fresh_ms else "stale"
            out.append({"stage": s, "state": state, "last_seen_ms": seen})
        return out

    def topic_health(self) -> dict:
        """CONTRACT topic_health. From the engine's health record when it is fresh, else from what the
        gateway itself receives. Unknown values are null, never invented."""
        with self.lock:
            now_s = self.clock()
            now = int(now_s * 1000)
            t0, rx0 = self._rate_mark
            dt = max(now_s - t0, 1e-3)
            own = {t: round((n - rx0.get(t, 0)) / dt, 2) for t, n in self.rx.items()}
            self._rate_mark = (now_s, Counter(self.rx))
            eng = self.stage_health.get("hazardmesh-engine")
            fresh = eng is not None and now - eng[0] <= self.cfg.health_fresh_ms
            rates: dict[str, float] = {}
            if fresh:
                for t in eng[1]["topics"]:
                    if isinstance(t, dict) and isinstance(t.get("topic"), str) and _num(t.get("msg_per_s")):
                        rates[t["topic"]] = float(t["msg_per_s"])
            for stage, (seen, rec) in self.stage_health.items():   # advisor etc. report their own outputs
                if stage != "hazardmesh-engine" and now - seen <= self.cfg.health_fresh_ms:
                    for t in rec["topics"]:
                        if isinstance(t, dict) and isinstance(t.get("topic"), str) and _num(t.get("msg_per_s")):
                            rates.setdefault(t["topic"], float(t["msg_per_s"]))
            for t, r in own.items():
                rates.setdefault(t, r)
            stages = self.stage_states()
            if fresh:
                e = eng[1]
                dlq_count = e.get("dlq_count") if _int(e.get("dlq_count")) else None
                dlq_last = e.get("dlq_last_reason") if isinstance(e.get("dlq_last_reason"), str) else ""
                dedupe = e.get("dedupe_count") if _int(e.get("dedupe_count")) else None
                dlq_win = e.get("dlq_window_count") if _int(e.get("dlq_window_count")) else None
                by = e.get("dlq_window_by_reason")
                dlq_win_by = {k: v for k, v in by.items() if _int(v)} if isinstance(by, dict) else None
                dedupe_win = e.get("dedupe_window_count") if _int(e.get("dedupe_window_count")) else None
                win_s = e.get("window_s") if _int(e.get("window_s")) else None
            else:
                dlq_count, dlq_last, dedupe = self.dlq_count, self.dlq_last_reason, None
                dlq_win, dlq_win_by = self._dlq_window(now)
                dedupe_win, win_s = None, self.cfg.dlq_window_ms // 1000
            h = {"schema_version": SCHEMA_VERSION, "ts_ms": now,
                 "topics": [{"topic": t, "msg_per_s": r} for t, r in sorted(rates.items())],
                 "dlq_count": dlq_count, "dlq_last_reason": dlq_last, "dedupe_count": dedupe,
                 "dlq_window_count": dlq_win, "dlq_window_by_reason": dlq_win_by,
                 "dedupe_window_count": dedupe_win, "window_s": win_s,
                 "stages_running": sum(1 for s in stages if s["state"] == "running"),
                 "stages_total": len(stages),
                 # Kafka cannot tell where a stage runs; the gateway does not guess.
                 "all_stages_on_condense": None,
                 "stages": stages, "source": "engine" if fresh else "gateway"}
            self.last_health = h
            return h

    def accuracy(self) -> dict | None:
        """CONTRACT accuracy_stats vs the sim's seeded hazards (<prefix>truth); None before any truth."""
        with self.lock:
            if not self.seeded:
                return None
            a = {"schema_version": SCHEMA_VERSION, "ts_ms": self.now_ms(), "window_min": self.cfg.accuracy_window_min,
                 **self._score(False, self.seeded)}
            if self.seeded_brake:   # per-type card: top-level fields stay potholes, braking nested
                a["braking"] = self._score(True, self.seeded_brake)
            self.last_accuracy = a
            return a

    def _score(self, brake: bool, seeded: OrderedDict) -> dict:
        confirmed = [c for c in self.cells.values() if c["state"] == "confirmed" and ("type" in c) == brake]
        found, fp = set(), 0
        for c in confirmed:
            m = [h for h, (la, lo) in seeded.items()
                 if distance_m(c["lat"], c["lon"], la, lo) <= self.cfg.accuracy_match_m]
            if m:
                found.update(m)
            else:
                fp += 1
        tp = len(confirmed) - fp
        fn = len(seeded) - len(found)
        return {"true_positives": tp, "false_positives": fp, "false_negatives": fn,
                "false_alarm_rate": round(fp / (tp + fp), 3) if tp + fp else 0.0,
                "recall": round(len(found) / len(seeded), 3)}

    def snapshot(self) -> dict:
        with self.lock:
            cells = sorted(self.cells.values(), key=lambda c: c["last_seen_ms"])
            return {"schema_version": SCHEMA_VERSION, "server_ts_ms": self.now_ms(),
                    "vans": list(self.vans.values()), "hazards": cells,
                    "roaddesk": [self._roaddesk_row(c) for c in cells if c["severity"] >= 2 and "type" not in c],
                    "health": self.last_health, "accuracy": self.last_accuracy,
                    "alerts": sorted(self.alerts, key=lambda a: a.get("emitted_ms") or a["gateway_ts_ms"])}
