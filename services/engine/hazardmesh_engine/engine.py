"""HazardMesh engine core (no Kafka here, so it is fully testable).

Per raw record: normalise -> validate (else DLQ) -> dedupe by event_id -> event-time watermark with
allowed lateness (later -> DLQ reason=late) -> position out -> shock detection -> H3 res-10 cell ->
sliding window of distinct vans per cell -> hazard state (suspect n/3, confirmed at 3, expired after
TTL without a new hit) -> hazards, hazard-state (compacted), hazards-ui, roaddesk-queue (severity >= 2).

Every output goes through one callback: emit(topic, key, value); value None is a tombstone.
"""
from __future__ import annotations

import json
import math
import os
import statistics
import time
from collections import Counter, deque
from dataclasses import dataclass, field
from typing import Callable

import h3
import jsonschema
from cachetools import LRUCache

from .streets import Box, StreetIndex, _dist_m, load_box, load_raw_schema

SCHEMA_VERSION = 1
H3_RES = 10
STAGE = "hazardmesh-engine"
BRAKE = "harsh_braking"
# DLQ reason priority when a record breaks several rules
REASON_ORDER = ["bad_json", "missing_field", "bad_type", "bad_speed", "out_of_box", "future_ts", "late"]
NUMBER_FIELDS = ("event_ts_ms", "lat", "lon", "speed_kmh", "heading_deg", "z_shock_g", "decel_g")
# sim profile (services/sim): spike = SEVERITY_BASE_G[sev] * (0.6 + min(speed, 50) / 50) * noise
SEVERITY_EDGES_G = (1.45, 2.25)   # midpoints between base 1.1 / 1.8 / 2.7 g


@dataclass
class Config:
    prefix: str = "hazardmesh_"
    shock_g: float = 0.45          # normal ride |N(0.12, 0.06)| g stays below; a sev-1 pothole at walking pace still passes
    min_speed_kmh: float = 3.0
    vans_required: int = 3
    refresh_vans: int = 2          # a confirmed cell's TTL restarts only on a hit with this many distinct vans in the window
    window_ms: int = 15 * 60_000
    lateness_ms: int = 30_000
    future_skew_ms: int = 5 * 60_000   # event time this far past the wall clock -> dlq future_ts (watermark guard)
    ttl_ms: int = 60 * 60_000
    purge_ms: int = 60 * 60_000    # expired cells stay visible this long, then a tombstone clears them
    dedupe_size: int = 200_000
    snap_neighbours: bool = True   # a hit near an active cell's first hit counts for that cell (cell edges)
    snap_m: float = 30.0
    # harsh braking (sim: normal |N(0.05, 0.03)| g, hotspot brakes 0.45-0.8 g; 3600 s replays, seeds 42/7:
    # every hotspot reaches 3+ distinct vans in 15 min, noise cells never more than 2 even in 30 min)
    brake_g: float = 0.40
    brake_vans_required: int = 3
    brake_window_ms: int = 15 * 60_000
    health_topic: str = "health"   # "" disables the health record
    health_window_s: int = 15 * 60  # rolling window for the DLQ / dedupe counters in the health record
    catchup_lateness_ms: int = 10 * 60_000   # allowed lateness while a consumer drains an old backlog

    @classmethod
    def from_env(cls, env=None) -> "Config":
        e = (env if env is not None else os.environ).get
        return cls(
            prefix=e("TOPIC_PREFIX", "hazardmesh_"),
            shock_g=float(e("ENGINE_SHOCK_G", 0.45)),
            min_speed_kmh=float(e("ENGINE_MIN_SPEED_KMH", 3.0)),
            vans_required=int(e("ENGINE_VANS_REQUIRED", 3)),
            refresh_vans=int(e("ENGINE_REFRESH_VANS", 2)),
            window_ms=int(float(e("ENGINE_WINDOW_S", 900)) * 1000),
            lateness_ms=int(float(e("ENGINE_LATENESS_S", 30)) * 1000),
            future_skew_ms=int(float(e("ENGINE_FUTURE_SKEW_S", 300)) * 1000),
            ttl_ms=int(float(e("ENGINE_TTL_S", 3600)) * 1000),
            purge_ms=int(float(e("ENGINE_PURGE_S", 3600)) * 1000),
            dedupe_size=int(e("ENGINE_DEDUPE_SIZE", 200_000)),
            snap_neighbours=e("ENGINE_SNAP_NEIGHBOURS", "1") == "1",
            snap_m=float(e("ENGINE_SNAP_M", 30.0)),
            brake_g=float(e("ENGINE_BRAKE_G", 0.40)),
            brake_vans_required=int(e("ENGINE_BRAKE_VANS_REQUIRED", 3)),
            brake_window_ms=int(float(e("ENGINE_BRAKE_WINDOW_S", 900)) * 1000),
            health_topic=e("ENGINE_HEALTH_TOPIC", "health"),
            health_window_s=int(float(e("ENGINE_HEALTH_WINDOW_S", 900))),
            catchup_lateness_ms=int(float(e("ENGINE_CATCHUP_LATENESS_S", 600)) * 1000),
        )

    def t(self, name: str) -> str:
        return self.prefix + name


def _reject_constant(name: str):
    raise ValueError(f"non-finite number {name}")


def loads_strict(text: str):
    """json.loads that refuses NaN / Infinity / -Infinity (Python accepts them by default)."""
    return json.loads(text, parse_constant=_reject_constant)


def finite_only(v):
    """Copy of v with non-finite floats turned into strings, so a DLQ record can always be serialised."""
    if isinstance(v, float) and not math.isfinite(v):
        return repr(v)
    if isinstance(v, dict):
        return {k: finite_only(x) for k, x in v.items()}
    if isinstance(v, list):
        return [finite_only(x) for x in v]
    return v


def severity_estimate(z_g: float, speed_kmh: float) -> float:
    """Undo the speed factor so the estimate is comparable to the base spike per severity."""
    return z_g / (0.6 + min(max(speed_kmh, 0.0), 50.0) / 50.0)


def severity_class(base_g: float) -> int:
    return 1 if base_g < SEVERITY_EDGES_G[0] else 2 if base_g < SEVERITY_EDGES_G[1] else 3


@dataclass
class Cell:
    cell_id: str
    lat: float
    lon: float
    street: str
    first_seen: int
    last_seen: int
    event_ts: int
    hits: deque = field(default_factory=deque)       # (event_ts_ms, vehicle_id, severity estimate)
    confirmed: bool = False
    expired: bool = False
    severity: int = 1
    anchor: tuple = (0.0, 0.0)                       # first hit point (snap reference)

    restored_until: int = -1                         # hits at or before this were in the restored state
    alive_ts: int = 0                                # TTL counts from here: last hit, or last corroborated hit once confirmed
    kind: str = "pothole"                            # "pothole" or "harsh_braking"

    def vans(self) -> int:
        return len({v for _, v, _ in self.hits})


class RollingCounter:
    """Per-minute buckets of a Counter on the wall clock; total() = the last window_s seconds."""

    def __init__(self, window_s: int, clock: Callable[[], float]):
        self.window_s, self.clock = max(int(window_s), 60), clock
        self.buckets: deque = deque()   # (minute, Counter)

    def add(self, key: str, n: int = 1) -> None:
        m = int(self.clock() // 60)
        if not self.buckets or self.buckets[-1][0] != m:
            self.buckets.append((m, Counter()))
            self._trim(m)
        self.buckets[-1][1][key] += n

    def _trim(self, m: int) -> None:
        lo = m - self.window_s // 60 + 1
        while self.buckets and self.buckets[0][0] < lo:
            self.buckets.popleft()

    def total(self) -> Counter:
        self._trim(int(self.clock() // 60))
        out = Counter()
        for _, c in self.buckets:
            out.update(c)
        return out


class Engine:
    def __init__(self, cfg: Config, emit: Callable[[str, str | None, object], None],
                 streets: StreetIndex | None = None, box: Box | None = None, schema: dict | None = None,
                 clock: Callable[[], float] = time.time):
        self.cfg, self.emit, self.clock = cfg, emit, clock
        self.streets = streets if streets is not None else StreetIndex.from_csv()
        self.box = box or load_box()
        schema = schema or load_raw_schema()
        self.validator = jsonschema.Draft202012Validator(schema)
        self.fields = list(schema["properties"])
        self.seen: LRUCache = LRUCache(maxsize=cfg.dedupe_size)
        self.cells: dict[str, Cell] = {}
        self.brakes: dict[str, Cell] = {}               # harsh-braking cells, separate from the pothole cells
        self.max_ts: int | None = None
        self._last_sweep = 0
        self.counts = Counter()      # in, dlq, dedupe, late, shocks, positions, hazards
        self.out_counts = Counter()  # per output topic
        self.dlq_last_reason = ""
        self.window = RollingCounter(cfg.health_window_s, self.clock)   # dlq_<reason>, dedupe
        self.catchup = False        # set by start_catchup(): the consumer may first drain an old backlog
        self._health_mark = (self.clock(), Counter())

    # ---- outputs -------------------------------------------------------------------------------
    def _out(self, topic: str, key, value) -> None:
        self.out_counts[topic] += 1
        self.emit(topic, key, value)

    def _now_ms(self) -> int:
        return int(self.clock() * 1000)

    def start_catchup(self) -> None:
        """Called before consuming from Kafka. Until the first record within the allowed lateness of the wall
        clock arrives, the consumer is draining a backlog (old committed offsets, partitions read at different
        speeds): the watermark then starts from those records, not from the restored state, and the allowed
        lateness is catchup_lateness_ms, so a cold start does not dump the backlog into the DLQ."""
        self.catchup = True
        self.max_ts = None   # restored cells keep their times; event time restarts from the stream itself

    def dlq(self, reason: str, original, event_id=None, detail: str = "", source_topic: str = "") -> None:
        self.counts["dlq"] += 1
        self.counts["dlq_" + reason] += 1
        self.window.add("dlq_" + reason)
        self.dlq_last_reason = reason
        self._out(self.cfg.t("dlq"), event_id, {
            "schema_version": SCHEMA_VERSION, "event_id": event_id, "reason": reason, "detail": detail[:500],
            "stage": STAGE, "source_topic": source_topic or self.cfg.t("raw-telemetry"),
            "dlq_ts_ms": self._now_ms(), "original": finite_only(original)})

    # ---- pipeline ------------------------------------------------------------------------------
    def normalise(self, rec: dict) -> dict:
        """Data minimisation: keep schema fields only (vehicle id, no driver id); stamp schema_version."""
        out = {k: rec[k] for k in self.fields if k in rec}
        out["schema_version"] = SCHEMA_VERSION
        return out

    def check(self, rec: dict) -> tuple[str, str] | None:
        found: dict[str, str] = {}
        for err in self.validator.iter_errors(rec):
            where = err.path[0] if err.path else ""
            if err.validator == "required":
                reason = "missing_field"
            elif where == "speed_kmh" and err.validator in ("minimum", "maximum"):
                reason = "bad_speed"
            else:
                reason = "bad_type"
            found.setdefault(reason, err.message[:200] if reason == "missing_field" else f"{err.validator} {where}".strip())
        for k in NUMBER_FIELDS:   # NaN passes every min/max comparison in the schema check
            v = rec.get(k)
            if isinstance(v, float) and not math.isfinite(v):
                found.setdefault("bad_type", f"non-finite {k}")
        if not found and not self.box.contains(rec["lat"], rec["lon"]):
            found["out_of_box"] = "outside the Bengaluru box"
        for r in REASON_ORDER:
            if r in found:
                return r, found[r]
        return None

    def process(self, raw, source_topic: str = "") -> None:
        """One record from <prefix>raw-telemetry (bytes, str or dict)."""
        self.counts["in"] += 1
        if isinstance(raw, (bytes, bytearray)):
            raw = raw.decode("utf-8", errors="replace")
        if isinstance(raw, str):
            try:
                rec = loads_strict(raw)
            except ValueError as e:
                detail = str(e) if str(e).startswith("non-finite") else "not JSON"
                return self.dlq("bad_json", raw[:2000], None, detail, source_topic)
        else:
            rec = raw
        if not isinstance(rec, dict):
            return self.dlq("bad_json", str(raw)[:2000], None, "not a JSON object", source_topic)
        eid = rec.get("event_id") if isinstance(rec.get("event_id"), str) else None
        rec = self.normalise(rec)
        bad = self.check(rec)
        if bad:
            return self.dlq(bad[0], rec, eid, bad[1], source_topic)
        if eid in self.seen:
            self.counts["dedupe"] += 1
            self.window.add("dedupe")
            return
        self.seen[eid] = True
        ts = rec["event_ts_ms"]
        if ts > self._now_ms() + self.cfg.future_skew_ms:
            # one far-future record must not drag the watermark forward (everything after would be "late")
            return self.dlq("future_ts", rec, eid, f"{(ts - self._now_ms()) // 1000} s ahead of the wall clock",
                            source_topic)
        if self.catchup and ts >= self._now_ms() - self.cfg.lateness_ms:
            self.catchup = False           # caught up with live traffic: normal lateness from here on
            self.counts["catchup_done"] += 1
        if self.catchup:
            allowed = max(self.cfg.lateness_ms, self.cfg.catchup_lateness_ms)
            self.counts["catchup"] += 1
        else:
            allowed = self.cfg.lateness_ms
        ref = self.max_ts
        if ref is not None and ts < ref - allowed:
            self.counts["late"] += 1
            return self.dlq("late", rec, eid, f"{(ref - ts) // 1000} s behind the newest event", source_topic)
        # watermark never runs ahead of the wall clock: a record a few minutes early (inside the skew) is
        # accepted but cannot make the on-time traffic after it look late
        clamped = min(ts, self._now_ms())
        self.max_ts = clamped if self.max_ts is None else max(self.max_ts, clamped)
        cell = h3.latlng_to_cell(rec["lat"], rec["lon"], H3_RES)
        self._out(self.cfg.t("positions"), rec["vehicle_id"], {
            "schema_version": SCHEMA_VERSION, "event_id": eid, "vehicle_id": rec["vehicle_id"],
            "lat": rec["lat"], "lon": rec["lon"], "heading_deg": rec["heading_deg"], "speed_kmh": rec["speed_kmh"],
            "cell_id": cell, "event_ts_ms": ts})
        if rec["z_shock_g"] >= self.cfg.shock_g and rec["speed_kmh"] >= self.cfg.min_speed_kmh:
            self.counts["shocks"] += 1
            self.hit(cell, ts, rec["vehicle_id"], severity_estimate(rec["z_shock_g"], rec["speed_kmh"]),
                     rec["lat"], rec["lon"])
        decel = rec.get("decel_g")
        if decel is not None and decel >= self.cfg.brake_g and rec["speed_kmh"] >= self.cfg.min_speed_kmh:
            self.counts["brakes"] += 1
            self.hit(cell, ts, rec["vehicle_id"], 0.0, rec["lat"], rec["lon"], kind=BRAKE)
        if self.max_ts - self._last_sweep >= 1000:
            self.sweep()

    def _store(self, kind: str) -> dict:
        return self.brakes if kind == BRAKE else self.cells

    def _key(self, c: Cell) -> str:
        """Kafka key: potholes keep the bare cell id; braking cells get "hb:" so both can share a cell."""
        return "hb:" + c.cell_id if c.kind == BRAKE else c.cell_id

    def _target_cell(self, cell: str, lat: float | None, lon: float | None, kind: str = "pothole") -> str:
        """A hit within snap_m of an active cell's first hit counts for that cell, even across a cell edge
        (the fix that carries the spike is up to one second of driving past the pothole, plus GPS noise)."""
        if not self.cfg.snap_neighbours or lat is None or lon is None:
            return cell
        best, best_d = cell, self.cfg.snap_m
        for cid in h3.grid_disk(cell, 1):
            c = self._store(kind).get(cid)
            if c is not None and not c.expired:
                d = _dist_m(lat, lon, c.anchor[0], c.anchor[1])
                if d <= best_d:
                    best, best_d = cid, d
        return best

    def hit(self, cell_id: str, ts: int, vid: str, sev_est: float, lat: float | None = None,
            lon: float | None = None, kind: str = "pothole") -> None:
        store = self._store(kind)
        need = self.cfg.brake_vans_required if kind == BRAKE else self.cfg.vans_required
        win = self.cfg.brake_window_ms if kind == BRAKE else self.cfg.window_ms
        cell_id = self._target_cell(cell_id, lat, lon, kind)
        c = store.get(cell_id)
        if c is not None and not c.expired and ts <= c.restored_until:
            self.counts["replayed_hits"] += 1   # a backlog hit the restored state already counts
            return
        if c is None or c.expired:
            c_lat, c_lon = h3.cell_to_latlng(cell_id)   # cell centre for the map; street from the hit point
            c = Cell(cell_id, round(c_lat, 6), round(c_lon, 6), self.streets.lookup(cell_id, lat, lon), ts, ts, ts)
            c.anchor = (lat, lon) if lat is not None else (c_lat, c_lon)
            c.kind = kind
            store[cell_id] = c
        c.hits.append((ts, vid, sev_est))
        c.last_seen = max(c.last_seen, ts)
        c.event_ts = ts
        lo = c.last_seen - win
        c.hits = deque(sorted(h for h in c.hits if h[0] >= lo))
        if c.vans() >= need:
            c.confirmed = True
        # a lone shock on a confirmed cell is noted but does not keep it alive: a real pothole is felt
        # by several vans per window (live seeds: 2+ vans at least every 22 min), a kerb hit once is not
        if not c.confirmed or c.vans() >= self.cfg.refresh_vans:
            c.alive_ts = max(c.alive_ts, ts)
        if kind == BRAKE:
            c.severity = 2 if c.vans() >= 2 * need else 1   # braking: severity = how busy the zone is
        else:
            c.severity = severity_class(statistics.median(h[2] for h in c.hits))
        self.counts["hits" if kind != BRAKE else "brake_hits"] += 1
        self.publish(c)

    def sweep(self) -> None:
        """Event-time expiry (TTL without a new hit) and purge of long-expired cells."""
        if self.max_ts is None:
            return
        self._last_sweep = self.max_ts
        for store in (self.cells, self.brakes):
            self._sweep(store)

    def _sweep(self, store: dict) -> None:
        for cid in list(store):
            c = store[cid]
            exp_at = c.alive_ts + self.cfg.ttl_ms
            if not c.expired and exp_at <= self.max_ts:
                c.expired = True
                c.event_ts = exp_at
                self.publish(c)
            elif c.expired and exp_at + self.cfg.purge_ms <= self.max_ts:
                del store[cid]
                self._out(self.cfg.t("hazard-state"), self._key(c), None)   # tombstone: compaction drops the cell

    def state_of(self, c: Cell) -> str:
        return "expired" if c.expired else "confirmed" if c.confirmed else "suspect"

    def hazard_value(self, c: Cell) -> dict:
        n = c.vans()
        need = self.cfg.brake_vans_required if c.kind == BRAKE else self.cfg.vans_required
        if c.confirmed:
            n = max(n, need)   # confirmed stays confirmed until TTL; never shown below n/n
        v = {"schema_version": SCHEMA_VERSION, "cell_id": c.cell_id, "state": self.state_of(c),
             "vans_confirming": n, "vans_required": need, "severity": c.severity,
             "street_name": c.street, "lat": c.lat, "lon": c.lon, "first_seen_ms": c.first_seen,
             "last_seen_ms": c.last_seen, "expires_at_ms": c.alive_ts + self.cfg.ttl_ms,
             "event_ts_ms": c.event_ts}
        if c.kind == BRAKE:
            v["type"] = BRAKE   # pothole records stay as before (no type = pothole)
        return v

    def publish(self, c: Cell) -> None:
        v = self.hazard_value(c)
        self.counts["hazards"] += 1
        for name in ("hazards", "hazard-state", "hazards-ui"):
            self._out(self.cfg.t(name), self._key(c), v)
        if c.kind != BRAKE and v["severity"] >= 2:   # the road desk fixes surfaces, not junction behaviour
            self._out(self.cfg.t("roaddesk-queue"), c.cell_id, v)

    # ---- restart: rebuild from the compacted state topic ----------------------------------------
    def restore(self, value: dict) -> None:
        cid = value["cell_id"]
        kind = BRAKE if value.get("type") == BRAKE else "pothole"
        c = Cell(cid, value["lat"], value["lon"], value.get("street_name", ""), value["first_seen_ms"],
                 value["last_seen_ms"], value["event_ts_ms"], confirmed=value["state"] == "confirmed",
                 expired=value["state"] == "expired", severity=int(value.get("severity", 1)))
        # van ids are not in the state record: placeholders at last_seen keep n/3 until the window passes them
        c.anchor = (c.lat, c.lon)
        c.kind = kind
        c.restored_until = c.last_seen
        c.alive_ts = min(c.last_seen, int(value.get("expires_at_ms", c.last_seen + self.cfg.ttl_ms)) - self.cfg.ttl_ms)
        base = (SEVERITY_EDGES_G[0] - 0.3, 1.8, 2.7)[c.severity - 1]
        for i in range(int(value.get("vans_confirming", 0))):
            c.hits.append((c.last_seen, f"restored-{i}", base))
        self._store(kind)[cid] = c
        self.max_ts = max(self.max_ts or 0, c.last_seen)

    # ---- health --------------------------------------------------------------------------------
    def health(self) -> dict | None:
        """Counters for the CONTRACT.md topic_health event (the gateway adds the Condense stage counts)."""
        now = self.clock()
        t0, before = self._health_mark
        dt = max(now - t0, 1e-6)
        cur = Counter(self.out_counts)
        cur[self.cfg.t("raw-telemetry")] = self.counts["in"]
        rates = [{"topic": t, "msg_per_s": round((cur[t] - before.get(t, 0)) / dt, 2)} for t in sorted(cur)]
        self._health_mark = (now, cur)
        states = Counter(self.state_of(c) for c in self.cells.values())
        win = self.window.total()
        by_reason = {r: win["dlq_" + r] for r in REASON_ORDER if win["dlq_" + r]}
        life = {r: self.counts["dlq_" + r] for r in REASON_ORDER if self.counts["dlq_" + r]}
        return {"schema_version": SCHEMA_VERSION, "ts_ms": int(now * 1000), "stage": STAGE, "topics": rates,
                "dlq_count": self.counts["dlq"], "dlq_last_reason": self.dlq_last_reason,
                "dedupe_count": self.counts["dedupe"], "window_s": self.window.window_s,
                "dlq_window_count": sum(by_reason.values()), "dlq_window_by_reason": by_reason,
                "dlq_by_reason": life, "dedupe_window_count": win["dedupe"], "late_count": self.counts["late"],
                "in_count": self.counts["in"], "cells_suspect": states["suspect"],
                "cells_confirmed": states["confirmed"], "cells_expired": states["expired"],
                "brake_cells_confirmed": sum(1 for c in self.brakes.values() if self.state_of(c) == "confirmed"),
                "watermark_ms": (self.max_ts - self.cfg.lateness_ms) if self.max_ts is not None else None}

    def emit_health(self) -> None:
        if self.cfg.health_topic:
            self.emit(self.cfg.t(self.cfg.health_topic), STAGE, self.health())
