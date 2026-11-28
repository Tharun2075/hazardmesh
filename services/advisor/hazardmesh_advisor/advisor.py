"""HazardMesh advisor core (no Kafka here, so it is fully testable).

Stream-table join: van positions x confirmed hazard cells.
A van within `radius_m` of a confirmed cell whose heading points at the cell (within `cone_deg`)
gets one advisory per (van, cell); the same pair is advised again only after `repeat_s`.
Every output goes through one callback: emit(topic, key, value).
"""
from __future__ import annotations

import json
import math
import os
import time
from collections import Counter, OrderedDict
from dataclasses import dataclass
from typing import Callable

SCHEMA_VERSION = 1
STAGE = "hazardmesh-advisor"
EARTH_M = 6_371_000.0


@dataclass
class Config:
    prefix: str = "hazardmesh_"
    radius_m: float = 500.0       # look-ahead distance
    min_m: float = 15.0           # closer than this the van is already on the cell: no advisory
    cone_deg: float = 45.0        # heading must point at the cell within +/- this angle
    valid_s: float = 60.0         # UI hides the advisory after this
    repeat_s: float = 300.0       # same (van, cell) is advised again only after this
    max_cells: int = 10_000
    max_pairs: int = 50_000
    health_topic: str = "health"  # "" disables the health record

    @classmethod
    def from_env(cls, env=None) -> "Config":
        e = (env if env is not None else os.environ).get
        return cls(
            prefix=e("TOPIC_PREFIX", "hazardmesh_"),
            radius_m=float(e("ADVISOR_RADIUS_M", 500)),
            min_m=float(e("ADVISOR_MIN_M", 15)),
            cone_deg=float(e("ADVISOR_CONE_DEG", 45)),
            valid_s=float(e("ADVISOR_VALID_S", 60)),
            repeat_s=float(e("ADVISOR_REPEAT_S", 300)),
            max_cells=int(e("ADVISOR_MAX_CELLS", 10_000)),
            max_pairs=int(e("ADVISOR_MAX_PAIRS", 50_000)),
            health_topic=e("ADVISOR_HEALTH_TOPIC", "health"),
        )

    def t(self, name: str) -> str:
        return self.prefix + name


def distance_m(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = p2 - p1, math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * EARTH_M * math.asin(min(1.0, math.sqrt(a)))


def bearing_deg(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Initial bearing from point 1 to point 2, 0 = north, clockwise, 0..360."""
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dl = math.radians(lon2 - lon1)
    x = math.sin(dl) * math.cos(p2)
    y = math.cos(p1) * math.sin(p2) - math.sin(p1) * math.cos(p2) * math.cos(dl)
    return (math.degrees(math.atan2(x, y)) + 360.0) % 360.0


def angle_diff(a: float, b: float) -> float:
    return abs((a - b + 180.0) % 360.0 - 180.0)


def round50(d: float) -> int:
    return max(50, int(round(d / 50.0)) * 50)


BRAKE = "harsh_braking"


def message(distance: int, kind: str | None = None) -> str:
    if kind == BRAKE:
        return f"Harsh braking zone ahead {distance} m, slow down"
    return f"Hazard ahead {distance} m, slow down"


def _num(v) -> bool:
    return isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)


def parse(value):
    """bytes/str/dict -> dict, or None for a tombstone / anything unusable."""
    if value is None:
        return None
    if isinstance(value, dict):
        return value
    try:
        obj = json.loads(value)
    except (ValueError, TypeError, UnicodeDecodeError):
        return None
    return obj if isinstance(obj, dict) else None


class Advisor:
    def __init__(self, cfg: Config, emit: Callable[[str, str | None, object], None], clock: Callable[[], float] = time.time):
        self.cfg, self.emit, self.clock = cfg, emit, clock
        self.cells: OrderedDict[str, dict] = OrderedDict()   # confirmed, unexpired cells only
        self.pairs: OrderedDict[tuple, int] = OrderedDict()  # (vehicle, cell) -> advise again after (event ms)
        self.counts = Counter()   # positions, hazards, advisories, deduped, bad
        self._rate_mark = (clock(), 0)

    # ---- table side ---------------------------------------------------------------------------
    def on_hazard(self, value, key: str | None = None) -> None:
        rec = parse(value)
        if rec is None:
            if value is None and key:   # tombstone from hazard-state: the cell is gone
                self.cells.pop(key, None)
            elif value is not None:
                self.counts["bad"] += 1
            return
        cid = rec.get("cell_id")
        if not isinstance(cid, str) or not _num(rec.get("lat")) or not _num(rec.get("lon")):
            self.counts["bad"] += 1
            return
        self.counts["hazards"] += 1
        brake = rec.get("type") == BRAKE
        key = "hb:" + cid if brake else cid   # same key as the engine's hazard-state record (tombstones match)
        if rec.get("state") != "confirmed":
            self.cells.pop(key, None)
            return
        sev = rec.get("severity")
        self.cells[key] = {"lat": float(rec["lat"]), "lon": float(rec["lon"]), "cell_id": cid, "brake": brake,
                           "severity": int(sev) if _num(sev) and 1 <= sev <= 3 else 1,
                           "expires_at_ms": int(rec["expires_at_ms"]) if _num(rec.get("expires_at_ms")) else None}
        self.cells.move_to_end(key)
        while len(self.cells) > self.cfg.max_cells:
            self.cells.popitem(last=False)

    # ---- stream side --------------------------------------------------------------------------
    def on_position(self, value) -> dict | None:
        """Returns the advisory it emitted, if any."""
        rec = parse(value)
        if rec is None:
            self.counts["bad"] += 1
            return None
        vid, lat, lon, hdg, ts = (rec.get(k) for k in ("vehicle_id", "lat", "lon", "heading_deg", "event_ts_ms"))
        if not isinstance(vid, str) or not all(_num(x) for x in (lat, lon, hdg, ts)):
            self.counts["bad"] += 1
            return None
        self.counts["positions"] += 1
        ts = int(ts)
        best = None
        for cid, c in self.cells.items():
            if c["expires_at_ms"] is not None and c["expires_at_ms"] <= ts:
                continue
            d = distance_m(lat, lon, c["lat"], c["lon"])
            if d > self.cfg.radius_m or d < self.cfg.min_m:
                continue
            if angle_diff(bearing_deg(lat, lon, c["lat"], c["lon"]), float(hdg)) > self.cfg.cone_deg:
                continue
            again = self.pairs.get((vid, cid))
            if again is not None and ts < again:
                self.counts["deduped"] += 1
                continue
            if best is None or d < best[1]:
                best = (cid, d, c)
        if best is None:
            return None
        cid, d, c = best
        dist = round50(d)
        adv = {"schema_version": SCHEMA_VERSION, "vehicle_id": vid, "cell_id": c["cell_id"], "distance_m": dist,
               "severity": c["severity"], "message": message(dist, BRAKE if c["brake"] else None), "event_ts_ms": ts,
               "valid_until_ms": ts + int(self.cfg.valid_s * 1000)}
        if c["brake"]:
            adv["type"] = BRAKE
        self.pairs[(vid, cid)] = ts + int(self.cfg.repeat_s * 1000)
        self.pairs.move_to_end((vid, cid))
        while len(self.pairs) > self.cfg.max_pairs:
            self.pairs.popitem(last=False)
        self.counts["advisories"] += 1
        self.emit(self.cfg.t("advisories"), vid, adv)
        return adv

    def sweep(self, now_ms: int | None = None) -> None:
        """Drop dedupe pairs whose repeat time has passed and cells past their expiry (bounded memory)."""
        now_ms = int(self.clock() * 1000) if now_ms is None else now_ms
        for k in [k for k, t in self.pairs.items() if t <= now_ms]:
            del self.pairs[k]
        for k in [k for k, c in self.cells.items() if c["expires_at_ms"] is not None and c["expires_at_ms"] <= now_ms]:
            del self.cells[k]

    # ---- health (schemas/health.json, key = stage) ---------------------------------------------
    def health(self) -> dict:
        now = self.clock()
        t0, n0 = self._rate_mark
        n = self.counts["advisories"]
        dt = max(now - t0, 1e-6)
        self._rate_mark = (now, n)
        return {"schema_version": SCHEMA_VERSION, "ts_ms": int(now * 1000), "stage": STAGE,
                "topics": [{"topic": self.cfg.t("advisories"), "msg_per_s": round((n - n0) / dt, 2)}],
                "dlq_count": 0, "dlq_last_reason": "", "dedupe_count": self.counts["deduped"],
                "in_count": self.counts["positions"], "cells_confirmed": len(self.cells)}

    def emit_health(self) -> None:
        if self.cfg.health_topic:
            self.emit(self.cfg.t(self.cfg.health_topic), STAGE, self.health())
