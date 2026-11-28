"""HazardMesh simulator: N delivery vans on Bengaluru roads at R Hz, 3 seeded potholes.

Writes raw telemetry to <prefix>raw-telemetry (key = vehicle_id) and ground truth to <prefix>truth
(key = hazard_id). Synthetic data only. Every flag can also be set by env (SIM_<FLAG>), so the same
container runs as a Condense custom input connector or as an external Kafka client.
"""
from __future__ import annotations

import argparse
import logging
import math
import os
import random
import signal
import time
from collections import Counter
from dataclasses import dataclass

import h3

from .kafka_io import KafkaSink, StdoutSink
from .roads import RoadGraph, bearing_deg, haversine_m

log = logging.getLogger("hazardmesh.sim")
H3_RES = 10
HIT_RADIUS_M = 10.0
SEVERITY_BASE_G = {1: 1.1, 2: 1.8, 3: 2.7}
SEEDED_POTHOLES = 3
SEEDED_HOTSPOTS = 3
HOTSPOT_RADIUS_M = 15.0
BRAKE_SEED_SALT = 0xB4A6E   # braking uses its own random streams, so the pothole stream is untouched


@dataclass
class Hotspot:
    hazard_id: str
    node_id: int
    lat: float
    lon: float
    street_name: str
    cell_id: str


@dataclass
class Pothole:
    hazard_id: str
    node_id: int
    lat: float
    lon: float
    severity: int
    street_name: str
    cell_id: str


class Van:
    def __init__(self, vid: str, graph: RoadGraph, rng: random.Random, potholes: list[Pothole], via_p: float):
        self.vid, self.g, self.rng, self.potholes, self.via_p = vid, graph, rng, potholes, via_p
        self.path: list[int] = [graph.random_node(rng)]
        self.i = 0                 # index of the edge start in self.path
        self.along_m = 0.0         # metres along current edge
        self.speed = rng.uniform(15, 35)
        self.cruise = rng.uniform(18, 38)
        self.stop_s = 0
        self.lat, self.lon = graph.nodes[self.path[0]].lat, graph.nodes[self.path[0]].lon
        self.heading = 0.0
        self.brake = False
        self._plan()

    def _plan(self) -> None:
        """Route to a random destination, sometimes via a seeded pothole (vans share busy roads)."""
        start = self.path[self.i] if self.path else self.g.random_node(self.rng)
        legs = [start]
        if self.potholes and self.rng.random() < self.via_p:
            legs.append(self.rng.choice(self.potholes).node_id)
        legs.append(self.g.random_node(self.rng))
        path = [start]
        for a, b in zip(legs, legs[1:]):
            path += self.g.shortest_path(a, b)[1:]
        if len(path) < 2:
            path = [start, self.g.nodes[start].out[0][0]]
        self.path, self.i, self.along_m = path, 0, 0.0

    def step(self, dt: float) -> tuple[tuple[float, float], tuple[float, float]]:
        """Advance dt seconds. Returns (previous point, new point)."""
        prev = (self.lat, self.lon)
        old_speed = self.speed
        if self.stop_s > 0:
            self.stop_s -= dt
            self.speed = 0.0
        else:
            if self.rng.random() < 0.004 * dt:          # traffic signal / delivery stop
                self.stop_s = self.rng.uniform(5, 40)
            target = self.cruise + self.rng.gauss(0, 3)
            self.speed = max(0.0, min(60.0, self.speed + (target - self.speed) * 0.3 + self.rng.gauss(0, 1.5)))
        self.brake = self.speed < old_speed - 3.0
        move = self.speed / 3.6 * dt
        while move > 0:
            a, b = self.path[self.i], self.path[self.i + 1]
            length, _ = self.g.edge(a, b)
            if self.along_m + move < length:
                self.along_m += move
                move = 0
            else:
                move -= length - self.along_m
                self.i += 1
                self.along_m = 0.0
                if self.i >= len(self.path) - 1:
                    self._plan()
        a, b = self.g.nodes[self.path[self.i]], self.g.nodes[self.path[self.i + 1]]
        length, _ = self.g.edge(a.id, b.id)
        f = self.along_m / length if length > 0 else 0.0
        self.lat, self.lon = a.lat + (b.lat - a.lat) * f, a.lon + (b.lon - a.lon) * f
        if length > 0.5:
            self.heading = bearing_deg(a.lat, a.lon, b.lat, b.lon)
        return prev, (self.lat, self.lon)


def seg_point_dist_m(p: tuple[float, float], q: tuple[float, float], x: tuple[float, float]) -> float:
    """Distance from x to segment pq, local equirectangular metres (fine at 10 m scale)."""
    k = math.cos(math.radians(x[0]))
    px, py = (p[1] - x[1]) * k * 111_320, (p[0] - x[0]) * 110_540
    qx, qy = (q[1] - x[1]) * k * 111_320, (q[0] - x[0]) * 110_540
    dx, dy = qx - px, qy - py
    L2 = dx * dx + dy * dy
    t = 0.0 if L2 == 0 else max(0.0, min(1.0, -(px * dx + py * dy) / L2))
    return math.hypot(px + t * dx, py + t * dy)


def pick_potholes(g: RoadGraph, rng: random.Random, n: int) -> list[Pothole]:
    """Seeded potholes on distinct named roads, at least 800 m apart."""
    out: list[Pothole] = []
    names = set()
    for _ in range(10_000):
        if len(out) >= n:
            break
        nid = g.random_node(rng)
        node = g.nodes[nid]
        name = g.street_at(nid)
        if not name or name in names or len(node.out) < 1:
            continue
        if any(haversine_m(node.lat, node.lon, p.lat, p.lon) < 800 for p in out):
            continue
        names.add(name)
        out.append(Pothole(f"PH-{len(out) + 1}", nid, node.lat, node.lon, rng.choice([1, 2, 2, 3]), name,
                           h3.latlng_to_cell(node.lat, node.lon, H3_RES)))
    return out


def pick_hotspots(g: RoadGraph, rng: random.Random, n: int, avoid: list[Pothole], via_p: float,
                  samples: int = 300) -> list[Hotspot]:
    """Seeded harsh-braking hotspots at busy junctions (3+ exits), 800 m from potholes and from each other.
    Busy = most visited on sample routes drawn like the vans' own routes, so the vans' paths (and the pothole
    numbers) stay exactly as before: no detour, only a separate random stream."""
    visits: Counter = Counter()
    for _ in range(samples):
        legs = [g.random_node(rng)]
        if avoid and rng.random() < via_p:
            legs.append(rng.choice(avoid).node_id)
        legs.append(g.random_node(rng))
        for a, b in zip(legs, legs[1:]):
            visits.update(g.shortest_path(a, b))
    out: list[Hotspot] = []
    for nid, _ in visits.most_common():
        if len(out) >= n:
            break
        node = g.nodes[nid]
        if len(node.out) < 3:
            continue
        if any(haversine_m(node.lat, node.lon, p.lat, p.lon) < 800 for p in [*avoid, *out]):
            continue
        out.append(Hotspot(f"HB-{len(out) + 1}", nid, node.lat, node.lon, g.street_at(nid) or "",
                           h3.latlng_to_cell(node.lat, node.lon, H3_RES)))
    return out


def parse_args(argv=None) -> argparse.Namespace:
    e = os.environ.get
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--vans", type=int, default=int(e("SIM_VANS", 30)))
    ap.add_argument("--rate", type=float, default=float(e("SIM_RATE", 1.0)), help="fixes per second per van")
    ap.add_argument("--seed", type=int, default=int(e("SIM_SEED", 42)))
    ap.add_argument("--duration", type=float, default=float(e("SIM_DURATION", 0)), help="seconds; 0 = forever")
    ap.add_argument("--via-pothole", type=float, default=float(e("SIM_VIA_POTHOLE", 0.5)),
                    help="share of trips routed past a seeded pothole")
    ap.add_argument("--false-shock", type=float, default=float(e("SIM_FALSE_SHOCK", 0.0008)),
                    help="chance per fix of a random non-pothole shock (speed bump, kerb)")
    ap.add_argument("--detect", type=float, default=float(e("SIM_DETECT", 0.9)),
                    help="chance a pothole pass produces a shock spike")
    ap.add_argument("--hotspots", type=int, default=int(e("SIM_HOTSPOTS", SEEDED_HOTSPOTS)),
                    help="seeded harsh-braking junctions; 0 = no braking events at all")
    ap.add_argument("--harsh-p", type=float, default=float(e("SIM_HARSH_P", 0.7)),
                    help="chance a hotspot pass produces a harsh brake")
    ap.add_argument("--false-brake", type=float, default=float(e("SIM_FALSE_BRAKE", 0.0005)),
                    help="chance per fix of a random harsh brake away from hotspots (noise)")
    ap.add_argument("--inject-late", type=float, default=float(e("SIM_INJECT_LATE", 0)),
                    help="share of fixes re-sent with event time moved back --late-by-s")
    ap.add_argument("--late-by-s", type=float, default=float(e("SIM_LATE_BY_S", 1200)))
    ap.add_argument("--inject-dup", type=float, default=float(e("SIM_INJECT_DUP", 0)),
                    help="share of fixes sent twice with the same event_id")
    ap.add_argument("--inject-bad", type=float, default=float(e("SIM_INJECT_BAD", 0)),
                    help="share of extra malformed records (DLQ tests)")
    ap.add_argument("--dry-run", action="store_true", default=e("SIM_DRY_RUN") == "1",
                    help="print JSON lines to stdout, no Kafka")
    ap.add_argument("--fast", action="store_true",
                    help="no sleeping: virtual clock that ends just before now (replays, tests)")
    ap.add_argument("--start-ms", type=int, default=None,
                    help="virtual clock start; default with --fast and --duration: now - duration - 60 s")
    ap.add_argument("--prefix", default=e("TOPIC_PREFIX", "hazardmesh_"))
    a = ap.parse_args(argv)
    if a.vans < 1 or a.vans > 200 or a.rate <= 0 or a.rate > 10:
        ap.error("--vans must be 1..200 and --rate 0..10 (fair use: no load tests)")
    return a


FAST_END_MARGIN_MS = 60_000


def fast_start_ms(a: argparse.Namespace, wall_ms: int) -> int:
    """Virtual clock start when --start-ms is not given. Real time: the wall clock. --fast with a duration:
    the run ends FAST_END_MARGIN_MS before the wall clock, so a replay through the engine never carries
    event times ahead of the wall clock (the engine sends those to the DLQ as future_ts)."""
    if a.fast and a.duration:
        return wall_ms - int(a.duration * 1000) - FAST_END_MARGIN_MS
    return wall_ms


class Simulator:
    def __init__(self, a: argparse.Namespace, sink):
        self.a, self.sink = a, sink
        self.rng = random.Random(a.seed)
        self.g = RoadGraph()
        self.potholes = pick_potholes(self.g, self.rng, SEEDED_POTHOLES)
        self.brng = random.Random(a.seed ^ BRAKE_SEED_SALT)
        self.hotspots = pick_hotspots(self.g, self.brng, a.hotspots, self.potholes, a.via_pothole)
        self.vans = [Van(f"VAN-{i + 1:02d}", self.g, self.rng, self.potholes, a.via_pothole) for i in range(a.vans)]
        self.t_raw, self.t_truth = a.prefix + "raw-telemetry", a.prefix + "truth"
        self.seq = 0
        self.stats = {"fixes": 0, "hits": 0, "false_shocks": 0, "late": 0, "dup": 0, "bad": 0,
                      "brake_hits": 0, "false_brakes": 0}
        self.last_hit: dict[tuple[str, str], int] = {}

    def truth(self, kind: str, hid: str, lat: float, lon: float, ts: int, *, severity=None, street="",
              vid=None, event_id=None, cell=None) -> None:
        v = {"schema_version": 1, "kind": kind, "hazard_id": hid,
             "cell_id": cell or h3.latlng_to_cell(lat, lon, H3_RES), "lat": round(lat, 6), "lon": round(lon, 6),
             "street_name": street, "vehicle_id": vid, "event_id": event_id, "event_ts_ms": ts}
        if severity is not None:
            v["severity"] = severity
        self.sink.send(self.t_truth, hid, v)

    def announce(self, ts: int) -> None:
        for p in self.potholes:
            self.truth("hazard_seeded", p.hazard_id, p.lat, p.lon, ts, severity=p.severity,
                       street=p.street_name, cell=p.cell_id)
        for h in self.hotspots:
            self.truth("brake_seeded", h.hazard_id, h.lat, h.lon, ts, street=h.street_name, cell=h.cell_id)

    def tick(self, ts: int, dt: float) -> None:
        r, a = self.rng, self.a
        for van in self.vans:
            prev, cur = van.step(dt)
            self.seq += 1
            eid = f"{van.vid}-{ts}-{self.seq:07d}"
            shock = abs(r.gauss(0.12, 0.06))
            hit = None
            if van.speed > 3:
                for p in self.potholes:
                    if seg_point_dist_m(prev, cur, (p.lat, p.lon)) <= HIT_RADIUS_M:
                        key = (van.vid, p.hazard_id)
                        if ts - self.last_hit.get(key, -10**12) > 30_000:   # one hit per pass
                            self.last_hit[key] = ts
                            if r.random() < a.detect:
                                hit = p
                        break
            if hit:
                speed_f = 0.6 + min(van.speed, 50) / 50
                shock = SEVERITY_BASE_G[hit.severity] * speed_f * r.lognormvariate(0, 0.2)
                van.brake = van.brake or r.random() < 0.5
                self.stats["hits"] += 1
                self.truth("hazard_hit", hit.hazard_id, hit.lat, hit.lon, ts, severity=hit.severity,
                           street=hit.street_name, vid=van.vid, event_id=eid, cell=hit.cell_id)
            elif van.speed > 3 and r.random() < a.false_shock:
                shock = r.uniform(1.0, 2.4)
                self.stats["false_shocks"] += 1
                self.truth("false_shock", f"FS-{self.stats['false_shocks']}", cur[0], cur[1], ts,
                           vid=van.vid, event_id=eid)
            decel = self.braking(van, prev, cur, ts, eid)
            lat = cur[0] + r.gauss(0, 3) / 110_540           # ~3 m GPS noise
            lon = cur[1] + r.gauss(0, 3) / (111_320 * math.cos(math.radians(cur[0])))
            fix = {"schema_version": 1, "event_id": eid, "vehicle_id": van.vid, "event_ts_ms": ts,
                   "lat": round(lat, 6), "lon": round(lon, 6), "speed_kmh": round(van.speed, 1),
                   "heading_deg": round(van.heading, 1) % 360.0, "brake": van.brake,
                   "z_shock_g": round(min(shock, 16.0), 3), "decel_g": round(min(decel, 2.0), 3)}
            self.sink.send(self.t_raw, van.vid, fix)
            self.stats["fixes"] += 1
            if a.inject_dup and r.random() < a.inject_dup:
                self.sink.send(self.t_raw, van.vid, dict(fix))
                self.stats["dup"] += 1
            if a.inject_late and r.random() < a.inject_late:
                late = dict(fix, event_id=eid + "-L", event_ts_ms=ts - int(a.late_by_s * 1000))
                self.sink.send(self.t_raw, van.vid, late)
                self.stats["late"] += 1
            if a.inject_bad and r.random() < a.inject_bad:
                self.sink.send(self.t_raw, van.vid, self.bad_record(fix))
                self.stats["bad"] += 1
        self.sink.poll()

    def braking(self, van: Van, prev, cur, ts: int, eid: str) -> float:
        """Longitudinal deceleration (g) for this fix, from the braking stream only."""
        b, a = self.brng, self.a
        decel = abs(b.gauss(0.05, 0.03)) + (0.12 if van.brake else 0.0)
        if not self.hotspots or van.speed <= 3:
            return decel
        for h in self.hotspots:
            if seg_point_dist_m(prev, cur, (h.lat, h.lon)) <= HOTSPOT_RADIUS_M:
                key = (van.vid, h.hazard_id)
                if ts - self.last_hit.get(key, -10**12) > 60_000:   # one brake per pass
                    self.last_hit[key] = ts
                    if b.random() < a.harsh_p:
                        van.brake = True
                        self.stats["brake_hits"] += 1
                        self.truth("brake_hit", h.hazard_id, h.lat, h.lon, ts, street=h.street_name,
                                   vid=van.vid, event_id=eid, cell=h.cell_id)
                        return b.uniform(0.45, 0.8)
                return decel
        if b.random() < a.false_brake:
            self.stats["false_brakes"] += 1
            self.truth("false_brake", f"FB-{self.stats['false_brakes']}", cur[0], cur[1], ts,
                       vid=van.vid, event_id=eid)
            van.brake = True
            return b.uniform(0.4, 0.7)
        return decel

    def bad_record(self, fix: dict):
        kind = self.rng.choice(["missing_field", "out_of_box", "bad_speed", "bad_type", "bad_json"])
        b = dict(fix, event_id=fix["event_id"] + "-B")
        if kind == "missing_field":
            b.pop(self.rng.choice(["vehicle_id", "event_ts_ms", "lat"]))
        elif kind == "out_of_box":
            b["lat"], b["lon"] = 13.20, 77.40
        elif kind == "bad_speed":
            b["speed_kmh"] = 212.0
        elif kind == "bad_type":
            b["lat"] = str(b["lat"])
        else:
            return '{"vehicle_id": "' + fix["vehicle_id"] + '", "lat": 12.9'   # truncated JSON
        return b

    def run(self) -> dict:
        a = self.a
        dt = 1.0 / a.rate
        now_ms = a.start_ms if a.start_ms is not None else fast_start_ms(a, int(time.time() * 1000))
        t0 = time.monotonic()
        n_ticks = int(a.duration * a.rate) if a.duration else None
        stop = {"flag": False}
        signal.signal(signal.SIGTERM, lambda *_: stop.update(flag=True))
        self.announce(now_ms)
        k = 0
        last_announce, last_log = now_ms, now_ms
        while not stop["flag"] and (n_ticks is None or k < n_ticks):
            if a.fast:
                ts = now_ms + int(k * dt * 1000)
            else:
                target = t0 + k * dt
                delay = target - time.monotonic()
                if delay > 0:
                    time.sleep(delay)
                ts = int(time.time() * 1000)
            self.tick(ts, dt)
            if ts - last_announce >= 300_000:   # re-announce seeded hazards every 5 min
                self.announce(ts)
                last_announce = ts
            if ts - last_log >= 10_000 and not a.dry_run:
                log.info("stats %s sent=%s failed=%s", self.stats, self.sink.sent, self.sink.failed)
                last_log = ts
            k += 1
        left = self.sink.flush()
        out = dict(self.stats, sent=self.sink.sent, failed=self.sink.failed, unflushed=left)
        log.info("done %s", out)
        return out


def main(argv=None) -> int:
    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"),
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    a = parse_args(argv)
    if a.dry_run:
        logging.getLogger().setLevel(logging.WARNING)   # stdout carries data only
    sink = StdoutSink() if a.dry_run else KafkaSink()
    out = Simulator(a, sink).run()
    return 0 if out["failed"] == 0 and out["unflushed"] == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
