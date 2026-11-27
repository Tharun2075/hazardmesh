"""Road graph from the prebaked OpenStreetMap CSV (ODbL). No geometry libraries at runtime."""
from __future__ import annotations

import csv
import heapq
import json
import math
import os
import pathlib
import random
from dataclasses import dataclass, field

R_EARTH_M = 6_371_000.0
HERE = pathlib.Path(__file__).resolve().parent


def haversine_m(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = p2 - p1, math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * R_EARTH_M * math.asin(math.sqrt(a))


def bearing_deg(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dl = math.radians(lon2 - lon1)
    x = math.sin(dl) * math.cos(p2)
    y = math.cos(p1) * math.sin(p2) - math.sin(p1) * math.cos(p2) * math.cos(dl)
    return (math.degrees(math.atan2(x, y)) + 360.0) % 360.0


def _find(name: str, env: str) -> pathlib.Path:
    cands = [os.environ.get(env, ""), HERE.parent / "data" / name]
    cands += [up / "data" / name for up in HERE.parents[1:3]]   # repo root when run from a checkout
    for c in cands:
        if c and pathlib.Path(c).is_file():
            return pathlib.Path(c)
    raise FileNotFoundError(f"{name} not found (set {env})")


@dataclass
class Node:
    id: int
    lat: float
    lon: float
    out: list = field(default_factory=list)  # list of (to_node_id, length_m, street_name)


@dataclass
class Box:
    min_lat: float
    max_lat: float
    min_lon: float
    max_lon: float

    def contains(self, lat: float, lon: float) -> bool:
        return self.min_lat <= lat <= self.max_lat and self.min_lon <= lon <= self.max_lon


def load_box() -> Box:
    d = json.loads(_find("box.json", "BOX_JSON").read_text())
    return Box(d["min_lat"], d["max_lat"], d["min_lon"], d["max_lon"])


class RoadGraph:
    def __init__(self, csv_path: str | os.PathLike | None = None, box: Box | None = None):
        self.box = box or load_box()
        path = pathlib.Path(csv_path) if csv_path else _find("osm-segments-blr.csv", "ROADS_CSV")
        self.nodes: dict[int, Node] = {}
        ways: dict[int, list] = {}
        with open(path, newline="", encoding="utf-8") as f:
            for r in csv.DictReader(f):
                ways.setdefault(int(r["way_id"]), []).append(r)
        for rows in ways.values():
            rows.sort(key=lambda r: int(r["seq"]))
            oneway = rows[0]["oneway"] == "1"
            name = rows[0]["street_name"]
            prev = None
            for r in rows:
                lat, lon, nid = float(r["lat"]), float(r["lon"]), int(r["node_id"])
                if not self.box.contains(lat, lon):
                    prev = None
                    continue
                self.nodes.setdefault(nid, Node(nid, lat, lon))
                if prev is not None and prev != nid:
                    a, b = self.nodes[prev], self.nodes[nid]
                    length = haversine_m(a.lat, a.lon, b.lat, b.lon)
                    a.out.append((nid, length, name))
                    if not oneway:
                        b.out.append((prev, length, name))
                prev = nid
        self._keep_largest_scc()
        self.node_ids = sorted(self.nodes)

    def _keep_largest_scc(self) -> None:
        """Keep the largest strongly connected part so every route can always continue."""
        index, low, onstack, stack, comps, counter = {}, {}, set(), [], [], [0]
        for root in self.nodes:
            if root in index:
                continue
            work = [(root, iter(self.nodes[root].out))]
            index[root] = low[root] = counter[0]; counter[0] += 1
            stack.append(root); onstack.add(root)
            while work:
                v, it = work[-1]
                pushed = False
                for w, _, _ in it:
                    if w not in index:
                        index[w] = low[w] = counter[0]; counter[0] += 1
                        stack.append(w); onstack.add(w)
                        work.append((w, iter(self.nodes[w].out)))
                        pushed = True
                        break
                    if w in onstack:
                        low[v] = min(low[v], index[w])
                if pushed:
                    continue
                work.pop()
                if work:
                    low[work[-1][0]] = min(low[work[-1][0]], low[v])
                if low[v] == index[v]:
                    comp = set()
                    while True:
                        w = stack.pop(); onstack.discard(w); comp.add(w)
                        if w == v:
                            break
                    comps.append(comp)
        keep = max(comps, key=len)
        self.nodes = {k: n for k, n in self.nodes.items() if k in keep}
        for n in self.nodes.values():
            n.out = [e for e in n.out if e[0] in keep]

    def shortest_path(self, src: int, dst: int) -> list[int]:
        dist, prev, pq = {src: 0.0}, {}, [(0.0, src)]
        while pq:
            d, u = heapq.heappop(pq)
            if u == dst:
                break
            if d > dist.get(u, math.inf):
                continue
            for v, length, _ in self.nodes[u].out:
                nd = d + length
                if nd < dist.get(v, math.inf):
                    dist[v], prev[v] = nd, u
                    heapq.heappush(pq, (nd, v))
        if dst not in dist:
            return [src]
        path = [dst]
        while path[-1] != src:
            path.append(prev[path[-1]])
        return path[::-1]

    def edge(self, a: int, b: int) -> tuple[float, str]:
        for v, length, name in self.nodes[a].out:
            if v == b:
                return length, name
        raise KeyError((a, b))

    def random_node(self, rng: random.Random) -> int:
        return rng.choice(self.node_ids)

    def street_at(self, node_id: int) -> str:
        outs = self.nodes[node_id].out
        return outs[0][2] if outs else ""
