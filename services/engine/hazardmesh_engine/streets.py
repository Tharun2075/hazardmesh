"""Data files and street-name lookup by H3 cell (prebaked OpenStreetMap table, ODbL). No geometry at runtime."""
from __future__ import annotations

import csv
import json
import math
import os
import pathlib
from collections import defaultdict
from dataclasses import dataclass

import h3

HERE = pathlib.Path(__file__).resolve().parent


def find_data(name: str) -> pathlib.Path:
    """ENGINE_DATA_DIR, then services/engine/data (vendored copy), then the repo's data/ when run from a checkout."""
    cands = []
    if os.environ.get("ENGINE_DATA_DIR"):
        cands.append(pathlib.Path(os.environ["ENGINE_DATA_DIR"]) / name)
    cands += [HERE.parent / "data" / name] + [up / "data" / name for up in HERE.parents[1:3]]
    for c in cands:
        if c.is_file():
            return c
    raise FileNotFoundError(f"{name} not found (set ENGINE_DATA_DIR)")


@dataclass(frozen=True)
class Box:
    min_lat: float
    max_lat: float
    min_lon: float
    max_lon: float

    def contains(self, lat: float, lon: float) -> bool:
        return self.min_lat <= lat <= self.max_lat and self.min_lon <= lon <= self.max_lon


def load_box() -> Box:
    d = json.loads(find_data("box.json").read_text())
    return Box(d["min_lat"], d["max_lat"], d["min_lon"], d["max_lon"])


def load_raw_schema() -> dict:
    return json.loads(find_data("raw.json").read_text())


def _dist_m(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    k = math.cos(math.radians((lat1 + lat2) / 2))
    return math.hypot((lon2 - lon1) * k * 111_320, (lat2 - lat1) * 110_540)


class StreetIndex:
    """Nearest named OSM way to a point, searched in the point's H3 cell and its ring (samples every step_m metres)."""

    def __init__(self, samples: dict[str, list[tuple[float, float, str]]]):
        self.samples = samples

    @classmethod
    def from_csv(cls, path: pathlib.Path | None = None, res: int = 10, step_m: float = 10.0) -> "StreetIndex":
        ways: dict[str, list[tuple[int, float, float, str]]] = defaultdict(list)
        with open(path or find_data("osm-segments-blr.csv"), newline="", encoding="utf-8") as f:
            for r in csv.DictReader(f):
                ways[r["way_id"]].append((int(r["seq"]), float(r["lat"]), float(r["lon"]), r["street_name"].strip()))
        samples: dict[str, list[tuple[float, float, str]]] = defaultdict(list)
        for pts in ways.values():
            pts.sort()
            name = next((p[3] for p in pts if p[3]), "")
            if not name:
                continue
            if len(pts) == 1:
                samples[h3.latlng_to_cell(pts[0][1], pts[0][2], res)].append((pts[0][1], pts[0][2], name))
            for (_, a_lat, a_lon, _), (_, b_lat, b_lon, _) in zip(pts, pts[1:]):
                n = max(1, int(_dist_m(a_lat, a_lon, b_lat, b_lon) / step_m))
                for i in range(n + 1):
                    lat, lon = a_lat + (b_lat - a_lat) * i / n, a_lon + (b_lon - a_lon) * i / n
                    samples[h3.latlng_to_cell(lat, lon, res)].append((lat, lon, name))
        return cls(dict(samples))

    def lookup(self, cell: str, lat: float | None = None, lon: float | None = None) -> str:
        """Name of the nearest sample to (lat, lon), default the cell centre; "" when no named road is near."""
        if lat is None or lon is None:
            lat, lon = h3.cell_to_latlng(cell)
        best, best_d = "", 120.0
        for c in h3.grid_disk(cell, 1):
            for s_lat, s_lon, name in self.samples.get(c, ()):
                d = _dist_m(lat, lon, s_lat, s_lon)
                if d < best_d:
                    best, best_d = name, d
        return best
