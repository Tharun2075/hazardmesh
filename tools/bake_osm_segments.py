#!/usr/bin/env python3
"""Bake an Overpass `out geom` JSON export into data/osm-segments-blr.csv.

Offline step, run once. The runtime never touches OSM: services read the CSV only.

Query used (Overpass QL), box = Koramangala / HSR Layout / Indiranagar, Bengaluru:
  [out:json][timeout:90];
  way["highway"~"^(primary|secondary|tertiary|primary_link|secondary_link)$"]["name"]
     (12.900,77.600,12.990,77.665);
  out geom;

Only named public roads are kept; no landuse or building features are exported.
Data (c) OpenStreetMap contributors, ODbL 1.0.
"""
import csv
import json
import sys

FIELDS = ["way_id", "seq", "node_id", "lat", "lon", "street_name", "highway", "oneway"]


def bake(src: str, dst: str) -> int:
    with open(src, encoding="utf-8") as f:
        elements = json.load(f)["elements"]
    rows = 0
    with open(dst, "w", newline="", encoding="utf-8") as out:
        w = csv.writer(out)
        w.writerow(FIELDS)
        for el in sorted(elements, key=lambda e: e["id"]):
            if el.get("type") != "way":
                continue
            tags = el.get("tags", {})
            oneway = 1 if tags.get("oneway") in ("yes", "1", "true") else 0
            for seq, (nid, pt) in enumerate(zip(el["nodes"], el["geometry"])):
                w.writerow([el["id"], seq, nid, f"{pt['lat']:.6f}", f"{pt['lon']:.6f}",
                            tags.get("name", ""), tags.get("highway", ""), oneway])
                rows += 1
    return rows


if __name__ == "__main__":
    if len(sys.argv) != 3:
        sys.exit("usage: bake_osm_segments.py OVERPASS_JSON OUT_CSV")
    print(f"wrote {bake(sys.argv[1], sys.argv[2])} points")
