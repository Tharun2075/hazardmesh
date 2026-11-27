#!/usr/bin/env python3
"""Accuracy of the LIVE pipeline against the simulator's ground truth topic (PLAN E8).

  python tools/score.py --minutes 15 [--json] [--ring 1]

Reads <prefix>truth (hazard_seeded, hazard_hit) and <prefix>hazards from Kafka (env KAFKA_BOOTSTRAP, KAFKA_USER,
KAFKA_PASSWORD, TOPIC_PREFIX; password never printed) and scores the last N minutes of event time:

  confirmed cell   a cell with a `confirmed` record in the window (cells of our own e2e tests, listed in
                   proof/e2e-cells.jsonl, are left out: they are injected, not simulated)
  true positive    a confirmed cell within H3 ring <= --ring of a seeded pothole (same rule as the engine scorer)
  false positive   a confirmed cell that matches no seeded pothole
  in scope         seeded potholes that were seeded or hit by a van inside the window
  false negative   in-scope pothole with no confirmed cell
  confirmable      in-scope pothole that >= 3 distinct vans really hit within 15 min of each other (truth hits):
                   recall below 1 on the fleet side (too few vans) is separated from engine misses.

false_alarm_rate = FP / (TP + FP)      recall = found / in scope      recall_confirmable = found / confirmable
"""
from __future__ import annotations

import argparse
import json
import os
import pathlib
import sys
import time

import h3

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "tools"))
import kafka_tool as kt  # noqa: E402  (REUSE: read_range)

SPAN_MS = 15 * 60_000


def near_registry(cell: str, lat: float, lon: float, reg: list[dict]) -> bool:
    for o in reg:
        if o["cell_id"] == cell:
            return True
        if abs(o["lat"] - lat) < 0.0012 and abs(o["lon"] - lon) < 0.0012:   # ~130 m: the engine snaps hits to a street
            return True
    return False


def confirmable(hits: list[tuple[int, str]]) -> bool:
    hits = sorted(hits)
    for i, (t0, _v) in enumerate(hits):
        if len({v for t, v in hits[i:] if t - t0 <= SPAN_MS}) >= 3:
            return True
    return False


def score(minutes: float, ring: int, now_ms: int | None = None, truth=None, hazards=None, reg=None) -> dict:
    now = now_ms or int(time.time() * 1000)
    since = now - int(minutes * 60_000)
    if truth is None:
        truth = [r["value"] for r in kt.read_range("truth", group="e2e_score_truth") if isinstance(r["value"], dict)]
    if hazards is None:
        hazards = [r["value"] for r in kt.read_range("hazards", since_ms=since, group="e2e_score_hazards")
                   if isinstance(r["value"], dict)]
    reg = reg or []
    seeded, hits = {}, {}
    false_shocks = 0
    for t in truth:
        k = t.get("kind")
        if k == "hazard_seeded":
            seeded[t["hazard_id"]] = t
        elif k == "hazard_hit" and t.get("event_ts_ms", 0) >= since and t.get("vehicle_id"):
            hits.setdefault(t["hazard_id"], []).append((t["event_ts_ms"], t["vehicle_id"]))
        elif k == "false_shock" and t.get("event_ts_ms", 0) >= since:
            false_shocks += 1
    in_scope = {h: s for h, s in seeded.items() if s.get("event_ts_ms", 0) >= since or h in hits}
    conf_ok = {h for h in in_scope if confirmable(hits.get(h, []))}
    confirmed: dict[str, dict] = {}
    skipped = 0
    for h in hazards:
        if h.get("state") == "confirmed" and h.get("event_ts_ms", 0) >= since:
            if near_registry(h["cell_id"], h["lat"], h["lon"], reg):
                skipped += 1
                continue
            confirmed[h["cell_id"]] = h
    found, fp, fp_cells = set(), 0, []
    for cid in confirmed:
        m = []
        for hid, s in in_scope.items():
            try:
                if h3.grid_distance(cid, s["cell_id"]) <= ring:
                    m.append(hid)
            except Exception:  # noqa: BLE001 (cells too far apart for grid_distance)
                pass
        if m:
            found.update(m)
        else:
            fp += 1
            fp_cells.append(cid)
    tp = len(confirmed) - fp
    fn = len(in_scope) - len(found)
    return {"window_min": minutes, "ring": ring, "seeded_in_scope": len(in_scope), "confirmable": len(conf_ok),
            "confirmed_cells": len(confirmed), "true_positives": tp, "false_positives": fp, "false_negatives": fn,
            "hazards_found": len(found), "duplicate_cells": tp - len(found),
            "false_alarm_rate": round(fp / (tp + fp), 3) if tp + fp else None,
            "recall": round(len(found) / len(in_scope), 3) if in_scope else None,
            "recall_confirmable": round(len(found & conf_ok) / len(conf_ok), 3) if conf_ok else None,
            "random_shocks_in_window": false_shocks, "e2e_cells_left_out": skipped, "fp_cells": fp_cells}


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--minutes", type=float, default=15)
    ap.add_argument("--ring", type=int, default=1, help="H3 grid distance that still counts as the same pothole")
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args()
    reg_file = ROOT / "proof" / "e2e-cells.jsonl"
    reg = [json.loads(ln) for ln in reg_file.read_text().splitlines() if ln.strip()] if reg_file.exists() else []
    r = score(a.minutes, a.ring, reg=reg)
    if a.json:
        print(json.dumps(r))
        return 0
    pct = lambda x: "n/a" if x is None else f"{x * 100:.1f}%"  # noqa: E731
    print(f"window: last {a.minutes:g} min   (UTC {time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime())})")
    print(f"seeded potholes in scope: {r['seeded_in_scope']} (confirmable by truth, >=3 vans in 15 min: {r['confirmable']})")
    print(f"confirmed cells: {r['confirmed_cells']}   TP {r['true_positives']}  FP {r['false_positives']}  FN {r['false_negatives']}"
          f"   (duplicate cells {r['duplicate_cells']}, e2e test cells left out {r['e2e_cells_left_out']})")
    print(f"false-alarm rate: {pct(r['false_alarm_rate'])}")
    print(f"recall: {pct(r['recall'])}   recall of confirmable: {pct(r['recall_confirmable'])}")
    print(f"random shocks (kerbs, bumps) in the window: {r['random_shocks_in_window']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
