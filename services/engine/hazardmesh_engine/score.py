"""Offline accuracy: replay sim --dry-run lines through the engine and score confirmed cells vs ground truth.

python -m hazardmesh_engine.score SIM_JSONL [SIM_JSONL ...]
A confirmed cell is a true positive when it is a seeded hazard's cell or touches it (H3 ring 1, ~65-130 m:
a hit reported one GPS fix after the pothole can land in the next cell).
"""
from __future__ import annotations

import dataclasses
import json
import sys

import h3

from .app import run_stdin
from .engine import Config, Engine
from .streets import StreetIndex

_STREETS: StreetIndex | None = None


def replay(lines, cfg: Config | None = None):
    global _STREETS
    cfg = cfg or dataclasses.replace(Config.from_env(), health_topic="")  # same env knobs as --stdin
    _STREETS = _STREETS or StreetIndex.from_csv()
    lines = list(lines)
    outs: list[tuple[str, str, object]] = []
    eng = Engine(cfg, lambda t, k, v: outs.append((t, k, v)), streets=_STREETS)
    run_stdin(eng, cfg, lines)
    eng.seeded_brake = seeded_of(lines, cfg, "brake_seeded")
    return eng, outs, seeded_of(lines, cfg, "hazard_seeded")


def seeded_of(lines, cfg: Config, kind: str) -> dict[str, str]:
    seeded = {}
    for ln in lines:
        o = json.loads(ln)
        if o["topic"] == cfg.t("truth") and o["value"]["kind"] == kind:
            seeded[o["value"]["hazard_id"]] = o["value"]["cell_id"]
    return seeded


def score(eng: Engine, seeded: dict[str, str], cells: dict | None = None) -> dict:
    """cells: eng.cells (potholes, the default) or eng.brakes (harsh-braking hotspots)."""
    cells = eng.cells if cells is None else cells
    confirmed = {cid for cid, c in cells.items() if c.confirmed}
    tp_strict = sum(1 for c in seeded.values() if c in confirmed)
    found, fp = set(), 0
    for cid in confirmed:
        match = [h for h, sc in seeded.items() if h3.grid_distance(cid, sc) <= 1]
        if match:
            found.update(match)
        else:
            fp += 1
    tp = len(confirmed) - fp
    fn = len(seeded) - len(found)
    return {"seeded": len(seeded), "confirmed_cells": len(confirmed), "true_positives": tp,
            "false_positives": fp, "false_negatives": fn, "hazards_found": len(found), "duplicate_cells": tp - len(found),
            "strict_same_cell": tp_strict,
            "precision": round(tp / (tp + fp), 3) if tp + fp else 1.0,
            "recall": round(len(found) / len(seeded), 3) if seeded else 1.0,
            "suspect_cells": sum(1 for c in cells.values() if not c.confirmed)}


if __name__ == "__main__":
    for path in sys.argv[1:]:
        with open(path) as f:
            eng, _, seeded = replay(f)
        print(path, json.dumps(score(eng, seeded)))
        print(path, "harsh_braking", json.dumps(score(eng, eng.seeded_brake, eng.brakes)))
