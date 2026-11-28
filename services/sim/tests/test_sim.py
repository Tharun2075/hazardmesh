"""Simulator output vs the JSON Schemas, run in --dry-run (no network)."""
import collections
import hashlib
import io
import json
import pathlib
import subprocess
import sys

import pytest
import yaml
from jsonschema import Draft202012Validator

from hazardmesh_sim.kafka_io import StdoutSink
from hazardmesh_sim.roads import load_box
from hazardmesh_sim.sim import Simulator, parse_args

SIM_DIR = pathlib.Path(__file__).resolve().parents[1]
REPO = SIM_DIR.parents[1]
START = 1_795_800_000_000


def schema(name):
    return Draft202012Validator(json.loads((REPO / "schemas" / f"{name}.json").read_text()))


def run(*flags):
    buf = io.StringIO()
    a = parse_args(["--dry-run", "--fast", "--start-ms", str(START), *flags])
    stats = Simulator(a, StdoutSink(buf)).run()
    recs = [json.loads(line) for line in buf.getvalue().splitlines()]
    return stats, recs


@pytest.fixture(scope="module")
def fifteen_min():
    return run("--vans", "30", "--duration", "900", "--seed", "42")


def raw_of(recs):
    return [r for r in recs if r["topic"] == "hazardmesh_raw-telemetry"]


def truth_of(recs):
    return [r for r in recs if r["topic"] == "hazardmesh_truth"]


def test_every_record_matches_schema(fifteen_min):
    _, recs = fifteen_min
    raw_v, truth_v = schema("raw"), schema("truth")
    raws, truths = raw_of(recs), truth_of(recs)
    assert len(raws) == 30 * 900
    for r in raws:
        errs = list(raw_v.iter_errors(r["value"]))
        assert not errs, (r, errs[0].message)
        assert r["key"] == r["value"]["vehicle_id"]
    for r in truths:
        assert not list(truth_v.iter_errors(r["value"])), r


def test_fixes_inside_box_and_1hz(fifteen_min):
    _, recs = fifteen_min
    box = load_box()
    by_van = collections.defaultdict(list)
    for r in raw_of(recs):
        v = r["value"]
        assert box.contains(v["lat"], v["lon"])
        by_van[v["vehicle_id"]].append(v["event_ts_ms"])
    assert len(by_van) == 30
    for ts in by_van.values():
        assert all(b - a == 1000 for a, b in zip(ts, ts[1:]))


def test_event_ids_unique_without_injection(fifteen_min):
    _, recs = fifteen_min
    ids = [r["value"]["event_id"] for r in raw_of(recs)]
    assert len(ids) == len(set(ids))


def test_three_seeded_potholes_each_hit_by_three_vans_in_15_min(fifteen_min):
    _, recs = fifteen_min
    seeded = {r["value"]["hazard_id"] for r in truth_of(recs) if r["value"]["kind"] == "hazard_seeded"}
    assert len(seeded) == 3
    vans = collections.defaultdict(set)
    for r in truth_of(recs):
        if r["value"]["kind"] == "hazard_hit":
            vans[r["value"]["hazard_id"]].add(r["value"]["vehicle_id"])
    assert set(vans) == seeded
    assert all(len(v) >= 3 for v in vans.values()), {k: len(v) for k, v in vans.items()}


def test_hits_carry_a_shock_spike_and_noise_stays_low(fifteen_min):
    _, recs = fifteen_min
    raw = {r["value"]["event_id"]: r["value"] for r in raw_of(recs)}
    hit_ids = {r["value"]["event_id"] for r in truth_of(recs)
               if r["value"]["kind"] in ("hazard_hit", "false_shock")}
    assert hit_ids
    for eid in hit_ids:
        assert raw[eid]["z_shock_g"] >= 0.6, raw[eid]
    quiet = [v["z_shock_g"] for e, v in raw.items() if e not in hit_ids]
    assert sum(1 for z in quiet if z >= 0.6) == 0


def test_same_seed_same_output():
    _, a = run("--vans", "3", "--duration", "60", "--seed", "7")
    _, b = run("--vans", "3", "--duration", "60", "--seed", "7")
    assert a == b


def test_inject_dup_late_bad():
    stats, recs = run("--vans", "5", "--duration", "120", "--seed", "3",
                      "--inject-dup", "0.05", "--inject-late", "0.05", "--inject-bad", "0.05")
    assert stats["dup"] > 0 and stats["late"] > 0 and stats["bad"] > 0
    raws = raw_of(recs)
    ids = collections.Counter(r["value"]["event_id"] for r in raws if isinstance(r["value"], dict))
    assert sum(1 for c in ids.values() if c > 1) >= stats["dup"]
    late = [r["value"] for r in raws if isinstance(r["value"], dict) and r["value"].get("event_id", "").endswith("-L")]
    assert len(late) == stats["late"]
    assert all(START - 1_200_000 <= v["event_ts_ms"] < START + 120_000 - 1_200_000 + 1 for v in late)
    bad = [r["value"] for r in raws if isinstance(r["value"], str) or r["value"].get("event_id", "").endswith("-B")]
    assert len(bad) == stats["bad"]
    raw_v = schema("raw")
    box = load_box()
    for v in bad:
        if isinstance(v, str):
            with pytest.raises(json.JSONDecodeError):
                json.loads(v)
            continue
        invalid = bool(list(raw_v.iter_errors(v)))
        assert invalid or not box.contains(v["lat"], v["lon"]), v


def test_cli_dry_run_prints_json_lines():
    out = subprocess.run([sys.executable, "-m", "hazardmesh_sim", "--dry-run", "--fast", "--vans", "2",
                          "--duration", "3"], cwd=SIM_DIR, capture_output=True, text=True, check=True).stdout
    lines = [json.loads(x) for x in out.splitlines()]
    assert len([x for x in lines if x["topic"].endswith("raw-telemetry")]) == 6


def test_vendored_road_data_matches_repo_copy():
    root = REPO / "data" / "osm-segments-blr.csv"
    if not root.exists():
        pytest.skip("built outside the repo")
    sha = lambda p: hashlib.sha256(p.read_bytes()).hexdigest()
    assert sha(root) == sha(SIM_DIR / "data" / "osm-segments-blr.csv")
    assert sha(REPO / "data" / "box.json") == sha(SIM_DIR / "data" / "box.json")


def test_topics_yaml_has_the_13_prefixed_topics():
    d = yaml.safe_load((REPO / "pipeline" / "topics.yaml").read_text())
    names = [t["name"] for t in d["topics"]]
    assert len(names) == len(set(names)) == 13   # S4 added health, then bg-telemetry (Library Data Simulator)
    assert d["prefix_default"] == "hazardmesh_"
    assert {"raw-telemetry", "truth", "dlq", "hazard-state", "health"} <= set(names)
    state = next(t for t in d["topics"] if t["name"] == "hazard-state")
    assert state["config"]["cleanup.policy"] == "compact"


def test_fast_default_start_ends_before_wall_clock():
    import time
    before = int(time.time() * 1000)
    buf = io.StringIO()
    Simulator(parse_args(["--dry-run", "--fast", "--vans", "2", "--duration", "60"]), StdoutSink(buf)).run()
    after = int(time.time() * 1000)
    ts = [r["value"]["event_ts_ms"] for r in map(json.loads, buf.getvalue().splitlines())
          if r["topic"].endswith("raw-telemetry")]
    assert len(ts) == 120
    assert max(ts) <= int(time.time() * 1000)            # the engine drops events ahead of the wall clock
    assert before - 122_000 <= min(ts) <= after - 119_000   # duration (60 s) + 60 s margin back (sim reads its clock in between)


def test_explicit_start_ms_wins_over_fast_default():
    _, recs = run("--vans", "2", "--duration", "5")
    assert min(r["value"]["event_ts_ms"] for r in raw_of(recs)) == START


def _pothole_truth(recs):
    return [r["value"] for r in truth_of(recs) if not r["value"]["kind"].startswith(("brake", "false_brake"))]


def test_braking_off_leaves_pothole_truth_unchanged(fifteen_min):
    _, recs = fifteen_min
    _, off = run("--vans", "30", "--duration", "900", "--seed", "42",
                 "--hotspots", "0", "--harsh-p", "0", "--false-brake", "0")
    assert _pothole_truth(off) == _pothole_truth(recs)          # braking uses its own random stream
    assert not [r for r in truth_of(off) if r["value"]["kind"] in ("brake_seeded", "brake_hit", "false_brake")]


def test_hotspots_are_seeded_far_from_potholes_and_get_braked(fifteen_min):
    from hazardmesh_sim.roads import haversine_m
    _, recs = fifteen_min
    tv = [r["value"] for r in truth_of(recs)]
    holes = list({t["hazard_id"]: t for t in tv if t["kind"] == "hazard_seeded"}.values())
    spots = list({t["hazard_id"]: t for t in tv if t["kind"] == "brake_seeded"}.values())   # re-announced
    assert len(spots) == 3
    for s in spots:
        assert all(haversine_m(s["lat"], s["lon"], h["lat"], h["lon"]) >= 800 for h in holes)
    vans = collections.defaultdict(set)
    for t in tv:
        if t["kind"] == "brake_hit":
            vans[t["hazard_id"]].add(t["vehicle_id"])
    assert vans and set(vans) <= {s["hazard_id"] for s in spots}


def test_decel_g_is_bounded_and_hard_only_on_brakes(fifteen_min):
    _, recs = fifteen_min
    d = [r["value"]["decel_g"] for r in raw_of(recs)]
    assert all(0.0 <= x <= 2.0 for x in d)
    assert sum(x >= 0.40 for x in d) < 0.01 * len(d)            # harsh brakes are rare events
