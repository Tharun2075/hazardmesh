#!/usr/bin/env python3
"""End-to-end tests against the LIVE Condense pipeline (PLAN section 8, E4 / E5 / E6).

  python tools/e2e.py --scenario pothole   --trials 10 --ui "$UI_URL"     E4
  python tools/e2e.py --scenario late-dup  [--ui "$UI_URL"]               E5
  python tools/e2e.py --scenario bad-input --n 5                          E6

Env: KAFKA_BOOTSTRAP, KAFKA_USER, KAFKA_PASSWORD (from `secret-get`, never printed), TOPIC_PREFIX (default
hazardmesh_), UI_URL (the public dashboard, `--ui` overrides). The UI URL is never printed (shown as <ui>).

What it injects (tiny, synthetic, clearly marked):
  * raw-telemetry records for RESERVED test vehicles only: VAN-911..913 (hits), VAN-920 (observer),
    VAN-930 (late / dup), VAN-940 (malformed). Every event_id starts with "e2e-<run>-".
  * after each pothole trial the test cell is removed with a tombstone on hazard-state (as the engine does on
    expiry) so the public dashboard and its accuracy panel are not left with fake cells; `--keep` skips that.
Consumer groups are named <prefix>e2e_<run>. Every confirmed test cell is logged to proof/e2e-cells.jsonl so
tools/score.py can leave it out of the accuracy numbers.

E4 measures, per trial, from the event time of the 3rd hit: hazard record on Kafka, advisory on Kafka, the same two
events on the gateway SSE, and (headless browser, own-browser + Playwright) the Road desk row turning "Confirmed"
and the van toast appearing in the DOM. The map hex itself is a WebGL layer and cannot be read from the DOM: the
Road desk row (same SSE hazard_cell event) is the DOM proxy, plus a screenshot in proof/.
"""
from __future__ import annotations

import argparse
import csv
import json
import math
import os
import pathlib
import random
import re
import subprocess
import sys
import threading
import time
import urllib.request
import uuid

ROOT = pathlib.Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "tools"))
import kafka_tool as kt  # noqa: E402  (REUSE: conf(), read_range())

PREFIX = kt.PREFIX
HIT_VANS = ["VAN-911", "VAN-912", "VAN-913"]
OBSERVER, LATE_VAN, BAD_VAN = "VAN-920", "VAN-930", "VAN-940"
M_PER_DEG = 111_320.0
SEGMENTS = ROOT / "services" / "engine" / "data" / "osm-segments-blr.csv"
BOX = json.loads((ROOT / "data" / "box.json").read_text())
PROOF = ROOT / "proof"

_REDACT: list[str] = []


def say(*a) -> None:
    s = " ".join(str(x) for x in a)
    for r in _REDACT:
        if r:
            s = s.replace(r, "<ui>")
    print(s, flush=True)


def now_ms() -> int:
    return int(time.time() * 1000)


def utc_stamp() -> str:
    return time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())


def dist_m(la1, lo1, la2, lo2) -> float:
    dy = (la2 - la1) * M_PER_DEG
    dx = (lo2 - lo1) * M_PER_DEG * math.cos(math.radians((la1 + la2) / 2))
    return math.hypot(dx, dy)


def pctl(xs: list[float], q: float) -> float | None:
    if not xs:
        return None
    s = sorted(xs)
    return s[max(0, math.ceil(q * len(s)) - 1)]


# ---- Kafka ------------------------------------------------------------------------------------
class Tap:
    """Consumer assigned at the END of the given topics (before we produce); collects rows with local receive time."""

    def __init__(self, topics: list[str], run: str):
        from confluent_kafka import Consumer, TopicPartition
        self.c = Consumer(kt.conf({"group.id": f"{PREFIX}e2e_{run}", "enable.auto.commit": False,
                                   "auto.offset.reset": "latest", "enable.partition.eof": False}))
        tps = []
        for t in topics:
            full = kt.full(t)
            md = self.c.list_topics(full, timeout=15).topics[full]
            for p in md.partitions:
                _lo, hi = self.c.get_watermark_offsets(TopicPartition(full, p), timeout=10)
                tps.append(TopicPartition(full, p, hi))
        self.c.assign(tps)
        self.rows: list[dict] = []
        self.lock = threading.Lock()
        self.stop = False
        self.th = threading.Thread(target=self._run, daemon=True)
        self.th.start()

    def _run(self) -> None:
        while not self.stop:
            m = self.c.poll(0.2)
            if m is None or m.error():
                continue
            raw = m.value()
            try:
                val = json.loads(raw) if raw is not None else None
            except ValueError:
                val = raw.decode("utf-8", "replace")
            row = {"topic": m.topic()[len(PREFIX):], "key": m.key().decode() if m.key() else None,
                   "value": val, "recv_ms": now_ms()}
            with self.lock:
                self.rows.append(row)

    def snapshot(self) -> list[dict]:
        with self.lock:
            return list(self.rows)

    def close(self) -> None:
        self.stop = True
        self.th.join(timeout=3)
        self.c.close()


class Prod:
    def __init__(self):
        from confluent_kafka import Producer
        self.p = Producer(kt.conf({"linger.ms": 0, "acks": "all", "message.timeout.ms": 15000}))
        self.failed = 0

    def _cb(self, err, _msg) -> None:
        if err:
            self.failed += 1

    def send(self, topic: str, key: str | None, value) -> None:
        if value is None or isinstance(value, bytes):
            raw = value
        else:
            raw = json.dumps(value, separators=(",", ":"), allow_nan=False).encode()
        self.p.produce(kt.full(topic), key=key, value=raw, on_delivery=self._cb)
        self.p.poll(0)

    def flush(self) -> None:
        self.p.flush(15)


def fix(vid: str, lat: float, lon: float, ts_ms: int, eid: str, speed=20.0, heading=0.0, shock=0.05) -> dict:
    return {"schema_version": 1, "event_id": eid, "vehicle_id": vid, "event_ts_ms": ts_ms,
            "lat": round(lat, 6), "lon": round(lon, 6), "speed_kmh": speed, "heading_deg": heading,
            "brake": False, "z_shock_g": shock}


# ---- gateway SSE (stdlib) -----------------------------------------------------------------------
class Sse:
    def __init__(self, base: str):
        self.url = base.rstrip("/") + "/events"
        self.rows: list[dict] = []
        self.lock = threading.Lock()
        self.stop = False
        self.th = threading.Thread(target=self._run, daemon=True)
        self.th.start()

    def _run(self) -> None:
        while not self.stop:
            try:
                with urllib.request.urlopen(urllib.request.Request(self.url, headers={"accept": "text/event-stream"}),
                                            timeout=40) as r:
                    ev = None
                    for raw in r:
                        if self.stop:
                            return
                        line = raw.decode("utf-8", "replace").rstrip("\r\n")
                        if line.startswith("event:"):
                            ev = line[6:].strip()
                        elif line.startswith("data:") and ev:
                            if ev in ("hazard_cell", "advisory", "hazard_removed"):
                                try:
                                    d = json.loads(line[5:].strip())
                                except ValueError:
                                    continue
                                with self.lock:
                                    self.rows.append({"event": ev, "data": d, "recv_ms": now_ms()})
                            ev = None
            except Exception:  # noqa: BLE001 (reconnect)
                time.sleep(1)

    def snapshot(self) -> list[dict]:
        with self.lock:
            return list(self.rows)


def http_json(url: str, timeout=10):
    with urllib.request.urlopen(url, timeout=timeout) as r:
        return json.loads(r.read().decode())


# ---- browser (own-browser + Playwright over CDP) --------------------------------------------------
UI_HOOK = r"""
(() => {
  const E = window.__e2e = {desk: {}, toasts: [], tiles: {}};
  const scan = () => {
    document.querySelectorAll('.hm-table tbody tr').forEach(tr => {
      const td = tr.querySelector('td'); const id = td && td.title; if (!id) return;
      const d = E.desk[id] || (E.desk[id] = {seen: Date.now(), confirmed: null});
      if (!d.confirmed && tr.querySelector('.hm-state-pill--confirmed')) d.confirmed = Date.now();
    });
    document.querySelectorAll('.hm-toast').forEach(n => {
      if (!n.__e2e) { n.__e2e = 1; E.toasts.push({text: n.textContent, ts: Date.now()}); }
    });
    const c = document.querySelector('.hm-count-tile--confirmed .hm-count-num');
    if (c) E.tiles.confirmed = c.textContent;
  };
  new MutationObserver(scan).observe(document, {childList: true, subtree: true, characterData: true});
})();
"""


class Browser:
    def __init__(self, ui: str, name: str, keep: bool):
        from playwright.sync_api import sync_playwright
        self.name, self.keep = name, keep
        subprocess.run(["own-browser", "stop", name], capture_output=True, timeout=60)   # a fresh one, with WebGL
        out = subprocess.run(["own-browser", "start", name], capture_output=True, text=True, timeout=90,
                             env={**os.environ, "OWN_BROWSER_GL": "1"})   # software WebGL: the map layer needs it
        m = re.search(r"http://127\.0\.0\.1:\d+", out.stdout + out.stderr)
        if not m:
            raise SystemExit(f"own-browser start {name} gave no CDP URL (rc {out.returncode})")
        self.pw = sync_playwright().start()
        self.br = self.pw.chromium.connect_over_cdp(m.group(0))
        self.ctx = self.br.new_context(viewport={"width": 1440, "height": 900})
        self.page = self.ctx.new_page()
        self.page.add_init_script(UI_HOOK)
        self.page.goto(ui.rstrip("/") + "/", wait_until="domcontentloaded", timeout=45000)
        self.page.wait_for_selector(".hm-conn--live", timeout=45000)   # SSE connected
        self.page.wait_for_timeout(2500)

    def state(self) -> dict:
        return self.page.evaluate("window.__e2e")

    def shot(self, path: pathlib.Path) -> None:
        self.page.screenshot(path=str(path))

    def close(self) -> None:
        try:
            self.ctx.close()
            self.br.close()
            self.pw.stop()
        finally:
            if not self.keep:
                subprocess.run(["own-browser", "stop", self.name], capture_output=True, timeout=60)


def pause(br: "Browser | None", s: float) -> None:
    if br:
        br.page.wait_for_timeout(int(s * 1000))   # keeps the Playwright loop alive
    else:
        time.sleep(s)


# ---- test points ----------------------------------------------------------------------------------
def pick_points(n: int, run: str, avoid: list[tuple[float, float]]) -> list[tuple[float, float, str]]:
    """n road points (named OSM node, inside the box with a margin), >= 450 m apart and >= 350 m from `avoid`."""
    rng = random.Random(run)
    cand = []
    with open(SEGMENTS, newline="") as f:
        for r in csv.DictReader(f):
            la, lo, name = float(r["lat"]), float(r["lon"]), r["street_name"]
            if not name:
                continue
            if not (BOX["min_lat"] + 0.008 < la < BOX["max_lat"] - 0.004 and BOX["min_lon"] + 0.004 < lo < BOX["max_lon"] - 0.004):
                continue
            cand.append((la, lo, name))
    rng.shuffle(cand)
    chosen: list[tuple[float, float, str]] = []
    for la, lo, name in cand:
        if all(dist_m(la, lo, a, b) >= 350 for a, b in avoid) and all(dist_m(la, lo, c[0], c[1]) >= 450 for c in chosen):
            chosen.append((la, lo, name))
            if len(chosen) == n:
                return chosen
    raise SystemExit(f"could not pick {n} free road points (got {len(chosen)})")


def active_places() -> list[tuple[float, float]]:
    """Lat/lon of every non-expired cell on hazard-state and every seeded pothole: keep test points away from them."""
    now = now_ms()
    out = []
    latest: dict[str, dict] = {}
    for r in kt.read_range("hazard-state", group="e2e_read_state"):
        latest[r["key"]] = r["value"]
    for v in latest.values():
        if isinstance(v, dict) and v.get("expires_at_ms", 0) > now - 3_600_000:
            out.append((v["lat"], v["lon"]))
    reg = PROOF / "e2e-cells.jsonl"     # our own earlier test cells: the engine keeps them live (60 min from their last corroborated hit)
    if reg.exists():
        for ln in reg.read_text().splitlines():
            try:
                o = json.loads(ln)
            except ValueError:
                continue
            if o.get("ts_ms", 0) > now - 75 * 60_000:
                out.append((o["lat"], o["lon"]))
    for r in kt.read_range("truth", group="e2e_read_truth"):
        v = r["value"]
        if isinstance(v, dict) and v.get("kind") == "hazard_seeded":
            out.append((v["lat"], v["lon"]))
    return out


def register_cell(run: str, scenario: str, cell: str, lat: float, lon: float) -> None:
    PROOF.mkdir(exist_ok=True)
    with open(PROOF / "e2e-cells.jsonl", "a") as f:
        f.write(json.dumps({"run": run, "scenario": scenario, "ts_ms": now_ms(), "cell_id": cell, "lat": lat, "lon": lon}) + "\n")


def find_row(rows, topic, pred):
    for r in rows:
        if r["topic"] == topic and isinstance(r["value"], dict) and pred(r["value"]):
            return r
    return None


# ---- scenario: pothole (E4) -------------------------------------------------------------------------
def trial(i: int, pt, run: str, ctx: dict) -> dict:
    lat, lon, street = pt
    tap, prod, sse, br = ctx["tap"], ctx["prod"], ctx["sse"], ctx["br"]
    t0 = now_ms()
    res = {"trial": i, "street": street, "ok": False, "missing": []}
    eid = lambda tag, n: f"e2e-{run}-t{i}-{tag}{n}"  # noqa: E731
    hit_at = [0.0, 0.4, 0.8]
    hits = 0
    k = 0
    t_hit3 = None
    cell = None
    ev: dict = {}
    start = time.time()
    shot_done = False
    phase = random.uniform(0.0, 1.0)     # real vans report at 1 Hz with their own phase: the advisory waits for the next fix
    while time.time() - start < ctx["timeout"]:
        el = time.time() - start
        if hits < 3 and el >= hit_at[hits]:
            ts = now_ms()
            jl, jo = (hits - 1) * 1.5 / M_PER_DEG, 0.0
            prod.send("raw-telemetry", HIT_VANS[hits],
                      fix(HIT_VANS[hits], lat + jl, lon + jo, ts, eid("hit", hits), speed=20.0, heading=0.0, shock=2.6))
            prod.flush()
            if hits == 2:
                t_hit3 = ts
            hits += 1
            continue
        if "kafka_adv" not in ev and el >= phase + k * 1.0:
            ts = now_ms()
            d = 350 - 5.5 * k
            prod.send("raw-telemetry", OBSERVER, fix(OBSERVER, lat - d / M_PER_DEG, lon, ts, eid("obs", k), speed=20.0, heading=0.0))
            prod.flush()
            k += 1
        rows = tap.snapshot()
        if cell is None:
            r = find_row(rows, "hazards", lambda v: v.get("state") == "confirmed" and v.get("event_ts_ms", 0) >= t0
                         and dist_m(v["lat"], v["lon"], lat, lon) < 150)   # the engine snaps the hit to the nearest street
            if r and t_hit3:
                cell = r["value"]["cell_id"]
                res["cell"], res["severity"] = cell, r["value"]["severity"]
                res["vans"] = r["value"]["vans_confirming"]
                ev["kafka_hazard"] = r["recv_ms"] - t_hit3
        if cell and "kafka_adv" not in ev and t_hit3:
            r = find_row(rows, "advisories", lambda v: v.get("vehicle_id") == OBSERVER and v.get("cell_id") == cell)
            if r:
                ev["kafka_adv"] = r["recv_ms"] - t_hit3
                res["advisory"] = r["value"]["message"]
        if cell and t_hit3 and sse:
            for r in sse.snapshot():
                if r["recv_ms"] < t0:
                    continue
                d = r["data"]
                if r["event"] == "hazard_cell" and d.get("cell_id") == cell and d.get("state") == "confirmed":
                    ev.setdefault("sse_hazard", r["recv_ms"] - t_hit3)
                if r["event"] == "advisory" and d.get("vehicle_id") == OBSERVER and d.get("cell_id") == cell:
                    ev.setdefault("sse_adv", r["recv_ms"] - t_hit3)
        if cell and t_hit3 and br:
            st = br.state()
            d = st["desk"].get(cell)
            if d and d.get("confirmed") and d["confirmed"] >= t0:
                ev.setdefault("ui_desk", d["confirmed"] - t_hit3)
            for t in st["toasts"]:
                if t["ts"] >= t0 and t["text"].startswith(OBSERVER):
                    ev.setdefault("ui_toast", t["ts"] - t_hit3)
                    res["toast"] = t["text"]
                    break
            if ctx["shot"] and "ui_toast" in ev and not shot_done:
                br.shot(ctx["shot"])      # taken while the toast is on screen
                shot_done = True
        need = ["kafka_hazard", "kafka_adv"] + (["sse_hazard", "sse_adv"] if sse else []) + (["ui_desk", "ui_toast"] if br else [])
        if all(n in ev for n in need):
            break
        pause(br, 0.1)
    res.update(ev)
    res["missing"] = [n for n in (["kafka_hazard", "kafka_adv"] + (["sse_hazard", "sse_adv"] if sse else [])
                                  + (["ui_desk", "ui_toast"] if br else [])) if n not in ev]
    res["ok"] = not res["missing"]
    if cell:
        register_cell(run, "pothole", cell, lat, lon)
        if ctx["cleanup"]:
            prod.send("hazard-state", cell, None)      # tombstone: same message the engine writes on expiry
            prod.flush()
    return res


def sc_pothole(a, run, br, sse, tap, prod) -> int:
    avoid = active_places()
    pts = pick_points(a.trials, run, avoid)
    say(f"pothole: {a.trials} trials, run {run}, {len(avoid)} places avoided, test vans {HIT_VANS + [OBSERVER]}")
    stages = None
    if a.ui:
        try:
            h = http_json(a.ui.rstrip("/") + "/health")
            stages = [(s["stage"], s["state"]) for s in h.get("stages", [])]
            say("gateway /health stages:", ", ".join(f"{n}={s}" for n, s in stages), "| kafka:", h.get("kafka", {}).get("state"))
        except Exception as e:  # noqa: BLE001
            say("gateway /health failed:", e.__class__.__name__)
    stamp = utc_stamp()
    results = []
    for i, pt in enumerate(pts, 1):
        shot = (PROOF / f"e2e-{stamp}.png") if (i == len(pts) and br) else None
        if shot:
            PROOF.mkdir(exist_ok=True)
        r = trial(i, pt, run, {"tap": tap, "prod": prod, "sse": sse, "br": br, "timeout": a.trial_timeout,
                                "cleanup": not a.keep, "shot": shot})
        results.append(r)
        f = lambda k: f"{r[k]:>6}" if k in r else "     -"  # noqa: E731
        say(f"  trial {i:>2} {'OK  ' if r['ok'] else 'FAIL'} {r['street'][:22]:22s} cell={r.get('cell', '-')[-8:]:8s} sev={r.get('severity', '-')} "
            f"kafka hz/adv {f('kafka_hazard')}/{f('kafka_adv')}  sse {f('sse_hazard')}/{f('sse_adv')}  ui desk/toast {f('ui_desk')}/{f('ui_toast')} ms"
            + (f"  MISSING {r['missing']}" if r["missing"] else ""))
        pause(br, a.gap)
    series = [("kafka_hazard", "hazard on Kafka"), ("kafka_adv", "advisory on Kafka"), ("sse_hazard", "hazard on SSE"),
              ("sse_adv", "advisory on SSE"), ("ui_desk", "UI Road desk row (DOM)"), ("ui_toast", "UI van toast (DOM)")]
    summary = {}
    for k, label in series:
        xs = [r[k] for r in results if k in r]
        if xs:
            summary[k] = {"n": len(xs), "p50": pctl(xs, 0.5), "p95": pctl(xs, 0.95), "max": max(xs)}
            say(f"  {label:26s} n={len(xs):>2} p50={summary[k]['p50']:>6} p95={summary[k]['p95']:>6} max={summary[k]['max']:>6} ms")
    ok_n = sum(r["ok"] for r in results)
    gate = [k for k in ("ui_desk", "ui_toast") if k in summary] or [k for k in ("sse_hazard", "sse_adv") if k in summary] \
        or ["kafka_hazard", "kafka_adv"]
    lat_ok = all(summary.get(k, {}).get("p95", 1e9) <= 5000 and summary.get(k, {}).get("max", 1e9) <= 10000 for k in gate)
    stages_ok = stages is None or (stages and all(s == "running" for _n, s in stages))
    verdict = ok_n == a.trials and lat_ok and bool(stages_ok)
    if not br:
        say("NOTE: no browser used, UI DOM not measured: this run does NOT satisfy E4")
        verdict = False
    out = PROOF / f"e2e-{stamp}.json"
    PROOF.mkdir(exist_ok=True)
    out.write_text(json.dumps({"run": run, "utc": stamp, "scenario": "pothole", "trials": results, "summary": summary,
                               "stages": stages, "pass": verdict}, indent=1))
    say(f"E4 {'PASS' if verdict else 'FAIL'}: {ok_n}/{a.trials} trials complete, latency gate on {gate} "
        f"(p95<=5000, max<=10000): {'ok' if lat_ok else 'NOT met'}, stages running: {stages_ok}; proof {out.relative_to(ROOT)}")
    return 0 if verdict else 1


# ---- scenario: late-dup (E5) -------------------------------------------------------------------------
def last_health(rows, after_ms=0):
    best = None
    for r in rows:
        if r["topic"] == "health" and r["key"] == "hazardmesh-engine" and isinstance(r["value"], dict) \
                and r["recv_ms"] >= after_ms:
            best = r
    return best


def wait_for(fn, timeout, br=None, step=0.2):
    end = time.time() + timeout
    while time.time() < end:
        v = fn()
        if v:
            return v
        pause(br, step)
    return None


def sc_late_dup(a, run, br, sse, tap, prod) -> int:
    say(f"late-dup: run {run}, vehicle {LATE_VAN}")
    base = wait_for(lambda: last_health(tap.snapshot()), 15)
    if not base:
        say("E5 FAIL: no engine health record in 15 s")
        return 1
    pause(br, 6)                     # idle drift of the dedupe counter without our input (other producers)
    h_a = last_health(tap.snapshot())["value"]
    drift = h_a["dedupe_count"] - base["value"]["dedupe_count"]
    la, lo, _ = pick_points(1, run, active_places())[0]
    t_send = now_ms()
    dup = fix(LATE_VAN, la - 0.0004, lo, t_send, f"e2e-{run}-dup-0", shock=0.05)
    late = fix(LATE_VAN, la, lo, t_send - 120_000, f"e2e-{run}-late-0", shock=2.6)      # 120 s late, shock inside
    prod.send("raw-telemetry", LATE_VAN, dup)
    prod.send("raw-telemetry", LATE_VAN, dup)           # exact duplicate (same event_id)
    prod.send("raw-telemetry", LATE_VAN, late)
    prod.flush()
    dlq_late = wait_for(lambda: find_row(tap.snapshot(), "dlq", lambda v: v.get("event_id") == late["event_id"]), 20, br)
    pos = wait_for(lambda: find_row(tap.snapshot(), "positions", lambda v: v.get("event_id") == dup["event_id"]), 20, br)
    h_b = wait_for(lambda: last_health(tap.snapshot(), after_ms=t_send + 3000), 20, br)
    pause(br, 3)                     # leave room for a wrongly accepted late hit to show up
    rows = tap.snapshot()
    n_dlq = sum(1 for r in rows if r["topic"] == "dlq" and isinstance(r["value"], dict) and r["value"].get("event_id") == late["event_id"])
    n_pos = sum(1 for r in rows if r["topic"] == "positions" and isinstance(r["value"], dict) and r["value"].get("event_id") == dup["event_id"])
    cell_hit = find_row(rows, "hazards", lambda v: dist_m(v["lat"], v["lon"], la, lo) < 150 and v.get("event_ts_ms", 0) >= t_send - 125_000)
    delta = (h_b["value"]["dedupe_count"] - h_a["dedupe_count"]) if h_b else None
    cells_before = h_a["cells_suspect"] + h_a["cells_confirmed"]
    cells_after = (h_b["value"]["cells_suspect"] + h_b["value"]["cells_confirmed"]) if h_b else None
    reason = dlq_late["value"]["reason"] if dlq_late else None
    say(f"  dlq records for the late fix: {n_dlq} reason={reason}; positions records for the dup event_id: {n_pos}")
    say(f"  dedupe_count idle drift {drift}, delta after our dup {delta}; cells suspect+confirmed {cells_before} -> {cells_after}; "
        f"hazard record at the late point: {'YES' if cell_hit else 'none'}")
    checks = {"late -> exactly 1 dlq record reason=late": n_dlq == 1 and reason == "late",
              "dup produced exactly 1 position": n_pos == 1,
              "no hazard cell from the late hit": cell_hit is None,
              "dedupe counter +1" + (" (idle drift %d, so >= 1)" % drift if drift else ""): delta == 1 if drift == 0 else (delta is not None and delta >= 1)}
    for k, v in checks.items():
        say(f"  {'PASS' if v else 'FAIL'}  {k}")
    ok = all(checks.values())
    say(f"E5 {'PASS' if ok else 'FAIL'}")
    return 0 if ok else 1


# ---- scenario: bad-input (E6) --------------------------------------------------------------------------
def bad_cases(run: str, n: int, la: float, lo: float):
    now = now_ms()
    b = lambda i: fix(BAD_VAN, la, lo, now, f"e2e-{run}-bad-{i}")  # noqa: E731
    base = [
        ("bad_speed", lambda i: {**b(i), "speed_kmh": 212}),
        ("missing_field", lambda i: {k: v for k, v in b(i).items() if k != "vehicle_id"}),
        ("out_of_box", lambda i: {**b(i), "lat": 48.1, "lon": 11.5}),
        ("bad_type", lambda i: {**b(i), "speed_kmh": "fast"}),
        ("bad_json", lambda i: f'{{"event_id":"e2e-{run}-bad-{i}","vehicle_id":"VAN-940", oops'.encode()),
        ("future_ts", lambda i: {**b(i), "event_ts_ms": now + 3_600_000}),
        ("bad_speed", lambda i: {**b(i), "speed_kmh": -1}),
        ("missing_field", lambda i: {k: v for k, v in b(i).items() if k != "event_ts_ms"}),
    ]
    return [(i, *base[i % len(base)]) for i in range(n)]


def sc_bad_input(a, run, br, sse, tap, prod) -> int:
    say(f"bad-input: {a.n} malformed records, run {run}, vehicle {BAD_VAN}")
    la, lo, _ = pick_points(1, run, active_places())[0]
    cases = bad_cases(run, a.n, la, lo)
    t_send = now_ms()
    for i, reason, mk in cases:
        v = mk(i)
        prod.send("raw-telemetry", BAD_VAN, v)
    ok_fix = fix(BAD_VAN, la, lo, now_ms(), f"e2e-{run}-ok-0")          # a good record right behind the bad ones
    prod.send("raw-telemetry", BAD_VAN, ok_fix)
    prod.flush()
    ok_pos = wait_for(lambda: find_row(tap.snapshot(), "positions", lambda v: v.get("event_id") == ok_fix["event_id"]), 20, br)

    def got():
        rows = tap.snapshot()
        out = {}
        for i, _reason, _mk in cases:
            marker = f"e2e-{run}-bad-{i}"
            for r in rows:
                if r["topic"] != "dlq" or not isinstance(r["value"], dict):
                    continue
                v = r["value"]
                if v.get("event_id") == marker or marker in json.dumps(v.get("original", "")):
                    out[i] = v["reason"]
                    break
        return out if len(out) == len(cases) else None

    found = wait_for(got, 25, br) or {}
    if not found:
        rows = tap.snapshot()
        for i, _r, _m in cases:
            marker = f"e2e-{run}-bad-{i}"
            for r in rows:
                v = r["value"]
                if r["topic"] == "dlq" and isinstance(v, dict) and (v.get("event_id") == marker or marker in json.dumps(v.get("original", ""))):
                    found[i] = v["reason"]
    allok = True
    for i, reason, _mk in cases:
        g = found.get(i)
        good = g == reason
        allok &= good
        say(f"  {'PASS' if good else 'FAIL'}  bad record {i}: expected dlq reason {reason}, got {g}")
    flow = ok_pos is not None
    say(f"  {'PASS' if flow else 'FAIL'}  pipeline keeps flowing: a valid fix behind the bad ones reached positions"
        + (f" in {ok_pos['recv_ms'] - t_send} ms" if flow else ""))
    n_dlq = len(found)
    ok = allok and flow and n_dlq == a.n
    say(f"E6 {'PASS' if ok else 'FAIL'}: {n_dlq}/{a.n} dlq records with the expected reasons")
    return 0 if ok else 1


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--scenario", required=True, choices=["pothole", "late-dup", "bad-input"])
    ap.add_argument("--trials", type=int, default=10)
    ap.add_argument("--n", type=int, default=5, help="bad-input: number of malformed records (1-8 kinds, cycles after)")
    ap.add_argument("--ui", default=os.environ.get("UI_URL", ""), help="public dashboard URL (default env UI_URL)")
    ap.add_argument("--no-browser", action="store_true", help="skip the headless browser (E4 then cannot pass)")
    ap.add_argument("--keep", action="store_true", help="pothole: do not tombstone the test cells afterwards")
    ap.add_argument("--keep-browser", action="store_true")
    ap.add_argument("--trial-timeout", type=float, default=25.0)
    ap.add_argument("--gap", type=float, default=2.0, help="seconds between trials")
    a = ap.parse_args()
    a.ui = a.ui.strip()
    _REDACT.extend([a.ui, a.ui.rstrip("/"), (re.search(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", a.ui) or [""])[0]])
    if a.scenario == "pothole" and not a.ui:
        print("pothole needs --ui or UI_URL", file=sys.stderr)
        return 2
    run = uuid.uuid4().hex[:6]
    topics = {"pothole": ["hazards", "advisories", "dlq", "health"], "late-dup": ["dlq", "positions", "hazards", "health"],
              "bad-input": ["dlq", "positions", "health"]}[a.scenario]
    tap, prod = Tap(topics, run), Prod()
    sse = Sse(a.ui) if a.ui and a.scenario != "bad-input" else None
    br = None
    try:
        if a.ui and a.scenario == "pothole" and not a.no_browser:
            br = Browser(a.ui, "hm-e2e", a.keep_browser)
        time.sleep(2.0)    # SSE + consumer settled
        fn = {"pothole": sc_pothole, "late-dup": sc_late_dup, "bad-input": sc_bad_input}[a.scenario]
        rc = fn(a, run, br, sse, tap, prod)
        if prod.failed:
            say(f"WARNING: {prod.failed} produce failures")
        return rc
    finally:
        if sse:
            sse.stop = True
        tap.close()
        if br:
            br.close()


if __name__ == "__main__":
    sys.exit(main())
