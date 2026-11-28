#!/usr/bin/env python3
"""Small Kafka admin/inspection tool for HazardMesh (env creds only, never prints them).

  kafka_tool.py topics                 list our topics (prefix) with partitions + message counts,
                                       and our consumer groups; flags any of ours without the prefix
  kafka_tool.py create [--dry-run]     create the topics in pipeline/topics.yaml (skips existing)
  kafka_tool.py tail TOPIC [-n N]      print the last N messages of TOPIC (name with or without prefix)
  kafka_tool.py count TOPIC [--since-ms MS]   messages in TOPIC (optionally since an event time)
  kafka_tool.py lag [--window S]       per consumer group: committed lag at the start and end of a
                                       S-second window (default 60), plus msg/s per topic in that window
                                       (read only: AdminClient group offsets + topic watermarks)
"""
from __future__ import annotations

import argparse
import json
import os
import pathlib
import sys

import yaml

ROOT = pathlib.Path(__file__).resolve().parent.parent
PREFIX = os.environ.get("TOPIC_PREFIX", "hazardmesh_")


def conf(extra: dict | None = None) -> dict:
    missing = [k for k in ("KAFKA_BOOTSTRAP", "KAFKA_USER", "KAFKA_PASSWORD") if not os.environ.get(k)]
    if missing:
        sys.exit(f"missing env: {', '.join(missing)}")
    c = {"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"],
         "security.protocol": os.environ.get("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT"),
         "sasl.mechanism": os.environ.get("KAFKA_SASL_MECHANISM", "SCRAM-SHA-512"),
         "sasl.username": os.environ["KAFKA_USER"], "sasl.password": os.environ["KAFKA_PASSWORD"],
         "reconnect.backoff.ms": 500, "reconnect.backoff.max.ms": 10000}
    c.update(extra or {})
    return c


def full(name: str) -> str:
    return name if name.startswith(PREFIX) else PREFIX + name


def admin():
    from confluent_kafka.admin import AdminClient
    return AdminClient(conf())


def consumer():
    from confluent_kafka import Consumer
    return Consumer(conf({"group.id": PREFIX + "kafka-check", "enable.auto.commit": False,
                          "auto.offset.reset": "earliest", "enable.partition.eof": False}))


def watermarks(c, topic: str, parts: int):
    from confluent_kafka import TopicPartition
    return [c.get_watermark_offsets(TopicPartition(topic, p), timeout=10) for p in range(parts)]


def read_range(topic: str, since_ms: int | None = None, group: str = "e2e_read", idle_s: float = 6.0,
               timeout_s: float = 90.0) -> list[dict]:
    """All messages of TOPIC from since_ms (broker time; else earliest) up to the end at call time.

    Returns [{"key", "value", "ts_ms", "partition", "offset"}]; value is parsed JSON (None for a tombstone,
    the raw string when it is not JSON). Used by e2e.py and score.py."""
    import time
    from confluent_kafka import Consumer, TopicPartition
    topic = full(topic)
    c = Consumer(conf({"group.id": PREFIX + group, "enable.auto.commit": False, "enable.partition.eof": False}))
    parts = len(c.list_topics(topic, timeout=15).topics[topic].partitions)
    wm = watermarks(c, topic, parts)
    if since_ms is not None:
        offs = c.offsets_for_times([TopicPartition(topic, p, since_ms) for p in range(parts)], timeout=15)
        start = [o.offset if o.offset >= 0 else hi for o, (_lo, hi) in zip(offs, wm)]
    else:
        start = [lo for lo, _hi in wm]
    c.assign([TopicPartition(topic, p, s) for p, s in enumerate(start)])
    remaining = {p for p, (_lo, hi) in enumerate(wm) if start[p] < hi}
    out: list[dict] = []
    t_end, last = time.time() + timeout_s, time.time()
    while remaining and time.time() < t_end and time.time() - last < idle_s:
        m = c.poll(1.0)
        if m is None or m.error():
            continue
        last = time.time()
        raw = m.value()
        val = None
        if raw is not None:
            txt = raw.decode("utf-8", "replace")
            try:
                val = json.loads(txt)
            except ValueError:
                val = txt
        out.append({"key": m.key().decode() if m.key() else None, "value": val, "ts_ms": m.timestamp()[1],
                    "partition": m.partition(), "offset": m.offset()})
        if m.offset() >= wm[m.partition()][1] - 1:
            remaining.discard(m.partition())
    c.close()
    return out


def cmd_topics(_a) -> int:
    md = admin().list_topics(timeout=15)
    ours = sorted(t for t in md.topics if t.startswith(PREFIX))
    c = consumer()
    print(f"visible topics: {len(md.topics)}; with prefix '{PREFIX}': {len(ours)}")
    for t in ours:
        parts = len(md.topics[t].partitions)
        try:
            n = sum(hi - lo for lo, hi in watermarks(c, t, parts))
        except Exception as e:  # noqa: BLE001 (ACL may deny offsets)
            n = f"? ({e.__class__.__name__})"
        print(f"  {t:40s} partitions={parts} messages={n}")
    c.close()
    try:
        adm = admin()   # keep a reference: a temporary client is destroyed before .result() returns
        groups = adm.list_consumer_groups(request_timeout=15).result()
        if groups.errors:
            raise RuntimeError(groups.errors[0])
        gids = sorted(g.group_id for g in groups.valid)
        mine = [g for g in gids if g.startswith(PREFIX)]
        stray = [g for g in gids if "hazardmesh" in g and not g.startswith(PREFIX)]
        print(f"consumer groups with prefix: {mine or 'none'}")
        if stray:
            print(f"WARNING groups without prefix: {stray}")
            return 1
    except Exception as e:  # noqa: BLE001
        print(f"consumer groups: not listable ({e.__class__.__name__})")
    stray_t = [t for t in md.topics if "hazardmesh" in t and not t.startswith(PREFIX)]
    if stray_t:
        print(f"WARNING topics without prefix: {stray_t}")
        return 1
    return 0


def cmd_create(a) -> int:
    from confluent_kafka.admin import NewTopic
    spec = yaml.safe_load((ROOT / "pipeline" / "topics.yaml").read_text())
    d = spec["defaults"]
    ad = admin()
    existing = set(ad.list_topics(timeout=15).topics)
    new = []
    for t in spec["topics"]:
        name = full(t["name"])
        cfg = {**d["config"], **t.get("config", {})}
        if name in existing:
            print(f"exists  {name}")
            continue
        kw = {"num_partitions": t.get("partitions", d["partitions"])}
        rf = t.get("replication_factor", d.get("replication_factor"))
        if rf:
            kw["replication_factor"] = rf
        new.append(NewTopic(name, config={k: str(v) for k, v in cfg.items()}, **kw))
        print(f"{'would create' if a.dry_run else 'create'}  {name} {cfg}")
    if a.dry_run or not new:
        return 0
    rc = 0
    for name, fut in ad.create_topics(new, request_timeout=30).items():
        try:
            fut.result()
            print(f"created {name}")
        except Exception as e:  # noqa: BLE001
            print(f"FAILED  {name}: {e}")
            rc = 1
    return rc


def cmd_tail(a) -> int:
    from confluent_kafka import TopicPartition
    topic = full(a.topic)
    c = consumer()
    parts = len(c.list_topics(topic, timeout=15).topics[topic].partitions)
    tps = []
    for p, (lo, hi) in enumerate(watermarks(c, topic, parts)):
        tps.append(TopicPartition(topic, p, max(lo, hi - a.n)))
    c.assign(tps)
    got = []
    idle = 0
    while idle < 3 and len(got) < a.n * parts:
        m = c.poll(1.0)
        if m is None:
            idle += 1
            continue
        if m.error():
            print(f"error: {m.error()}")
            continue
        got.append(m)
    c.close()
    got.sort(key=lambda m: m.timestamp()[1])
    for m in got[-a.n:]:
        v = m.value().decode("utf-8", "replace")
        print(f"p{m.partition()}@{m.offset()} key={m.key().decode() if m.key() else None} {v[:400]}")
    print(f"shown {min(len(got), a.n)} of last messages in {topic}")
    return 0


def cmd_count(a) -> int:
    from confluent_kafka import TopicPartition
    topic = full(a.topic)
    c = consumer()
    parts = len(c.list_topics(topic, timeout=15).topics[topic].partitions)
    wm = watermarks(c, topic, parts)
    total = sum(hi - lo for lo, hi in wm)
    out = {"topic": topic, "partitions": parts, "total": total}
    if a.since_ms is not None:
        offs = c.offsets_for_times([TopicPartition(topic, p, a.since_ms) for p in range(parts)], timeout=15)
        since = 0
        for tp, (lo, hi) in zip(offs, wm):
            since += 0 if tp.offset < 0 else hi - tp.offset
        out["since_ms"], out["since"] = a.since_ms, since
    c.close()
    print(json.dumps(out))
    return 0


def cmd_lag(a) -> int:
    import time
    from confluent_kafka import ConsumerGroupTopicPartitions
    adm = admin()   # keep a reference: a temporary client is destroyed before .result() returns
    groups = adm.list_consumer_groups(request_timeout=15).result()
    gids = sorted(g.group_id for g in groups.valid if g.group_id.startswith(PREFIX))
    desc = adm.describe_consumer_groups(gids, request_timeout=15) if gids else {}
    members = {g: len(f.result().members) for g, f in desc.items()}
    topics = sorted(t for t in adm.list_topics(timeout=15).topics if t.startswith(PREFIX))
    c = consumer()
    parts = {t: len(c.list_topics(t, timeout=15).topics[t].partitions) for t in topics}

    def snap():
        hi = {(t, p): wm[1] for t in topics for p, wm in enumerate(watermarks(c, t, parts[t]))}
        lag = {}
        for g in gids:
            res = adm.list_consumer_group_offsets([ConsumerGroupTopicPartitions(g)], request_timeout=15)[g].result()
            per: dict[str, int] = {}
            for tp in res.topic_partitions:
                if tp.offset >= 0 and (tp.topic, tp.partition) in hi:
                    per[tp.topic] = per.get(tp.topic, 0) + max(0, hi[(tp.topic, tp.partition)] - tp.offset)
            lag[g] = per
        return time.time(), hi, lag

    t0, hi0, lag0 = snap()
    time.sleep(a.window)
    t1, hi1, lag1 = snap()
    dt = t1 - t0
    rate = {t: sum(hi1[(t, p)] - hi0[(t, p)] for p in range(parts[t])) / dt for t in topics}
    print(f"lag window {time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime(t0))} +{dt:.0f}s")
    print(f"{'group':32s} {'members':>7s} {'lag_start':>9s} {'lag_end':>7s}  topics (msg/s in)")
    for g in gids:
        tl = sorted(set(lag0[g]) | set(lag1[g]))
        tops = ", ".join(f"{t[len(PREFIX):]} {rate[t]:.1f}/s" for t in tl) or "no committed offsets"
        print(f"{g:32s} {members.get(g, 0):7d} {sum(lag0[g].values()):9d} {sum(lag1[g].values()):7d}  {tops}"
              + ("  [idle leftover]" if not members.get(g) else ""))
    print("note: advisor, gateway and fleet-health assign partitions themselves and commit no offsets, so the broker holds "
          "no lag for them; groups with 0 members are idle leftovers")
    print("topic msg/s: " + ", ".join(f"{t[len(PREFIX):]} {rate[t]:.1f}" for t in topics if rate[t] > 0))
    c.close()
    return 0


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sp = ap.add_subparsers(dest="cmd", required=True)
    sp.add_parser("topics")
    p = sp.add_parser("create"); p.add_argument("--dry-run", action="store_true")
    p = sp.add_parser("tail"); p.add_argument("topic"); p.add_argument("-n", type=int, default=5)
    p = sp.add_parser("count"); p.add_argument("topic"); p.add_argument("--since-ms", type=int)
    p = sp.add_parser("lag"); p.add_argument("--window", type=float, default=60.0)
    a = ap.parse_args()
    return {"topics": cmd_topics, "create": cmd_create, "tail": cmd_tail, "count": cmd_count, "lag": cmd_lag}[a.cmd](a)


if __name__ == "__main__":
    sys.exit(main())
