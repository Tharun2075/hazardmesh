"""Archiver logic, no network: Kafka record -> Mongo operation, batched per cell.

<prefix>roaddesk-queue -> collection `roaddesk`      (one document per cell, _id = cell_id)
<prefix>hazard-state   -> collection `hazard_state`  (one document per cell; a tombstone deletes it)
Harsh-braking hotspots (type "harsh_braking") share hazard-state with _id = "hb:"+cell_id, the engine's key.

Idempotent: a document is only replaced by a record whose event_ts_ms is the same or newer, so a
replay (restart, rebalance, duplicate delivery) never rolls a cell back and never adds documents.
"""
from __future__ import annotations

import json
import logging
import os
import re
import time
from collections import Counter
from dataclasses import dataclass, field

log = logging.getLogger("hazardmesh.archiver")

CELL_RE = re.compile(r"^[0-9a-f]{15}$")


@dataclass
class Config:
    prefix: str = "hazardmesh_"
    roaddesk_collection: str = "roaddesk"
    state_collection: str = "hazard_state"
    batch_max: int = 500          # flush when this many cells are pending
    flush_s: float = 1.0          # ... or this often

    @classmethod
    def from_env(cls, env=None) -> "Config":
        e = (env if env is not None else os.environ).get
        return cls(prefix=e("TOPIC_PREFIX", cls.prefix),
                   roaddesk_collection=e("ARCHIVER_ROADDESK_COLLECTION", cls.roaddesk_collection),
                   state_collection=e("ARCHIVER_STATE_COLLECTION", cls.state_collection),
                   batch_max=int(e("ARCHIVER_BATCH_MAX", cls.batch_max)),
                   flush_s=float(e("ARCHIVER_FLUSH_S", cls.flush_s)))

    def t(self, name: str) -> str:
        return self.prefix + name

    def routes(self) -> dict[str, str]:
        """Kafka topic -> Mongo collection."""
        return {self.t("roaddesk-queue"): self.roaddesk_collection, self.t("hazard-state"): self.state_collection}


@dataclass
class Op:
    kind: str                 # "upsert" | "delete"
    collection: str
    cell_id: str
    ts: int = 0
    doc: dict = field(default_factory=dict)


BRAKE_PREFIX = "hb:"


def _key(key) -> str | None:
    if key is None:
        return None
    return key.decode("utf-8", "replace") if isinstance(key, (bytes, bytearray)) else str(key)


def to_op(cfg: Config, topic: str, key, value, partition: int, offset: int, now_ms: int) -> tuple[Op | None, str]:
    """Return (op, reason). op None means skip; reason says why ('ok', 'tombstone-ignored', 'bad:...')."""
    coll = cfg.routes().get(topic)
    if coll is None:
        return None, "bad:topic"
    k = _key(key)
    if value is None:
        if coll == cfg.state_collection and k and CELL_RE.match(k.removeprefix(BRAKE_PREFIX)):
            return Op("delete", coll, k), "ok"
        return None, "tombstone-ignored"
    try:
        rec = json.loads(value)
    except (ValueError, UnicodeDecodeError):
        return None, "bad:json"
    if not isinstance(rec, dict):
        return None, "bad:not-object"
    cell = rec.get("cell_id")
    if not isinstance(cell, str) or not CELL_RE.match(cell):
        return None, "bad:cell_id"
    doc_id = BRAKE_PREFIX + cell if rec.get("type") == "harsh_braking" else cell
    if k is not None and k != doc_id:
        return None, "bad:key-mismatch"
    ts = rec.get("event_ts_ms")
    if not isinstance(ts, int) or isinstance(ts, bool) or ts < 0:
        return None, "bad:event_ts_ms"
    doc = dict(rec)
    doc.pop("_id", None)
    doc["archived_ms"] = now_ms
    doc["kafka"] = {"topic": topic, "partition": partition, "offset": offset}
    return Op("upsert", coll, doc_id, ts, doc), "ok"


class Archiver:
    """Collects ops per (collection, cell), keeping only the newest, and flushes them to a store.

    store.apply(collection, ops) -> Counter of outcomes ('upserted', 'replaced', 'stale', 'deleted').
    """

    def __init__(self, cfg: Config, store, clock=time.time):
        self.cfg, self.store, self.clock = cfg, store, clock
        self.pending: dict[tuple[str, str], Op] = {}
        self.counts: Counter = Counter()
        self.offsets: dict[tuple[str, int], int] = {}   # (topic, partition) -> next offset to commit

    def add(self, topic: str, key, value, partition: int, offset: int) -> None:
        self.counts["in"] += 1
        op, why = to_op(self.cfg, topic, key, value, partition, offset, int(self.clock() * 1000))
        if op is None:
            self.counts[why] += 1
            if why.startswith("bad:") and (self.counts[why] <= 3 or self.counts[why] % 100 == 0):
                log.warning("skipped record %s p%d@%d: %s", topic, partition, offset, why)
        else:
            slot = (op.collection, op.cell_id)
            old = self.pending.get(slot)
            # a later record in the same partition wins; among upserts keep the newest event time
            if old is None or op.kind == "delete" or old.kind == "delete" or op.ts >= old.ts:
                self.pending[slot] = op
            else:
                self.counts["stale-in-batch"] += 1
        self.offsets[(topic, partition)] = offset + 1

    def due(self, last_flush: float, now: float) -> bool:
        return bool(self.pending or self.offsets) and (
            len(self.pending) >= self.cfg.batch_max or now - last_flush >= self.cfg.flush_s)

    def flush(self) -> dict[tuple[str, int], int]:
        """Write pending ops; on success return the offsets that are now safe to commit and clear them.
        On a store error the ops stay pending (retried next flush) and the exception propagates."""
        by_coll: dict[str, list[Op]] = {}
        for op in self.pending.values():
            by_coll.setdefault(op.collection, []).append(op)
        for coll, ops in by_coll.items():
            self.counts.update(self.store.apply(coll, ops))
        self.pending.clear()
        done, self.offsets = self.offsets, {}
        return done
