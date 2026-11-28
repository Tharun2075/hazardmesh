"""Archiver logic, no network: fake consumer, fake store that behaves like the Mongo conditional upsert."""
import json
import pathlib
from collections import Counter

import pytest
from jsonschema import Draft202012Validator

from hazardmesh_archiver.app import flush_and_commit, run
from hazardmesh_archiver.archiver import Archiver, Config, to_op
from hazardmesh_archiver.store import mongo_uri, redact, upsert_filter

REPO = pathlib.Path(__file__).resolve().parents[3]
T0 = 1_795_800_000_000
CELL = "8a618925a347fff"
CELL2 = "8a618925a34ffff"
CFG = Config()
RD, HS = CFG.t("roaddesk-queue"), CFG.t("hazard-state")


def hazard(cell=CELL, ts=T0, state="confirmed", severity=2):
    return {"schema_version": 1, "cell_id": cell, "state": state, "vans_confirming": 3, "vans_required": 3,
            "severity": severity, "street_name": "Test Road", "lat": 12.96, "lon": 77.64,
            "first_seen_ms": T0 - 60_000, "last_seen_ms": ts, "expires_at_ms": ts + 3_600_000, "event_ts_ms": ts}


def enc(v):
    return None if v is None else json.dumps(v).encode()


class FakeStore:
    """Same outcome rules as MongoStore.apply: replace if stored event_ts_ms <= new, else stale."""

    def __init__(self, fail=0):
        self.db: dict[str, dict[str, dict]] = {}
        self.fail = fail
        self.calls = 0

    def apply(self, coll, ops):
        self.calls += 1
        if self.fail:
            self.fail -= 1
            raise RuntimeError("boom password=hunter2")  # guard-scan: allow (fake test fixture)
        out = Counter()
        c = self.db.setdefault(coll, {})
        for op in ops:
            if op.kind == "delete":
                out["deleted"] += int(c.pop(op.cell_id, None) is not None)
            elif op.cell_id not in c:
                c[op.cell_id] = dict(op.doc, _id=op.cell_id)
                out["upserted"] += 1
            elif c[op.cell_id].get("event_ts_ms", -1) <= op.ts:
                c[op.cell_id] = dict(op.doc, _id=op.cell_id)
                out["replaced"] += 1
            else:
                out["stale"] += 1
        return out


class Msg:
    def __init__(self, topic, key, value, partition=0, offset=0):
        self._t, self._k, self._v, self._p, self._o = topic, key, value, partition, offset

    def topic(self): return self._t
    def key(self): return self._k
    def value(self): return self._v
    def partition(self): return self._p
    def offset(self): return self._o
    def error(self): return None


class FakeConsumer:
    def __init__(self, msgs):
        self.msgs = list(msgs)
        self.commits = []
        self.closed = False

    def poll(self, _t):
        return self.msgs.pop(0) if self.msgs else None

    def commit(self, offsets):
        if offsets:
            self.commits.append(dict(offsets))

    def close(self):
        self.closed = True


def arch(store=None):
    return Archiver(Config(flush_s=0.0), store or FakeStore(), clock=lambda: (T0 + 5000) / 1000)


def test_upsert_keyed_by_cell_one_doc_per_cell():
    a = arch()
    for i, ts in enumerate([T0, T0 + 1000, T0 + 2000]):
        a.add(RD, CELL.encode(), enc(hazard(ts=ts)), 0, i)
    a.add(RD, CELL2.encode(), enc(hazard(cell=CELL2)), 1, 0)
    assert a.flush() == {(RD, 0): 3, (RD, 1): 1}
    docs = a.store.db["roaddesk"]
    assert set(docs) == {CELL, CELL2}
    assert docs[CELL]["event_ts_ms"] == T0 + 2000
    assert docs[CELL]["kafka"] == {"topic": RD, "partition": 0, "offset": 2}


def test_replay_is_idempotent():
    store = FakeStore()
    recs = [(RD, CELL, hazard(ts=T0)), (HS, CELL, hazard(ts=T0 + 500)), (RD, CELL2, hazard(cell=CELL2))]
    for _ in range(3):           # restart without commits: the same records come again
        a = arch(store)
        for i, (t, k, v) in enumerate(recs):
            a.add(t, k.encode(), enc(v), 0, i)
        a.flush()
    assert {c: len(d) for c, d in store.db.items()} == {"roaddesk": 2, "hazard_state": 1}
    assert store.db["hazard_state"][CELL]["event_ts_ms"] == T0 + 500


def test_older_record_never_rolls_back():
    store = FakeStore()
    a = arch(store)
    a.add(HS, CELL.encode(), enc(hazard(ts=T0 + 9000, state="expired")), 0, 10)
    a.flush()
    a.add(HS, CELL.encode(), enc(hazard(ts=T0, state="suspect")), 0, 3)
    a.flush()
    assert store.db["hazard_state"][CELL]["state"] == "expired"
    assert a.counts["stale"] == 1


def test_older_record_in_same_batch_is_dropped():
    a = arch()
    a.add(RD, CELL.encode(), enc(hazard(ts=T0 + 9000)), 0, 0)
    a.add(RD, CELL.encode(), enc(hazard(ts=T0)), 1, 0)
    a.flush()
    assert a.store.db["roaddesk"][CELL]["event_ts_ms"] == T0 + 9000
    assert a.counts["stale-in-batch"] == 1


def test_tombstone_deletes_state_but_not_roaddesk():
    a = arch()
    a.add(HS, CELL.encode(), enc(hazard()), 0, 0)
    a.add(RD, CELL.encode(), enc(hazard()), 0, 0)
    a.flush()
    a.add(HS, CELL.encode(), None, 0, 1)
    a.add(RD, CELL.encode(), None, 0, 1)
    a.flush()
    assert CELL not in a.store.db["hazard_state"]
    assert CELL in a.store.db["roaddesk"]          # the desk keeps its work item
    assert a.counts["deleted"] == 1 and a.counts["tombstone-ignored"] == 1


@pytest.mark.parametrize("key,value,why", [
    (CELL, b"{not json", "bad:json"),
    (CELL, b"[1,2]", "bad:not-object"),
    (CELL, json.dumps({**hazard(), "cell_id": "XYZ"}).encode(), "bad:cell_id"),
    (CELL2, enc(hazard()), "bad:key-mismatch"),
    (CELL, json.dumps({**hazard(), "event_ts_ms": "soon"}).encode(), "bad:event_ts_ms"),
])
def test_bad_records_are_counted_not_fatal(key, value, why):
    op, reason = to_op(CFG, RD, key.encode(), value, 0, 0, T0)
    assert op is None and reason == why
    a = arch()
    a.add(RD, key.encode(), value, 0, 7)
    assert a.counts[why] == 1
    assert a.flush() == {(RD, 0): 8}      # offset still advances: a bad record is not retried forever


def test_unknown_topic_is_ignored():
    op, reason = to_op(CFG, CFG.t("positions"), CELL.encode(), enc(hazard()), 0, 0, T0)
    assert op is None and reason == "bad:topic"


def test_stored_doc_keeps_the_hazard_contract():
    a = arch()
    a.add(HS, CELL.encode(), enc(hazard()), 2, 41)
    a.flush()
    doc = dict(a.store.db["hazard_state"][CELL])
    for extra in ("_id", "archived_ms", "kafka"):
        doc.pop(extra)
    Draft202012Validator(json.loads((REPO / "schemas" / "hazard.json").read_text())).validate(doc)


def test_commit_only_after_successful_write():
    store = FakeStore(fail=1)
    a = arch(store)
    cons = FakeConsumer([Msg(RD, CELL.encode(), enc(hazard()), 0, 5)])
    a.add(RD, CELL.encode(), enc(hazard()), 0, 5)
    assert flush_and_commit(a, cons) is False
    assert cons.commits == [] and a.pending and a.counts["store-errors"] == 1
    assert flush_and_commit(a, cons) is True
    assert cons.commits == [{(RD, 0): 6}] and not a.pending


def test_run_loop_retries_and_commits():
    store = FakeStore(fail=2)
    msgs = [Msg(RD, CELL.encode(), enc(hazard(ts=T0 + i)), 0, i) for i in range(4)]
    msgs += [Msg(HS, CELL2.encode(), enc(hazard(cell=CELL2)), 1, 0)]
    cons = FakeConsumer(msgs)
    a = arch(store)
    run(a, cons, max_idle_polls=3, sleep=lambda _s: None)
    assert cons.closed
    assert store.db["roaddesk"][CELL]["event_ts_ms"] == T0 + 3
    assert CELL2 in store.db["hazard_state"]
    last = {}
    for c in cons.commits:
        last.update(c)
    assert last == {(RD, 0): 4, (HS, 1): 1}


def test_uri_escapes_and_redact_hides_password():
    env = {"MONGO_HOST": "h.example.mongodb.net", "MONGO_USER": "u", "MONGO_PASSWORD": "p@ss/w:rd"}  # guard-scan: allow (fake test fixture)
    uri = mongo_uri(env)
    assert uri.startswith("mongodb+srv://u:p%40ss%2Fw%3Ard@h.example.mongodb.net/")  # guard-scan: allow (fake test fixture)
    assert "p@ss" not in redact(f"failed {uri} p@ss/w:rd", env)
    with pytest.raises(SystemExit):
        mongo_uri({"MONGO_HOST": "h"})


def test_upsert_filter_only_matches_not_newer():
    f = upsert_filter(CELL, T0)
    assert f["_id"] == CELL and {"event_ts_ms": {"$lte": T0}} in f["$or"]


def test_config_from_env():
    c = Config.from_env({"TOPIC_PREFIX": "x_", "ARCHIVER_BATCH_MAX": "7", "ARCHIVER_FLUSH_S": "0.5"})
    assert c.routes() == {"x_roaddesk-queue": "roaddesk", "x_hazard-state": "hazard_state"}
    assert (c.batch_max, c.flush_s) == (7, 0.5)


def test_brake_hotspot_stored_beside_pothole_and_tombstoned_alone():
    a = arch()
    hb = dict(hazard(), type="harsh_braking")
    a.add(HS, CELL.encode(), enc(hazard()), 0, 0)
    a.add(HS, ("hb:" + CELL).encode(), enc(hb), 0, 1)
    a.flush()
    assert a.store.db["hazard_state"][CELL].get("type") is None
    assert a.store.db["hazard_state"]["hb:" + CELL]["type"] == "harsh_braking"
    a.add(HS, ("hb:" + CELL).encode(), None, 0, 2)
    a.flush()
    assert "hb:" + CELL not in a.store.db["hazard_state"] and CELL in a.store.db["hazard_state"]
    op, reason = to_op(CFG, HS, CELL.encode(), enc(hb), 0, 3, T0)   # brake record under a pothole key
    assert op is None and reason == "bad:key-mismatch"
