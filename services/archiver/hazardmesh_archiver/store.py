"""MongoDB store (Atlas M0). Conditional upsert keyed by cell_id; nothing secret is logged."""
from __future__ import annotations

import logging
import os
from collections import Counter
from urllib.parse import quote_plus

log = logging.getLogger("hazardmesh.archiver.mongo")

DUPLICATE_KEY = 11000


def mongo_uri(env=None) -> str:
    """mongodb+srv URI from MONGO_HOST / MONGO_USER / MONGO_PASSWORD (or MONGO_URI as a whole)."""
    e = env if env is not None else os.environ
    if e.get("MONGO_URI"):
        return e["MONGO_URI"]
    missing = [k for k in ("MONGO_HOST", "MONGO_USER", "MONGO_PASSWORD") if not e.get(k)]
    if missing:
        raise SystemExit(f"missing env: {', '.join(missing)}")
    return (f"mongodb+srv://{quote_plus(e['MONGO_USER'])}:{quote_plus(e['MONGO_PASSWORD'])}@{e['MONGO_HOST']}/"
            f"?retryWrites=true&w=majority&appName=hazardmesh-archiver")


def redact(text: str, env=None) -> str:
    """Remove the password (raw and URL-quoted) from an error message before it is logged."""
    e = env if env is not None else os.environ
    out = str(text)
    for secret in filter(None, [e.get("MONGO_PASSWORD"), e.get("MONGO_URI")]):
        out = out.replace(secret, "***").replace(quote_plus(secret), "***")
    return out


def upsert_filter(cell_id: str, ts: int) -> dict:
    """Match the cell only if the stored copy is not newer. If it is newer, the upsert tries an insert
    with the same _id and Mongo rejects it as a duplicate key: that record is stale and is skipped."""
    return {"_id": cell_id, "$or": [{"event_ts_ms": {"$lte": ts}}, {"event_ts_ms": {"$exists": False}}]}


class MongoStore:
    def __init__(self, uri: str, db: str, timeout_ms: int = 10000):
        from pymongo import MongoClient

        self.client = MongoClient(uri, serverSelectionTimeoutMS=timeout_ms, connectTimeoutMS=timeout_ms,
                                  appname="hazardmesh-archiver")
        self.db = self.client[db]

    def ping(self) -> None:
        self.db.command("ping")

    def ensure_indexes(self, collections) -> None:
        for c in collections:
            self.db[c].create_index([("state", 1), ("severity", -1), ("last_seen_ms", -1)], name="desk_view")

    def apply(self, collection: str, ops) -> Counter:
        from pymongo import DeleteOne, UpdateOne
        from pymongo.errors import BulkWriteError

        reqs = []
        for op in ops:
            if op.kind == "delete":
                reqs.append(DeleteOne({"_id": op.cell_id}))
            else:
                doc = {k: v for k, v in op.doc.items() if k != "_id"}
                reqs.append(UpdateOne(upsert_filter(op.cell_id, op.ts), {"$set": doc}, upsert=True))
        out: Counter = Counter()
        if not reqs:
            return out
        try:
            res = self.db[collection].bulk_write(reqs, ordered=False)
            details = res.bulk_api_result
        except BulkWriteError as e:
            details = e.details
            other = [w for w in details.get("writeErrors", []) if w.get("code") != DUPLICATE_KEY]
            if other:
                raise RuntimeError(f"mongo write errors: {[w.get('code') for w in other]}") from None
            out["stale"] += len(details.get("writeErrors", []))
        out["upserted"] += details.get("nUpserted", 0)
        out["replaced"] += details.get("nMatched", 0)
        out["deleted"] += details.get("nRemoved", 0)
        return out

    def count(self, collection: str) -> int:
        return self.db[collection].count_documents({})
