"""hazardmesh-archiver entry point: Condense custom output connector (or external Kafka client)."""
from __future__ import annotations

import logging
import os
import signal
import sys
import time

from .archiver import Archiver, Config

log = logging.getLogger("hazardmesh.archiver")


def flush_and_commit(arch: Archiver, consumer, redact=str) -> bool:
    """Flush pending writes, then commit their offsets. False (and nothing committed) on a store error."""
    try:
        done = arch.flush()
    except Exception as e:  # noqa: BLE001 (any store error: keep ops pending, retry later)
        arch.counts["store-errors"] += 1
        log.warning("mongo write failed (%d so far), will retry: %s", arch.counts["store-errors"], redact(e))
        return False
    try:
        consumer.commit(done)
    except Exception as e:  # noqa: BLE001 (commit lost: the records replay, the upsert makes that harmless)
        log.warning("offset commit failed: %s", e)
    return True


def run(arch: Archiver, consumer, stop=lambda: False, max_idle_polls: int | None = None,
        redact=str, backoff_max_s: float = 30.0, sleep=time.sleep) -> None:
    """Main loop. consumer: poll()/commit(offsets)/close(). Tests pass fakes and max_idle_polls."""
    last_flush = last_log = time.monotonic()
    idle, backoff = 0, 1.0
    try:
        while not stop():
            msg = consumer.poll(0.5)
            if msg is None:
                idle += 1
                if max_idle_polls is not None and idle >= max_idle_polls:
                    break
            elif msg.error():
                log.warning("consumer error: %s", msg.error())
            else:
                idle = 0
                arch.add(msg.topic(), msg.key(), msg.value(), msg.partition(), msg.offset())
            now = time.monotonic()
            if arch.due(last_flush, now):
                if flush_and_commit(arch, consumer, redact):
                    backoff = 1.0
                else:
                    sleep(backoff)
                    backoff = min(backoff * 2, backoff_max_s)
                last_flush = time.monotonic()
            if now - last_log >= 30:
                log.info("counts %s pending=%d", dict(arch.counts), len(arch.pending))
                last_log = now
    finally:
        if arch.pending or arch.offsets:
            flush_and_commit(arch, consumer, redact)
        consumer.close()
        log.info("stopped counts=%s pending=%d", dict(arch.counts), len(arch.pending))


def main(argv=None) -> int:
    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"), stream=sys.stderr,
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    cfg = Config.from_env()
    from . import kafka_io, store

    db = os.environ.get("MONGO_DB", "hazardmesh")
    mongo = store.MongoStore(store.mongo_uri(), db)
    try:
        mongo.ping()
        mongo.ensure_indexes(cfg.routes().values())
        log.info("mongo ok: db=%s collections=%s", db, sorted(cfg.routes().values()))
    except Exception as e:  # noqa: BLE001 (keep running: writes retry with backoff)
        log.warning("mongo not reachable yet: %s", store.redact(e))
    arch = Archiver(cfg, mongo)
    holder = {}

    def on_revoke(_parts):
        if "c" in holder and (arch.pending or arch.offsets):
            flush_and_commit(arch, holder["c"], store.redact)

    consumer = kafka_io.CommittingConsumer(cfg.t("archiver"), list(cfg.routes()), "hazardmesh-archiver", on_revoke)
    holder["c"] = consumer
    stop = {"flag": False}
    signal.signal(signal.SIGTERM, lambda *_: stop.update(flag=True))
    signal.signal(signal.SIGINT, lambda *_: stop.update(flag=True))
    log.info("archiving %s -> mongo db %s", cfg.routes(), db)
    run(arch, consumer, stop=lambda: stop["flag"], redact=store.redact)
    return 0
