"""Record feeds for the gateway. KafkaFeed reads Condense Kafka in a thread; tests use FakeFeed."""
from __future__ import annotations

import logging
import threading
import time
from typing import Callable

from .state import Config

log = logging.getLogger("hazardmesh.gateway.feed")
OnRecord = Callable[[str, object, object], None]


class FeedStatus:
    def __init__(self):
        self.state = "starting"       # starting | ok | error | stopped
        self.last_record_ms: int | None = None
        self.records = 0
        self.error = ""
        self.topics: list[str] = []

    def as_dict(self) -> dict:
        return {"state": self.state, "last_record_ms": self.last_record_ms, "records": self.records,
                "error": self.error, "topics": self.topics}


class FakeFeed:
    """Test feed: records pushed with push() go straight to the hub."""

    def __init__(self):
        self.status = FeedStatus()
        self.on_record: OnRecord | None = None

    def start(self, on_record: OnRecord, stop: threading.Event) -> None:
        self.on_record = on_record
        self.status.state = "ok"

    def push(self, topic: str, key, value) -> None:
        assert self.on_record is not None, "feed not started"
        self.status.records += 1
        self.on_record(topic, key, value)


class KafkaFeed:
    """Compacted hazard-state, truth and vehicle alerts from the beginning (snapshot after a restart); live topics from now."""

    def __init__(self, cfg: Config):
        self.cfg = cfg
        self.begin = [cfg.t("hazard-state"), cfg.t("truth"), cfg.t(cfg.alerts_topic)]   # alerts: rebuild the last N
        self.end = [cfg.t(n) for n in ("hazards-ui", "roaddesk-queue", "positions", "advisories", "health", "dlq")]
        self.status = FeedStatus()
        self.thread: threading.Thread | None = None

    def start(self, on_record: OnRecord, stop: threading.Event) -> None:
        self.thread = threading.Thread(target=self._run, args=(on_record, stop), name="kafka-feed", daemon=True)
        self.thread.start()

    def _run(self, on_record: OnRecord, stop: threading.Event) -> None:
        from .kafka_io import AssignedConsumer

        while not stop.is_set():
            consumer = None
            try:
                consumer = AssignedConsumer(self.cfg.t("gateway"), self.begin, self.end, client_id="hazardmesh-gateway")
                while not stop.is_set():
                    msg = consumer.poll(0.5)
                    self.status.topics = sorted(consumer.assigned)
                    if msg is None:
                        continue
                    if msg.error():
                        self.status.error = str(msg.error())
                        log.warning("consumer error: %s", msg.error())
                        continue
                    self.status.state, self.status.error = "ok", ""
                    self.status.records += 1
                    self.status.last_record_ms = int(time.time() * 1000)
                    try:
                        on_record(msg.topic(), msg.key(), msg.value())
                    except Exception:   # one bad record must not stop the feed
                        log.exception("record from %s not handled", msg.topic())
            except Exception as e:     # rebuild the consumer after an unexpected failure
                self.status.state, self.status.error = "error", type(e).__name__
                log.exception("feed failed; restarting in 5 s")
                stop.wait(5)
            finally:
                if consumer is not None:
                    try:
                        consumer.close()
                    except Exception:
                        pass
        self.status.state = "stopped"
