"""Kafka in/out (pattern copied from services/sim and services/engine). Settings from env only; nothing secret is logged."""
from __future__ import annotations

import json
import logging
import os
import sys

log = logging.getLogger("hazardmesh.fleet-health.kafka")


def base_conf(client_id: str) -> dict:
    """SASL_PLAINTEXT + SCRAM-SHA-512 from KAFKA_BOOTSTRAP / KAFKA_USER / KAFKA_PASSWORD."""
    missing = [k for k in ("KAFKA_BOOTSTRAP", "KAFKA_USER", "KAFKA_PASSWORD") if not os.environ.get(k)]
    if missing:
        raise SystemExit(f"missing env: {', '.join(missing)}")
    return {
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"],
        "security.protocol": os.environ.get("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT"),
        "sasl.mechanism": os.environ.get("KAFKA_SASL_MECHANISM", "SCRAM-SHA-512"),
        "sasl.username": os.environ["KAFKA_USER"],
        "sasl.password": os.environ["KAFKA_PASSWORD"],
        "client.id": client_id,
        "reconnect.backoff.ms": 500,
        "reconnect.backoff.max.ms": 10000,
        "socket.keepalive.enable": True,
    }


def _on_error(err) -> None:
    log.warning("kafka error: %s", err)
    if err.fatal():
        log.error("fatal kafka error, exiting so the platform restarts the service")
        sys.exit(3)


class AssignedConsumer:
    """Consumer that assigns partitions itself: `begin` topics from the start (compacted state),
    `end` topics from now (live). Topics missing at start are retried every 30 s."""

    def __init__(self, group: str, begin: list[str], end: list[str], client_id: str):
        from confluent_kafka import Consumer

        conf = base_conf(client_id)
        conf.update({"group.id": group, "enable.auto.commit": False, "auto.offset.reset": "latest",
                     "session.timeout.ms": 30000, "error_cb": _on_error})
        self.c = Consumer(conf)
        self.begin, self.end = list(begin), list(end)
        self.assigned: set[str] = set()
        self._next_meta = 0.0

    def _assign_missing(self) -> None:
        import time

        from confluent_kafka import OFFSET_BEGINNING, OFFSET_END, KafkaException, TopicPartition

        if time.monotonic() < self._next_meta:
            return
        self._next_meta = time.monotonic() + 30
        want = [t for t in self.begin + self.end if t not in self.assigned]
        if not want:
            return
        try:
            md = self.c.list_topics(timeout=10)
        except KafkaException as e:
            log.warning("metadata failed: %s", e)
            return
        parts = []
        for t in want:
            tm = md.topics.get(t)
            if tm is None or tm.error is not None:
                log.warning("topic %s not available yet; retry in 30 s", t)
                continue
            off = OFFSET_BEGINNING if t in self.begin else OFFSET_END
            parts += [TopicPartition(t, p, off) for p in tm.partitions]
            self.assigned.add(t)
        if parts:
            self.c.incremental_assign(parts)
            log.info("assigned %s", sorted({p.topic for p in parts}))

    def poll(self, timeout: float):
        self._assign_missing()
        return self.c.poll(timeout)

    def close(self) -> None:
        self.c.close()


class KafkaSink:
    def __init__(self, client_id: str):
        from confluent_kafka import Producer

        conf = base_conf(client_id)
        conf.update({"acks": "all", "message.send.max.retries": 10, "retry.backoff.ms": 250,
                     "retry.backoff.max.ms": 5000, "message.timeout.ms": 60000, "linger.ms": 5,
                     "compression.type": "lz4", "error_cb": _on_error})
        self.sent = self.failed = 0
        self.p = Producer(conf)

    def _on_delivery(self, err, msg) -> None:
        if err is not None:
            self.failed += 1
            if self.failed <= 5 or self.failed % 100 == 0:
                log.warning("delivery failed (%d so far) on %s: %s", self.failed, msg.topic(), err)
        else:
            self.sent += 1

    def send(self, topic: str, key: str | None, value) -> None:
        payload = value if isinstance(value, str) else json.dumps(value, separators=(",", ":"), allow_nan=False)
        for attempt in range(50):
            try:
                self.p.produce(topic, key=key, value=payload.encode("utf-8"), on_delivery=self._on_delivery)
                break
            except BufferError:
                self.p.poll(min(0.1 * (attempt + 1), 2.0))
        else:
            self.failed += 1
            log.warning("dropped record for %s after local queue stayed full", topic)
        self.p.poll(0)

    def poll(self) -> None:
        self.p.poll(0)

    def flush(self, timeout: float = 30.0) -> int:
        return self.p.flush(timeout)
