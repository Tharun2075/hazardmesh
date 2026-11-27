"""Kafka in/out (pattern copied from services/sim). Settings from env only; nothing secret is logged."""
from __future__ import annotations

import json
import logging
import os
import sys
import time

log = logging.getLogger("hazardmesh.engine.kafka")


def base_conf(client_id: str) -> dict:
    """SASL_PLAINTEXT + SCRAM-SHA-512 from KAFKA_BOOTSTRAP / KAFKA_USER / KAFKA_PASSWORD."""
    missing = [k for k in ("KAFKA_BOOTSTRAP", "KAFKA_USER", "KAFKA_PASSWORD") if not os.environ.get(k)]
    if missing:
        raise SystemExit(f"missing env: {', '.join(missing)} (or use --stdin)")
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
    # broker-level errors; librdkafka reconnects with backoff by itself
    log.warning("kafka error: %s", err)
    if err.fatal():
        log.error("fatal kafka error, exiting so the platform restarts the service")
        sys.exit(3)


def make_consumer(group: str, client_id: str = "hazardmesh-engine"):
    from confluent_kafka import Consumer

    conf = base_conf(client_id)
    conf.update({"group.id": group, "auto.offset.reset": os.environ.get("ENGINE_OFFSET_RESET", "latest"),
                 "enable.auto.commit": True, "auto.commit.interval.ms": 2000,
                 "session.timeout.ms": 30000, "max.poll.interval.ms": 300000, "error_cb": _on_error})
    return Consumer(conf)


def read_compacted(topic: str, timeout_s: float = 20.0) -> list[tuple[str | None, bytes | None]]:
    """Read a compacted topic from the start to its current end (restart restore). No group commits."""
    from confluent_kafka import Consumer, KafkaException, TopicPartition

    conf = base_conf("hazardmesh-engine-restore")
    conf.update({"group.id": f"{topic}-restore-{os.getpid()}", "enable.auto.commit": False,
                 "auto.offset.reset": "earliest", "error_cb": _on_error})
    c = Consumer(conf)
    out: list[tuple[str | None, bytes | None]] = []
    try:
        md = c.list_topics(topic, timeout=10)
        tmeta = md.topics.get(topic)
        if tmeta is None or tmeta.error is not None:
            log.warning("restore: topic %s not readable (%s); starting empty", topic, tmeta.error if tmeta else "missing")
            return out
        ends, parts = {}, []
        for p in tmeta.partitions:
            lo, hi = c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
            if hi > lo:
                ends[p] = hi
                parts.append(TopicPartition(topic, p, lo))
        if not parts:
            return out
        c.assign(parts)
        deadline = time.time() + timeout_s
        while ends and time.time() < deadline:
            m = c.poll(1.0)
            if m is None or m.error():
                continue
            out.append((m.key().decode() if m.key() else None, m.value()))
            if m.offset() + 1 >= ends.get(m.partition(), 0):
                ends.pop(m.partition(), None)
    except KafkaException as e:
        log.warning("restore failed (%s); starting empty", e)
    finally:
        c.close()
    return out


class KafkaSink:
    def __init__(self, client_id: str = "hazardmesh-engine"):
        from confluent_kafka import Producer

        conf = base_conf(client_id)
        conf.update({"acks": "all", "message.send.max.retries": 10, "retry.backoff.ms": 250,
                     "retry.backoff.max.ms": 5000, "message.timeout.ms": 60000, "linger.ms": 20,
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
        payload = None if value is None else (value if isinstance(value, str) else
                                              json.dumps(value, separators=(",", ":"), allow_nan=False)).encode("utf-8")
        for attempt in range(50):
            try:
                self.p.produce(topic, key=key, value=payload, on_delivery=self._on_delivery)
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


class StdoutSink:
    """--stdin mode: one JSON line per output record {"topic", "key", "value"}."""

    def __init__(self, stream=None):
        self.stream = stream or sys.stdout
        self.sent = self.failed = 0

    def send(self, topic: str, key, value) -> None:
        self.stream.write(json.dumps({"topic": topic, "key": key, "value": value}, separators=(",", ":"), allow_nan=False) + "\n")
        self.sent += 1

    def poll(self) -> None:
        pass

    def flush(self, timeout: float = 10.0) -> int:
        self.stream.flush()
        return 0
