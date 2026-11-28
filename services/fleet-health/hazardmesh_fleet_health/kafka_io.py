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


def group_conf(group: str, client_id: str, env=None) -> dict:
    """Consumer-group settings (no credentials): join `group`, store each offset after the record is
    processed and let librdkafka commit the stored offsets every 2 s (same cadence as the engine)."""
    env = os.environ if env is None else env
    return {"group.id": env.get("FLEET_GROUP_ID") or group, "client.id": client_id,
            "auto.offset.reset": env.get("FLEET_OFFSET_RESET", "latest"),
            "enable.auto.commit": True, "auto.commit.interval.ms": 2000, "enable.auto.offset.store": False,
            "session.timeout.ms": 30000}


class GroupConsumer:
    """Subscribes `topics` in a consumer group, so the broker tracks our lag. Call store(msg) once a
    record is processed; the stored offset is committed within 2 s (and on close)."""

    def __init__(self, group: str, topics: list[str], client_id: str):
        from confluent_kafka import Consumer

        conf = base_conf(client_id)
        conf.update(group_conf(group, client_id))
        conf["error_cb"] = _on_error
        self.group = conf["group.id"]
        self.c = Consumer(conf)
        self.c.subscribe(list(topics), on_assign=lambda _c, ps: log.info(
            "group %s assigned %s", self.group, sorted((p.topic, p.partition) for p in ps)))

    def poll(self, timeout: float):
        return self.c.poll(timeout)

    def store(self, msg) -> None:
        self.c.store_offsets(message=msg)

    def close(self) -> None:
        self.c.close()   # commits the last stored offsets and leaves the group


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
