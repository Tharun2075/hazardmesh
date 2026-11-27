"""Kafka in (pattern copied from services/advisor). Settings from env only; nothing secret is logged."""
from __future__ import annotations

import logging
import os
import sys

log = logging.getLogger("hazardmesh.archiver.kafka")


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


class CommittingConsumer:
    """Subscribed consumer (group <prefix>archiver). Offsets are committed by the app only after the
    matching Mongo writes succeeded, so a crash replays records (harmless: the upsert is idempotent)."""

    def __init__(self, group: str, topics: list[str], client_id: str, on_revoke=None):
        from confluent_kafka import Consumer

        conf = base_conf(client_id)
        conf.update({"group.id": group, "enable.auto.commit": False, "auto.offset.reset": "earliest",
                     "session.timeout.ms": 30000, "max.poll.interval.ms": 300000, "error_cb": _on_error})
        self.c = Consumer(conf)
        kw = {"on_revoke": (lambda _c, parts: on_revoke(parts))} if on_revoke else {}
        self.c.subscribe(list(topics), **kw)

    def poll(self, timeout: float):
        return self.c.poll(timeout)

    def commit(self, offsets: dict[tuple[str, int], int]) -> None:
        from confluent_kafka import TopicPartition

        if offsets:
            self.c.commit(offsets=[TopicPartition(t, p, o) for (t, p), o in offsets.items()], asynchronous=False)

    def close(self) -> None:
        self.c.close()
