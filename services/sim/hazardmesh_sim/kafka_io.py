"""Kafka output. Connection settings come from the environment only; nothing secret is logged."""
from __future__ import annotations

import json
import logging
import os
import sys
import time

log = logging.getLogger("hazardmesh.sim.kafka")


def kafka_conf_from_env(client_id: str) -> dict:
    """Producer config from KAFKA_BOOTSTRAP / KAFKA_USER / KAFKA_PASSWORD (SASL_PLAINTEXT, SCRAM-SHA-512)."""
    missing = [k for k in ("KAFKA_BOOTSTRAP", "KAFKA_USER", "KAFKA_PASSWORD") if not os.environ.get(k)]
    if missing:
        raise SystemExit(f"missing env: {', '.join(missing)} (or use --dry-run)")
    return {
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"],
        "security.protocol": os.environ.get("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT"),
        "sasl.mechanism": os.environ.get("KAFKA_SASL_MECHANISM", "SCRAM-SHA-512"),
        "sasl.username": os.environ["KAFKA_USER"],
        "sasl.password": os.environ["KAFKA_PASSWORD"],
        "client.id": client_id,
        # resilience: retries + reconnect backoff
        "acks": "all",
        "enable.idempotence": os.environ.get("KAFKA_IDEMPOTENCE", "false") == "true",
        "message.send.max.retries": 10,
        "retry.backoff.ms": 250,
        "retry.backoff.max.ms": 5000,
        "reconnect.backoff.ms": 500,
        "reconnect.backoff.max.ms": 10000,
        "message.timeout.ms": 60000,
        "socket.keepalive.enable": True,
        "linger.ms": 20,
        "compression.type": "lz4",
    }


class StdoutSink:
    """--dry-run: one JSON line per record: {"topic", "key", "value"} (value is a dict, or a str if malformed)."""

    def __init__(self, stream=None):
        self.stream = stream or sys.stdout
        self.sent = 0
        self.failed = 0

    def send(self, topic: str, key: str | None, value) -> None:
        self.stream.write(json.dumps({"topic": topic, "key": key, "value": value}, separators=(",", ":")) + "\n")
        self.sent += 1

    def poll(self) -> None:
        pass

    def flush(self, timeout: float = 10.0) -> int:
        self.stream.flush()
        return 0


class KafkaSink:
    def __init__(self, client_id: str = "hazardmesh-sim"):
        from confluent_kafka import Producer  # imported lazily so --dry-run needs no broker

        self.sent = 0
        self.failed = 0
        self.last_error: str | None = None
        conf = kafka_conf_from_env(client_id)
        conf["error_cb"] = self._on_error
        self.p = Producer(conf)
        log.info("producer ready (client.id=%s, protocol=%s)", client_id, conf["security.protocol"])

    def _on_error(self, err) -> None:
        # broker-level errors (connection lost etc.); librdkafka reconnects with backoff by itself
        self.last_error = str(err)
        log.warning("kafka error: %s", err)
        if err.fatal():
            log.error("fatal kafka error, exiting so the platform restarts the service")
            sys.exit(3)

    def _on_delivery(self, err, msg) -> None:
        if err is not None:
            self.failed += 1
            self.last_error = str(err)
            if self.failed <= 5 or self.failed % 100 == 0:
                log.warning("delivery failed (%d so far): %s", self.failed, err)
        else:
            self.sent += 1

    def send(self, topic: str, key: str | None, value) -> None:
        payload = value if isinstance(value, str) else json.dumps(value, separators=(",", ":"))
        for attempt in range(50):
            try:
                self.p.produce(topic, key=key, value=payload.encode("utf-8"), on_delivery=self._on_delivery)
                break
            except BufferError:
                # local queue full (broker slow or unreachable): serve callbacks and back off
                self.p.poll(min(0.1 * (attempt + 1), 2.0))
        else:
            self.failed += 1
            log.warning("dropped record for %s after local queue stayed full", topic)
        self.p.poll(0)

    def poll(self) -> None:
        self.p.poll(0)

    def flush(self, timeout: float = 30.0) -> int:
        deadline = time.time() + timeout
        left = self.p.flush(timeout)
        while left and time.time() < deadline:
            left = self.p.flush(1.0)
        return left
