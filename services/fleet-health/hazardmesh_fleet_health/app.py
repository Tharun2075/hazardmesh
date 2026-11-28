"""hazardmesh-fleet-health entry point: Condense Custom Transform (or external Kafka client)."""
from __future__ import annotations

import logging
import os
import signal
import sys
import time

from . import __version__
from .health import Config, FleetHealth

log = logging.getLogger("hazardmesh.fleet-health")


def run(fleet: FleetHealth, cfg: Config, consumer, sink, stop=lambda: False, max_idle_polls: int | None = None) -> None:
    """Main loop. consumer: poll()/close(); sink: send/poll/flush. Tests pass fakes and max_idle_polls."""
    last_log = time.monotonic()
    idle = 0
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
                fleet.on_record(msg.value(), msg.key(), msg.topic())
                store = getattr(consumer, "store", None)
                if store is not None:
                    store(msg)   # commit only what was processed
            now = time.monotonic()
            if now - last_log >= 30:
                log.info("counts %s vehicles=%d", dict(fleet.counts), len(fleet.vehicles))
                last_log = now
            sink.poll()
    finally:
        consumer.close()
        left = sink.flush()
        log.info("stopped counts=%s unflushed=%s", dict(fleet.counts), left)


def main(argv=None) -> int:
    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"), stream=sys.stderr,
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    cfg = Config.from_env()
    from . import kafka_io

    sink = kafka_io.KafkaSink("hazardmesh-fleet-health")
    fleet = FleetHealth(cfg, sink.send)
    consumer = kafka_io.GroupConsumer(cfg.t("fleet-health"), [cfg.t("bg-telemetry")], client_id="hazardmesh-fleet-health")
    stop = {"flag": False}
    signal.signal(signal.SIGTERM, lambda *_: stop.update(flag=True))
    signal.signal(signal.SIGINT, lambda *_: stop.update(flag=True))
    log.info("fleet-health %s watching %s (group %s) -> %s (raise %d of %d, clear after %d)", __version__,
             cfg.t("bg-telemetry"), consumer.group, cfg.t(cfg.alerts_topic), cfg.n, cfg.m, cfg.clear_n)
    run(fleet, cfg, consumer, sink, stop=lambda: stop["flag"])
    return 0 if sink.failed == 0 else 1
