"""hazardmesh-advisor entry point: Condense Custom Transform (or external Kafka client)."""
from __future__ import annotations

import logging
import os
import signal
import sys
import time

from .advisor import Advisor, Config

log = logging.getLogger("hazardmesh.advisor")


def handle(advisor: Advisor, cfg: Config, topic: str, key, value) -> None:
    if topic == cfg.t("positions"):
        advisor.on_position(value)
    elif topic in (cfg.t("hazard-state"), cfg.t("hazards-ui")):
        advisor.on_hazard(value, key.decode() if isinstance(key, bytes) else key)


def run(advisor: Advisor, cfg: Config, consumer, sink, stop=lambda: False, health_s: float = 5.0,
        max_idle_polls: int | None = None) -> None:
    """Main loop. consumer: poll()/close(); sink: send/poll/flush. Tests pass fakes and max_idle_polls."""
    last_health = last_log = time.monotonic()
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
                handle(advisor, cfg, msg.topic(), msg.key(), msg.value())
            now = time.monotonic()
            if health_s and now - last_health >= health_s:
                advisor.sweep()
                advisor.emit_health()
                last_health = now
            if now - last_log >= 30:
                log.info("counts %s cells=%d pairs=%d", dict(advisor.counts), len(advisor.cells), len(advisor.pairs))
                last_log = now
            sink.poll()
    finally:
        consumer.close()
        left = sink.flush()
        log.info("stopped counts=%s unflushed=%s", dict(advisor.counts), left)


def main(argv=None) -> int:
    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"), stream=sys.stderr,
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    cfg = Config.from_env()
    from . import kafka_io

    sink = kafka_io.KafkaSink("hazardmesh-advisor")
    advisor = Advisor(cfg, sink.send)
    consumer = kafka_io.AssignedConsumer(cfg.t("advisor"), begin=[cfg.t("hazard-state")],
                                         end=[cfg.t("hazards-ui"), cfg.t("positions")], client_id="hazardmesh-advisor")
    stop = {"flag": False}
    signal.signal(signal.SIGTERM, lambda *_: stop.update(flag=True))
    signal.signal(signal.SIGINT, lambda *_: stop.update(flag=True))
    log.info("joining %s x %s -> %s", cfg.t("positions"), cfg.t("hazard-state"), cfg.t("advisories"))
    run(advisor, cfg, consumer, sink, stop=lambda: stop["flag"], health_s=float(os.environ.get("ADVISOR_HEALTH_S", 5)))
    return 0 if sink.failed == 0 else 1
