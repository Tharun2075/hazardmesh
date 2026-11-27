"""hazardmesh-engine entry point: Condense Custom Transform (or external Kafka client), or --stdin replay."""
from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import sys
import time

from .engine import Config, Engine, loads_strict

log = logging.getLogger("hazardmesh.engine")


def run(engine: Engine, consumer, sink, in_topic: str, stop=lambda: False, health_s: float = 1.0,
        max_idle_polls: int | None = None) -> None:
    """Main loop. consumer: subscribe()/poll()/close() like confluent_kafka.Consumer; sink: send/poll/flush.
    Tests pass fakes and max_idle_polls so the loop ends when the fake runs dry."""
    consumer.subscribe([in_topic])
    last_health, last_log, idle = time.monotonic(), time.monotonic(), 0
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
                engine.process(msg.value(), msg.topic())
            now = time.monotonic()
            if health_s and now - last_health >= health_s:
                engine.emit_health()
                last_health = now
            if now - last_log >= 30:
                log.info("counts %s", dict(engine.counts))
                last_log = now
            sink.poll()
    finally:
        consumer.close()
        left = sink.flush()
        log.info("stopped counts=%s unflushed=%s", dict(engine.counts), left)


def run_stdin(engine: Engine, cfg: Config, lines) -> None:
    """Replay JSON lines (sim --dry-run output: {"topic","key","value"}, or bare raw records)."""
    raw_topic = cfg.t("raw-telemetry")
    for line in lines:
        line = line.strip()
        if not line:
            continue
        try:
            obj = loads_strict(line)
        except ValueError:
            engine.process(line, raw_topic)
            continue
        if isinstance(obj, dict) and "topic" in obj and "value" in obj:
            if obj["topic"] == raw_topic:
                engine.process(obj["value"], raw_topic)
        else:
            engine.process(obj, raw_topic)
    engine.emit_health()


def main(argv=None) -> int:
    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"), stream=sys.stderr,
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--stdin", action="store_true", default=os.environ.get("ENGINE_STDIN") == "1",
                    help="read JSON lines from stdin, write outputs as JSON lines to stdout (no Kafka)")
    ap.add_argument("--no-restore", action="store_true", default=os.environ.get("ENGINE_RESTORE", "1") == "0",
                    help="do not rebuild state from <prefix>hazard-state at start")
    a = ap.parse_args(argv)
    cfg = Config.from_env()
    from . import kafka_io

    if a.stdin:
        sink = kafka_io.StdoutSink()
        engine = Engine(cfg, sink.send)
        run_stdin(engine, cfg, sys.stdin)
        sink.flush()
        log.info("counts %s", dict(engine.counts))
        return 0

    sink = kafka_io.KafkaSink()
    engine = Engine(cfg, sink.send)
    if not a.no_restore:
        n = 0
        for _, val in kafka_io.read_compacted(cfg.t("hazard-state")):
            if val:
                try:
                    engine.restore(loads_strict(val))
                    n += 1
                except (ValueError, KeyError, TypeError) as e:
                    log.warning("restore: skipped one state record (%s)", type(e).__name__)
        log.info("restored %d cells from %s", n, cfg.t("hazard-state"))
    consumer = kafka_io.make_consumer(cfg.t("engine"))
    engine.start_catchup()   # old committed offsets / slow partitions: no DLQ flood on a cold start
    stop = {"flag": False}
    signal.signal(signal.SIGTERM, lambda *_: stop.update(flag=True))
    signal.signal(signal.SIGINT, lambda *_: stop.update(flag=True))
    log.info("consuming %s as group %s", cfg.t("raw-telemetry"), cfg.t("engine"))
    run(engine, consumer, sink, cfg.t("raw-telemetry"), stop=lambda: stop["flag"],
        health_s=float(os.environ.get("ENGINE_HEALTH_S", 1.0)))
    return 0 if sink.failed == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
