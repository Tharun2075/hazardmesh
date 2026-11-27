"""hazardmesh-gateway: FastAPI. One SSE stream for the UI (web-draft/CONTRACT.md), /health, /demo/inject.

GET /events (alias /sse): `snapshot` first, then live events; `: ping` every 15 s.
State lives in memory, bounded; after a restart it is rebuilt from the compacted hazard-state topic.
"""
from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import random
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, StreamingResponse

from .demo import RateLimit, pothole_records
from .state import Config, State

log = logging.getLogger("hazardmesh.gateway")


@dataclass
class Settings:
    ping_s: float = 15.0
    health_s: float = 1.0
    accuracy_s: float = 10.0
    queue_max: int = 1_000          # per client; when full the oldest event is dropped
    max_clients: int = 200
    cors_origins: list = field(default_factory=lambda: ["*"])
    inject_enabled: bool = True
    inject_every_s: float = 10.0
    inject_gap_s: float = 2.5       # time between the three demo vans
    static_dir: str = ""
    max_events: int | None = None   # tests only: end each stream after this many events

    @classmethod
    def from_env(cls, env=None) -> "Settings":
        e = (env if env is not None else os.environ).get
        return cls(ping_s=float(e("GATEWAY_PING_S", 15)), queue_max=int(e("GATEWAY_QUEUE_MAX", 1000)),
                   max_clients=int(e("GATEWAY_MAX_CLIENTS", 200)),
                   cors_origins=[o.strip() for o in e("GATEWAY_CORS_ORIGINS", "*").split(",") if o.strip()],
                   inject_enabled=e("GATEWAY_DEMO_INJECT", "1") == "1",
                   inject_every_s=float(e("GATEWAY_INJECT_EVERY_S", 10)),
                   static_dir=e("GATEWAY_STATIC_DIR", ""))


def sse(event: str, data: dict) -> str:
    return f"event: {event}\ndata: {json.dumps(data, separators=(',', ':'), allow_nan=False)}\n\n"


class Broadcaster:
    """Fan-out from any thread to the asyncio queue of every connected client (bounded)."""

    def __init__(self, queue_max: int, max_clients: int):
        self.queue_max, self.max_clients = queue_max, max_clients
        self.subs: dict[asyncio.Queue, asyncio.AbstractEventLoop] = {}
        self.lock = threading.Lock()
        self.dropped = 0

    def add(self) -> asyncio.Queue | None:
        with self.lock:
            if len(self.subs) >= self.max_clients:
                return None
            q: asyncio.Queue = asyncio.Queue(maxsize=self.queue_max)
            self.subs[q] = asyncio.get_running_loop()
            return q

    def remove(self, q: asyncio.Queue) -> None:
        with self.lock:
            self.subs.pop(q, None)

    def _offer(self, q: asyncio.Queue, events: list) -> None:
        for ev in events:
            if q.full():
                q.get_nowait()
                self.dropped += 1
            q.put_nowait(ev)

    def publish(self, events: list) -> None:
        if not events:
            return
        with self.lock:
            subs = list(self.subs.items())
        for q, loop in subs:
            with contextlib.suppress(RuntimeError):   # loop closed during shutdown
                loop.call_soon_threadsafe(self._offer, q, events)

    def __len__(self) -> int:
        return len(self.subs)


class Hub:
    def __init__(self, state: State, bc: Broadcaster):
        self.state, self.bc = state, bc

    def on_record(self, topic: str, key, value) -> None:
        self.bc.publish(self.state.ingest(topic, key, value))


def create_app(cfg: Config | None = None, settings: Settings | None = None, feed=None,
               producer: Callable[[str, str | None, dict], None] | None = None,
               clock: Callable[[], float] = time.time) -> FastAPI:
    """feed: object with start(on_record, stop_event) and .status (KafkaFeed or FakeFeed).
    producer: send(topic, key, value) for /demo/inject, or None (inject answers 503)."""
    cfg = cfg or Config.from_env()
    settings = settings or Settings.from_env()
    state = State(cfg, clock=clock)
    bc = Broadcaster(settings.queue_max, settings.max_clients)
    hub = Hub(state, bc)
    stop = threading.Event()
    limiter = RateLimit(settings.inject_every_s)

    async def ticker():
        last_acc = 0.0
        while not stop.is_set():
            await asyncio.sleep(settings.health_s)
            events = state.sweep()
            events.append(("topic_health", state.topic_health()))
            now = time.monotonic()
            if now - last_acc >= settings.accuracy_s:
                last_acc = now
                acc = state.accuracy()
                if acc is not None:
                    events.append(("accuracy_stats", acc))
            bc.publish(events)

    @contextlib.asynccontextmanager
    async def lifespan(app: FastAPI):
        if feed is not None:
            feed.start(hub.on_record, stop)
        task = asyncio.create_task(ticker())
        try:
            yield
        finally:
            stop.set()
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task

    app = FastAPI(title="hazardmesh-gateway", lifespan=lifespan)
    app.add_middleware(CORSMiddleware, allow_origins=settings.cors_origins, allow_methods=["GET", "POST", "OPTIONS"],
                       allow_headers=["content-type"], max_age=3600)
    app.state.hub, app.state.state, app.state.bc, app.state.settings = hub, state, bc, settings

    async def events(request: Request):
        q = bc.add()
        if q is None:
            return JSONResponse({"error": "too many clients"}, status_code=503)
        loop = asyncio.get_running_loop()

        async def gen():
            try:
                yield "retry: 3000\n\n"
                yield sse("snapshot", state.snapshot())   # subscribed first, so nothing falls between
                sent, next_ping = 1, loop.time() + settings.ping_s
                while settings.max_events is None or sent < settings.max_events:
                    try:
                        name, data = await asyncio.wait_for(q.get(), timeout=max(0.0, next_ping - loop.time()))
                        yield sse(name, data)
                        sent += 1
                    except asyncio.TimeoutError:
                        pass
                    if loop.time() >= next_ping:
                        yield ": ping\n\n"
                        next_ping = loop.time() + settings.ping_s
            finally:
                bc.remove(q)

        return StreamingResponse(gen(), media_type="text/event-stream",
                                 headers={"Cache-Control": "no-cache, no-transform", "X-Accel-Buffering": "no",
                                          "Connection": "keep-alive"})

    app.add_api_route("/events", events, methods=["GET"])
    app.add_api_route("/sse", events, methods=["GET"], include_in_schema=False)

    @app.get("/health")
    def health():
        h = state.last_health or {}
        return {"status": "ok", "service": "hazardmesh-gateway", "server_ts_ms": state.now_ms(),
                "kafka": feed.status.as_dict() if feed is not None else {"state": "off"},
                "clients": len(bc), "events_dropped": bc.dropped, "vans": len(state.vans), "cells": len(state.cells),
                "bad_records": state.bad, "stages": h.get("stages", state.stage_states())}

    @app.post("/demo/inject", status_code=202)
    async def inject(request: Request):
        try:
            body = await request.json()
        except ValueError:
            body = None
        if not isinstance(body, dict) or body.get("scenario") != "pothole":
            return JSONResponse({"error": 'body must be {"scenario": "pothole"}'}, status_code=400)
        if not settings.inject_enabled or producer is None:
            return JSONResponse({"error": "demo inject is off"}, status_code=503)
        if not limiter.allow():
            return JSONResponse({"error": f"one inject per {settings.inject_every_s:g} s"}, status_code=429)
        where, recs = pothole_records(int(clock() * 1000), random.Random())

        async def send_staggered():
            for i, r in enumerate(recs):
                if i:
                    await asyncio.sleep(settings.inject_gap_s)
                r["event_ts_ms"] = int(clock() * 1000)
                producer(cfg.t("raw-telemetry"), r["vehicle_id"], r)

        app.state.last_inject = asyncio.create_task(send_staggered())
        return {"accepted": True, "scenario": "pothole", **where}

    if settings.static_dir and Path(settings.static_dir).is_dir():   # optional: serve the UI build
        from fastapi.staticfiles import StaticFiles
        app.mount("/", StaticFiles(directory=settings.static_dir, html=True), name="ui")
    return app
