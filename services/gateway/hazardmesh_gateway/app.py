"""hazardmesh-gateway: FastAPI. One SSE stream for the UI (web-draft/CONTRACT.md), /health, /demo/inject.

GET /events (alias /sse): `snapshot` first, then live events (incl. `vehicle_alert` from fleet-health); `: ping` every 15 s. Public and read-only by
design (synthetic vans on OSM roads, no personal data); bounded by SSE_MAX_CLIENTS and a per-client queue
(a client that falls behind is disconnected, its browser reconnects and gets a fresh snapshot).
GET /roaddesk.geojson, /roaddesk.csv: confirmed potholes and braking hotspots as Open311-style rows for a
city works portal (civic.py), read from the cells already in memory.
POST /demo/inject: off unless GATEWAY_DEMO_INJECT=1 (404 when off); needs X-Demo-Token == DEMO_TOKEN.
ROOT_PATH: optional path prefix (Condense Expose HTTPs serves at https://app.condense.io/<deployment-uuid>);
routes answer both with and without it.
State lives in memory, bounded; after a restart it is rebuilt from the compacted hazard-state topic.
"""
from __future__ import annotations

import asyncio
import contextlib
import hmac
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
from fastapi.responses import JSONResponse, Response, StreamingResponse

from . import civic

from .demo import DEMO_VANS, RateLimit, pothole_records, raw_validator
from .state import Config, State

log = logging.getLogger("hazardmesh.gateway")


@dataclass
class Settings:
    ping_s: float = 15.0
    health_s: float = 1.0
    accuracy_s: float = 10.0
    queue_max: int = 1_000          # per client; a client whose queue is full is disconnected
    max_clients: int = 50
    cors_origins: list = field(default_factory=lambda: ["*"])   # "*" is for local dev; set ALLOWED_ORIGINS when deployed
    inject_enabled: bool = False
    demo_token: str = ""
    inject_every_s: float = 1.0
    inject_max_records: int = 50
    inject_gap_s: float = 2.5       # time between the three demo vans of the "pothole" scenario
    static_dir: str = ""
    root_path: str = ""
    max_events: int | None = None   # tests only: end each stream after this many events

    @classmethod
    def from_env(cls, env=None) -> "Settings":
        e = (env if env is not None else os.environ).get
        return cls(ping_s=float(e("GATEWAY_PING_S", 15)), queue_max=int(e("GATEWAY_QUEUE_MAX", 1000)),
                   max_clients=int(e("SSE_MAX_CLIENTS", 50)),
                   cors_origins=[o.strip() for o in e("ALLOWED_ORIGINS", "*").split(",") if o.strip()],
                   inject_enabled=e("GATEWAY_DEMO_INJECT", "0") == "1", demo_token=e("DEMO_TOKEN", ""),
                   inject_every_s=float(e("GATEWAY_INJECT_EVERY_S", 1)),
                   static_dir=e("GATEWAY_STATIC_DIR", ""), root_path=e("ROOT_PATH", "").rstrip("/"))


DROP = ("__drop__", None)   # put in a client's queue when it fell behind: its stream ends


class StripPrefix:
    """ASGI middleware: /<prefix>/x -> /x, so routes work whether or not the proxy strips the prefix."""

    def __init__(self, app, prefix: str):
        self.app, self.prefix = app, "/" + prefix.strip("/") if prefix.strip("/") else ""

    async def __call__(self, scope, receive, send):
        p = scope.get("path", "")
        if self.prefix and scope["type"] in ("http", "websocket") and (p == self.prefix or p.startswith(self.prefix + "/")):
            scope = dict(scope, path=p[len(self.prefix):] or "/")
        await self.app(scope, receive, send)


def sse(event: str, data: dict) -> str:
    return f"event: {event}\ndata: {json.dumps(data, separators=(',', ':'), allow_nan=False)}\n\n"


class Broadcaster:
    """Fan-out from any thread to the asyncio queue of every connected client (bounded)."""

    def __init__(self, queue_max: int, max_clients: int):
        self.queue_max, self.max_clients = queue_max, max_clients
        self.subs: dict[asyncio.Queue, asyncio.AbstractEventLoop] = {}
        self.lock = threading.Lock()
        self.dropped = 0              # clients disconnected because they fell behind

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
        with self.lock:
            if q not in self.subs:
                return
        if q.qsize() + len(events) > self.queue_max:   # slow client: drop it instead of growing memory
            while not q.empty():
                q.get_nowait()
            q.put_nowait(DROP)
            self.remove(q)
            self.dropped += 1
            return
        for ev in events:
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
                       allow_headers=["content-type", "x-demo-token"], max_age=3600)
    if settings.root_path:
        app.add_middleware(StripPrefix, prefix=settings.root_path)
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
                        if (name, data) == DROP:
                            return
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
                "clients": len(bc), "clients_dropped": bc.dropped, "vans": len(state.vans), "cells": len(state.cells),
                "bad_records": state.bad, "stages": h.get("stages", state.stage_states()),
                "fleet_health": state.fleet_health()}

    def civic_rows() -> list[dict]:
        with state.lock:
            return civic.requests(state.cells, state.confirmed_at, state.now_ms())

    @app.get("/roaddesk.geojson")
    def roaddesk_geojson():
        return JSONResponse(civic.geojson(civic_rows()), media_type="application/geo+json")

    @app.get("/roaddesk.csv")
    def roaddesk_csv():
        return Response(civic.to_csv(civic_rows()), media_type="text/csv; charset=utf-8",
                        headers={"Content-Disposition": 'attachment; filename="hazardmesh-roaddesk.csv"'})

    validate_raw = raw_validator()

    async def inject(request: Request):
        if not settings.inject_enabled:
            return JSONResponse({"detail": "Not Found"}, status_code=404)
        if not settings.demo_token or producer is None:
            return JSONResponse({"error": "demo inject is not configured"}, status_code=503)
        token = request.headers.get("x-demo-token", "")  # guard-scan: allow (header read)
        if not hmac.compare_digest(token.encode(), settings.demo_token.encode()):
            return JSONResponse({"error": "bad demo token"}, status_code=401)
        raw = await request.body()
        if len(raw) > 64_000:
            return JSONResponse({"error": "body too large"}, status_code=413)
        try:
            body = json.loads(raw)
        except ValueError:
            body = None
        if isinstance(body, dict) and "records" in body:
            recs = body["records"]
            if not isinstance(recs, list) or not 1 <= len(recs) <= settings.inject_max_records:
                return JSONResponse({"error": f"records: 1..{settings.inject_max_records} items"}, status_code=422)
            for i, r in enumerate(recs):
                errs = [e.message for e in validate_raw.iter_errors(r)]
                if errs:
                    return JSONResponse({"error": f"records[{i}] is not schemas/raw.json: {errs[0]}"}, status_code=422)
                if r["vehicle_id"] not in DEMO_VANS:
                    return JSONResponse({"error": f"records[{i}]: vehicle_id must be one of {list(DEMO_VANS)}"},
                                        status_code=422)
            where, gap = {"vehicles": sorted({r["vehicle_id"] for r in recs})}, 0.0
        elif isinstance(body, dict) and body.get("scenario") == "pothole":
            where, recs = pothole_records(int(clock() * 1000), random.Random())
            gap = settings.inject_gap_s
        else:
            return JSONResponse({"error": 'body must be {"scenario": "pothole"} or {"records": [...]}'}, status_code=400)
        if not limiter.allow():
            return JSONResponse({"error": f"one inject per {settings.inject_every_s:g} s"}, status_code=429)
        stamp = "records" not in body

        async def send_staggered():
            for i, r in enumerate(recs):
                if i and gap:
                    await asyncio.sleep(gap)
                if stamp:
                    r["event_ts_ms"] = int(clock() * 1000)
                producer(cfg.t("raw-telemetry"), r["vehicle_id"], r)

        app.state.last_inject = asyncio.create_task(send_staggered())
        return JSONResponse({"accepted": True, "records": len(recs), **where}, status_code=202)

    app.add_api_route("/demo/inject", inject, methods=["POST"], include_in_schema=settings.inject_enabled)

    if settings.static_dir and Path(settings.static_dir).is_dir():   # optional: serve the UI build
        from fastapi.staticfiles import StaticFiles
        app.mount("/", StaticFiles(directory=settings.static_dir, html=True), name="ui")
    return app
