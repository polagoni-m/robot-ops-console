"""HTTP shell shared by the event services: auth, tracing, limits, health, metrics."""

from __future__ import annotations

import logging
import re
import time
from collections.abc import Awaitable, Callable
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from opentelemetry import trace
from starlette.datastructures import Headers, MutableHeaders

from .. import __version__
from ..auth import TokenService
from ..tracing import setup_tracing, shutdown_tracing
from . import telemetry
from .config import EventSettings
from .supervise import Loop, Watchdog, dead

log = logging.getLogger("roc.events.http")

MAX_BODY = 1_000_000


OPS_PATHS = ("/healthz", "/readyz", "/metrics")


class BodyTooLargeError(HTTPException):
    def __init__(self):
        super().__init__(413, "body too large")


class HttpMiddleware:
    """Request metrics, trace id response header and a body size limit that also holds for chunked bodies.

    The server span itself comes from FastAPI's built-in OpenTelemetry support.
    """

    def __init__(self, app, metrics: telemetry.ServiceMetrics):
        self.app, self.metrics = app, metrics

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or scope["path"] in OPS_PATHS:
            await self.app(scope, receive, send)
            return
        t0 = time.perf_counter()
        status = 500
        seen = 0
        trace_id = trace.get_current_span().get_span_context().trace_id

        async def limited_receive():
            nonlocal seen
            msg = await receive()
            seen += len(msg.get("body", b""))
            if seen > MAX_BODY:
                raise BodyTooLargeError
            return msg

        async def tagged_send(msg):
            nonlocal status
            if msg["type"] == "http.response.start":
                status = msg["status"]
                h = MutableHeaders(scope=msg)
                h["x-trace-id"] = format(trace_id, "032x")
                h["x-content-type-options"] = "nosniff"
                h["cache-control"] = "no-store"
            await send(msg)

        try:
            length = Headers(scope=scope).get("content-length", "0")
            if not re.fullmatch(r"[0-9]{1,18}", length) or int(length) > MAX_BODY:
                await JSONResponse({"detail": "body too large"}, 413)(scope, receive, tagged_send)
                return
            await self.app(scope, limited_receive, tagged_send)
        finally:
            route = getattr(scope.get("route"), "path", "unmatched")
            self.metrics.http.labels(route, str(status)).inc()
            self.metrics.http_latency.labels(route).observe(time.perf_counter() - t0)


def create_service(
    name: str,
    settings: EventSettings,
    metrics: telemetry.ServiceMetrics,
    startup: Callable[[FastAPI], Awaitable[None]],
    shutdown: Callable[[FastAPI], Awaitable[None]],
    checks: Callable[[FastAPI], Awaitable[dict[str, bool]]],
    loops: Callable[[], list[Loop]] = list,
) -> FastAPI:
    settings.require_secret()
    setup_tracing(f"roc-{name}", settings.trace_file)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        app.state.stopping = False
        await startup(app)
        log.info("%s started", name)
        try:
            yield
        finally:
            app.state.stopping = True
            await shutdown(app)
            shutdown_tracing()
            log.info("%s stopped cleanly", name)

    app = FastAPI(
        title=f"roc-{name}",
        version=__version__,
        lifespan=lifespan,
        telemetry={"exclude": lambda scope: scope["path"] in OPS_PATHS},
    )
    app.state.settings = settings
    app.state.metrics = metrics
    app.state.loops = loops
    app.state.tokens = TokenService(settings)
    app.add_middleware(HttpMiddleware, metrics=metrics)

    @app.exception_handler(RequestValidationError)
    async def _invalid(_req, exc: RequestValidationError):
        # do not echo the rejected input
        return JSONResponse(
            {"detail": [{"loc": list(e["loc"]), "msg": e["msg"], "type": e["type"]} for e in exc.errors()[:20]]}, 422
        )

    @app.get("/healthz", tags=["ops"])
    async def healthz():
        """Liveness: the event loop answers and every background loop makes progress. Waiting for a dependency counts
        as progress, so a broken one does not get the process restarted."""
        stuck = dead(loops())
        return JSONResponse({"ok": not stuck, "service": name, "dead_loops": stuck}, 503 if stuck else 200)

    @app.get("/readyz", tags=["ops"])
    async def readyz():
        """Readiness: every dependency needed to do work is available."""
        c = await checks(app)
        ok = all(c.values()) and not app.state.stopping
        return JSONResponse({"ready": ok, "checks": c}, 200 if ok else 503)

    @app.get("/metrics", tags=["ops"])
    async def prom():
        return Response(metrics.render(), media_type="text/plain; version=0.0.4")

    return app


def serve(app: FastAPI, name: str, settings: EventSettings) -> None:
    import uvicorn

    telemetry.setup_logging(f"roc-{name}", settings.log_level)
    Watchdog(app.state.loops).start()  # an unhealthy container is not restarted by Docker, one that exits is
    uvicorn.run(
        app,
        host="0.0.0.0",
        port=settings.http_port,
        log_config=None,
        access_log=False,
        timeout_graceful_shutdown=5,
        server_header=False,
    )
