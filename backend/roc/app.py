"""FastAPI application: REST + WebSocket telemetry + command API + metrics + diagnostics + WebRTC."""

from __future__ import annotations

import asyncio
import json
import logging
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Literal

from fastapi import Depends, FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect, status
from fastapi.responses import FileResponse, JSONResponse, Response
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field, model_validator

from . import __version__
from .auth import CONSOLE_ROLES, TokenService, User, UserStore, current_user, require_operator
from .config import Settings, get_settings
from .diagnostics import build_bundle, version_info
from .grpc_service import start_grpc_server
from .hub import Hub, RobotOfflineError
from .metrics import Metrics
from .sim.model import ALT_MAX, ALT_MIN
from .tracing import extract_ctx, inject_dict, setup_tracing, shutdown_tracing
from .webrtc import WebRTCManager

log = logging.getLogger("roc.api")

CommandKind = Literal["arm", "takeoff", "goto", "land", "reset"]


class LoginRequest(BaseModel):
    username: str
    password: str


class CommandRequest(BaseModel):
    robot_id: str = Field(min_length=1, max_length=64)
    kind: CommandKind
    params: dict[str, float] = Field(default_factory=dict)

    @model_validator(mode="after")
    def _check_params(self):
        p = self.params
        allowed = {"arm": set(), "land": set(), "reset": set(), "takeoff": {"alt_m"}, "goto": {"lat", "lon", "alt_m"}}
        extra = set(p) - allowed[self.kind]
        if extra:
            raise ValueError(f"unexpected params for {self.kind}: {sorted(extra)}")
        if self.kind == "takeoff":
            alt = p.get("alt_m", 10.0)
            if not ALT_MIN <= alt <= ALT_MAX:
                raise ValueError(f"alt_m must be in [{ALT_MIN}, {ALT_MAX}]")
        if self.kind == "goto":
            if "lat" not in p or "lon" not in p:
                raise ValueError("goto requires lat and lon")
            if not (-90 <= p["lat"] <= 90 and -180 <= p["lon"] <= 180):
                raise ValueError("lat/lon out of range")
            if "alt_m" in p and not ALT_MIN <= p["alt_m"] <= ALT_MAX:
                raise ValueError(f"alt_m must be in [{ALT_MIN}, {ALT_MAX}]")
        return self


class ConfirmRequest(BaseModel):
    confirm_token: str


class UiSpan(BaseModel):
    trace_id: str = Field(pattern=r"^[0-9a-f]{32}$")
    span_id: str = Field(pattern=r"^[0-9a-f]{16}$")
    name: str = Field(max_length=100)
    start_ms: float
    end_ms: float
    attributes: dict[str, str | float | int | bool] = Field(default_factory=dict, max_length=32)


class WebRTCOffer(BaseModel):
    sdp: str
    type: str


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or get_settings()
    hub = Hub()
    metrics = Metrics(hub)
    tracer = setup_tracing("roc-api", settings.trace_file)
    webrtc = WebRTCManager()
    used_confirm_jti: dict[str, float] = {}
    feed = None
    if settings.nats_url:
        from .events.config import EventSettings
        from .events.console_feed import ConsoleFeed

        def broadcast(ev: dict) -> None:
            for q in list(hub.listeners):
                q.put_nowait(ev)

        feed = ConsoleFeed(EventSettings(), broadcast, metrics)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        server = await start_grpc_server(hub, settings.grpc_bind, on_telemetry=lambda _t: metrics.telemetry_msgs.inc())
        app.state.grpc_port = server.bound_port
        log.info("gRPC RobotLink listening on %s", settings.grpc_bind)
        if feed:
            feed.start()
        try:
            yield
        finally:
            if feed:
                await feed.stop()
            await webrtc.close()
            await server.stop(grace=0.5)
            shutdown_tracing()

    app = FastAPI(title="robot-ops-console", version=__version__, lifespan=lifespan)
    app.state.settings = settings
    app.state.hub = hub
    app.state.metrics = metrics
    app.state.tokens = TokenService(settings)
    app.state.users = UserStore(settings.users)

    # ---------------------------------------------------------------- auth
    @app.post("/api/auth/login")
    def login(req: LoginRequest):
        user = app.state.users.authenticate(req.username, req.password)
        if not user:
            raise HTTPException(status.HTTP_401_UNAUTHORIZED, "bad credentials")
        return {
            "access_token": app.state.tokens.issue(user),
            "token_type": "bearer",
            "role": user.role,
            "username": user.username,
            "expires_in": settings.jwt_ttl_s,
        }

    @app.get("/api/me")
    def me(user: User = Depends(current_user)):
        return {"username": user.username, "role": user.role}

    app.state.loops = lambda: feed.loops if feed else []

    @app.get("/healthz")
    def healthz():
        stuck = [x.name for x in app.state.loops() if not x.alive]
        body = {
            "ok": not stuck,
            "robots": len(hub.robots),
            **version_info(),
            **({"dead_loops": stuck} if stuck else {}),
        }
        return JSONResponse(body, 503 if stuck else 200)

    # ---------------------------------------------------------------- fleet
    @app.get("/api/robots")
    def robots(_: User = Depends(current_user)):
        now = time.time()
        return [hub.summary(rid, now) for rid in sorted(hub.robots)]

    @app.get("/api/robots/{robot_id}")
    def robot(robot_id: str, _: User = Depends(current_user)):
        if robot_id not in hub.robots:
            raise HTTPException(404, "unknown robot")
        return {"summary": hub.summary(robot_id), "telemetry": hub.robots[robot_id].telemetry}

    @app.get("/api/fleet/health")
    def fleet_health(_: User = Depends(current_user)):
        now = time.time()
        rows = [hub.summary(rid, now) for rid in hub.robots]
        hb_to = settings.heartbeat_timeout_s
        mission = sum(r["mission_s"] or 0 for r in rows)
        itv = sum(r["interventions"] or 0 for r in rows)
        return {
            "robots": len(rows),
            "online": sum(1 for r in rows if r["connected"] and (r["heartbeat_age_s"] or 1e9) < hb_to),
            "heartbeat_lost": sum(1 for r in rows if (r["heartbeat_age_s"] or 1e9) >= hb_to),
            "low_battery": sum(1 for r in rows if (r["battery_pct"] or 100) < 20),
            "estop": sum(1 for r in rows if r["mode"] == "ESTOP"),
            "fleet_mission_s": mission,
            "fleet_interventions": itv,
            "fleet_mtbi_s": mission / itv if itv else None,
            "telemetry_msgs_total": hub.telemetry_total,
        }

    # ---------------------------------------------------------------- missions (from the event services)
    @app.get("/api/missions")
    async def missions(_: User = Depends(current_user)):
        return {
            "enabled": feed is not None,
            "connected": feed is not None and feed.connected,
            "caught_up": feed is not None and feed.live,
            "missions": list(feed.missions.values()) if feed else [],
            "alerts": list(feed.alerts.values()) if feed else [],
        }

    # ---------------------------------------------------------------- commands
    @app.post("/api/commands")
    def prepare_command(req: CommandRequest, user: User = Depends(require_operator)):
        if req.robot_id not in hub.robots:
            raise HTTPException(404, "unknown robot")
        cmd = req.model_dump()
        token, _ = app.state.tokens.issue_confirm(user.username, cmd, settings.confirm_ttl_s)
        return {
            "confirm_token": token,
            "expires_in": settings.confirm_ttl_s,
            "command": cmd,
            "summary": f"{req.kind} {req.robot_id} {json.dumps(req.params) if req.params else ''}".strip(),
        }

    async def _dispatch(request: Request, robot_id: str, kind: str, params: dict, user: User) -> dict:
        ctx = extract_ctx(dict(request.headers))
        t0 = time.perf_counter()
        with tracer.start_as_current_span(
            "api.command",
            context=ctx,
            attributes={"robot.id": robot_id, "command.kind": kind, "user": user.username},
        ) as span:
            cmd = hub.new_command(robot_id, kind, params, trace=inject_dict())
            try:
                ack = await hub.dispatch(cmd, settings.ack_timeout_s)
            except RobotOfflineError:
                metrics.commands.labels(kind, "offline").inc()
                raise HTTPException(409, f"robot {robot_id} is not connected") from None
            dt = time.perf_counter() - t0
            span.set_attribute("command.accepted", ack.accepted)
            span.set_attribute("command.id", cmd["command_id"])
        metrics.command_latency.labels(kind).observe(dt)
        metrics.commands.labels(kind, "accepted" if ack.accepted else "rejected").inc()
        hub.log(robot_id, "INFO", f"{user.username} sent {kind} {params} -> {ack.accepted} ({ack.detail})")
        return {
            "command_id": cmd["command_id"],
            "robot_id": robot_id,
            "kind": kind,
            "accepted": ack.accepted,
            "detail": ack.detail,
            "server_ms": round(dt * 1000, 3),
        }

    @app.post("/api/commands/confirm")
    async def confirm_command(req: ConfirmRequest, request: Request, user: User = Depends(require_operator)):
        claims = app.state.tokens.decode(req.confirm_token, typ="confirm")
        if claims["sub"] != user.username:
            raise HTTPException(403, "confirmation token belongs to another user")
        now = time.time()
        for k, exp in list(used_confirm_jti.items()):
            if exp < now:
                used_confirm_jti.pop(k, None)
        if claims["jti"] in used_confirm_jti:
            raise HTTPException(409, "confirmation token already used")
        used_confirm_jti[claims["jti"]] = claims["exp"]
        cmd = claims["cmd"]
        return await _dispatch(request, cmd["robot_id"], cmd["kind"], cmd["params"], user)

    @app.post("/api/robots/{robot_id}/estop")
    async def estop(robot_id: str, request: Request, user: User = Depends(require_operator)):
        """E-stop needs no confirmation and pre-empts every queued command."""
        if robot_id not in hub.robots:
            raise HTTPException(404, "unknown robot")
        return await _dispatch(request, robot_id, "estop", {}, user)

    # ---------------------------------------------------------------- diagnostics / metrics
    @app.get("/api/robots/{robot_id}/diagnostics")
    def diagnostics(robot_id: str, _: User = Depends(require_operator)):
        if robot_id not in hub.robots:
            raise HTTPException(404, "unknown robot")
        data = build_bundle(hub, robot_id, settings, metrics.render().decode())
        fname = f"diag_{robot_id}_{time.strftime('%Y%m%dT%H%M%S')}.zip"
        return Response(
            data, media_type="application/zip", headers={"Content-Disposition": f'attachment; filename="{fname}"'}
        )

    @app.get("/metrics")
    def prom_metrics():
        return Response(metrics.render(), media_type="text/plain; version=0.0.4")

    # ---------------------------------------------------------------- tracing ingest (browser spans)
    web_trace = Path(settings.trace_file).with_name("web.jsonl") if settings.trace_file else None

    @app.post("/api/traces/ui", status_code=204)
    def ui_span(span: UiSpan, _: User = Depends(current_user)):
        if web_trace:
            web_trace.parent.mkdir(parents=True, exist_ok=True)
            rec = {
                "trace_id": span.trace_id,
                "span_id": span.span_id,
                "parent_span_id": None,
                "name": span.name,
                "service": "roc-web",
                "start_ns": int(span.start_ms * 1e6),
                "end_ns": int(span.end_ms * 1e6),
                "attributes": span.attributes,
            }
            with web_trace.open("a") as f:
                f.write(json.dumps(rec) + "\n")
        return Response(status_code=204)

    # ---------------------------------------------------------------- point clouds
    kitti_dir = Path(settings.data_dir) / "kitti"

    @app.get("/api/pointcloud/frames")
    def pc_frames():
        idx = kitti_dir / "index.json"
        if not idx.exists():
            return []
        return json.loads(idx.read_text())

    @app.get("/api/pointcloud/frames/{name}.bin")
    def pc_frame(name: str):
        p = (kitti_dir / "frames" / f"{name}.bin").resolve()
        if kitti_dir.resolve() not in p.parents or not p.exists():
            raise HTTPException(404, "no such frame")
        return FileResponse(p, media_type="application/octet-stream")

    @app.get("/api/pointcloud/frames/{name}/boxes")
    def pc_boxes(name: str):
        p = (kitti_dir / "boxes" / f"{name}.json").resolve()
        if kitti_dir.resolve() not in p.parents or not p.exists():
            return []
        return json.loads(p.read_text())

    # ---------------------------------------------------------------- WebRTC
    @app.post("/api/webrtc/offer")
    async def webrtc_offer(offer: WebRTCOffer, _: User = Depends(current_user)):
        if not settings.enable_webrtc:
            raise HTTPException(503, "webrtc disabled")
        return await webrtc.answer(offer.sdp, offer.type)

    # ---------------------------------------------------------------- WebSocket telemetry
    @app.websocket("/ws/telemetry")
    async def ws_telemetry(ws: WebSocket):
        token = ws.query_params.get("token", "")
        try:
            claims = app.state.tokens.decode(token)
        except HTTPException:
            await ws.close(code=4401)
            return
        if claims["role"] not in CONSOLE_ROLES:
            await ws.close(code=4403)
            return
        await ws.accept()
        metrics.ws_clients.inc()
        events: asyncio.Queue = asyncio.Queue()
        hub.listeners.add(events)
        last_version = 0
        try:
            await ws.send_json(
                {"type": "hello", "user": claims["sub"], "role": claims["role"], "server_time": time.time()}
            )

            async def reader():
                while True:
                    msg = await ws.receive_json()
                    if msg.get("type") == "ping":
                        await ws.send_json({"type": "pong", "t": msg.get("t"), "server_time": time.time()})

            rtask = asyncio.create_task(reader())
            try:
                while not rtask.done():
                    if time.time() >= claims["exp"]:
                        # the access token expired while the socket was open: make the client log in again
                        await ws.close(code=4401, reason="token expired")
                        break
                    changed = [r for r in hub.robots.values() if r.version > last_version and r.telemetry]
                    if changed:
                        last_version = max(r.version for r in changed)
                        await ws.send_json(
                            {"type": "telemetry", "server_time": time.time(), "robots": [r.telemetry for r in changed]}
                        )
                    while not events.empty():
                        await ws.send_json(events.get_nowait())
                    await asyncio.sleep(settings.ws_period_s)
            finally:
                rtask.cancel()
        except (WebSocketDisconnect, RuntimeError):
            pass
        finally:
            hub.listeners.discard(events)
            metrics.ws_clients.dec()

    if settings.web_dist and Path(settings.web_dist).exists():
        dist = Path(settings.web_dist)
        app.mount("/assets", StaticFiles(directory=dist / "assets"), name="assets")

        @app.get("/{path:path}", include_in_schema=False)
        def spa(path: str):
            f = (dist / path).resolve()
            if path and dist.resolve() in f.parents and f.is_file():
                return FileResponse(f)
            return FileResponse(dist / "index.html")

    @app.exception_handler(ValueError)
    async def _value_error(_req: Request, exc: ValueError):
        return JSONResponse({"detail": str(exc)}, status_code=422)

    return app


def main() -> None:
    import uvicorn

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    settings = get_settings()
    app = create_app(settings)
    if settings.nats_url:
        from .events.supervise import Watchdog

        Watchdog(app.state.loops).start()
    uvicorn.run(app, host="0.0.0.0", port=settings.http_port, log_level="warning")


if __name__ == "__main__":
    main()
