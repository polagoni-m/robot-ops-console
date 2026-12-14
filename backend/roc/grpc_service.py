"""gRPC RobotLink server: one bidirectional stream per robot bridge."""

from __future__ import annotations

import asyncio
import logging
import re

import grpc
from opentelemetry import trace

from .hub import AckResult, Hub
from .tracing import extract_ctx
from .v1 import robot_pb2, robot_pb2_grpc

log = logging.getLogger("roc.grpc")
_ROBOT_ID_RE = re.compile(r"[A-Za-z0-9_.-]{1,64}")
_TELEMETRY_FIELDS = [f.name for f in robot_pb2.Telemetry.DESCRIPTOR.fields]


def telemetry_to_dict(t: robot_pb2.Telemetry) -> dict:
    return {name: getattr(t, name) for name in _TELEMETRY_FIELDS}


def dict_to_telemetry(d: dict) -> robot_pb2.Telemetry:
    return robot_pb2.Telemetry(**{k: v for k, v in d.items() if k in _TELEMETRY_FIELDS})


def command_to_pb(cmd: dict) -> robot_pb2.Command:
    return robot_pb2.Command(
        command_id=cmd["command_id"],
        robot_id=cmd["robot_id"],
        kind=cmd["kind"],
        params=cmd["params"],
        issued_at=cmd["issued_at"],
        trace=cmd.get("trace", {}),
        priority=cmd["priority"],
    )


class RobotLinkService(robot_pb2_grpc.RobotLinkServicer):
    def __init__(self, hub: Hub, on_telemetry=None):
        self.hub = hub
        self.on_telemetry = on_telemetry
        self.tracer = trace.get_tracer("roc.grpc")

    async def Connect(self, request_iterator, context):  # noqa: N802 (gRPC naming)
        first = await request_iterator.__anext__()
        if first.WhichOneof("msg") != "hello":
            await context.abort(grpc.StatusCode.FAILED_PRECONDITION, "first message must be hello")
        robot_id = first.hello.robot_id
        if not _ROBOT_ID_RE.fullmatch(robot_id):
            await context.abort(grpc.StatusCode.INVALID_ARGUMENT, "robot_id must match [A-Za-z0-9_.-]{1,64}")
        entry = self.hub.connect(robot_id, first.hello.kind)
        session = entry.session
        reader = asyncio.create_task(self._read(robot_id, request_iterator))
        try:
            while not reader.done() and entry.session == session:
                get = asyncio.create_task(entry.queue.get())
                done, _ = await asyncio.wait({get, reader}, return_when=asyncio.FIRST_COMPLETED)
                if get not in done:
                    get.cancel()
                    break
                cmd = get.result().command
                ctx = extract_ctx(cmd.get("trace", {}))
                with self.tracer.start_as_current_span(
                    "grpc.send_command", context=ctx, attributes={"robot.id": robot_id, "command.kind": cmd["kind"]}
                ):
                    yield robot_pb2.BackendMessage(command=command_to_pb(cmd))
        finally:
            reader.cancel()
            self.hub.disconnect(robot_id, session)

    async def _read(self, robot_id: str, it) -> None:
        try:
            async for msg in it:
                kind = msg.WhichOneof("msg")
                if kind == "telemetry":
                    d = telemetry_to_dict(msg.telemetry)
                    self.hub.on_telemetry(d)
                    if self.on_telemetry:
                        self.on_telemetry(d)
                elif kind == "ack":
                    a = msg.ack
                    self.hub.on_ack(
                        AckResult(
                            a.command_id, a.robot_id or robot_id, a.accepted, a.detail, a.robot_stamp, dict(a.trace)
                        )
                    )
                elif kind == "log":
                    self.hub.log(robot_id, msg.log.level, msg.log.text, msg.log.stamp)
        except grpc.aio.AioRpcError as e:  # pragma: no cover - peer went away
            log.info("stream from %s closed: %s", robot_id, e.code())


async def start_grpc_server(hub: Hub, bind: str, on_telemetry=None) -> grpc.aio.Server:
    server = grpc.aio.server(options=[("grpc.keepalive_time_ms", 10_000)])
    robot_pb2_grpc.add_RobotLinkServicer_to_server(RobotLinkService(hub, on_telemetry), server)
    port = server.add_insecure_port(bind)
    await server.start()
    server.bound_port = port  # type: ignore[attr-defined]
    return server
