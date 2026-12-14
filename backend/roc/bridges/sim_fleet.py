"""Pure-Python simulated fleet (no ROS): N kinematic drones, each on its own gRPC stream.

Also exposes a small fault-injection HTTP API used by the alert-detection benchmark:
  POST /fault/{robot}/heartbeat   stop sending telemetry (stream stays open)
  POST /fault/{robot}/drain       battery drains 400x faster
  POST /fault/{robot}/battery     battery state of charge drops to ?pct= (default 15)
  POST /fault/{robot}/clear       clear faults (and recharge to 80%)
  GET  /robots                    fault state per robot
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import random
import time

import grpc

from ..grpc_service import dict_to_telemetry
from ..sim.model import AutoPilot, SimDrone
from ..tracing import extract_ctx, setup_tracing
from ..v1 import robot_pb2, robot_pb2_grpc

log = logging.getLogger("roc.simfleet")


class SimRobot:
    def __init__(self, robot_id: str, rng: random.Random, autopilot: bool, mtbi_s: float):
        lat = 42.3398 + rng.uniform(-0.01, 0.01)
        lon = -71.0892 + rng.uniform(-0.01, 0.01)
        self.drone = SimDrone(robot_id, home_lat=lat, home_lon=lon, battery=rng.uniform(40, 100))
        self.pilot = AutoPilot(self.drone, rng, mtbi_s) if autopilot else None
        self.heartbeat_killed = False
        self.out: asyncio.Queue = asyncio.Queue()
        self.sent = 0

    def fault_state(self) -> dict:
        return {
            "heartbeat_killed": self.heartbeat_killed,
            "drain_multiplier": self.drone.drain_multiplier,
            "battery_pct": round(self.drone.battery, 2),
            "mode": self.drone.mode,
        }


class Fleet:
    def __init__(
        self,
        target: str,
        n: int,
        rate_hz: float,
        seed: int,
        autopilot: bool,
        mtbi_s: float,
        prefix: str,
        trace_file: str | None,
    ):
        rng = random.Random(seed)
        self.target = target
        self.rate_hz = rate_hz
        self.robots = {f"{prefix}-{i:03d}": SimRobot(f"{prefix}-{i:03d}", rng, autopilot, mtbi_s) for i in range(n)}
        self.tracer = setup_tracing("roc-sim-bridge", trace_file)

    async def run_robot(self, channel: grpc.aio.Channel, r: SimRobot) -> None:
        stub = robot_pb2_grpc.RobotLinkStub(channel)

        async def requests():
            yield robot_pb2.BridgeMessage(
                hello=robot_pb2.Hello(robot_id=r.drone.robot_id, kind="sim-fleet", version="0.1.0")
            )
            while True:
                yield await r.out.get()

        while True:
            try:
                call = stub.Connect(requests())
                async for msg in call:
                    if msg.WhichOneof("msg") == "command":
                        self.handle_command(r, msg.command)
            except grpc.aio.AioRpcError as e:
                log.warning("%s stream error %s, reconnecting", r.drone.robot_id, e.code())
                await asyncio.sleep(1.0)
                r.out = asyncio.Queue()

    def handle_command(self, r: SimRobot, cmd: robot_pb2.Command) -> None:
        ctx = extract_ctx(dict(cmd.trace))
        with self.tracer.start_as_current_span(
            "bridge.execute", context=ctx, attributes={"robot.id": r.drone.robot_id, "command.kind": cmd.kind}
        ) as span:
            if r.pilot and cmd.kind in ("estop", "land"):
                r.pilot.paused = True  # operator took over
            if r.pilot and cmd.kind in ("reset",):
                r.pilot.paused = False
            ack = r.drone.command(cmd.kind, dict(cmd.params))
            span.set_attribute("command.accepted", ack.accepted)
        r.out.put_nowait(
            robot_pb2.BridgeMessage(
                ack=robot_pb2.CommandAck(
                    command_id=cmd.command_id,
                    robot_id=r.drone.robot_id,
                    accepted=ack.accepted,
                    detail=ack.detail,
                    robot_stamp=time.time(),
                )
            )
        )
        r.out.put_nowait(
            robot_pb2.BridgeMessage(
                log=robot_pb2.LogLine(
                    robot_id=r.drone.robot_id,
                    stamp=time.time(),
                    level="INFO",
                    text=f"cmd {cmd.kind} -> {'ok' if ack.accepted else 'rejected'}: {ack.detail}",
                )
            )
        )

    async def physics(self) -> None:
        dt = 1.0 / self.rate_hz
        nxt = time.monotonic()
        while True:
            for r in self.robots.values():
                r.drone.step(dt)
                if r.pilot:
                    note = r.pilot.tick(dt)
                    if note:
                        r.out.put_nowait(
                            robot_pb2.BridgeMessage(
                                log=robot_pb2.LogLine(
                                    robot_id=r.drone.robot_id, stamp=time.time(), level="INFO", text=note
                                )
                            )
                        )
                if not r.heartbeat_killed:
                    r.out.put_nowait(robot_pb2.BridgeMessage(telemetry=dict_to_telemetry(r.drone.telemetry())))
                    r.sent += 1
            nxt += dt
            await asyncio.sleep(max(0.0, nxt - time.monotonic()))

    async def control_api(self, port: int) -> None:
        import uvicorn
        from fastapi import FastAPI, HTTPException

        app = FastAPI(title="roc sim fleet control")

        def _get(rid: str) -> SimRobot:
            if rid not in self.robots:
                raise HTTPException(404, "unknown robot")
            return self.robots[rid]

        @app.get("/robots")
        def robots():
            return {rid: r.fault_state() for rid, r in self.robots.items()}

        @app.get("/stats")
        def stats():
            return {
                "robots": len(self.robots),
                "telemetry_sent": sum(r.sent for r in self.robots.values()),
                "rate_hz": self.rate_hz,
                "time": time.time(),
            }

        @app.post("/fault/{rid}/heartbeat")
        def kill_heartbeat(rid: str):
            r = _get(rid)
            r.heartbeat_killed = True
            return {"robot": rid, "t_inject": time.time()}

        @app.post("/fault/{rid}/drain")
        def drain(rid: str, multiplier: float = 400.0):
            r = _get(rid)
            r.drone.drain_multiplier = multiplier
            return {"robot": rid, "t_inject": time.time(), "battery_pct": r.drone.battery}

        @app.post("/fault/{rid}/battery")
        def battery_drop(rid: str, pct: float = 15.0):
            r = _get(rid)
            r.drone.battery = pct
            return {"robot": rid, "t_inject": time.time(), "battery_pct": pct}

        @app.post("/fault/{rid}/clear")
        def clear(rid: str):
            r = _get(rid)
            r.heartbeat_killed = False
            r.drone.drain_multiplier = 1.0
            r.drone.battery = max(r.drone.battery, 80.0)
            return {"robot": rid}

        cfg = uvicorn.Config(app, host="127.0.0.1", port=port, log_level="warning")
        await uvicorn.Server(cfg).serve()

    async def run(self, control_port: int) -> None:
        async with grpc.aio.insecure_channel(self.target) as channel:
            tasks = [asyncio.create_task(self.run_robot(channel, r)) for r in self.robots.values()]
            tasks.append(asyncio.create_task(self.physics()))
            if control_port:
                tasks.append(asyncio.create_task(self.control_api(control_port)))
            await asyncio.gather(*tasks)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--target", default="127.0.0.1:17051")
    ap.add_argument("-n", "--robots", type=int, default=20)
    ap.add_argument("--rate-hz", type=float, default=10.0)
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--prefix", default="sim")
    ap.add_argument("--no-autopilot", action="store_true")
    ap.add_argument("--mtbi-s", type=float, default=900.0, help="mean mission seconds between synthetic interventions")
    ap.add_argument("--control-port", type=int, default=17081)
    ap.add_argument("--trace-file", default="traces/sim-bridge.jsonl")
    a = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    fleet = Fleet(a.target, a.robots, a.rate_hz, a.seed, not a.no_autopilot, a.mtbi_s, a.prefix, a.trace_file)
    asyncio.run(fleet.run(a.control_port))


if __name__ == "__main__":
    main()
