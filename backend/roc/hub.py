"""In-memory robot registry: latest telemetry, command queues, pending acks, logs."""

from __future__ import annotations

import asyncio
import itertools
import time
import uuid
from collections import deque
from dataclasses import dataclass, field

PRIORITY_ESTOP = 0
PRIORITY_NORMAL = 10


@dataclass(order=True)
class QueuedCommand:
    priority: int
    seq: int
    command: dict = field(compare=False)


@dataclass
class AckResult:
    command_id: str
    robot_id: str
    accepted: bool
    detail: str
    robot_stamp: float = 0.0
    trace: dict = field(default_factory=dict)


@dataclass
class RobotEntry:
    robot_id: str
    kind: str = "unknown"
    telemetry: dict = field(default_factory=dict)
    last_seen: float = 0.0  # wall clock (time.time) of last telemetry
    connected: bool = False
    version: int = 0
    queue: asyncio.PriorityQueue = field(default_factory=asyncio.PriorityQueue)
    logs: deque = field(default_factory=lambda: deque(maxlen=500))
    events: deque = field(default_factory=lambda: deque(maxlen=500))
    telemetry_count: int = 0
    connected_since: float = 0.0
    session: int = 0  # bumped on every bridge (re)connect


class RobotOfflineError(Exception):
    pass


class Hub:
    def __init__(self) -> None:
        self.robots: dict[str, RobotEntry] = {}
        self.pending: dict[str, asyncio.Future] = {}
        self.version = 0
        self._seq = itertools.count()
        self.listeners: set[asyncio.Queue] = set()
        self.telemetry_total = 0

    # ------------------------------------------------------------ registry
    def get(self, robot_id: str) -> RobotEntry:
        if robot_id not in self.robots:
            self.robots[robot_id] = RobotEntry(robot_id)
        return self.robots[robot_id]

    def connect(self, robot_id: str, kind: str) -> RobotEntry:
        r = self.get(robot_id)
        r.kind = kind
        r.connected = True
        r.connected_since = time.time()
        r.session += 1
        # A reconnecting bridge gets a fresh queue (carrying over anything still queued), so a
        # half-dead previous stream that is still waiting on the old queue cannot take its commands.
        old, r.queue = r.queue, asyncio.PriorityQueue()
        while not old.empty():
            r.queue.put_nowait(old.get_nowait())
        self.log(robot_id, "INFO", f"bridge connected ({kind}, session {r.session})")
        return r

    def disconnect(self, robot_id: str, session: int | None = None) -> None:
        r = self.get(robot_id)
        if session is not None and session != r.session:
            # an older stream closed after the bridge already reconnected: keep the robot online
            self.log(robot_id, "INFO", f"stale stream (session {session}) closed")
            return
        r.connected = False
        self.log(robot_id, "WARN", "bridge disconnected")
        # fail commands still waiting in the queue
        while not r.queue.empty():
            q = r.queue.get_nowait()
            self._resolve(AckResult(q.command["command_id"], robot_id, False, "robot disconnected"))

    def on_telemetry(self, t: dict) -> None:
        r = self.get(t["robot_id"])
        r.telemetry = t
        r.last_seen = time.time()
        r.telemetry_count += 1
        self.version += 1
        r.version = self.version
        self.telemetry_total += 1

    def heartbeat_age(self, robot_id: str, now: float | None = None) -> float:
        r = self.robots[robot_id]
        if not r.last_seen:
            return float("inf")
        return (now or time.time()) - r.last_seen

    def log(self, robot_id: str, level: str, text: str, stamp: float | None = None) -> None:
        self.get(robot_id).logs.append({"stamp": stamp or time.time(), "level": level, "text": text})

    def event(self, robot_id: str, ev: dict) -> None:
        ev = {"stamp": time.time(), **ev}
        self.get(robot_id).events.append(ev)
        for q in list(self.listeners):
            q.put_nowait({"type": "event", "robot_id": robot_id, **ev})

    # ------------------------------------------------------------ commands
    def new_command(self, robot_id: str, kind: str, params: dict, trace: dict | None = None) -> dict:
        return {
            "command_id": uuid.uuid4().hex[:16],
            "robot_id": robot_id,
            "kind": kind,
            "params": {k: float(v) for k, v in (params or {}).items()},
            "issued_at": time.time(),
            "trace": trace or {},
            "priority": PRIORITY_ESTOP if kind == "estop" else PRIORITY_NORMAL,
        }

    def enqueue(self, cmd: dict) -> asyncio.Future:
        r = self.get(cmd["robot_id"])
        if not r.connected:
            raise RobotOfflineError(cmd["robot_id"])
        fut = asyncio.get_running_loop().create_future()
        self.pending[cmd["command_id"]] = fut
        if cmd["priority"] == PRIORITY_ESTOP:
            # e-stop pre-empts: drop every queued normal command, then jump the queue
            dropped = []
            while not r.queue.empty():
                dropped.append(r.queue.get_nowait())
            for q in dropped:
                if q.priority == PRIORITY_ESTOP:
                    r.queue.put_nowait(q)
                else:
                    self._resolve(AckResult(q.command["command_id"], r.robot_id, False, "pre-empted by e-stop"))
        r.queue.put_nowait(QueuedCommand(cmd["priority"], next(self._seq), cmd))
        self.event(r.robot_id, {"kind": "command", "command_id": cmd["command_id"], "command": cmd["kind"]})
        return fut

    async def dispatch(self, cmd: dict, timeout_s: float) -> AckResult:
        fut = self.enqueue(cmd)
        try:
            return await asyncio.wait_for(fut, timeout_s)
        except asyncio.TimeoutError:
            self.pending.pop(cmd["command_id"], None)
            # the operator is told this command failed, so it must not reach the robot later
            self.drop_queued(cmd["robot_id"], cmd["command_id"])
            res = AckResult(cmd["command_id"], cmd["robot_id"], False, "ack timeout")
            self.event(
                cmd["robot_id"],
                {"kind": "ack", "command_id": cmd["command_id"], "accepted": False, "detail": res.detail},
            )
            return res

    def drop_queued(self, robot_id: str, command_id: str) -> bool:
        """Remove a command that is still waiting in the robot's queue. True if it was found."""
        r = self.robots.get(robot_id)
        if r is None:
            return False
        kept, found = [], False
        while not r.queue.empty():
            q = r.queue.get_nowait()
            if q.command["command_id"] == command_id:
                found = True
            else:
                kept.append(q)
        for q in kept:
            r.queue.put_nowait(q)
        return found

    def on_ack(self, ack: AckResult) -> None:
        self._resolve(ack)

    def _resolve(self, ack: AckResult) -> None:
        fut = self.pending.pop(ack.command_id, None)
        self.event(
            ack.robot_id,
            {"kind": "ack", "command_id": ack.command_id, "accepted": ack.accepted, "detail": ack.detail},
        )
        self.log(
            ack.robot_id,
            "INFO" if ack.accepted else "WARN",
            f"ack {ack.command_id} accepted={ack.accepted} {ack.detail}",
        )
        if fut and not fut.done():
            fut.set_result(ack)

    # ------------------------------------------------------------ views
    def summary(self, robot_id: str, now: float | None = None) -> dict:
        r = self.robots[robot_id]
        now = now or time.time()
        t = r.telemetry
        interventions = int(t.get("interventions", 0))
        mission = float(t.get("mission_s", 0.0))
        return {
            "robot_id": robot_id,
            "kind": r.kind,
            "connected": r.connected,
            "heartbeat_age_s": round(now - r.last_seen, 3) if r.last_seen else None,
            "battery_pct": t.get("battery_pct"),
            "mode": t.get("mode"),
            "status": t.get("status"),
            "armed": t.get("armed"),
            "lat": t.get("lat"),
            "lon": t.get("lon"),
            "alt_m": t.get("alt_m"),
            "uptime_s": t.get("uptime_s"),
            "mission_s": mission,
            "interventions": interventions,
            "mtbi_s": (mission / interventions) if interventions else None,
        }
