#!/usr/bin/env python3
"""Simulated vehicles that drive missions through the public APIs and write down what they did.

The ledger (JSON lines) is the independent record for the experiments. It is written here, outside every
service: a line for each reading before it is first sent, and a line for each definite answer. check.py
compares it with what the services ended up with.

Mixed into every load are progress reports that do not belong: about one vehicle in seven also reports a phase of another
vehicle's current mission, or of a mission that does not exist. Each must end as a dead letter and change nothing.

A request without a definite answer (refused, reset, timed out, 429, 503) is repeated unchanged, with the
same event ids, until there is one. Some answered requests are repeated on purpose, as a client does that
lost the response.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import random
import time
import uuid
from pathlib import Path

from clock import now
from httpc import Client, NoAnswer
from stack import DISPATCH, INGEST, login

PHASES = ("EN_ROUTE", "LOADED", "COMPLETED")


class Ledger:
    def __init__(self, path: Path):
        path.parent.mkdir(parents=True, exist_ok=True)
        self.f = path.open("w", buffering=1 << 16)

    def write(self, k: str, **kw) -> None:
        self.f.write(json.dumps({"t": now(), "k": k, **kw}) + "\n")

    def close(self) -> None:
        self.f.close()


class Vehicle:
    def __init__(self, name: str, a: argparse.Namespace, ledger: Ledger, rng: random.Random, gw: dict, op: dict):
        self.name, self.a, self.ledger, self.rng, self.gw, self.op = name, a, ledger, rng, gw, op
        self.ingest, self.dispatch = Client(INGEST), Client(DISPATCH)
        self.seq = 0
        self.battery = rng.uniform(60, 95)
        self.status, self.mission = "OK", None
        self.pending: list[dict] = []
        self.done = self.closed = False
        self.fleet: list[Vehicle] = [self]

    async def until_answered(self, client: Client, method: str, path: str, body, headers) -> tuple[int, dict]:
        while True:
            try:
                status, _, j = await client.request(method, path, body, headers)
                if status not in (429, 503):
                    return status, j
            except NoAnswer:
                status = 0
            self.ledger.write("unanswered", path=path.split("/")[2], status=status)
            await asyncio.sleep(self.rng.uniform(0.1, 0.3))

    # ------------------------------------------------------------ telemetry
    def read_sensors(self) -> None:
        self.seq += 1
        self.battery = max(1.0, self.battery - self.rng.uniform(0, 0.05))
        r = {
            "event_id": uuid.UUID(int=self.rng.getrandbits(128)).hex,
            "robot_id": self.name,
            "seq": self.seq,
            "stamp": time.time(),
            "lat": 42.34,
            "lon": -71.09,
            "battery_pct": round(self.battery, 3),
            "status": self.status,
            "mission_id": self.mission,
        }
        self.ledger.write(
            "reading", robot=self.name, seq=self.seq, id=r["event_id"], battery=r["battery_pct"], status=self.status
        )
        self.pending.append(r)

    async def telemetry(self) -> None:
        """Readings at a fixed rate; whatever has built up goes out as one batch, oldest first."""
        period = 1 / self.a.hz
        nxt = time.monotonic() + self.rng.uniform(0, period)
        sender = asyncio.create_task(self.send_pending())
        while not self.done:
            await asyncio.sleep(max(0.0, nxt - time.monotonic()))
            nxt += period
            self.read_sensors()
        self.read_sensors()
        self.closed = True
        await sender

    async def send_pending(self) -> None:
        while not self.closed or self.pending:
            batch = self.pending[:200]
            if not batch:
                await asyncio.sleep(0.02)
                continue
            for again in (False, True):
                if again and self.rng.random() >= self.a.resend:
                    break
                status, j = await self.until_answered(
                    self.ingest, "POST", "/v1/telemetry", {"readings": batch}, self.gw
                )
                assert status == 202, (status, j)
                self.ledger.write("accepted", ids=[r["event_id"] for r in batch], resend=again)
            del self.pending[: len(batch)]

    # ------------------------------------------------------------ missions
    async def get(self, mid: str) -> dict:
        return (await self.until_answered(self.dispatch, "GET", f"/v1/missions/{mid}", None, self.op))[1]

    async def command(self, mid: str, version: int, verb: str, body: dict, reached) -> dict:
        """POST with If-Match. After a conflict, look at the mission: an earlier attempt may have worked."""
        while True:
            h = {**self.op, "If-Match": f'"{version}"'}
            status, j = await self.until_answered(self.dispatch, "POST", f"/v1/missions/{mid}/{verb}", body, h)
            if status == 200:
                return j
            assert status in (409, 412), (verb, status, j)
            m = await self.get(mid)
            if reached(m):
                return m
            version = m["version"]
            await asyncio.sleep(0.05)  # e.g. the robot's previous mission is still being completed

    async def misfit(self) -> None:
        others = [v.mission for v in self.fleet if v is not self and v.mission]
        if others and self.rng.random() < 0.6:
            await self.progress(self.rng.choice(others), self.rng.choice(PHASES), "wrong robot")
        else:
            mid = f"m-{uuid.UUID(int=self.rng.getrandbits(128)).hex[:20]}"
            await self.progress(mid, self.rng.choice(PHASES), "unknown mission")

    async def progress(self, mid: str, phase: str, misfit: str = "") -> None:
        eid = uuid.UUID(int=self.rng.getrandbits(128)).hex
        p = {"event_id": eid, "robot_id": self.name, "mission_id": mid, "phase": phase, "stamp": time.time()}
        kind = {"k": "misfit", "why": misfit} if misfit else {"k": "progress"}
        self.ledger.write(robot=self.name, mission=mid, phase=phase, id=eid, **kind)
        for again in (False, True):
            if again and self.rng.random() >= self.a.resend:
                break
            status, j = await self.until_answered(self.ingest, "POST", "/v1/progress", p, self.gw)
            assert status == 202, (status, j)
            self.ledger.write("accepted", ids=[eid], resend=again)

    async def drive(self, plan: str) -> None:
        key = uuid.UUID(int=self.rng.getrandbits(128)).hex
        body = {"pickup": f"pit-{self.rng.randint(1, 4)}", "dropoff": "crusher-1"}
        h = {**self.op, "Idempotency-Key": key}
        status, m = await self.until_answered(self.dispatch, "POST", "/v1/missions", body, h)
        assert status in (200, 201), (status, m)
        mid = m["mission_id"]
        self.ledger.write("mission", id=mid, key=key, robot=self.name, plan=plan)
        await self.command(mid, 1, "assign", {"robot_id": self.name}, lambda m: m["robot_id"] == self.name)
        self.mission = mid
        leg = lambda: asyncio.sleep(self.rng.uniform(0.5, 1.5) * self.a.leg)  # noqa: E731
        if self.rng.random() < self.a.misfits:
            await self.misfit()
        await leg()
        await self.progress(mid, "EN_ROUTE")
        if plan == "CANCELLED":
            await self.command(mid, 2, "cancel", {}, lambda m: m["state"] == "CANCELLED")
        elif plan == "FAILED":
            await leg()
            self.status = "FAULT"  # and it stays that way: a vehicle with a fault takes no more missions
        else:
            for ph in PHASES[1:]:
                await leg()
                await self.progress(mid, ph)
        self.mission = mid if plan == "FAILED" else None

    async def run(self, deadline: float) -> None:
        tele = asyncio.create_task(self.telemetry())
        while time.monotonic() < deadline and self.status == "OK":
            x = self.rng.random()
            await self.drive("FAILED" if x < 0.08 else "CANCELLED" if x < 0.25 else "COMPLETED")
        await asyncio.sleep(0.3)
        self.done = True
        await tele
        self.ingest.close()
        self.dispatch.close()


async def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--run", required=True, help="run id, used as the vehicle name prefix")
    p.add_argument("--ledger", type=Path, required=True)
    p.add_argument("--vehicles", type=int, default=20)
    p.add_argument("--seconds", type=float, default=15)
    p.add_argument("--hz", type=float, default=10)
    p.add_argument("--leg", type=float, default=0.6, help="mean seconds between mission phases")
    p.add_argument("--resend", type=float, default=0.05, help="share of answered requests that are sent again")
    p.add_argument("--misfits", type=float, default=0.15, help="share of missions with a report that does not belong")
    p.add_argument("--seed", type=int, default=1)
    a = p.parse_args()
    ledger = Ledger(a.ledger)
    ledger.write("start", run=a.run, vehicles=a.vehicles, seconds=a.seconds, hz=a.hz, seed=a.seed)
    gw, op = login("gateway"), login("operator")
    rng = random.Random(f"{a.run}/{a.seed}")  # ids must differ between runs
    fleet = [Vehicle(f"{a.run}-{i:03d}", a, ledger, random.Random(rng.random()), gw, op) for i in range(a.vehicles)]
    for v in fleet:
        v.fleet = fleet
    deadline = time.monotonic() + a.seconds
    await asyncio.gather(*(v.run(deadline) for v in fleet))
    ledger.write("end")
    ledger.close()


if __name__ == "__main__":
    asyncio.run(main())
