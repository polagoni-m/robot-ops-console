"""Telemetry ingest service: authenticated HTTP in, broker out.

202 means the broker has acknowledged every event in the request (see topology.py for what that is worth).
The service keeps no state, so there is no database and nothing that could disagree with the stream. A
client that gets anything else, or no answer, sends the same request again; the client chose the event ids,
so a copy is recognised downstream.
"""

from __future__ import annotations

import asyncio
import time
from typing import Annotated

from fastapi import Depends, FastAPI, HTTPException
from pydantic import Field, StringConstraints

from ..auth import User, require_role
from . import telemetry, topology
from .broker import Broker, Brokers, BrokerUnavailableError
from .config import MAX_CLOCK_SKEW_S, MAX_READING_AGE_S, EventSettings
from .envelope import Event, MissionProgressReported, TelemetryReported, _Payload
from .web import create_service, serve

ClientId = Annotated[str, StringConstraints(pattern=r"^[A-Za-z0-9_-]{16,64}$")]


class ReadingIn(TelemetryReported):
    event_id: ClientId = Field(description="Chosen by the client; the same id must be used when resending")


class ProgressIn(MissionProgressReported):
    event_id: ClientId


class TelemetryBatch(_Payload):
    readings: list[ReadingIn] = Field(min_length=1, max_length=500)


reporter = require_role("robot", "gateway")


def check_reporter(user: User, robot_ids: set[str]) -> None:
    """A robot token may only speak for the robot it was issued to. A gateway forwards for many."""
    if user.role == "robot" and robot_ids != {user.username}:
        raise HTTPException(403, "token does not cover these robots")


def check_stamp(stamp: float, now: float) -> None:
    if stamp < now - MAX_READING_AGE_S or stamp > now + MAX_CLOCK_SKEW_S:
        raise HTTPException(422, "stamp is outside the accepted window")


def event_id(robot_id: str, client_id: str) -> str:
    """Scoped by robot, so one robot cannot use up another robot's ids."""
    return f"{robot_id}.{client_id}"


def create_app(settings: EventSettings | None = None) -> FastAPI:
    settings = settings or EventSettings()
    metrics = telemetry.ServiceMetrics("ingest")
    brokers = Brokers(settings, "ingest")

    async def startup(_app):
        await brokers.connect()

    async def shutdown(_app):
        await brokers.close()

    async def checks(_app):
        return brokers.checks()

    app = create_service("ingest", settings, metrics, startup, shutdown, checks)
    app.state.brokers = brokers
    app.state.inflight = 0

    async def publish_all(broker: Broker, events: list[tuple[str, Event]]) -> dict:
        n = len(events)
        if app.state.inflight + n > settings.max_inflight:
            metrics.rejected.labels("inflight_limit").inc()
            raise HTTPException(429, "too many events waiting for the broker", {"Retry-After": "1"})
        app.state.inflight += n
        metrics.inflight.set(app.state.inflight)
        try:
            results = await asyncio.gather(
                *(broker.publish(subject, ev.encode(), msg_id=ev.id) for subject, ev in events), return_exceptions=True
            )
        finally:
            app.state.inflight -= n
            metrics.inflight.set(app.state.inflight)
        for r in results:
            if isinstance(r, BrokerUnavailableError):
                metrics.rejected.labels("broker").inc()
                raise HTTPException(503, "broker did not confirm; resend the same request", {"Retry-After": "1"})
            if isinstance(r, BaseException):
                raise r
        metrics.published.inc(n)
        return {"accepted": n, "duplicates": sum(results)}

    @app.post("/v1/telemetry", status_code=202)
    async def telemetry_in(batch: TelemetryBatch, user: User = Depends(reporter)):
        check_reporter(user, {r.robot_id for r in batch.readings})
        now = time.time()
        events = []
        for r in batch.readings:
            check_stamp(r.stamp, now)
            data = TelemetryReported.model_construct(**r.model_dump(exclude={"event_id"}))
            ev = Event(event_id(r.robot_id, r.event_id), "telemetry.reported", "ingest", data)
            events.append((topology.telemetry_subject(r.robot_id), ev))
        return await publish_all(brokers.telemetry, events)

    @app.post("/v1/progress", status_code=202)
    async def progress_in(p: ProgressIn, user: User = Depends(reporter)):
        check_reporter(user, {p.robot_id})
        check_stamp(p.stamp, time.time())
        data = MissionProgressReported.model_construct(**p.model_dump(exclude={"event_id"}))
        ev = Event(event_id(p.robot_id, p.event_id), "mission.progress_reported", "ingest", data)
        return await publish_all(brokers.core, [(topology.progress_subject(p.robot_id), ev)])

    return app


def main() -> None:
    settings = EventSettings()
    serve(create_app(settings), "ingest", settings)


if __name__ == "__main__":
    main()
