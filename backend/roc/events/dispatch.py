"""Mission dispatch service: REST for operators, state machine, outbox.

Every state change goes through `transition()`, which checks the version it was based on, bumps it, writes
the audit row and adds the event to the outbox in one transaction.
"""

from __future__ import annotations

import hashlib
import json
import logging
import re
import uuid
from typing import Annotated

import asyncpg
from fastapi import Depends, FastAPI, Header, HTTPException, Query, Response
from pydantic import BaseModel, ConfigDict, Field, StringConstraints

from ..auth import User, current_user, require_operator
from . import outbox, telemetry, topology
from .config import EventSettings
from .envelope import (
    PHASE_STEP,
    TERMINAL,
    Event,
    Ident,
    MissionChanged,
    MissionState,
    PermanentError,
)
from .sequencing import Sequencer
from .stateful import Runtime, add_ordering_routes, answer_503_when_a_retry_helps
from .web import create_service, serve

log = logging.getLogger("roc.events.dispatch")

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS missions (
  id         text PRIMARY KEY,
  state      text NOT NULL,
  version    int NOT NULL DEFAULT 1,
  robot_id   text,
  pickup     text NOT NULL,
  dropoff    text NOT NULL,
  priority   int NOT NULL,
  reason     text,
  created_by text NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX IF NOT EXISTS one_active_mission_per_robot ON missions (robot_id)
  WHERE state IN ('ASSIGNED', 'EN_ROUTE', 'LOADED');
CREATE INDEX IF NOT EXISTS missions_state_idx ON missions (state, id);
CREATE TABLE IF NOT EXISTS mission_history (
  mission_id text NOT NULL REFERENCES missions (id),
  version    int NOT NULL,
  state      text NOT NULL,
  robot_id   text,
  actor      text NOT NULL,
  reason     text,
  at         timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (mission_id, version)
);
CREATE TABLE IF NOT EXISTS robot_sequence (robot_id text PRIMARY KEY, last_seq bigint NOT NULL);
CREATE TABLE IF NOT EXISTS idempotency_keys (
  username     text NOT NULL,
  key          text NOT NULL,
  request_hash text NOT NULL,
  mission_id   text NOT NULL REFERENCES missions (id),
  created_at   timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (username, key)
);
"""

ALLOWED: dict[str, frozenset[str]] = {
    "CREATED": frozenset({"ASSIGNED", "CANCELLED"}),
    # a later phase may arrive after an earlier one was given up on (see sequencing.py)
    "ASSIGNED": frozenset({"EN_ROUTE", "LOADED", "COMPLETED", "CANCELLED", "FAILED"}),
    "EN_ROUTE": frozenset({"LOADED", "COMPLETED", "CANCELLED", "FAILED"}),
    "LOADED": frozenset({"COMPLETED", "CANCELLED", "FAILED"}),
    "COMPLETED": frozenset(),
    "CANCELLED": frozenset(),
    "FAILED": frozenset(),
}

Site = Annotated[str, StringConstraints(pattern=r"^[A-Za-z0-9 _.-]{1,64}$")]
Text = Annotated[str, StringConstraints(pattern=r"^[^\x00-\x1f\x7f]{1,200}$")]  # PostgreSQL cannot store NUL
IdemKey = Annotated[str, Header(alias="Idempotency-Key", pattern=r"^[A-Za-z0-9_-]{8,64}$")]
IfMatch = Annotated[str | None, Header(alias="If-Match", max_length=16)]


class MissionIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    pickup: Site
    dropoff: Site
    priority: int = Field(default=5, ge=0, le=9)


class AssignIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    robot_id: Ident


class CancelIn(BaseModel):
    model_config = ConfigDict(extra="forbid")
    reason: Text = "cancelled by operator"


class VersionConflictError(Exception):
    pass


class TransitionError(Exception):
    pass


def as_dict(m: asyncpg.Record) -> dict:
    return {
        "mission_id": m["id"],
        "state": m["state"],
        "version": m["version"],
        "robot_id": m["robot_id"],
        "pickup": m["pickup"],
        "dropoff": m["dropoff"],
        "priority": m["priority"],
        "reason": m["reason"],
        "created_by": m["created_by"],
        "created_at": m["created_at"].timestamp(),
        "updated_at": m["updated_at"].timestamp(),
    }


async def record_change(conn: asyncpg.Connection, m: asyncpg.Record, actor: str) -> None:
    """Audit row and outgoing event for the mission row as it is now."""
    await conn.execute(
        "INSERT INTO mission_history (mission_id, version, state, robot_id, actor, reason) "
        "VALUES ($1, $2, $3, $4, $5, $6)",
        m["id"],
        m["version"],
        m["state"],
        m["robot_id"],
        actor,
        m["reason"],
    )
    robot_seq = None
    if m["robot_id"]:
        # The row lock serialises changes for one robot, so sequence order is commit order.
        robot_seq = await conn.fetchval(
            "INSERT INTO robot_sequence (robot_id, last_seq) VALUES ($1, 1) "
            "ON CONFLICT (robot_id) DO UPDATE SET last_seq = robot_sequence.last_seq + 1 RETURNING last_seq",
            m["robot_id"],
        )
    data = MissionChanged(
        mission_id=m["id"],
        state=m["state"],
        version=m["version"],
        robot_id=m["robot_id"],
        robot_seq=robot_seq,
        pickup=m["pickup"],
        dropoff=m["dropoff"],
        priority=m["priority"],
        reason=m["reason"],
        actor=actor,
    )
    ev = Event(f"mission.{m['id']}.{m['version']}", "mission.changed", "dispatch", data)
    await outbox.add(conn, topology.mission_subject(m["robot_id"]), ev)


async def transition(
    conn: asyncpg.Connection,
    mission_id: str,
    expected_version: int,
    current_state: str,
    new_state: str,
    actor: str,
    robot_id: str | None = None,
    reason: str | None = None,
) -> asyncpg.Record:
    if new_state not in ALLOWED[current_state]:
        raise TransitionError(f"{current_state} -> {new_state} is not allowed")
    m = await conn.fetchrow(
        "UPDATE missions SET state = $3, version = version + 1, robot_id = coalesce($4, robot_id), "
        "reason = coalesce($5, reason), updated_at = now() WHERE id = $1 AND version = $2 RETURNING *",
        mission_id,
        expected_version,
        new_state,
        robot_id,
        reason,
    )
    if m is None:
        raise VersionConflictError
    await record_change(conn, m, actor)
    return m


async def mission_of(conn: asyncpg.Connection, mission_id: str, robot_id: str) -> asyncpg.Record:
    """The mission, if this robot may report on it. A mission is assigned once and never to a second robot (ALLOWED),
    so an answer given before an event is held is still right when the event is released."""
    m = await conn.fetchrow("SELECT state, version, robot_id FROM missions WHERE id = $1", mission_id)
    if m is None:
        raise PermanentError(f"unknown mission {mission_id}")
    if m["robot_id"] != robot_id:
        raise PermanentError("mission is not assigned to the reporting robot")
    return m


async def transition_from_event(
    conn: asyncpg.Connection, mission_id: str, new_state: str, actor: str, robot_id: str, reason: str | None = None
) -> str:
    """Apply a change asked for by an event. Events carry no version, so re-read and retry on a conflict."""
    for _ in range(10):
        m = await mission_of(conn, mission_id, robot_id)
        if new_state not in ALLOWED[m["state"]]:
            log.info(
                "event ignored",
                extra={"ctx": {"mission_id": mission_id, "state": m["state"], "requested": new_state}},
            )
            return "ignored"
        try:
            await transition(conn, mission_id, m["version"], m["state"], new_state, actor, reason=reason)
            return "applied"
        except VersionConflictError:
            continue
    raise asyncpg.SerializationError("mission changed too often")


async def on_progress(conn: asyncpg.Connection, ev: Event) -> str:
    p = ev.data
    return await transition_from_event(conn, p.mission_id, p.phase, f"robot:{p.robot_id}", p.robot_id)


async def on_late_progress(_conn: asyncpg.Connection, ev: Event) -> None:
    log.warning("late progress event recorded, state unchanged", extra={"ctx": {"event_id": ev.id}})


async def on_alert(conn: asyncpg.Connection, ev: Event) -> str | None:
    a = ev.data
    if not (a.rule == "ROBOT_FAULT" and a.state == "OPEN" and a.mission_id):
        return "ignored"
    return await transition_from_event(
        conn, a.mission_id, "FAILED", "alerts", a.robot_id, reason=f"robot fault (alert {a.alert_id})"
    )


def parse_if_match(value: str | None) -> int:
    if value is None:
        raise HTTPException(428, "If-Match with the mission version is required")
    v = value.strip().strip('"')
    if not re.fullmatch(r"[0-9]{1,9}", v):  # not isdigit(), which accepts characters that int() refuses
        raise HTTPException(400, "If-Match must be a version number")
    return int(v)


def create_app(settings: EventSettings | None = None) -> FastAPI:
    settings = settings or EventSettings()
    metrics = telemetry.ServiceMetrics("dispatch")
    rt = Runtime("dispatch", settings, metrics, SCHEMA_SQL)
    progress_order = Sequencer(
        "progress",
        on_progress,
        on_late_progress,
        metrics,
        "dispatch-progress",
        lambda ev: topology.progress_subject(ev.data.robot_id),
        settings.gap_blocked_s,
        settings.gap_skip_s,
        settings.max_attempts,
    )

    async def handle_progress(conn, ev):
        # Before anything is held under the mission's key: an event of the wrong robot would take the place of the
        # right one, and one for an unknown mission would wait for ever.
        await mission_of(conn, ev.data.mission_id, ev.data.robot_id)
        # key: the mission. Phases are numbered 1..3, so a robot needs no counter of its own.
        return await progress_order.accept(conn, ev.data.mission_id, PHASE_STEP[ev.data.phase], ev)

    async def startup(_app):
        await rt.start({"dispatch-progress": handle_progress, "dispatch-alerts": on_alert}, [progress_order])

    async def shutdown(_app):
        await rt.stop()

    app = create_service("dispatch", settings, metrics, startup, shutdown, rt.checks, lambda: rt.loops)
    app.state.runtime = rt
    add_ordering_routes(app, rt)
    answer_503_when_a_retry_helps(app)

    def reply(resp: Response, m: asyncpg.Record) -> dict:
        resp.headers["ETag"] = f'"{m["version"]}"'
        return as_dict(m)

    def shed_load() -> None:
        if rt.relay and rt.relay.pending > settings.outbox_limit:
            metrics.rejected.labels("outbox_limit").inc()
            raise HTTPException(503, "event backlog too large", {"Retry-After": "2"})

    @app.post("/v1/missions", status_code=201)
    async def create(req: MissionIn, resp: Response, idem: IdemKey, user: User = Depends(require_operator)):
        shed_load()
        digest = hashlib.sha256(json.dumps(req.model_dump(), sort_keys=True).encode()).hexdigest()
        mid = f"m-{uuid.uuid4().hex[:20]}"
        async with rt.pool.acquire() as conn:
            async with conn.transaction():
                m = await conn.fetchrow(
                    "INSERT INTO missions (id, state, pickup, dropoff, priority, created_by) "
                    "VALUES ($1, 'CREATED', $2, $3, $4, $5) RETURNING *",
                    mid,
                    req.pickup,
                    req.dropoff,
                    req.priority,
                    user.username,
                )
                claimed = await conn.fetchval(
                    "INSERT INTO idempotency_keys (username, key, request_hash, mission_id) VALUES ($1, $2, $3, $4) "
                    "ON CONFLICT DO NOTHING RETURNING true",
                    user.username,
                    idem,
                    digest,
                    mid,
                )
                if claimed:
                    await record_change(conn, m, user.username)
                else:
                    await conn.execute("DELETE FROM missions WHERE id = $1", mid)
            if not claimed:
                m = await conn.fetchrow(
                    "SELECT m.*, k.request_hash FROM idempotency_keys k JOIN missions m ON m.id = k.mission_id "
                    "WHERE k.username = $1 AND k.key = $2",
                    user.username,
                    idem,
                )
                if m["request_hash"] != digest:
                    raise HTTPException(422, "Idempotency-Key was used with a different request")
                resp.status_code = 200
                resp.headers["Idempotent-Replay"] = "true"
        rt.relay.wake()
        return reply(resp, m)

    @app.get("/v1/missions")
    async def query(
        state: MissionState | None = None,
        robot_id: Ident | None = None,
        after: Ident | None = None,
        limit: int = Query(50, ge=1, le=500),
        _: User = Depends(current_user),
    ):
        async with rt.pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT * FROM missions WHERE ($1::text IS NULL OR state = $1) AND ($2::text IS NULL OR robot_id = $2) "
                "AND ($3::text IS NULL OR id > $3) ORDER BY id LIMIT $4",
                state,
                robot_id,
                after,
                limit,
            )
        return {"missions": [as_dict(r) for r in rows], "next": rows[-1]["id"] if len(rows) == limit else None}

    @app.get("/v1/missions/{mission_id}")
    async def get(mission_id: Ident, resp: Response, _: User = Depends(current_user)):
        async with rt.pool.acquire() as conn:
            m = await conn.fetchrow("SELECT * FROM missions WHERE id = $1", mission_id)
        if m is None:
            raise HTTPException(404, "unknown mission")
        return reply(resp, m)

    @app.get("/v1/missions/{mission_id}/history")
    async def history(mission_id: Ident, _: User = Depends(current_user)):
        async with rt.pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT version, state, robot_id, actor, reason, at FROM mission_history "
                "WHERE mission_id = $1 ORDER BY version",
                mission_id,
            )
        if not rows:
            raise HTTPException(404, "unknown mission")
        return [{**dict(r), "at": r["at"].timestamp()} for r in rows]

    async def change(mission_id: str, if_match: str | None, new_state: str, user: User, **kw) -> asyncpg.Record:
        shed_load()
        expected = parse_if_match(if_match)
        try:
            async with rt.pool.acquire() as conn, conn.transaction():
                m = await conn.fetchrow("SELECT state, version FROM missions WHERE id = $1", mission_id)
                if m is None:
                    raise HTTPException(404, "unknown mission")
                if m["version"] != expected:
                    raise VersionConflictError
                m = await transition(conn, mission_id, expected, m["state"], new_state, user.username, **kw)
        except VersionConflictError:
            raise HTTPException(412, "mission has changed; fetch it again") from None
        except TransitionError as e:
            raise HTTPException(409, str(e)) from None
        except asyncpg.UniqueViolationError as e:
            if e.constraint_name == "one_active_mission_per_robot":
                raise HTTPException(409, "robot already has an active mission") from None
            raise
        rt.relay.wake()
        return m

    @app.post("/v1/missions/{mission_id}/assign")
    async def assign(
        mission_id: Ident,
        req: AssignIn,
        resp: Response,
        if_match: IfMatch = None,
        user: User = Depends(require_operator),
    ):
        return reply(resp, await change(mission_id, if_match, "ASSIGNED", user, robot_id=req.robot_id))

    @app.post("/v1/missions/{mission_id}/cancel")
    async def cancel(
        mission_id: Ident,
        req: CancelIn,
        resp: Response,
        if_match: IfMatch = None,
        user: User = Depends(require_operator),
    ):
        return reply(resp, await change(mission_id, if_match, "CANCELLED", user, reason=req.reason))

    return app


assert TERMINAL == {s for s, nxt in ALLOWED.items() if not nxt}


def main() -> None:
    settings = EventSettings()
    serve(create_app(settings), "dispatch", settings)


if __name__ == "__main__":
    main()
