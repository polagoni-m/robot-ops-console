"""Alert and robot-state service.

Consumes telemetry and mission events, keeps the current state of each robot, and raises or clears alerts.
Alerts leave through the outbox, so an alert row and its event always agree.

Alerts follow the newest reading (highest seq). A reading that arrives after a newer one is counted but does
not change state or alerts, so after a backlog the open alerts match what each robot last said.
"""

from __future__ import annotations

import logging
import uuid

import asyncpg
from fastapi import Depends, FastAPI, HTTPException, Query

from ..auth import User, current_user, require_operator
from . import outbox, telemetry, topology
from .config import EventSettings
from .envelope import AlertChanged, Event, Ident
from .sequencing import Sequencer
from .stateful import Runtime, add_ordering_routes, answer_503_when_a_retry_helps
from .web import create_service, serve

log = logging.getLogger("roc.events.alerts")

LOW_BATTERY_PCT = 20.0  # same threshold as the console's Prometheus rule
CLEAR_BATTERY_PCT = 25.0  # hysteresis, so a value hovering at the limit does not flap

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS robot_state (
  robot_id        text PRIMARY KEY,
  last_seq        bigint NOT NULL DEFAULT 0,
  stamp           double precision,
  lat             double precision,
  lon             double precision,
  battery_pct     double precision,
  status          text,
  readings        bigint NOT NULL DEFAULT 0,
  late_readings   bigint NOT NULL DEFAULT 0,
  mission_id      text,
  mission_state   text,
  completed       int NOT NULL DEFAULT 0,
  failed          int NOT NULL DEFAULT 0,
  cancelled       int NOT NULL DEFAULT 0,
  open_alerts     text[] NOT NULL DEFAULT '{}',  -- rules open in `alerts`; saves two queries per reading
  updated_at      timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS robot_timeline (
  id         bigserial PRIMARY KEY,
  robot_id   text NOT NULL,
  robot_seq  bigint NOT NULL,
  mission_id text NOT NULL,
  state      text NOT NULL,
  late       boolean NOT NULL DEFAULT false,
  at         timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS robot_timeline_idx ON robot_timeline (robot_id, id);
CREATE TABLE IF NOT EXISTS alerts (
  id          text PRIMARY KEY,
  robot_id    text NOT NULL,
  rule        text NOT NULL,
  severity    text NOT NULL,
  state       text NOT NULL,
  value       double precision,
  mission_id  text,
  opened_seq  bigint NOT NULL,
  opened_at   timestamptz NOT NULL DEFAULT now(),
  cleared_at  timestamptz,
  acked_by    text,
  acked_at    timestamptz
);
CREATE UNIQUE INDEX IF NOT EXISTS one_open_alert_per_rule ON alerts (robot_id, rule) WHERE state = 'OPEN';
"""

COUNTERS = {"COMPLETED": "completed", "FAILED": "failed", "CANCELLED": "cancelled"}


async def _emit(conn: asyncpg.Connection, a: asyncpg.Record, seq: int) -> None:
    data = AlertChanged(
        alert_id=a["id"],
        robot_id=a["robot_id"],
        rule=a["rule"],
        severity=a["severity"],
        state=a["state"],
        value=a["value"],
        mission_id=a["mission_id"],
        reading_seq=seq,
    )
    ev = Event(f"alert.{a['id']}.{a['state']}", "alert.changed", "alerts", data)
    await outbox.add(conn, topology.alert_subject(a["robot_id"]), ev)


async def set_alert(
    conn: asyncpg.Connection, t, is_open: bool, rule: str, severity: str, active: bool | None, value: float | None
) -> None:
    """active: True opens the alert, False clears it, None leaves it as it is. The caller holds the robot's row lock."""
    if active is None or active == is_open:
        return
    if active:
        a = await conn.fetchrow(
            "INSERT INTO alerts (id, robot_id, rule, severity, state, value, mission_id, opened_seq) "
            "VALUES ($1, $2, $3, $4, 'OPEN', $5, $6, $7) "
            "ON CONFLICT (robot_id, rule) WHERE state = 'OPEN' DO NOTHING RETURNING *",
            f"a-{uuid.uuid4().hex[:20]}",
            t.robot_id,
            rule,
            severity,
            value,
            t.mission_id,
            t.seq,
        )
    else:
        a = await conn.fetchrow(
            "UPDATE alerts SET state = 'CLEARED', cleared_at = now() "
            "WHERE robot_id = $1 AND rule = $2 AND state = 'OPEN' RETURNING *",
            t.robot_id,
            rule,
        )
    change = "array_append" if active else "array_remove"
    await conn.execute(
        f"UPDATE robot_state SET open_alerts = {change}(open_alerts, $2) WHERE robot_id = $1", t.robot_id, rule
    )
    if a is not None:
        await _emit(conn, a, t.seq)
        log.info("alert %s", a["state"].lower(), extra={"ctx": {"robot_id": t.robot_id, "rule": rule}})


async def on_telemetry(conn: asyncpg.Connection, ev: Event) -> str | None:
    t = ev.data
    open_alerts = await conn.fetchval(
        "INSERT INTO robot_state AS r (robot_id, last_seq, stamp, lat, lon, battery_pct, status, readings) "
        "VALUES ($1, $2, $3, $4, $5, $6, $7, 1) "
        "ON CONFLICT (robot_id) DO UPDATE SET last_seq = excluded.last_seq, stamp = excluded.stamp, "
        "lat = excluded.lat, lon = excluded.lon, battery_pct = excluded.battery_pct, status = excluded.status, "
        "readings = r.readings + 1, updated_at = now() WHERE r.last_seq < excluded.last_seq RETURNING r.open_alerts",
        t.robot_id,
        t.seq,
        t.stamp,
        t.lat,
        t.lon,
        t.battery_pct,
        t.status,
    )
    if open_alerts is None:  # a newer reading was here first
        await conn.execute(
            "UPDATE robot_state SET readings = readings + 1, late_readings = late_readings + 1 WHERE robot_id = $1",
            t.robot_id,
        )
        return "late"
    await set_alert(conn, t, "ROBOT_FAULT" in open_alerts, "ROBOT_FAULT", "critical", t.status == "FAULT", None)
    low = True if t.battery_pct < LOW_BATTERY_PCT else (False if t.battery_pct >= CLEAR_BATTERY_PCT else None)
    await set_alert(conn, t, "LOW_BATTERY" in open_alerts, "LOW_BATTERY", "warning", low, t.battery_pct)
    return None


async def _timeline(conn: asyncpg.Connection, m, late: bool) -> None:
    await conn.execute(
        "INSERT INTO robot_timeline (robot_id, robot_seq, mission_id, state, late) VALUES ($1, $2, $3, $4, $5)",
        m.robot_id,
        m.robot_seq,
        m.mission_id,
        m.state,
        late,
    )
    await conn.execute("INSERT INTO robot_state (robot_id) VALUES ($1) ON CONFLICT DO NOTHING", m.robot_id)
    if m.state in COUNTERS:
        col = COUNTERS[m.state]  # from a constant, never from the event
        await conn.execute(f"UPDATE robot_state SET {col} = {col} + 1 WHERE robot_id = $1", m.robot_id)


async def on_mission(conn: asyncpg.Connection, ev: Event) -> None:
    m = ev.data
    await _timeline(conn, m, late=False)
    await conn.execute(
        "UPDATE robot_state SET mission_id = $2, mission_state = $3, updated_at = now() WHERE robot_id = $1",
        m.robot_id,
        m.mission_id,
        m.state,
    )


async def on_late_mission(conn: asyncpg.Connection, ev: Event) -> None:
    """The gap was skipped earlier: keep the history and the totals right, leave the current mission alone."""
    await _timeline(conn, ev.data, late=True)


def create_app(settings: EventSettings | None = None) -> FastAPI:
    settings = settings or EventSettings()
    metrics = telemetry.ServiceMetrics("alerts")
    rt = Runtime("alerts", settings, metrics, SCHEMA_SQL)
    robot_order = Sequencer(
        "robot",
        on_mission,
        on_late_mission,
        metrics,
        "alerts-missions",
        lambda ev: topology.mission_subject(ev.data.robot_id),
        settings.gap_blocked_s,
        settings.gap_skip_s,
        settings.max_attempts,
    )

    async def handle_mission(conn, ev):
        return await robot_order.accept(conn, ev.data.robot_id, ev.data.robot_seq, ev)

    async def startup(_app):
        await rt.start({"alerts-telemetry": on_telemetry, "alerts-missions": handle_mission}, [robot_order])

    async def shutdown(_app):
        await rt.stop()

    app = create_service("alerts", settings, metrics, startup, shutdown, rt.checks, lambda: rt.loops)
    app.state.runtime = rt
    add_ordering_routes(app, rt)
    answer_503_when_a_retry_helps(app)

    @app.get("/v1/robots")
    async def robots(
        limit: int = Query(200, ge=1, le=1000), after: Ident | None = None, _: User = Depends(current_user)
    ):
        async with rt.pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT * FROM robot_state WHERE ($1::text IS NULL OR robot_id > $1) ORDER BY robot_id LIMIT $2",
                after,
                limit,
            )
        return [{**dict(r), "updated_at": r["updated_at"].timestamp()} for r in rows]

    @app.get("/v1/robots/{robot_id}/timeline")
    async def timeline(robot_id: Ident, limit: int = Query(500, ge=1, le=5000), _: User = Depends(current_user)):
        async with rt.pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT robot_seq, mission_id, state, late, at FROM robot_timeline WHERE robot_id = $1 "
                "ORDER BY id LIMIT $2",
                robot_id,
                limit,
            )
        return [{**dict(r), "at": r["at"].timestamp()} for r in rows]

    @app.get("/v1/alerts")
    async def list_alerts(
        state: str = Query("OPEN", pattern="^(OPEN|CLEARED)$"),
        limit: int = Query(200, ge=1, le=1000),
        _: User = Depends(current_user),
    ):
        async with rt.pool.acquire() as conn:
            rows = await conn.fetch(
                "SELECT * FROM alerts WHERE state = $1 ORDER BY opened_at DESC, id LIMIT $2", state, limit
            )
        return [{k: (v.timestamp() if hasattr(v, "timestamp") else v) for k, v in dict(r).items()} for r in rows]

    @app.post("/v1/alerts/{alert_id}/ack")
    async def ack(alert_id: Ident, user: User = Depends(require_operator)):
        async with rt.pool.acquire() as conn:
            row = await conn.fetchrow(
                "UPDATE alerts SET acked_by = coalesce(acked_by, $2), acked_at = coalesce(acked_at, now()) "
                "WHERE id = $1 RETURNING id, acked_by",
                alert_id,
                user.username,
            )
        if row is None:
            raise HTTPException(404, "unknown alert")
        return dict(row)

    return app


def main() -> None:
    settings = EventSettings()
    serve(create_app(settings), "alerts", settings)


if __name__ == "__main__":
    main()
