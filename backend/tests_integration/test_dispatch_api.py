"""Dispatch REST: optimistic concurrency, idempotency keys, state machine, roles, validation."""

from __future__ import annotations

import asyncio
import uuid

import asyncpg
import pytest

from conftest import auth, until
from helpers import (
    GW,
    OP,
    get_mission,
    mission_event,
    new_mission,
    progress,
    reading,
    send,
    send_mission,
    telemetry_event,
)
from roc.events import dispatch, topology
from roc.events.broker import Broker, BrokerUnavailableError
from roc.events.db import open_pool
from roc.events.dlq import entries

VIEWER = auth("v", "viewer")


async def post(d, path, body, headers):
    return await d.http.post(path, json=body, headers=headers)


async def test_concurrent_changes_to_one_version_let_exactly_one_win(world):
    async with world.service("dispatch") as d:
        for _ in range(5):
            m = await new_mission(d)
            path = f"/v1/missions/{m['mission_id']}"
            tag = uuid.uuid4().hex[:8]
            rs = await asyncio.gather(
                *(post(d, f"{path}/assign", {"robot_id": f"r{i}-{tag}"}, {**OP, "If-Match": '"1"'}) for i in range(8))
            )
            assert sorted(r.status_code for r in rs) == [200] + [412] * 7
            assert (await get_mission(d, m["mission_id"]))["version"] == 2


async def test_if_match_is_required_and_checked(world):
    async with world.service("dispatch") as d:
        m = await new_mission(d)
        path = f"/v1/missions/{m['mission_id']}/cancel"
        assert (await post(d, path, {}, OP)).status_code == 428
        assert (await post(d, path, {}, {**OP, "If-Match": "abc"})).status_code == 400
        assert (await post(d, path, {}, {**OP, "If-Match": "7"})).status_code == 412
        for odd in ("²", "١", "-1", "1 1", "9" * 12, ""):  # digits to isdigit(), but no number for int() or for SQL
            r = await d.http.post(path, json={}, headers={**OP, "If-Match": odd.encode()})
            assert r.status_code == 400, odd
        assert (await d.http.post(path, json={}, headers={**OP, "If-Match": "²".encode("latin-1")})).status_code == 400
        r = await post(d, path, {"reason": "weather"}, {**OP, "If-Match": '"1"'})
        assert r.status_code == 200 and r.headers["etag"] == '"2"' and r.json()["reason"] == "weather"
        assert (await post(d, path, {}, {**OP, "If-Match": '"2"'})).status_code == 409  # already finished


@pytest.mark.parametrize("reason", ["a\\u0000b", "\\ud800", "a\\nb", "", "x" * 201])
async def test_text_the_database_cannot_store_is_refused(world, reason):
    async with world.service("dispatch") as d:
        m = await new_mission(d)
        h = {**OP, "If-Match": "1", "content-type": "application/json"}
        r = await d.http.post(f"/v1/missions/{m['mission_id']}/cancel", content=f'{{"reason": "{reason}"}}', headers=h)
        assert r.status_code == 422
        assert (await get_mission(d, m["mission_id"]))["version"] == 1


async def test_one_active_mission_per_robot(world):
    async with world.service("dispatch") as d:
        await new_mission(d, "r1")
        m2 = await new_mission(d)
        r = await post(d, f"/v1/missions/{m2['mission_id']}/assign", {"robot_id": "r1"}, {**OP, "If-Match": "1"})
        assert r.status_code == 409 and "active mission" in r.json()["detail"]
        assert (await get_mission(d, m2["mission_id"]))["version"] == 1


async def test_idempotency_key(world):
    async with world.service("dispatch") as d:
        h = {**OP, "Idempotency-Key": uuid.uuid4().hex}
        body = {"pickup": "pit", "dropoff": "crusher"}
        rs = await asyncio.gather(*(post(d, "/v1/missions", body, h) for _ in range(6)))
        assert sorted(r.status_code for r in rs) == [200] * 5 + [201]
        assert len({r.json()["mission_id"] for r in rs}) == 1
        assert await d.pool.fetchval("SELECT count(*) FROM missions") == 1
        assert await d.pool.fetchval("SELECT count(*) FROM outbox") == 1
        assert (await post(d, "/v1/missions", {**body, "priority": 1}, h)).status_code == 422
        assert (await post(d, "/v1/missions", body, OP)).status_code == 422  # header missing


async def test_idempotency_keys_belong_to_their_user(world):
    async with world.service("dispatch") as d:
        key = {"Idempotency-Key": uuid.uuid4().hex}
        body, users = {"pickup": "pit", "dropoff": "crusher"}, [{**auth(u), **key} for u in ("ann", "bob", "cy")]
        first = [await post(d, "/v1/missions", body, h) for h in users]
        again = [await post(d, "/v1/missions", body, h) for h in users]
        assert [r.status_code for r in first + again] == [201] * 3 + [200] * 3
        assert [r.json()["created_by"] for r in first] == ["ann", "bob", "cy"]
        assert [r.json() for r in again] == [r.json() for r in first]


async def test_replicas_starting_during_requests_do_not_break_them(world):
    """A replica that starts applies the schema. That used to lock tables in another order than a request does,
    and PostgreSQL ended the deadlock by failing one of the two."""
    async with world.service("dispatch") as d:
        dsn = world.settings("dispatch").pg_dsn

        async def restarts():
            for _ in range(25):
                await (await open_pool(dsn, dispatch.SCHEMA_SQL)).close()

        async def creates():
            codes = []
            while not starting.done():
                h = {**OP, "Idempotency-Key": uuid.uuid4().hex}
                codes.append((await post(d, "/v1/missions", {"pickup": "a", "dropoff": "b"}, h)).status_code)
            return codes

        starting = asyncio.create_task(restarts())
        codes = sum(await asyncio.gather(*(creates() for _ in range(6))), [])
        await starting
        assert len(codes) > 50 and set(codes) == {201}


async def test_a_starting_replica_does_not_wait_for_open_transactions(world):
    async with world.service("dispatch") as d, world.connect("dispatch") as other:
        async with other.transaction():
            await other.execute(
                "INSERT INTO missions (id, state, pickup, dropoff, priority, created_by) "
                "VALUES ('x', 'CREATED', 'a', 'b', 5, 't')"
            )
            pool = await asyncio.wait_for(open_pool(world.settings("dispatch").pg_dsn, dispatch.SCHEMA_SQL), 5)
            await pool.close()
        assert (await d.http.get("/v1/missions/x", headers=OP)).status_code == 200


async def test_create_that_loses_a_deadlock_asks_for_a_retry(world, monkeypatch):
    async with world.service("dispatch") as d:
        real, h = dispatch.record_change, {**OP, "Idempotency-Key": uuid.uuid4().hex}

        async def victim(*_a, **_k):
            raise asyncpg.DeadlockDetectedError("deadlock detected")

        monkeypatch.setattr(dispatch, "record_change", victim)
        r = await post(d, "/v1/missions", {"pickup": "a", "dropoff": "b"}, h)
        assert r.status_code == 503 and r.headers["retry-after"] == "1"
        monkeypatch.setattr(dispatch, "record_change", real)
        assert (await post(d, "/v1/missions", {"pickup": "a", "dropoff": "b"}, h)).status_code == 201
        assert await d.pool.fetchval("SELECT count(*) FROM missions") == 1


async def test_query_filters_and_pages(world):
    async with world.service("dispatch") as d:
        ids = sorted([(await new_mission(d))["mission_id"] for _ in range(5)])
        m = await new_mission(d, "r1")
        got, after = [], None
        while True:
            q = f"/v1/missions?state=CREATED&limit=2{f'&after={after}' if after else ''}"
            page = (await d.http.get(q, headers=VIEWER)).json()
            got += [x["mission_id"] for x in page["missions"]]
            after = page["next"]
            if not after:
                break
        assert got == ids
        r = (await d.http.get("/v1/missions?robot_id=r1", headers=VIEWER)).json()
        assert [x["mission_id"] for x in r["missions"]] == [m["mission_id"]]
        hist = (await d.http.get(f"/v1/missions/{m['mission_id']}/history", headers=VIEWER)).json()
        assert [(h["version"], h["state"], h["actor"]) for h in hist] == [(1, "CREATED", "op"), (2, "ASSIGNED", "op")]


async def test_viewers_cannot_skip_gaps_or_acknowledge_alerts(world):
    async with world.service("alerts") as a:
        fault = telemetry_event("r1", 1, status="FAULT")
        await send(world.admin, topology.telemetry_subject("r1"), fault)
        await send_mission(world.admin, mission_event("r1", 2))
        await world.settled("alerts-telemetry", "alerts-missions")
        (alert,) = (await a.http.get("/v1/alerts", headers=VIEWER)).json()
        for path in (f"/v1/alerts/{alert['id']}/ack", "/v1/admin/holdback/robot/r1/skip"):
            assert (await a.http.post(path, headers=VIEWER)).status_code == 403
        assert await a.pool.fetchval("SELECT count(*) FROM gap_skips") == 0
        assert (await a.http.get("/v1/alerts", headers=VIEWER)).json()[0]["acked_by"] is None


async def test_roles(world):
    async with world.service("dispatch") as d, world.service("ingest") as i:
        body = {"pickup": "a", "dropoff": "b"}
        key = {"Idempotency-Key": uuid.uuid4().hex}
        assert (await post(d, "/v1/missions", body, key)).status_code == 401
        assert (await post(d, "/v1/missions", body, {**VIEWER, **key})).status_code == 403
        assert (await d.http.get("/v1/missions", headers=GW)).status_code == 403
        assert (await d.http.get("/v1/admin/holdback/progress", headers=VIEWER)).status_code == 403
        assert (await post(i, "/v1/telemetry", {"readings": [reading("r1", 1)]}, OP)).status_code == 403
        robot = auth("r1", "robot")
        assert (await post(i, "/v1/telemetry", {"readings": [reading("r1", 1)]}, robot)).status_code == 202
        mixed = {"readings": [reading("r1", 2), reading("r2", 1)]}
        assert (await post(i, "/v1/telemetry", mixed, robot)).status_code == 403
        assert (await post(i, "/v1/progress", progress("r2", "m-1", "LOADED"), robot)).status_code == 403


async def test_progress_from_the_wrong_robot_or_for_an_unknown_mission_is_dead_lettered(world):
    async with world.service("ingest") as i, world.service("dispatch") as d:
        m = await new_mission(d, "r1")
        await post(i, "/v1/progress", progress("r2", m["mission_id"], "EN_ROUTE"), GW)
        await post(i, "/v1/progress", progress("r1", "m-nope", "EN_ROUTE"), GW)
        await world.settled("dispatch-progress")
        reasons = sorted(e["reason"] for e in await entries(world.admin.js, "DLQ"))
        assert reasons == [
            "PermanentError: mission is not assigned to the reporting robot",
            "PermanentError: unknown mission m-nope",
        ]
        assert (await get_mission(d, m["mission_id"]))["state"] == "ASSIGNED"


async def test_progress_after_cancel_is_ignored(world):
    async with world.service("ingest") as i, world.service("dispatch") as d:
        m = await new_mission(d, "r1")
        await post(d, f"/v1/missions/{m['mission_id']}/cancel", {}, {**OP, "If-Match": "2"})
        await post(i, "/v1/progress", progress("r1", m["mission_id"], "EN_ROUTE"), GW)
        await world.settled("dispatch-progress")
        assert (await get_mission(d, m["mission_id"]))["state"] == "CANCELLED"
        assert await entries(world.admin.js, "DLQ") == []


async def test_phases_arriving_backwards_are_applied_forwards(world):
    async with world.service("ingest") as i, world.service("dispatch") as d:
        m = await new_mission(d, "r1")
        for ph in ("COMPLETED", "LOADED", "EN_ROUTE"):
            assert (await post(i, "/v1/progress", progress("r1", m["mission_id"], ph), GW)).status_code == 202
        await world.settled("dispatch-progress")
        hist = (await d.http.get(f"/v1/missions/{m['mission_id']}/history", headers=OP)).json()
        assert [h["state"] for h in hist] == ["CREATED", "ASSIGNED", "EN_ROUTE", "LOADED", "COMPLETED"]


async def test_broker_permissions_keep_each_service_to_its_own_subjects(world):
    ing = Broker(world.settings("ingest", publish_timeout_s=0.5), "t")
    await ing.connect()
    try:
        with pytest.raises(BrokerUnavailableError):
            await send(ing, topology.mission_subject("r1"), mission_event("r1", 1))
        await asyncio.sleep(0.1)
        assert (await world.admin.js.stream_info("MISSIONS")).state.messages == 0
    finally:
        await ing.close()


async def test_ready_and_live(world):
    async with world.service("dispatch") as d:
        await until(lambda: _status(d, "/readyz"), lambda s: s == 200)
        await d.rt.brokers.core.nc.close()
        r = await d.http.get("/readyz")
        assert (
            r.status_code == 503
            and r.json()["checks"]["broker_core"] is False
            and r.json()["checks"]["database"] is True
        )
        assert (await d.http.get("/healthz")).status_code == 200, "a broker outage must not restart the service"


async def test_database_outage_is_a_retryable_503_and_the_retry_does_not_repeat_the_effect(world):
    async with world.cuttable_database("dispatch") as (db, dsn), world.service("dispatch", pg_dsn=dsn) as d:
        h = {**OP, "Idempotency-Key": uuid.uuid4().hex}
        body = {"pickup": "a", "dropoff": "b"}
        await db.cut()
        for _ in range(3):
            r = await post(d, "/v1/missions", body, h)
            assert r.status_code == 503 and r.headers["retry-after"] == "1"
        assert (await d.http.get("/readyz")).json()["checks"]["database"] is False
        assert (await d.http.get("/healthz")).status_code == 200
        await db.open()

        async def create():
            return (await post(d, "/v1/missions", body, h)).status_code

        assert await until(create, lambda s: s != 503) == 201
        assert await create() == 200
        assert await d.pool.fetchval("SELECT count(*) FROM missions") == 1


async def _status(d, path) -> int:
    return (await d.http.get(path)).status_code
