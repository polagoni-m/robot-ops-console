"""State and event commit together; relay crashes and overlapping relays are harmless."""

from __future__ import annotations

import asyncio
import uuid

import pytest

from conftest import until
from helpers import OP, get_mission, new_mission, timeline
from roc.events import dispatch, telemetry
from roc.events.outbox import Relay, prune


async def stream_events(world, stream="MISSIONS") -> list[tuple[str, str]]:
    """(subject, event id) of everything in the stream, in stream order."""
    from roc.events.envelope import parse_event

    st = (await world.admin.js.stream_info(stream)).state
    out = []
    for s in range(st.first_seq, st.last_seq + 1) if st.messages else ():
        m = await world.admin.js.get_msg(stream, s)
        out.append((m.subject, parse_event(m.data).id))
    return out


async def test_rolled_back_change_publishes_nothing(world):
    async with world.service("dispatch") as d:
        m = await new_mission(d)
        mid = m["mission_id"]
        with pytest.raises(RuntimeError):
            async with d.pool.acquire() as conn, conn.transaction():
                await dispatch.transition(conn, mid, 1, "CREATED", "ASSIGNED", "t", robot_id="r1")
                raise RuntimeError("fails after the event was written, before the commit")
        d.rt.relay.wake()
        await asyncio.sleep(0.4)
        assert (await get_mission(d, mid))["version"] == 1
        assert [e for _, e in await stream_events(world)] == [f"mission.{mid}.1"]


async def test_events_committed_while_the_broker_is_away_are_published_later(world):
    async with world.service("dispatch", outbox_poll_s=0.05) as d:
        await d.rt.brokers.core.nc.close()
        m = await new_mission(d, "r1")
        await asyncio.sleep(0.3)
        assert await stream_events(world) == []
        assert (await get_mission(d, m["mission_id"]))["state"] == "ASSIGNED", "the API keeps working"
    async with world.service("dispatch"):
        await until(lambda: stream_events(world), lambda e: len(e) == 2)


async def test_pruning_leaves_unpublished_rows_alone(world):
    async with world.service("dispatch") as d:
        await d.rt.relay.stop()
        await new_mission(d, "r1")
        await d.pool.execute("UPDATE outbox SET created_at = now() - interval '90 days'")
        assert await prune(d.pool) == 0
        await d.pool.execute("UPDATE outbox SET published_at = now() - interval '2 days' WHERE id = 1")
        await d.pool.execute("UPDATE outbox SET published_at = now() - interval '2 hours' WHERE id = 2")
        await new_mission(d)
        assert await prune(d.pool) == 1
        assert [r["id"] for r in await d.pool.fetch("SELECT id FROM outbox ORDER BY id")] == [2, 3]


class DiesBeforeMarking(Relay):
    async def mark_published(self, conn, ids):
        raise asyncio.CancelledError


async def test_relay_killed_between_publish_and_mark(world):
    """The rows go out again under the same ids. Inside the broker's window the stream keeps one copy;
    outside it the stream has two and the consumers apply one."""
    async with world.service("dispatch") as d:
        await d.rt.relay.stop()
        for _ in range(3):
            await new_mission(d, f"r-{uuid.uuid4().hex[:6]}")
        metrics = telemetry.ServiceMetrics("t")
        relay = DiesBeforeMarking(d.pool, d.rt.brokers.core, metrics, 100, 0.05)
        async with d.pool.acquire() as conn:
            with pytest.raises(asyncio.CancelledError):
                await relay.publish_batch(conn)
            assert await conn.fetchval("SELECT count(*) FROM outbox WHERE published_at IS NULL") == 6
            assert len(await stream_events(world)) == 6
            assert await Relay(d.pool, d.rt.brokers.core, metrics, 100, 0.05).publish_batch(conn) == 6
            assert await conn.fetchval("SELECT count(*) FROM outbox WHERE published_at IS NULL") == 0
        assert len(await stream_events(world)) == 6, "the broker dropped the second copies"


async def test_overlapping_relays_past_the_broker_window_keep_effects_and_order(world):
    """Two relays publish the same rows at the same time and the broker recognises none of the copies."""
    robots = ["r1", "r2", "r3"]
    async with world.service("dispatch") as d, world.service("alerts") as a:
        await d.rt.relay.stop()
        for r in robots:
            for _ in range(8):
                m = await new_mission(d, r)
                h = {**OP, "If-Match": str(m["version"])}
                res = await d.http.post(f"/v1/missions/{m['mission_id']}/cancel", json={}, headers=h)
                assert res.status_code == 200
        broker = d.rt.brokers.core
        real = broker.publish

        async def forgetful(subject, payload, msg_id, **kw):
            await asyncio.sleep(0.02 * (hash(msg_id + str(id(asyncio.current_task()))) % 5))
            return await real(subject, payload, msg_id=uuid.uuid4().hex, **kw)

        broker.publish = forgetful
        metrics = telemetry.ServiceMetrics("t")

        async def one_relay():
            async with d.pool.acquire() as conn:
                while await Relay(d.pool, broker, metrics, 10, 0.05).publish_batch(conn):
                    pass

        await asyncio.gather(one_relay(), one_relay())
        subjects = [s for s, _ in await stream_events(world) if ".robot." in s]
        assert len(subjects) > 48, "the test must actually produce copies"
        await world.settled("alerts-missions")
        for r in robots:
            assert await timeline(a, r) == list(range(1, 17))
            assert await a.pool.fetchval("SELECT cancelled FROM robot_state WHERE robot_id = $1", r) == 8


async def test_two_dispatch_replicas_share_the_work_and_one_relay_leads(world):
    async with world.service("dispatch") as d1, world.service("dispatch") as d2, world.service("alerts") as a:
        await until(lambda: _leaders(d1, d2), lambda n: n == 1)
        for i in range(30):
            await new_mission((d1, d2)[i % 2], f"r{i}")
        await until(lambda: _pending(d1), lambda n: n == 0)
        assert await _leaders(d1, d2) == 1
        ids = [e for _, e in await stream_events(world)]
        assert len(ids) == len(set(ids)) == 60
        await world.settled("alerts-missions")
        assert await a.pool.fetchval("SELECT count(*) FROM robot_timeline") == 30


async def _leaders(*ds) -> int:
    return sum(d.rt.relay.is_leader for d in ds)


async def _pending(d) -> int:
    return await d.pool.fetchval("SELECT count(*) FROM outbox WHERE published_at IS NULL")


async def test_dispatch_sheds_load_when_events_pile_up(world):
    async with world.service("dispatch") as d:
        d.app.state.settings.outbox_limit = 5
        d.rt.relay.pending = 6
        h = {**OP, "Idempotency-Key": uuid.uuid4().hex}
        r = await d.http.post("/v1/missions", json={"pickup": "a", "dropoff": "b"}, headers=h)
        assert r.status_code == 503 and "retry-after" in r.headers
