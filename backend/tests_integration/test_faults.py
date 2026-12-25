"""Faults that must neither stop a background loop for good nor lose an event: cut sessions, a full disk, exceptions
nobody planned for, a loop that hangs, a dead-letter stream that is full."""

from __future__ import annotations

import asyncio
import time
import uuid

import pytest
from test_ordering import metric

from conftest import until
from helpers import (
    GW,
    OP,
    get_mission,
    mission_event,
    progress,
    reading,
    robot_state,
    send,
    send_mission,
    telemetry_event,
    timeline,
)
from roc.events import outbox, topology
from roc.events.consumer import Consumer, prune_inbox
from roc.events.dlq import entries
from roc.events.outbox import Relay
from roc.events.sequencing import Sequencer
from roc.events.topology import CONSUMERS

CUT = (
    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
    "WHERE datname = current_database() AND pid <> pg_backend_pid()"
)
CLIENT_CODES = {200, 201, 409, 412, 503}  # 409 and 412: an attempt that was answered 503 had worked


def dead_loops(svc) -> list[str]:
    return [x.name for x in svc.rt.loops if not x.alive]


async def test_alerts_keeps_working_while_its_database_sessions_are_cut(world):
    """200 cuts at random moments. Which exception a cut session raises depends on what it was doing."""
    n = 0
    async with world.service("alerts") as a, world.connect("alerts") as db:
        for _ in range(200):
            for _ in range(5):
                n += 1
                await send_mission(world.admin, mission_event(f"r{n % 5}", (n - 1) // 5 + 1, mission=f"m-{n}"))
                await send(world.admin, topology.telemetry_subject(f"r{n % 5}"), telemetry_event(f"r{n % 5}", n))
            await asyncio.sleep(0.015)
            await db.execute(CUT)
        await world.settled("alerts-missions", "alerts-telemetry", timeout=60)
        assert dead_loops(a) == [] and (await a.http.get("/healthz")).status_code == 200
        for r in range(5):
            assert await timeline(a, f"r{r}") == list(range(1, n // 5 + 1))
            assert (await robot_state(a, f"r{r}"))["readings"] == n // 5
        assert await entries(world.admin.js, "DLQ") == await entries(world.admin.js, "DLQ_TELEMETRY") == []


async def test_dispatch_keeps_working_while_its_database_sessions_are_cut(world):
    """Vehicles drive missions meanwhile. Every request gets a planned answer, never a plain 500."""
    codes: list[int] = []

    async def post(svc, path, body, headers) -> tuple[int, dict]:
        while True:
            r = await svc.http.post(path, json=body, headers=headers)
            codes.append(r.status_code)
            if r.status_code != 503:
                return r.status_code, r.json()
            await asyncio.sleep(0.01)

    async def vehicle(name: str, at_least: int = 2) -> list[str]:
        done = []
        while not cutting.done() or len(done) < at_least:
            key = {**OP, "Idempotency-Key": uuid.uuid4().hex}
            _, m = await post(d, "/v1/missions", {"pickup": "a", "dropoff": "b"}, key)
            mid = m["mission_id"]
            while (await post(d, f"/v1/missions/{mid}/assign", {"robot_id": name}, {**OP, "If-Match": "1"}))[0] == 409:
                await asyncio.sleep(0.02)  # the previous mission is still being completed
            for p in ("EN_ROUTE", "LOADED", "COMPLETED"):
                assert (await i.http.post("/v1/progress", json=progress(name, mid, p), headers=GW)).status_code == 202
            done.append(mid)
        return done

    async def cut() -> None:
        for _ in range(200):
            await asyncio.sleep(0.02)
            await db.execute(CUT)

    async with world.service("ingest") as i, world.service("dispatch") as d, world.connect("dispatch") as db:
        cutting = asyncio.create_task(cut())
        driven = await asyncio.gather(*(vehicle(f"r{k}") for k in range(4)))
        await world.settled("dispatch-progress", timeout=60)
        assert set(codes) <= CLIENT_CODES and 503 in codes
        assert dead_loops(d) == [] and (await d.http.get("/healthz")).status_code == 200
        t = time.monotonic()  # with the cuts over, a whole mission takes no longer than usual
        ids = [m for ms in driven for m in ms] + await asyncio.wait_for(vehicle("r-after", 1), 5)
        await until(lambda: get_mission(d, ids[-1]), lambda m: m["state"] == "COMPLETED")
        assert time.monotonic() - t < 5
        assert await d.pool.fetchval("SELECT count(*) FROM missions") == len(ids)
        for mid in ids:
            m = await get_mission(d, mid)
            assert (m["state"], m["version"]) == ("COMPLETED", 5)
        await until(lambda: d.pool.fetchval("SELECT count(*) FROM outbox WHERE published_at IS NULL"), lambda n: n == 0)
        assert await entries(world.admin.js, "DLQ") == []


@pytest.mark.parametrize(
    "loop,owner,method",
    [
        ("alerts-missions", Consumer, "process"),
        ("alerts-missions-lag", None, "consumer_info"),
        ("outbox-relay", Relay, "publish_batch"),
        ("gap-sweeper-robot", Sequencer, "sweep"),
        ("retention", outbox, "prune"),
    ],
)
async def test_an_unexpected_exception_restarts_the_loop_and_is_counted(world, monkeypatch, loop, owner, method):
    async with world.service("alerts") as a:
        owner = owner or a.rt.brokers.core.js
        real, calls = getattr(owner, method), []

        async def broken(*args, **kw):
            if asyncio.current_task().get_name() == loop:
                calls.append(1)
                if len(calls) <= 2:
                    raise RuntimeError("nobody planned for this")
            return await real(*args, **kw)

        monkeypatch.setattr(owner, method, broken)
        the_loop = next(x for x in a.rt.loops if x.name == loop)
        if loop == "retention":  # sleeps for minutes between rounds: start it again with the fault in place
            await the_loop.stop()
            the_loop._stopping = False
            the_loop.start()
        ev = telemetry_event("r1", 1, status="FAULT")
        await send_mission(world.admin, mission_event("r1", 1))
        await send(world.admin, topology.telemetry_subject("r1"), ev)
        crashes = f'roc_events_loop_crashes_total{{loop="{loop}"}}'
        await until(lambda: metric(a, crashes), lambda v: v >= 2.0, what="the crashes to be counted")
        await until(_value(calls), lambda c: len(c) >= 3, what="the loop to run again")
        await world.settled("alerts-missions", "alerts-telemetry")
        assert dead_loops(a) == [] and await timeline(a, "r1") == [1]
        await until(lambda: _alerts_published(world), lambda n: n == 1, what="the alert to go out")


def _value(v):
    async def f():
        return v

    return f


async def _alerts_published(world) -> int:
    return (await world.admin.js.stream_info("ALERTS")).state.messages


async def test_a_loop_that_hangs_fails_the_liveness_check(world, monkeypatch):
    async with world.service("alerts") as a:

        async def hang(self, msgs):
            await asyncio.sleep(3600)

        monkeypatch.setattr(Consumer, "process", hang)
        c = next(c for c in a.rt.consumers if c.spec.durable == "alerts-missions")
        c.loop.stall_s = 1.5
        assert (await a.http.get("/healthz")).status_code == 200
        await send_mission(world.admin, mission_event("r1", 1))
        up = 'roc_events_loop_up{loop="alerts-missions"}'
        assert await metric(a, up) == 1.0
        r = await until(lambda: a.http.get("/healthz"), lambda r: r.status_code == 503, what="liveness to fail")
        assert r.json()["dead_loops"] == ["alerts-missions"]
        assert await metric(a, up) == 0.0
        assert (await a.http.get("/readyz")).json()["checks"]["consumers"] is False


async def test_a_client_that_gave_up_on_the_broker_counts_as_dead(world):
    """With a closed connection the client library never tries again, so waiting would last for ever."""
    async with world.service("alerts") as a:
        for x in a.rt.loops:
            x.stall_s = 1.5
        await a.rt.brokers.core.nc.close()
        r = await until(lambda: a.http.get("/healthz"), lambda r: r.status_code == 503, what="liveness to fail")
        await asyncio.sleep(1)
        r = await a.http.get("/healthz")
        assert {"alerts-missions", "alerts-missions-lag"} <= set(r.json()["dead_loops"])


FULL_DISK = """
CREATE FUNCTION full_disk() RETURNS trigger LANGUAGE plpgsql AS
$$ BEGIN RAISE EXCEPTION 'could not extend file: No space left on device' USING ERRCODE = '53100'; END $$;
CREATE TRIGGER full_disk BEFORE INSERT ON robot_state FOR EACH ROW EXECUTE FUNCTION full_disk();
"""


async def test_a_full_database_disk_is_an_outage_and_no_reason_to_dead_letter(world):
    """It lasts longer than max_attempts and the delivery cap together."""
    async with world.service("alerts", delivery_cap=3) as a, world.connect("alerts") as db:
        await db.execute(FULL_DISK)
        for n in (1, 2, 3):
            await send(world.admin, topology.telemetry_subject("r1"), telemetry_event("r1", n))

        async def delivered():
            i = await world.admin.js.consumer_info("TELEMETRY", "alerts-telemetry")
            return i.delivered.consumer_seq

        await until(delivered, lambda n: n > 3 * 6, timeout=40, what="more deliveries than the cap allows")
        assert await entries(world.admin.js, "DLQ_TELEMETRY") == [] and await world.lag("alerts-telemetry") == 3
        assert (await a.http.get("/healthz")).status_code == 200
        await db.execute("DROP TRIGGER full_disk ON robot_state")
        await world.settled("alerts-telemetry", timeout=40)
        assert (await robot_state(a, "r1"))["readings"] == 3
        assert await entries(world.admin.js, "DLQ_TELEMETRY") == []


async def test_a_dead_letter_that_cannot_be_stored_keeps_the_event(world):
    """The dead-letter stream is full: the event stays in its own stream until the copy is safe."""
    cfg = (await world.admin.js.stream_info("DLQ_TELEMETRY")).config
    room = cfg.max_bytes
    cfg.max_bytes = 10
    await world.admin.js.update_stream(cfg)
    async with world.service("alerts"):
        await world.admin.publish(topology.telemetry_subject("r1"), b"{not json", msg_id="x1")
        await asyncio.sleep(2.5)
        assert await world.lag("alerts-telemetry") == 1, "acknowledged without a copy"
        cfg.max_bytes = room
        await world.admin.js.update_stream(cfg)
        await world.settled("alerts-telemetry")
    assert len(await entries(world.admin.js, "DLQ_TELEMETRY")) == 1


async def test_a_reading_sent_again_a_day_later_is_recognised(world):
    """The longest way back: first handled now, accepted again when its stamp is a day old, and that copy handled two
    days after that, out of the dead-letter stream."""
    spec, day = CONSUMERS["alerts-telemetry"], 86_400
    async with world.service("alerts") as a, world.connect("alerts") as db:
        ev = telemetry_event("r1", 1)
        await send(world.admin, topology.telemetry_subject("r1"), ev)
        await world.settled(spec.durable)
        await db.execute("UPDATE inbox SET received_at = received_at - interval '4 days 6 minutes'")
        assert await prune_inbox(db, spec) == 0
        ev.time -= 3 * day - 60
        await send(world.admin, topology.telemetry_subject("r1"), ev)
        await world.settled(spec.durable)
        assert (await robot_state(a, "r1"))["readings"] == 1
        ev.time -= 120
        await send(world.admin, topology.telemetry_subject("r1"), ev)
        await world.settled(spec.durable)
        assert (await robot_state(a, "r1"))["readings"] == 1
        (letter,) = await entries(world.admin.js, "DLQ_TELEMETRY")
        assert letter["reason"] == "event is too old to be handled"


async def test_a_partly_accepted_batch_is_not_reported_as_accepted(world, monkeypatch):
    async with world.service("ingest") as i, world.service("alerts") as a:
        broker, body = i.app.state.brokers.telemetry, {"readings": [reading("r1", n) for n in (1, 2, 3)]}
        real = broker.publish

        async def second_fails(subject, payload, msg_id, **kw):
            if msg_id.endswith(body["readings"][1]["event_id"]):
                raise outbox.BrokerUnavailableError("timed out")
            return await real(subject, payload, msg_id=msg_id, **kw)

        monkeypatch.setattr(broker, "publish", second_fails)
        assert (await i.http.post("/v1/telemetry", json=body, headers=GW)).status_code == 503
        monkeypatch.setattr(broker, "publish", real)
        assert (await i.http.post("/v1/telemetry", json=body, headers=GW)).status_code == 202
        await world.settled("alerts-telemetry")
        assert (await robot_state(a, "r1"))["readings"] == 3
