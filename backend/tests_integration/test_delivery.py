"""Effectively-once effects on at-least-once delivery: inbox, acknowledgement order, retries, outages."""

from __future__ import annotations

import asyncio

from helpers import GW, OP, get_mission, new_mission, progress, reading, robot_state, send, telemetry_event
from roc.events import topology
from roc.events.consumer import Consumer, prune_inbox
from roc.events.dlq import entries, replay
from roc.events.topology import CONSUMERS


async def test_one_trace_of_events_through_all_services(world):
    async with world.service("ingest") as i, world.service("dispatch") as d, world.service("alerts") as a:
        m = await new_mission(d, "r1")
        for ph in ("EN_ROUTE", "LOADED", "COMPLETED"):
            r = await i.http.post("/v1/progress", json=progress("r1", m["mission_id"], ph), headers=GW)
            assert r.status_code == 202, r.text
        r = await i.http.post("/v1/telemetry", json={"readings": [reading("r1", 1), reading("r1", 2)]}, headers=GW)
        assert r.json() == {"accepted": 2, "duplicates": 0}
        await world.settled("dispatch-progress", "alerts-telemetry")
        assert (await get_mission(d, m["mission_id"]))["state"] == "COMPLETED"

        async def done():
            return (await robot_state(a, "r1")).get("completed")

        from conftest import until

        await until(done, lambda n: n == 1)
        s = await robot_state(a, "r1")
        assert (s["readings"], s["last_seq"], s["mission_state"]) == (2, 2, "COMPLETED")


async def test_duplicate_events_have_one_effect(world):
    ev = telemetry_event("r1", 1)
    async with world.service("alerts") as a:
        for _ in range(5):  # different broker-level ids, so the broker's own duplicate check does not help
            await send(world.admin, topology.telemetry_subject("r1"), ev)
        await world.settled("alerts-telemetry")
        assert (await robot_state(a, "r1"))["readings"] == 1


async def test_client_resend_after_lost_response_is_recognised(world):
    """The client never saw the 202 and sends the same body again, inside and outside the broker's window."""
    body = {"readings": [reading("r1", 1)]}
    async with world.service("ingest") as i, world.service("alerts") as a:
        r1 = await i.http.post("/v1/telemetry", json=body, headers=GW)
        r2 = await i.http.post("/v1/telemetry", json=body, headers=GW)
        assert (r1.json()["duplicates"], r2.json()["duplicates"]) == (0, 1)
        await world.settled("alerts-telemetry")
        # the broker forgets ids after its window; recreate the stream to get the same effect without waiting
        await world.admin.js.delete_stream("TELEMETRY")
        await topology.ensure_topology(world.admin.js)
        r3 = await i.http.post("/v1/telemetry", json=body, headers=GW)
        assert r3.json()["duplicates"] == 0, "the broker no longer knows the id"
        await world.settled("alerts-telemetry")
        assert (await robot_state(a, "r1"))["readings"] == 1


async def test_crash_before_commit_redelivers_and_crash_after_commit_does_not_repeat(world, monkeypatch):
    """Acknowledge only after the commit. The 'crash' stops the consumer at the exact point."""
    sent = [telemetry_event("r1", n) for n in (1, 2)]
    for ev in sent:
        await send(world.admin, topology.telemetry_subject("r1"), ev)
    crashed = asyncio.Event()

    async def die_before_commit(self, conn, it):
        await orig_apply(self, conn, it)
        crashed.set()
        await asyncio.sleep(3600)

    orig_apply = Consumer._apply
    monkeypatch.setattr(Consumer, "_apply", die_before_commit)
    monkeypatch.setattr(Consumer, "stop", _abandon)
    async with world.service("alerts"):
        await asyncio.wait_for(crashed.wait(), 5)
    async with world.connect("alerts") as conn:
        assert await conn.fetchval("SELECT count(*) FROM robot_state") == 0
    assert await world.lag("alerts-telemetry") == 2, "nothing may be acknowledged before the commit"

    # second life: commit, then die before the acknowledgement
    monkeypatch.setattr(Consumer, "_apply", orig_apply)
    lost = asyncio.Event()

    async def lose_ack(self, it):
        lost.set()

    orig_ack = Consumer._ack
    monkeypatch.setattr(Consumer, "_ack", lose_ack)
    async with world.service("alerts") as a:
        await asyncio.wait_for(lost.wait(), 10)
        assert (await robot_state(a, "r1"))["readings"] >= 1
    monkeypatch.setattr(Consumer, "_ack", orig_ack)
    async with world.service("alerts") as a:
        await world.settled("alerts-telemetry")
        assert (await robot_state(a, "r1"))["readings"] == 2


async def _abandon(self, timeout_s: float = 0):
    for x in self.loops:
        await x.stop()


async def test_failing_event_is_retried_with_backoff_then_dead_lettered_and_replayed(world):
    """The fault is a constraint added to the database from outside, so the service code is unmodified."""
    async with world.service("alerts") as a, world.connect("alerts") as db:
        await db.execute("ALTER TABLE robot_state ADD CONSTRAINT injected CHECK (robot_id <> 'bad')")
        await send(world.admin, topology.telemetry_subject("bad"), telemetry_event("bad", 1), msg_id="first-try")
        await send(world.admin, topology.telemetry_subject("good"), telemetry_event("good", 1))
        await world.settled("alerts-telemetry")
        assert (await robot_state(a, "good"))["readings"] == 1, "a poison event must not take others with it"
        (dead,) = await entries(world.admin.js, "DLQ_TELEMETRY")
        assert dead["attempts"] == "3" and "injected" in dead["reason"] and dead["consumer"] == "alerts-telemetry"
        assert await db.fetchval("SELECT count(*) FROM inbox WHERE event_id = $1", dead["event_id"]) == 0

        await db.execute("ALTER TABLE robot_state DROP CONSTRAINT injected")
        assert await replay(world.admin, "DLQ_TELEMETRY") == 1  # inside the broker's duplicate window
        await world.settled("alerts-telemetry")
        assert (await robot_state(a, "bad"))["readings"] == 1
        assert await entries(world.admin.js, "DLQ_TELEMETRY") == []


async def test_malformed_and_unknown_version_go_to_the_dead_letter_stream_at_once(world):
    async with world.service("alerts") as a:
        subj = topology.telemetry_subject("r1")
        await world.admin.publish(subj, b"{not json", msg_id="x1")
        ev = telemetry_event("r1", 1)
        ev.schema_version = 99
        await send(world.admin, subj, ev)
        await send(world.admin, subj, telemetry_event("r1", 2))
        await world.settled("alerts-telemetry")
        dead = await entries(world.admin.js, "DLQ_TELEMETRY")
        assert sorted(x["reason"].split(":")[0] for x in dead) == [
            "invalid envelope",
            "unknown event telemetry.reported v99",
        ]
        assert (await robot_state(a, "r1"))["last_seq"] == 2


async def test_database_outage_does_not_fill_the_dead_letter_stream(world):
    """The outage outlasts max_attempts retries many times over; none of them may count."""
    async with world.cuttable_database("alerts") as (db, dsn), world.service("alerts", pg_dsn=dsn) as a:
        subj = topology.telemetry_subject("r1")
        await send(world.admin, subj, telemetry_event("r1", 1))
        await world.settled("alerts-telemetry")
        await db.cut()
        for n in range(2, 22):
            await send(world.admin, subj, telemetry_event("r1", n))
        await asyncio.sleep(2.5)
        assert await world.lag("alerts-telemetry") == 20
        await db.open()
        await world.settled("alerts-telemetry")
        assert (await robot_state(a, "r1"))["readings"] == 21
        assert await entries(world.admin.js, "DLQ_TELEMETRY") == []
        assert await a.pool.fetchval("SELECT count(*) FROM failed_attempts") == 0
        m = await world.admin.js.consumer_info("TELEMETRY", "alerts-telemetry")
        assert m.delivered.consumer_seq < 100, "it paused instead of spinning through redeliveries"


async def test_late_replay_is_ignored_until_the_window_ends_and_refused_after_it(world):
    """Inbox retention against a dead-letter replay that comes weeks later."""
    spec = CONSUMERS["dispatch-progress"]
    day = 86_400
    async with world.service("dispatch") as d, world.connect("dispatch") as db:
        m = await new_mission(d, "r1")
        ev = _progress_event("r1", m["mission_id"], "EN_ROUTE")
        subj = topology.progress_subject("r1")
        await send(world.admin, subj, ev)
        await world.settled("dispatch-progress")

        await db.execute(
            "UPDATE inbox SET received_at = received_at - interval '44 days' WHERE consumer = $1", spec.durable
        )
        assert await prune_inbox(db, spec) == 0, "44 days is inside the 47 day window"
        ev.time -= 44 * day
        await send(world.admin, subj, ev)
        await world.settled("dispatch-progress")
        assert (await get_mission(d, m["mission_id"]))["version"] == 3
        assert await entries(world.admin.js, "DLQ") == []

        await db.execute(
            "UPDATE inbox SET received_at = received_at - interval '4 days' WHERE consumer = $1", spec.durable
        )
        assert await prune_inbox(db, spec) == 1
        ev.time -= 4 * day
        await send(world.admin, subj, ev)
        await world.settled("dispatch-progress")
        (dead,) = await entries(world.admin.js, "DLQ")
        assert dead["reason"] == "event is too old to be handled"
        assert (await get_mission(d, m["mission_id"]))["version"] == 3


def _progress_event(robot, mission, phase):
    from roc.events.envelope import Event, MissionProgressReported

    p = progress(robot, mission, phase)
    return Event(f"{robot}.{p.pop('event_id')}", "mission.progress_reported", "ingest", MissionProgressReported(**p))


async def test_graceful_stop_finishes_the_batch_and_restart_loses_nothing(world):
    n = 600
    async with world.service("ingest") as i:
        for k in range(0, n, 100):
            body = {"readings": [reading("r1", k + j + 1) for j in range(100)]}
            assert (await i.http.post("/v1/telemetry", json=body, headers=GW)).status_code == 202
        async with world.service("alerts", fetch_batch=16):
            await asyncio.sleep(0.15)
        info = await world.admin.js.consumer_info("TELEMETRY", "alerts-telemetry")
        assert info.num_ack_pending == 0, "a clean stop leaves no delivered-but-unacknowledged events"
        async with world.service("alerts") as a:
            await world.settled("alerts-telemetry")
            s = await robot_state(a, "r1")
            assert (s["readings"], s["last_seq"], s["late_readings"]) == (n, n, 0)


async def test_fault_alert_fails_the_active_mission_and_only_once(world):
    from conftest import until

    async with world.service("ingest") as i, world.service("dispatch") as d, world.service("alerts") as a:
        m = await new_mission(d, "r1")
        for s in (1, 2, 3):
            body = {"readings": [reading("r1", s, status="FAULT", mission_id=m["mission_id"])]}
            assert (await i.http.post("/v1/telemetry", json=body, headers=GW)).status_code == 202

        async def state():
            return (await get_mission(d, m["mission_id"]))["state"]

        await until(state, lambda s: s == "FAILED")
        await world.settled("alerts-telemetry", "dispatch-alerts")
        got = (await a.http.get("/v1/alerts", headers=OP)).json()
        assert [(x["rule"], x["opened_seq"]) for x in got] == [("ROBOT_FAULT", 1)]
        r = await a.http.post(f"/v1/alerts/{got[0]['id']}/ack", headers=OP)
        assert r.json()["acked_by"] == "op"
        await i.http.post("/v1/telemetry", json={"readings": [reading("r1", 4)]}, headers=GW)
        await world.settled("alerts-telemetry")
        assert (await a.http.get("/v1/alerts", headers=OP)).json() == []
        assert len((await a.http.get("/v1/alerts?state=CLEARED", headers=OP)).json()) == 1


async def test_back_pressure_full_stream_refuses_and_recovers(world):
    """With the consumer away the stream fills up; ingest says 503 and nothing already accepted is dropped."""
    await topology.ensure_topology(world.admin.js, telemetry_max_bytes=60_000)
    accepted = 0
    async with world.service("ingest") as i:
        for seq in range(1, 2000):
            r = await i.http.post("/v1/telemetry", json={"readings": [reading("r1", seq)]}, headers=GW)
            if r.status_code != 202:
                break
            accepted += 1
        assert r.status_code == 503 and r.headers["retry-after"] == "1"
        assert 0 < accepted < 1999
        async with world.service("alerts") as a:
            await world.settled("alerts-telemetry")
            assert (await robot_state(a, "r1"))["readings"] == accepted
            r = await i.http.post("/v1/telemetry", json={"readings": [reading("r1", 5000)]}, headers=GW)
            assert r.status_code == 202


async def test_in_flight_limit(world):
    async with world.service("ingest", max_inflight=10) as i:
        body = {"readings": [reading("r1", n + 1) for n in range(11)]}
        r = await i.http.post("/v1/telemetry", json=body, headers=GW)
        assert r.status_code == 429 and r.headers["retry-after"] == "1"
        assert i.app.state.inflight == 0
        body["readings"].pop()
        assert (await i.http.post("/v1/telemetry", json=body, headers=GW)).status_code == 202


async def test_message_that_kills_the_process_is_dead_lettered_and_its_neighbours_are_not(world, monkeypatch):
    """The process dies in the middle of the batch each time, so no failure is ever recorded. After `delivery_cap`
    deliveries each event is handled alone, with the attempt written down first."""
    spec = CONSUMERS["alerts-telemetry"]
    info = await world.admin.js.consumer_info(spec.stream, spec.durable)
    info.config.ack_wait = 1.0  # a dead consumer's messages come back after this
    await world.admin.js.add_consumer(spec.stream, info.config)
    bad, good = telemetry_event("bad", 1), telemetry_event("good", 1)
    for ev in (bad, good):
        await send(world.admin, topology.telemetry_subject(ev.data.robot_id), ev)
    orig, lives = Consumer._apply, []

    async def deadly(self, conn, it):
        if it.event.id == bad.id:
            died.set()
            await asyncio.sleep(3600)
        return await orig(self, conn, it)

    monkeypatch.setattr(Consumer, "_apply", deadly)
    with monkeypatch.context() as mp:
        mp.setattr(Consumer, "stop", _abandon)
        for _ in range(4):
            died = asyncio.Event()
            async with world.service("alerts", delivery_cap=2, max_attempts=2):
                await asyncio.wait_for(died.wait(), 10)
                lives.append(1)
    async with world.service("alerts", delivery_cap=2, max_attempts=2) as a:
        await world.settled(spec.durable)
        (dead,) = await entries(world.admin.js, "DLQ_TELEMETRY")
        assert (dead["event_id"], dead["reason"]) == (bad.id, "handling it did not finish 2 times")
        assert (await robot_state(a, "good"))["readings"] == 1 and len(lives) == 4
