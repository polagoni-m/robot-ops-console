"""Per-robot order: hold-back, blocked keys, dead-letter replay into a gap, explicit and automatic skips."""

from __future__ import annotations

import random

from conftest import until
from helpers import OP, mission_event, robot_state, send, send_mission, telemetry_event, timeline
from roc.events import topology
from roc.events.dlq import entries, replay


async def metric(svc, line: str) -> float:
    text = (await svc.http.get("/metrics")).text
    return next(float(x.rsplit(" ", 1)[1]) for x in text.splitlines() if x.startswith(line + " "))


async def test_shuffled_and_duplicated_history_is_applied_in_order(world):
    rng = random.Random(7)
    evs = [mission_event(r, n, mission=f"m-{n}") for r in ("r1", "r2", "r3") for n in range(1, 41)]
    stream = evs + rng.sample(evs, 60)
    rng.shuffle(stream)
    async with world.service("alerts") as a:
        for ev in stream:
            await send_mission(world.admin, ev)
        await world.settled("alerts-missions")
        for r in ("r1", "r2", "r3"):
            assert await timeline(a, r) == list(range(1, 41))
        assert await a.pool.fetchval("SELECT count(*) FROM holdback") == 0


async def test_dead_lettered_event_blocks_one_robot_and_replay_restores_order(world):
    """Poison at position 2 of r1. r2 carries on, r1 waits, the metric says so, the replay fills the gap."""
    async with world.service("alerts") as a, world.connect("alerts") as db:
        await db.execute("ALTER TABLE robot_timeline ADD CONSTRAINT injected CHECK (mission_id <> 'm-poison')")
        await send_mission(world.admin, mission_event("r1", 1))
        poison = mission_event("r1", 2, "COMPLETED", mission="m-poison")
        await send_mission(world.admin, poison, msg_id=poison.id)  # as the relay does; still in the broker's window
        for n in (3, 4, 5):
            await send_mission(world.admin, mission_event("r1", n, mission=f"m-{n}"))
        for n in range(1, 6):
            await send_mission(world.admin, mission_event("r2", n))
        await world.settled("alerts-missions")
        assert await timeline(a, "r2") == [1, 2, 3, 4, 5], "another robot is not affected"
        assert await timeline(a, "r1") == [1], "nothing is skipped silently"
        assert len(await entries(world.admin.js, "DLQ")) == 1

        blocked = 'roc_events_holdback_blocked_keys{scope="robot"}'
        await until(lambda: metric(a, blocked), lambda v: v == 1.0, what="blocked metric")
        (row,) = (await a.http.get("/v1/admin/holdback/robot", headers=OP)).json()
        assert (row["key"], row["missing"], row["held"], row["blocked"]) == ("r1", [2, 2], 3, True)

        await db.execute("ALTER TABLE robot_timeline DROP CONSTRAINT injected")
        assert await replay(world.admin, "DLQ") == 1
        await world.settled("alerts-missions")
        assert await timeline(a, "r1") == [1, 2, 3, 4, 5]
        s = await robot_state(a, "r1")
        assert (s["mission_id"], s["completed"]) == ("m-5", 1)
        await until(lambda: metric(a, blocked), lambda v: v == 0.0, what="blocked metric to clear")


async def test_operator_skip_is_recorded_and_a_later_replay_does_not_overwrite_newer_state(world):
    async with world.service("alerts") as a:
        await send_mission(world.admin, mission_event("r1", 1))
        await send_mission(world.admin, mission_event("r1", 3, mission="m-3"))
        await world.settled("alerts-missions")
        assert await timeline(a, "r1") == [1]
        r = await a.http.post("/v1/admin/holdback/robot/r1/skip", headers=OP)
        assert r.json()["skipped"] == [2, 2]
        assert (await a.http.post("/v1/admin/holdback/robot/r1/skip", headers=OP)).status_code == 409
        assert await timeline(a, "r1") == [1, 3]
        row = await a.pool.fetchrow("SELECT from_seq, to_seq, actor FROM gap_skips")
        assert tuple(row) == (2, 2, "op")

        await send_mission(world.admin, mission_event("r1", 2, "COMPLETED", mission="m-2"))
        await world.settled("alerts-missions")
        s = await robot_state(a, "r1")
        assert (s["mission_id"], s["mission_state"], s["completed"]) == ("m-3", "ASSIGNED", 1)
        rows = (await a.http.get("/v1/robots/r1/timeline", headers=OP)).json()
        assert [(x["robot_seq"], x["late"]) for x in rows] == [(1, False), (3, False), (2, True)]


async def test_gap_is_skipped_automatically_after_the_deadline_and_leaves_a_record(world):
    async with world.service("alerts", gap_blocked_s=0.5, gap_skip_s=1.5) as a:
        await send_mission(world.admin, mission_event("r1", 2))
        await world.settled("alerts-missions")
        assert await timeline(a, "r1") == []
        await until(lambda: timeline(a, "r1"), lambda t: t == [2], what="automatic skip")
        assert await a.pool.fetchval("SELECT actor FROM gap_skips") == "auto"
        assert await metric(a, 'roc_events_gap_skips_total{actor="auto",scope="robot"}') == 1.0


async def test_failure_of_a_held_event_is_not_blamed_on_the_event_that_filled_the_gap(world):
    async with world.service("alerts") as a, world.connect("alerts") as db:
        await db.execute("ALTER TABLE robot_timeline ADD CONSTRAINT injected CHECK (mission_id <> 'm-poison')")
        await send_mission(world.admin, mission_event("r1", 2, mission="m-poison"))
        await world.settled("alerts-missions")
        await send_mission(world.admin, mission_event("r1", 1))
        await world.settled("alerts-missions")
        assert await timeline(a, "r1") == [1]
        assert await entries(world.admin.js, "DLQ") == []
        (row,) = (await a.http.get("/v1/admin/holdback/robot", headers=OP)).json()
        assert "injected" in row["error"]
        await db.execute("ALTER TABLE robot_timeline DROP CONSTRAINT injected")
        await until(lambda: timeline(a, "r1"), lambda t: t == [1, 2], what="the sweeper to retry")


async def test_late_readings_are_counted_and_do_not_overwrite_newer_state(world):
    async with world.service("alerts") as a:
        for seq, status in ((3, "OK"), (1, "OK"), (2, "FAULT")):
            await send(world.admin, topology.telemetry_subject("r1"), telemetry_event("r1", seq, status=status))
            await world.settled("alerts-telemetry")
        s = await robot_state(a, "r1")
        assert (s["last_seq"], s["status"], s["readings"], s["late_readings"]) == (3, "OK", 3, 2)
        assert await a.pool.fetchval("SELECT count(*) FROM alerts") == 0, "an old fault is not a current one"
