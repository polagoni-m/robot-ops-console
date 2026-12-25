"""Progress events that do not belong: of another robot, for an unknown mission, or for a place that is taken.
They must leave the mission's own events alone, and none may disappear without a dead letter or a count."""

from __future__ import annotations

import asyncio

import pytest
from test_ordering import metric

from conftest import until
from helpers import GW, OP, get_mission, mission_event, new_mission, progress, robot_state, send_mission, timeline
from roc.events.dlq import entries, replay

PHASES = ("EN_ROUTE", "LOADED", "COMPLETED")
WRONG_ROBOT = "PermanentError: mission is not assigned to the reporting robot"


async def report(i, *events: dict) -> None:
    for p in events:
        assert (await i.http.post("/v1/progress", json=p, headers=GW)).status_code == 202


async def states(d, mid: str) -> list[str]:
    return [h["state"] for h in (await d.http.get(f"/v1/missions/{mid}/history", headers=OP)).json()]


async def dead(world) -> dict[str, str]:
    return {e["event_id"]: e["reason"] for e in await entries(world.admin.js, "DLQ")}


@pytest.mark.parametrize("own_order", [PHASES, PHASES[::-1]], ids=["in order", "backwards"])
@pytest.mark.parametrize("phase", PHASES)
async def test_a_foreign_event_changes_nothing_for_the_mission(world, phase, own_order):
    """The gap skip runs after 0.4 s here, so an event that was held wrongly would push the mission forward."""
    async with world.service("ingest") as i, world.service("dispatch", gap_blocked_s=0.2, gap_skip_s=0.4) as d:
        mid = (await new_mission(d, "r1"))["mission_id"]
        await new_mission(d, "r2")  # the other robot is a real one with work of its own
        foreign, unknown = progress("r2", mid, phase), progress("r1", "m-nope", phase)
        await report(i, foreign, unknown)
        await world.settled("dispatch-progress")
        assert await d.pool.fetchval("SELECT count(*) FROM holdback") == 0
        assert await dead(world) == {
            f"r2.{foreign['event_id']}": WRONG_ROBOT,
            f"r1.{unknown['event_id']}": "PermanentError: unknown mission m-nope",
        }
        await asyncio.sleep(1.5)  # longer than the skip deadline and one sweep
        assert (await get_mission(d, mid))["state"] == "ASSIGNED"

        await report(i, *(progress("r1", mid, p) for p in own_order))
        await world.settled("dispatch-progress")
        assert await states(d, mid) == ["CREATED", "ASSIGNED", *PHASES]
        assert await d.pool.fetchval("SELECT count(*) FROM gap_skips") == 0


async def test_a_foreign_event_is_refused_again_when_it_is_replayed(world):
    async with world.service("ingest") as i, world.service("dispatch") as d:
        mid = (await new_mission(d, "r1"))["mission_id"]
        await report(i, progress("r2", mid, "LOADED"))
        await world.settled("dispatch-progress")
        assert await replay(world.admin, "DLQ") == 1
        await world.settled("dispatch-progress")
        assert list((await dead(world)).values()) == [WRONG_ROBOT]
        assert await d.pool.fetchval("SELECT count(*) FROM inbox") == 0


async def test_a_mission_keeps_its_robot_while_events_are_held(world):
    """The owner is checked before an event is held and cannot change until it is released."""
    async with world.service("ingest") as i, world.service("dispatch") as d:
        m = await new_mission(d, "r1")
        mid = m["mission_id"]
        await report(i, progress("r1", mid, "LOADED"))
        await world.settled("dispatch-progress")
        assert await d.pool.fetchval("SELECT count(*) FROM holdback") == 1
        h = {**OP, "If-Match": str(m["version"])}
        r = await d.http.post(f"/v1/missions/{mid}/assign", json={"robot_id": "r2"}, headers=h)
        assert r.status_code == 409 and (await get_mission(d, mid))["robot_id"] == "r1"
        await report(i, progress("r1", mid, "EN_ROUTE"))
        await world.settled("dispatch-progress")
        assert await states(d, mid) == ["CREATED", "ASSIGNED", "EN_ROUTE", "LOADED"]


async def test_events_released_after_a_cancel_are_counted_as_ignored(world):
    async with world.service("ingest") as i, world.service("dispatch") as d:
        m = await new_mission(d, "r1")
        mid = m["mission_id"]
        await report(i, progress("r1", mid, "LOADED"))
        await world.settled("dispatch-progress")
        r = await d.http.post(f"/v1/missions/{mid}/cancel", json={}, headers={**OP, "If-Match": str(m["version"])})
        assert r.status_code == 200
        await report(i, progress("r1", mid, "EN_ROUTE"))
        await world.settled("dispatch-progress")
        assert await states(d, mid) == ["CREATED", "ASSIGNED", "CANCELLED"]
        assert await metric(d, 'roc_events_consumed_total{consumer="dispatch-progress",result="ignored"}') == 1.0
        assert await metric(d, 'roc_events_released_total{result="ignored",scope="progress"}') == 1.0


async def test_a_second_event_for_a_held_position_is_dead_lettered(world):
    async with world.service("ingest") as i, world.service("dispatch") as d:
        mid = (await new_mission(d, "r1"))["mission_id"]
        first, second = progress("r1", mid, "LOADED"), progress("r1", mid, "LOADED")
        await report(i, first, second)
        await world.settled("dispatch-progress")
        reason = f"PermanentError: another event is already held at position 2 of progress {mid}"
        assert await dead(world) == {f"r1.{second['event_id']}": reason}
        await report(i, progress("r1", mid, "EN_ROUTE"))
        await world.settled("dispatch-progress")
        assert await states(d, mid) == ["CREATED", "ASSIGNED", "EN_ROUTE", "LOADED"]
        assert await replay(world.admin, "DLQ") == 1
        await world.settled("dispatch-progress")
        assert await metric(d, 'roc_events_consumed_total{consumer="dispatch-progress",result="late"}') == 1.0


async def test_a_held_event_that_keeps_failing_is_dead_lettered_and_can_be_replayed(world):
    async with world.service("alerts") as a, world.connect("alerts") as db:
        await db.execute("ALTER TABLE robot_timeline ADD CONSTRAINT injected CHECK (mission_id <> 'm-poison')")
        for n in (3, 2, 1):
            await send_mission(world.admin, mission_event("r1", n, mission="m-poison" if n == 2 else f"m-{n}"))
        await world.settled("alerts-missions")
        (letter,) = await until(lambda: entries(world.admin.js, "DLQ"), lambda e: len(e) == 1)
        assert (letter["event_id"], letter["attempts"], letter["consumer"]) == ("mission.r1.2", "3", "alerts-missions")
        assert "injected" in letter["reason"] and letter["subject"] == "fleet.mission.v1.robot.r1"
        assert await timeline(a, "r1") == [1], "position 3 waits for the replay"
        await db.execute("ALTER TABLE robot_timeline DROP CONSTRAINT injected")
        assert await replay(world.admin, "DLQ") == 1
        await world.settled("alerts-missions")
        assert await timeline(a, "r1") == [1, 2, 3]


async def test_a_held_event_whose_position_was_filled_by_another_is_dead_lettered(world):
    async with world.service("alerts", max_attempts=50) as a, world.connect("alerts") as db:
        await db.execute("ALTER TABLE robot_timeline ADD CONSTRAINT injected CHECK (mission_id <> 'm-poison')")
        await send_mission(world.admin, mission_event("r1", 2, mission="m-poison"))
        await world.settled("alerts-missions")
        await send_mission(world.admin, mission_event("r1", 1))
        await world.settled("alerts-missions")
        assert await timeline(a, "r1") == [1]
        other = mission_event("r1", 2, mission="m-2")
        other.id = "mission.other.2"
        await send_mission(world.admin, other)
        await world.settled("alerts-missions")
        assert await timeline(a, "r1") == [1, 2]
        letters = await until(lambda: entries(world.admin.js, "DLQ"), lambda e: len(e) == 1)
        assert (letters[0]["event_id"], letters[0]["reason"]) == ("mission.r1.2", "another event took its position")
        assert await a.pool.fetchval("SELECT count(*) FROM holdback") == 0


async def test_two_transactions_for_one_key_take_turns(world):
    """Two replicas get different events for position 2 at once. The second has to see what the first one did."""
    async with world.service("alerts") as a:
        (order,) = a.rt.sequencers
        real, inside, go_on = order.apply, asyncio.Event(), asyncio.Event()

        async def slow(conn, ev):
            if not inside.is_set():  # the first one stops between reading the position and moving it
                inside.set()
                await go_on.wait()
            return await real(conn, ev)

        async def accept(ev):
            async with a.pool.acquire() as conn, conn.transaction():
                return await order.accept(conn, "r1", ev.data.robot_seq, ev)

        await accept(mission_event("r1", 1))
        order.apply = slow
        first = asyncio.create_task(accept(mission_event("r1", 2, mission="m-first")))
        await inside.wait()
        second = asyncio.create_task(accept(mission_event("r1", 2, mission="m-second")))
        await asyncio.sleep(0.3)
        assert not second.done(), "it waits for the first transaction"
        go_on.set()
        assert await asyncio.wait_for(asyncio.gather(first, second), 5) == ["applied", "late"]
        assert (await robot_state(a, "r1"))["mission_id"] == "m-first"
