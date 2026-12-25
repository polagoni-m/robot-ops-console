"""One trace across HTTP, both broker hops and every service; lag metric; console view against the streams."""

from __future__ import annotations

import asyncio

from opentelemetry import trace
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from conftest import PASSWORDS, ROOT, docker, until
from helpers import GW, OP, get_mission, mission_event, new_mission, reading, send_mission
from roc.events import topology
from roc.events.broker import Broker
from roc.events.console_feed import ConsoleFeed


async def test_one_trace_from_a_telemetry_request_to_the_console(world):
    seen = []
    async with world.service("ingest") as i, world.service("dispatch") as d, world.service("alerts"):
        spans = InMemorySpanExporter()
        trace.get_tracer_provider().add_span_processor(SimpleSpanProcessor(spans))
        feed = ConsoleFeed(world.settings("console"), seen.append)
        feed.start()
        try:
            m = await new_mission(d, "r1")
            await until(_const(feed.caught_up), lambda c: all(c.values()))
            tid = "5a" * 16
            body = {"readings": [reading("r1", 1, status="FAULT", mission_id=m["mission_id"])]}
            r = await i.http.post("/v1/telemetry", json=body, headers={**GW, "traceparent": f"00-{tid}-{'01' * 8}-01"})
            assert r.headers["x-trace-id"] == tid

            async def view():
                return feed.missions.get(m["mission_id"], {}).get("state")

            await until(view, lambda s: s == "FAILED")
            got = [s for s in spans.get_finished_spans() if format(s.context.trace_id, "032x") == tid]
        finally:
            await feed.stop()
            assert all(x.task.done() for x in feed.loops)
    names = [s.name for s in got]
    for expected in (
        "POST /v1/telemetry",
        "consume telemetry.reported",
        "outbox.publish",
        "consume alert.changed",
        "consume mission.changed",
    ):
        assert expected in names, names
    assert names.count("outbox.publish") == 2  # alert, then mission change
    ids = {s.context.span_id for s in got}
    roots = [s.name for s in got if s.parent is None or s.parent.span_id not in ids]
    assert roots == ["POST /v1/telemetry"], "every other span hangs off the request"


def _const(v):
    async def f():
        return v

    return f


async def test_lag_metric_shows_a_stalled_consumer(world):
    async with world.service("alerts") as a, world.connect("alerts") as db:
        tx = db.transaction()
        await tx.start()
        await db.execute("LOCK TABLE stream_position IN ACCESS EXCLUSIVE MODE")
        for n in range(1, 31):
            await send_mission(world.admin, mission_event("r1", n))

        async def lag():
            text = (await a.http.get("/metrics")).text
            key = 'roc_events_consumer_lag{consumer="alerts-missions"} '
            return next(float(x[len(key) :]) for x in text.splitlines() if x.startswith(key))

        await until(lag, lambda v: v == 30)
        await tx.rollback()
        await until(lag, lambda v: v == 0)


async def test_console_view_survives_a_lost_connection_and_a_restart(world):
    async with world.service("dispatch") as d:
        feed = ConsoleFeed(world.settings("console"), lambda e: None)
        feed.start()
        ms = [await new_mission(d, f"r{i}") for i in range(5)]
        ids = {m["mission_id"] for m in ms}

        async def states(f):
            return {k: v["state"] for k, v in f.missions.items()}

        await until(lambda: states(feed), lambda s: s == dict.fromkeys(ids, "ASSIGNED"))
        # lose the consumer on the server side, as a broker restart does with an in-memory consumer
        for c in await world.admin.js.consumers_info("MISSIONS"):
            if not c.config.durable_name:
                await world.admin.js.delete_consumer("MISSIONS", c.name)
        for m in ms:
            r = await d.http.post(
                f"/v1/missions/{m['mission_id']}/cancel", json={}, headers={**OP, "If-Match": str(m["version"])}
            )
            assert r.status_code == 200
        await until(lambda: states(feed), lambda s: s == dict.fromkeys(ids, "CANCELLED"), timeout=15)
        assert feed.ignored == 0, "it resumed after the last event it had seen"
        await feed.stop()

        fresh = ConsoleFeed(world.settings("console"), lambda e: None)
        fresh.start()
        await until(lambda: states(fresh), lambda s: s == dict.fromkeys(ids, "CANCELLED"))
        assert (await get_mission(d, ms[0]["mission_id"]))["version"] == fresh.missions[ms[0]["mission_id"]]["version"]
        await fresh.stop()
        await asyncio.sleep(0)


async def test_console_view_follows_again_after_the_broker_was_killed(world):
    """SIGKILL and restart the server while the feed is running. The view has to say so and then catch up."""
    import socket

    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    env = [f"-eNATS_{u.upper()}_PASSWORD={p}" for u, p in PASSWORDS.items()]
    conf = ROOT / "deploy/events/nats.conf"
    c = docker(
        "run", "-d", "-p", f"127.0.0.1:{port}:4222", "-eNATS_SYNC_INTERVAL=always", *env, "-v", "/data",
        "-v", f"{conf}:/etc/nats/nats.conf:ro", "nats:2.14.11-alpine", "-c", "/etc/nats/nats.conf",
    )  # fmt: skip
    url = {"nats_url": f"nats://127.0.0.1:{port}"}
    admin = Broker(world.settings("admin", **url), "t")
    feed = ConsoleFeed(world.settings("console", publish_timeout_s=0.5, **url), lambda e: None)
    try:
        await admin.connect()
        await topology.ensure_topology(admin.js)
        feed.start()
        await send_mission(admin, mission_event("r1", 1, mission="m-1"))

        async def seen():
            return sorted(feed.missions)

        await until(seen, lambda s: s == ["m-1"])
        await until(_attr(feed, "live"))
        docker("kill", "-s", "KILL", c)
        await until(_attr(feed, "live"), lambda v: v is False, what="the view to admit it is stale")
        await asyncio.sleep(1.5)  # long enough for a resubscribe attempt to time out
        docker("start", c)
        await until(_attr(admin, "connected"))
        await send_mission(admin, mission_event("r1", 2, mission="m-2"))
        await until(seen, lambda s: s == ["m-1", "m-2"], timeout=15, what="the feed to resume")
        await until(_attr(feed, "live"))
    finally:
        await feed.stop()
        await admin.close()
        docker("rm", "-f", "-v", c)


def _attr(obj, name):
    async def f():
        return getattr(obj, name)

    return f
