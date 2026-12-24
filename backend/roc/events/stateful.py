"""Wiring shared by the services that own a database: consumers, outbox relay, sweeper, pruning, shutdown."""

from __future__ import annotations

import asyncio
import logging

import asyncpg
from fastapi import Depends, FastAPI, HTTPException

from ..auth import User, require_operator
from . import outbox, telemetry
from .broker import Broker, cancel_all
from .config import EventSettings
from .consumer import Consumer, prune_inbox
from .db import UNAVAILABLE, open_pool, ping
from .sequencing import Sequencer
from .topology import CONSUMERS

log = logging.getLogger("roc.events.service")

PRUNE_EVERY_S = 600


class Runtime:
    """Everything with a lifetime in a database-owning service."""

    def __init__(self, name: str, settings: EventSettings, metrics: telemetry.ServiceMetrics, schema_sql: str):
        self.name, self.settings, self.metrics, self.schema_sql = name, settings, metrics, schema_sql
        self.broker = Broker(settings, name)
        self.pool: asyncpg.Pool | None = None
        self.relay: outbox.Relay | None = None
        self.consumers: list[Consumer] = []
        self.sequencers: list[Sequencer] = []
        self._tasks: list[asyncio.Task] = []

    async def start(self, handlers: dict[str, object], sequencers: list[Sequencer]) -> None:
        s = self.settings
        self.pool = await open_pool(s.pg_dsn, self.schema_sql)
        await self.broker.connect()
        self.relay = outbox.Relay(self.pool, self.broker, self.metrics, s.outbox_batch, s.outbox_poll_s)
        self.relay.start()
        self.sequencers = sequencers
        for durable, handler in handlers.items():
            c = Consumer(CONSUMERS[durable], self.broker, self.pool, handler, self.metrics, s, self.relay.wake)
            c.start()
            self.consumers.append(c)
        self._tasks = [asyncio.create_task(q.run_sweeper(self.pool)) for q in sequencers]
        self._tasks.append(asyncio.create_task(self._prune_loop()))

    async def stop(self) -> None:
        """Consumers first, so the events they commit can still go out through the relay."""
        await asyncio.gather(*(c.stop() for c in self.consumers))
        await cancel_all(self._tasks)
        if self.relay:
            await self.relay.stop()
        await self.broker.close()
        if self.pool:
            try:
                await asyncio.wait_for(self.pool.close(), 3)
            except asyncio.TimeoutError:
                self.pool.terminate()

    async def checks(self, _app=None) -> dict[str, bool]:
        return {
            "database": self.pool is not None and await ping(self.pool),
            "broker": self.broker.connected,
            "consumers": bool(self.consumers) and all(c.healthy for c in self.consumers),
            "relay": self.relay is not None and self.relay.healthy,
        }

    async def _prune_loop(self) -> None:
        while True:
            try:
                async with self.pool.acquire() as conn:
                    await outbox.prune(conn)
                    for c in self.consumers:
                        await prune_inbox(conn, c.spec)
            except UNAVAILABLE:
                pass
            except Exception:
                log.exception("prune failed")
            await asyncio.sleep(PRUNE_EVERY_S)


def add_ordering_routes(app: FastAPI, rt: Runtime) -> None:
    """Operator view of keys waiting on a missing event, and the explicit way past a gap."""

    def find(scope: str) -> Sequencer:
        for q in rt.sequencers:
            if q.scope == scope:
                return q
        raise HTTPException(404, "unknown scope")

    @app.get("/v1/admin/holdback/{scope}", tags=["admin"])
    async def holdback(scope: str, _: User = Depends(require_operator)):
        async with rt.pool.acquire() as conn:
            return await find(scope).status(conn)

    @app.post("/v1/admin/holdback/{scope}/{key}/skip", tags=["admin"])
    async def skip(scope: str, key: str, user: User = Depends(require_operator)):
        async with rt.pool.acquire() as conn:
            res = await find(scope).skip_gap(conn, key, user.username)
        if rt.relay:
            rt.relay.wake()
        if res is None:
            raise HTTPException(409, "no gap to skip for this key")
        return {"scope": scope, "key": key, "skipped": list(res)}
