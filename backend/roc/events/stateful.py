"""Wiring shared by the services that own a database: consumers, outbox relay, sweeper, pruning, shutdown."""

from __future__ import annotations

import asyncio
import logging

import asyncpg
from fastapi import Depends, FastAPI, HTTPException
from fastapi.responses import JSONResponse

from ..auth import User, require_operator
from . import outbox, telemetry
from .broker import Brokers
from .config import EventSettings
from .consumer import Consumer, prune_inbox
from .db import CONTENTION, UNAVAILABLE, open_pool, ping
from .sequencing import Sequencer
from .supervise import STALL_S, Loop
from .topology import CONSUMERS, STREAMS

log = logging.getLogger("roc.events.service")

PRUNE_EVERY_S = 600


class Runtime:
    """Everything with a lifetime in a database-owning service."""

    def __init__(self, name: str, settings: EventSettings, metrics: telemetry.ServiceMetrics, schema_sql: str):
        self.name, self.settings, self.metrics, self.schema_sql = name, settings, metrics, schema_sql
        self.brokers = Brokers(settings, name)
        self.pool: asyncpg.Pool | None = None
        self.relay: outbox.Relay | None = None
        self.consumers: list[Consumer] = []
        self.tiers: tuple[str, ...] = ("core",)
        self.sequencers: list[Sequencer] = []
        self._own: list[Loop] = []

    async def start(self, handlers: dict[str, object], sequencers: list[Sequencer]) -> None:
        s = self.settings
        self.tiers = tuple(sorted({"core", *(STREAMS[CONSUMERS[d].stream].tier for d in handlers)}))
        self.pool = await open_pool(s.pg_dsn, self.schema_sql)
        for b in {id(b): b for b in (self.brokers[t] for t in self.tiers)}.values():
            await b.connect()
        self.relay = outbox.Relay(self.pool, self.brokers.core, self.metrics, s.outbox_batch, s.outbox_poll_s)
        self.relay.start()
        self.sequencers = sequencers
        for durable, handler in handlers.items():
            spec = CONSUMERS[durable]
            broker = self.brokers[STREAMS[spec.stream].tier]
            c = Consumer(spec, broker, self.pool, handler, self.metrics, s, self.relay.wake)
            c.start()
            self.consumers.append(c)
        for q in sequencers:
            loop = Loop(f"gap-sweeper-{q.scope}", lambda q=q: q.run_sweeper(self.pool), self.metrics)
            q.on_round = loop.beat
            self._own.append(loop.start())
        self._prune = Loop("retention", self._prune_loop, self.metrics, stall_s=PRUNE_EVERY_S + STALL_S)
        self._own.append(self._prune.start())

    @property
    def loops(self) -> list[Loop]:
        """Every background loop of the service. Empty until start-up is complete."""
        if not self._own:
            return []
        return [*(x for c in self.consumers for x in c.loops), self.relay.loop, *self._own]

    async def stop(self) -> None:
        """Consumers first, so the events they commit can still go out through the relay."""
        await asyncio.gather(*(c.stop() for c in self.consumers))
        for x in self._own:
            await x.stop()
        if self.relay:
            await self.relay.stop()
        await self.brokers.close()
        if self.pool:
            try:
                await asyncio.wait_for(self.pool.close(), 3)
            except asyncio.TimeoutError:
                self.pool.terminate()

    async def checks(self, _app=None) -> dict[str, bool]:
        return {
            "database": self.pool is not None and await ping(self.pool),
            **{f"broker_{t}": self.brokers[t].connected for t in self.tiers},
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
                self._prune.beat()
                wait = PRUNE_EVERY_S
            except UNAVAILABLE as e:
                log.warning("pruning postponed (%s)", type(e).__name__)
                self._prune.beat()
                wait = 30
            await asyncio.sleep(wait)


def answer_503_when_a_retry_helps(app: FastAPI) -> None:
    """The outcome is unknown (the connection may have died during the commit), so ask for a retry. That is
    safe: creating is keyed by Idempotency-Key and every other change by the version it was based on."""

    async def handler(_req, exc: Exception):
        log.warning("database unavailable during a request (%s)", type(exc).__name__)
        return JSONResponse({"detail": "database unavailable; try again"}, 503, {"Retry-After": "1"})

    for cls in UNAVAILABLE:
        app.add_exception_handler(cls, handler)

    async def lost_race(_req, exc: Exception):
        log.warning("a request lost against another transaction (%s)", type(exc).__name__)
        return JSONResponse({"detail": "try again"}, 503, {"Retry-After": "1"})

    for cls in CONTENTION:
        app.add_exception_handler(cls, lost_race)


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
