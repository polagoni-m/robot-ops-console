"""Transactional outbox.

`add()` writes the event in the same transaction as the state change, so the two commit or roll back
together. `Relay` publishes committed rows and marks each one only after the broker confirms the write.

If the relay dies between publishing and marking, the next relay publishes the row again under the same
event id: the broker drops it inside its duplicate window and the consumers' inboxes drop it after that.
An advisory lock keeps one relay active per database. That is an optimisation. If a stalled relay and its
successor overlap, or publishes fail part-way through a batch, copies and out-of-order events can reach the
stream, and consumers restore order from the per-robot sequence number (see sequencing.py).
"""

from __future__ import annotations

import asyncio
import json
import logging

import asyncpg

from ..tracing import extract_ctx, inject_dict
from . import telemetry
from .broker import Broker, BrokerUnavailableError
from .db import UNAVAILABLE
from .envelope import Event
from .supervise import Loop

log = logging.getLogger("roc.events.outbox")

RELAY_LOCK = 7202


async def add(conn: asyncpg.Connection, subject: str, event: Event, msg_id: str = "", headers=None) -> None:
    """Must run inside the caller's transaction. `msg_id` is the event id unless given."""
    await conn.execute(
        "INSERT INTO outbox (event_id, subject, payload, trace, headers) VALUES ($1, $2, $3, $4, $5)",
        msg_id or event.id,
        subject,
        event.encode().decode(),
        json.dumps(inject_dict()),
        json.dumps(headers) if headers else None,
    )


class Relay:
    def __init__(
        self, pool: asyncpg.Pool, broker: Broker, metrics: telemetry.ServiceMetrics, batch: int, poll_s: float
    ):
        self.pool, self.broker, self.metrics = pool, broker, metrics
        self.batch, self.poll_s = batch, poll_s
        self._wake = asyncio.Event()
        self._stop = asyncio.Event()
        self.loop = Loop("outbox-relay", self._run, metrics)
        self.is_leader = False
        self.pending = 0

    def start(self) -> None:
        self.loop.start()

    @property
    def healthy(self) -> bool:
        return self.loop.alive

    def wake(self) -> None:
        self._wake.set()

    async def stop(self, drain_s: float = 3.0) -> None:
        """Publish what is already committed, then stop."""
        self._stop.set()
        self._wake.set()
        await self.loop.stop(drain_s)  # what is left stays in the table and the next start publishes it

    async def _run(self) -> None:
        while not self._stop.is_set():
            try:
                async with self.pool.acquire() as conn:
                    self.is_leader = await conn.fetchval("SELECT pg_try_advisory_lock($1)", RELAY_LOCK)
                    if self.is_leader:
                        try:
                            await self._lead(conn)
                        finally:
                            self.is_leader = False
                            if not conn.is_closed():
                                await conn.execute("SELECT pg_advisory_unlock($1)", RELAY_LOCK)
                    else:
                        await self._refresh_pending(conn)
            except UNAVAILABLE as e:
                log.warning("outbox relay: database unavailable (%s)", type(e).__name__)
            self.loop.beat()
            if not self._stop.is_set():
                await asyncio.sleep(self.poll_s)

    async def _lead(self, conn: asyncpg.Connection) -> None:
        backoff = 0.05
        while True:
            self._wake.clear()
            try:
                n = await self.publish_batch(conn)
                backoff = 0.05
            except BrokerUnavailableError as e:
                await self._refresh_pending(conn)
                if self._stop.is_set():
                    return
                log.warning("outbox relay: broker unavailable, retry in %.2f s (%s)", backoff, e)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 2.0)
                if self.broker.connected or self.broker.waiting:
                    self.loop.beat()
                continue
            self.loop.beat()
            if n == self.batch:
                continue
            if self._stop.is_set():
                return
            await self._refresh_pending(conn)
            try:
                await asyncio.wait_for(self._wake.wait(), self.poll_s)
            except asyncio.TimeoutError:
                pass

    async def _refresh_pending(self, conn: asyncpg.Connection) -> None:
        row = await conn.fetchrow(
            "SELECT count(*) AS n, coalesce(extract(epoch FROM now() - min(created_at)), 0) AS age "
            "FROM outbox WHERE published_at IS NULL"
        )
        self.pending = row["n"]
        self.metrics.outbox_pending.set(row["n"])
        self.metrics.outbox_oldest.set(float(row["age"]))

    async def publish_batch(self, conn: asyncpg.Connection) -> int:
        """Publish the oldest unpublished rows and mark the ones the broker confirmed.

        Rows are chosen by `published_at IS NULL`, not by a cursor: a transaction with a lower id can commit
        after one with a higher id, and a cursor would step over it.
        """
        rows = await conn.fetch(
            "SELECT id, event_id, subject, payload, trace, headers FROM outbox WHERE published_at IS NULL "
            "ORDER BY id LIMIT $1",
            self.batch,
        )
        if not rows:
            return 0
        results = await asyncio.gather(*(self._publish(r) for r in rows), return_exceptions=True)
        done = [r["id"] for r, res in zip(rows, results, strict=True) if not isinstance(res, BaseException)]
        if done:
            await self.mark_published(conn, done)
            self.metrics.published.inc(len(done))
        failed = next((res for res in results if isinstance(res, BaseException)), None)
        if failed:
            raise failed
        return len(rows)

    async def mark_published(self, conn: asyncpg.Connection, ids: list[int]) -> None:
        await conn.execute("UPDATE outbox SET published_at = now() WHERE id = ANY($1::bigint[])", ids)

    async def _publish(self, row) -> bool:
        trace = json.loads(row["trace"])
        with telemetry.span("outbox.publish", extract_ctx(trace), {"event.id": row["event_id"]}, kind="producer"):
            extra = {"extra": json.loads(row["headers"])} if row["headers"] else {}
            return await self.broker.publish(row["subject"], row["payload"].encode(), msg_id=row["event_id"], **extra)


async def prune(conn: asyncpg.Connection, older_than_s: float = 86_400) -> int:
    """Delete rows published long ago. Unpublished rows are never touched."""
    tag = await conn.execute("DELETE FROM outbox WHERE published_at < now() - make_interval(secs => $1)", older_than_s)
    return int(tag.split()[-1])
