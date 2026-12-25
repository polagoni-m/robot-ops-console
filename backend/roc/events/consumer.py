"""Durable pull consumer with effectively-once database effects.

The broker delivers at least once. For each event the handler's writes and an inbox row with the event id
go into one transaction, and the message is acknowledged after that commits. A crash before the commit
leaves nothing behind and the event comes back; a crash between commit and acknowledgement brings the event
back and the inbox row turns it into a no-op.

Failures:
  * database unreachable or out of resources: give the messages back, stop fetching until it answers, slow down
    while it answers and still cannot write. Not counted as attempts, so an outage never fills the dead-letter stream;
  * lost a lock race: redelivered shortly, not counted;
  * PermanentError (schema, unknown version): dead-lettered at once;
  * anything else: retried with exponential backoff, dead-lettered after `max_attempts` recorded failures;
  * a message that keeps killing the process never gets to record a failure. After `delivery_cap` deliveries an event is
    handled alone and its attempt is recorded before it starts, so this one is dead-lettered as well, and the others
    that were in its batch are not.

The loops are supervised (supervise.py): an exception nobody planned for starts them again and is counted.
"""

from __future__ import annotations

import asyncio
import logging
import random
import time
from collections.abc import Awaitable, Callable

import asyncpg
import nats

from ..tracing import extract_ctx
from . import telemetry
from .broker import Broker, BrokerUnavailableError
from .config import EventSettings
from .db import CONTENTION, UNAVAILABLE, DatabaseGoneError, InvalidValueError, ping
from .envelope import Event, PermanentError, parse_event
from .supervise import Loop
from .topology import ACK_WAIT_S, DLQ_HEADERS, STREAMS, ConsumerSpec

log = logging.getLogger("roc.events.consumer")

# Returns how the event was handled ("applied" when None).
Handler = Callable[[asyncpg.Connection, Event], Awaitable[str | None]]


class Item:
    __slots__ = ("msg", "event", "done")

    def __init__(self, msg, event: Event):
        self.msg, self.event, self.done = msg, event, False


class Consumer:
    def __init__(
        self,
        spec: ConsumerSpec,
        broker: Broker,
        pool: asyncpg.Pool,
        handler: Handler,
        metrics: telemetry.ServiceMetrics,
        settings: EventSettings,
        after_commit: Callable[[], None] | None = None,
    ):
        self.spec, self.broker, self.pool, self.handler = spec, broker, pool, handler
        self.metrics, self.settings, self.after_commit = metrics, settings, after_commit
        self.age_s = STREAMS[spec.stream].age_s
        self._stopping = asyncio.Event()
        self.loop = Loop(spec.durable, self._run, metrics)
        self.lag_loop = Loop(f"{spec.durable}-lag", self._watch_lag, metrics)
        self.loops = [self.loop, self.lag_loop]
        self.db_ok = True
        self._outages = 0  # in a row, without a commit in between
        self._interrupted: set[str] = set()  # events given back through no fault of their own
        self.lag = 0

    # ------------------------------------------------------------ lifecycle
    def start(self) -> None:
        for x in self.loops:
            x.start()

    @property
    def _tasks(self) -> list[asyncio.Task]:
        return [x.task for x in self.loops if x.task]

    @property
    def healthy(self) -> bool:
        return self.loop.alive

    async def stop(self, timeout_s: float = 8.0) -> None:
        """Stop fetching, finish and acknowledge the batch in hand."""
        self._stopping.set()
        await self.loop.stop(timeout_s)
        await self.lag_loop.stop()

    async def _run(self) -> None:
        """Fetch and handle until told to stop. Planned-for trouble is dealt with here. Everything else ends this
        method, and the supervisor calls it again with a new subscription; unacknowledged messages come back."""
        sub = await self.broker.js.pull_subscribe_bind(self.spec.durable, stream=self.spec.stream)
        while not self._stopping.is_set():
            if not self.db_ok:
                self.db_ok = await ping(self.pool)
                self.loop.beat()
                if not self.db_ok:
                    await asyncio.sleep(0.25)
                    continue
                if self._outages > 3:  # it answers, but cannot write: a full disk, for example
                    await asyncio.sleep(min(2.0, 0.25 * 2 ** (self._outages - 3)))
                log.info("database back, consuming again", extra={"ctx": {"consumer": self.spec.durable}})
            try:
                msgs = await self._fetch(sub)
            except asyncio.TimeoutError:  # nats.errors.TimeoutError is a subclass: nothing to do
                self.loop.beat()
                continue
            except (nats.errors.Error, OSError) as e:
                log.warning("fetch failed (%s)", type(e).__name__, extra={"ctx": {"consumer": self.spec.durable}})
                if self.broker.waiting:
                    self.loop.beat()  # with a connection, or a client that gave up, a lasting error is a dead consumer
                await asyncio.sleep(0.25)
                continue
            await self.process(msgs)
            self.loop.beat()

    async def _fetch(self, sub) -> list:
        """Wait for one message, then take whatever else is ready.

        A single fetch(n) keeps waiting for the rest of the batch until its deadline, which would hold back
        the first message of a quiet stream for the full timeout.
        """
        msgs = await sub.fetch(1, timeout=1.0)
        if self.settings.fetch_batch > 1:
            try:
                msgs += await sub.fetch(self.settings.fetch_batch - 1, timeout=0.005)
            except asyncio.TimeoutError:
                pass
        return msgs

    async def _watch_lag(self) -> None:
        while True:
            try:
                info = await self.broker.js.consumer_info(self.spec.stream, self.spec.durable)
                self.lag = (info.num_pending or 0) + (info.num_ack_pending or 0)
                self.metrics.lag.labels(self.spec.durable).set(self.lag)
                self.metrics.ack_pending.labels(self.spec.durable).set(info.num_ack_pending or 0)
                self.lag_loop.beat()
            except (nats.errors.Error, asyncio.TimeoutError, OSError):
                if self.broker.waiting:
                    self.lag_loop.beat()
            await asyncio.sleep(1.0)

    # ------------------------------------------------------------ handling
    async def process(self, msgs: list) -> None:
        t0 = time.perf_counter()
        items: list[Item] = []
        suspects: list[Item] = []
        for m in msgs:
            try:
                ev = parse_event(m.data)
                if ev.time < time.time() - self.age_s:
                    # its inbox row may already be pruned, so a duplicate could not be recognised
                    raise PermanentError("event is too old to be handled")
                often = m.metadata.num_delivered > self.settings.delivery_cap
                (suspects if often else items).append(Item(m, ev))
            except PermanentError as e:
                await self._dead_letter(m, str(e), attempts=m.metadata.num_delivered)
        if not items and not suspects:
            return
        beat = asyncio.create_task(self._keep_alive(items + suspects))
        try:
            if items:
                await self._handle_batch(items)
            for it in suspects:
                self.loop.beat()
                await self._handle_suspect(it)
        finally:
            beat.cancel()
        self.metrics.batch_seconds.labels(self.spec.durable).observe(time.perf_counter() - t0)

    async def _handle_batch(self, items: list[Item]) -> None:
        try:
            await self._commit(items)
        except UNAVAILABLE as e:
            await self._database_down(items, e)
        except Exception as e:
            if len(items) == 1:
                await self._failed(items[0], e)
                return
            # one bad event must not take the batch down with it: redo them one at a time
            for i, it in enumerate(items):
                self.loop.beat()
                try:
                    await self._commit([it])
                except UNAVAILABLE as e2:
                    await self._database_down(items[i:], e2)
                    return
                except Exception as e2:
                    await self._failed(it, e2)

    async def _handle_suspect(self, it: Item) -> None:
        """An event delivered this often may be the one that ends the process each time."""
        if it.event.id in self._interrupted:
            self._interrupted.discard(it.event.id)  # it came back because of an outage or a lost race
        else:
            try:
                attempts = await self._count_attempt(it, "handling it did not finish")
            except UNAVAILABLE as e:
                await self._database_down([it], e)
                return
            if attempts > self.settings.max_attempts:
                it.done = True
                reason = f"handling it did not finish {attempts - 1} times"
                await self._dead_letter(it.msg, reason, attempts - 1, it.event.id)
                return
        await self._handle_batch([it])

    async def _commit(self, items: list[Item]) -> None:
        results = []
        async with self.pool.acquire() as conn:
            try:
                async with conn.transaction():
                    for it in items:
                        results.append(await self._apply(conn, it))
            except InvalidValueError as e:
                raise PermanentError(f"value cannot be stored: {e}") from e
            except UNAVAILABLE:
                raise
            except Exception as e:
                if conn.is_closed():
                    raise DatabaseGoneError(f"{type(e).__name__}: {e}") from e
                raise
        self._outages = 0
        now = time.time()
        if self.after_commit:
            self.after_commit()
        for it, res in zip(items, results, strict=True):
            await self._ack(it)
            self.metrics.consumed.labels(self.spec.durable, res).inc()
            self.metrics.age.labels(self.spec.durable).observe(max(0.0, now - it.event.time))

    async def _apply(self, conn: asyncpg.Connection, it: Item) -> str:
        ev = it.event
        attrs = {"event.id": ev.id, "event.type": ev.type, "delivery": it.msg.metadata.num_delivered}
        ctx = extract_ctx(dict(it.msg.headers or {}))
        with telemetry.span(f"consume {ev.type}", ctx, attrs, kind="consumer") as sp:
            new = await conn.fetchval(
                "INSERT INTO inbox (consumer, event_id, source_time) VALUES ($1, $2, $3) "
                "ON CONFLICT DO NOTHING RETURNING true",
                self.spec.durable,
                ev.id,
                getattr(ev.data, "stamp", ev.time),
            )
            res = (await self.handler(conn, ev) or "applied") if new else "duplicate"
            sp.set_attribute("result", res)
            log.debug("event %s", res, extra={"ctx": {"event_id": ev.id, "type": ev.type}})
            return res

    async def _ack(self, it: Item) -> None:
        it.done = True
        try:
            await it.msg.ack()
        except (nats.errors.Error, OSError):
            pass  # a lost ack means one more delivery, which the inbox absorbs

    async def _nak(self, it: Item, delay: float) -> None:
        it.done = True
        try:
            await it.msg.nak(delay=delay)
        except (nats.errors.Error, OSError):
            pass  # redelivered after the ack wait instead

    async def _database_down(self, items: list[Item], e: Exception) -> None:
        self.db_ok = False
        self._outages += 1
        self._interrupted.update(it.event.id for it in items)
        if len(self._interrupted) > 10_000:
            self._interrupted.clear()
        log.warning(
            "database unavailable (%s), returning %d events",
            type(e).__name__,
            len(items),
            extra={"ctx": {"consumer": self.spec.durable}},
        )
        for it in items:
            await self._nak(it, 1.0)
        self.metrics.consumed.labels(self.spec.durable, "retried").inc(len(items))

    async def _count_attempt(self, it: Item, reason: str) -> int:
        async with self.pool.acquire() as conn:
            return await conn.fetchval(
                "INSERT INTO failed_attempts (consumer, event_id, attempts, last_error) VALUES ($1, $2, 1, $3) "
                "ON CONFLICT (consumer, event_id) DO UPDATE SET attempts = failed_attempts.attempts + 1, "
                "last_error = excluded.last_error, updated_at = now() RETURNING attempts",
                self.spec.durable,
                it.event.id,
                reason,
            )

    async def _failed(self, it: Item, e: Exception) -> None:
        if isinstance(e, CONTENTION):
            self._interrupted.add(it.event.id)
            await self._nak(it, random.uniform(0.02, 0.2))
            self.metrics.consumed.labels(self.spec.durable, "retried").inc()
            return
        reason = f"{type(e).__name__}: {e}"[:300]
        if isinstance(e, PermanentError):
            it.done = True
            await self._dead_letter(it.msg, reason, attempts=1, event_id=it.event.id)
            return
        try:
            attempts = await self._count_attempt(it, reason)
        except UNAVAILABLE as e2:
            await self._database_down([it], e2)
            return
        if attempts >= self.settings.max_attempts:
            it.done = True
            await self._dead_letter(it.msg, reason, attempts, it.event.id)
            return
        delay = min(self.settings.backoff_base_s * 2 ** (attempts - 1), self.settings.backoff_max_s)
        delay *= random.uniform(0.8, 1.2)
        log.warning(
            "event failed, retrying",
            extra={"ctx": {"event_id": it.event.id, "attempt": attempts, "delay_s": round(delay, 3), "error": reason}},
        )
        await self._nak(it, delay)
        self.metrics.consumed.labels(self.spec.durable, "retried").inc()

    async def _dead_letter(self, msg, reason: str, attempts: int, event_id: str = "") -> None:
        """Copy to the dead-letter stream first, acknowledge second: a crash in between leaves both copies."""
        meta = msg.metadata
        headers = dict(msg.headers or {})
        extra = dict(zip(DLQ_HEADERS, (msg.subject, reason, str(attempts), self.spec.durable, event_id), strict=True))
        extra = {k: v.replace("\r", " ").replace("\n", " ") for k, v in extra.items()}
        trace = {k: v for k, v in headers.items() if k in ("traceparent", "tracestate")}
        try:
            await self.broker.publish(
                f"dlq.{self.spec.stream}.{self.spec.durable}",
                msg.data,
                msg_id=f"dlq-{self.spec.durable}-{meta.sequence.stream}",
                trace=trace,
                extra=extra,
            )
            async with self.pool.acquire() as conn:
                await conn.execute(
                    "DELETE FROM failed_attempts WHERE consumer = $1 AND event_id = $2", self.spec.durable, event_id
                )
            await msg.ack()
        except (BrokerUnavailableError, *UNAVAILABLE, nats.errors.Error):
            await self._nak(Item(msg, None), 1.0)  # type: ignore[arg-type]
            return
        self.metrics.consumed.labels(self.spec.durable, "dead_lettered").inc()
        log.error("event dead-lettered", extra={"ctx": {"event_id": event_id, "reason": reason, "attempts": attempts}})

    async def _keep_alive(self, items: list[Item]) -> None:
        """Tell the broker a long batch is still being worked on."""
        while True:
            await asyncio.sleep(ACK_WAIT_S / 3)
            for it in items:
                if not it.done:
                    try:
                        await it.msg.in_progress()
                    except (nats.errors.Error, OSError):
                        return


async def prune_inbox(conn: asyncpg.Connection, spec: ConsumerSpec) -> int:
    """Forget event ids older than the stream's dedupe window, and the failure counts of events that succeeded later."""
    await conn.execute(
        "DELETE FROM failed_attempts WHERE consumer = $1 AND updated_at < now() - make_interval(secs => $2)",
        spec.durable,
        float(STREAMS[spec.stream].age_s),
    )
    tag = await conn.execute(
        "DELETE FROM inbox WHERE consumer = $1 AND received_at < now() - make_interval(secs => $2)",
        spec.durable,
        float(STREAMS[spec.stream].inbox_s),
    )
    return int(tag.split()[-1])
