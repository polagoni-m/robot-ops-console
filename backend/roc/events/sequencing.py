"""Per-key ordering on top of a broker that may redeliver out of order.

Every ordered event carries (key, seq), with seq counting 1, 2, 3... for that key. The consumer applies
seq = last + 1 and nothing else:

  seq == last + 1   apply, then apply any held successors
  seq >  last + 1   an earlier event is missing: store this one in `holdback` and acknowledge it. The caller has
                    checked by then that the event may touch this key at all
  seq <= last       the gap was skipped earlier and the event turned up after all: `apply_late`

One position holds one event. A second event for it is dead-lettered, never dropped, and so is a held event that turns
out to be impossible or keeps failing; its place then counts as missing.

What happens when the missing event is in the dead-letter stream:
  * only that key waits; every other key carries on;
  * after `blocked_s` the key counts as blocked (metric `roc_events_holdback_blocked_keys`, alert rule
    EventKeyBlocked), so someone knows to replay the dead letter, which fills the gap in order;
  * after `skip_s`, or when an operator asks, the gap is skipped. The skip is written to `gap_skips`, logged
    and counted. A replay after that still reaches `apply_late`, which records the event without
    overwriting newer state.
"""

from __future__ import annotations

import asyncio
import json
import logging
import uuid
from collections.abc import Awaitable, Callable

import asyncpg

from ..tracing import extract_ctx, inject_dict
from . import outbox, telemetry
from .db import CONTENTION, UNAVAILABLE, InvalidValueError
from .envelope import Event, PermanentError, parse_event
from .topology import CONSUMERS, DLQ_HEADERS

log = logging.getLogger("roc.events.sequencing")

Apply = Callable[[asyncpg.Connection, Event], Awaitable[str | None]]  # how it was handled, "applied" when None


class Sequencer:
    def __init__(
        self,
        scope: str,
        apply: Apply,
        apply_late: Apply,
        metrics: telemetry.ServiceMetrics,
        durable: str,
        subject: Callable[[Event], str],
        blocked_s: float = 10.0,
        skip_s: float = 900.0,
        max_attempts: int = 5,
    ):
        """`durable` is the consumer whose events these are, `subject` gives the subject an event came from: what a
        dead letter needs for a replay."""
        self.scope, self.apply, self.apply_late = scope, apply, apply_late
        self.metrics, self.blocked_s, self.skip_s = metrics, blocked_s, skip_s
        self.durable, self.subject, self.max_attempts = durable, subject, max_attempts
        self.on_round: Callable[[], None] = lambda: None

    async def _lock(self, conn: asyncpg.Connection, key: str) -> int:
        await conn.execute(
            "INSERT INTO stream_position (scope, key, last_seq) VALUES ($1, $2, 0) ON CONFLICT DO NOTHING",
            self.scope,
            key,
        )
        return await conn.fetchval(
            "SELECT last_seq FROM stream_position WHERE scope = $1 AND key = $2 FOR UPDATE", self.scope, key
        )

    async def _advance(self, conn: asyncpg.Connection, key: str, seq: int) -> None:
        await conn.execute(
            "UPDATE stream_position SET last_seq = $3 WHERE scope = $1 AND key = $2", self.scope, key, seq
        )

    async def accept(self, conn: asyncpg.Connection, key: str, seq: int, event: Event) -> str:
        """Call inside the transaction that also inserts the inbox row."""
        last = await self._lock(conn, key)
        if seq <= last:
            await self.apply_late(conn, event)
            return "late"
        if seq > last + 1:
            stored = await conn.fetchval(
                "INSERT INTO holdback (scope, key, seq, payload, trace) VALUES ($1, $2, $3, $4, $5) "
                "ON CONFLICT DO NOTHING RETURNING true",
                self.scope,
                key,
                seq,
                event.encode().decode(),
                json.dumps(inject_dict()),
            )
            if not stored:
                raise PermanentError(f"another event is already held at position {seq} of {self.scope} {key}")
            return "held"
        result = await self.apply(conn, event)
        await self._advance(conn, key, seq)
        await self._drain(conn, key, seq)
        return result or "applied"

    async def _drain(self, conn: asyncpg.Connection, key: str, last: int) -> int:
        """Apply held events that are next in line. One that fails stays held for the sweeper to retry, so
        its failure is never blamed on the event that filled the gap."""
        while True:
            row = await conn.fetchrow(
                "SELECT seq, payload, trace, attempts FROM holdback WHERE scope = $1 AND key = $2 AND seq <= $3 "
                "ORDER BY seq LIMIT 1",
                self.scope,
                key,
                last + 1,
            )
            if row is None:
                return last
            if row["seq"] <= last:  # it was waiting to be retried when another event filled its position
                await self._dead_letter(conn, key, row, "another event took its position")
                continue
            try:
                async with conn.transaction():  # savepoint
                    event = parse_event(row["payload"])
                    ctx = extract_ctx(json.loads(row["trace"]))
                    with telemetry.span("sequencer.release", ctx, {"event.id": event.id, "key": key}):
                        result = await self.apply(conn, event)
                    await self._forget(conn, key, row["seq"])
                    await self._advance(conn, key, last + 1)
                self.metrics.released.labels(self.scope, result or "applied").inc()
            except Exception as e:
                hopeless = isinstance(e, (PermanentError, InvalidValueError))
                if conn.is_closed() or (isinstance(e, (*UNAVAILABLE, *CONTENTION)) and not hopeless):
                    raise
                error = f"{type(e).__name__}: {e}"[:300]
                if hopeless or row["attempts"] + 1 >= self.max_attempts:
                    await self._dead_letter(conn, key, row, error)
                    return last
                log.exception("held event failed", extra={"ctx": {"scope": self.scope, "key": key, "seq": last + 1}})
                await conn.execute(
                    "UPDATE holdback SET attempts = attempts + 1, error = $4, "
                    "retry_at = now() + make_interval(secs => least(30, power(2, least(attempts, 6)))) "
                    "WHERE scope = $1 AND key = $2 AND seq = $3",
                    self.scope,
                    key,
                    last + 1,
                    error,
                )
                return last
            last += 1

    async def _forget(self, conn: asyncpg.Connection, key: str, seq: int) -> None:
        await conn.execute("DELETE FROM holdback WHERE scope = $1 AND key = $2 AND seq = $3", self.scope, key, seq)

    async def _dead_letter(self, conn: asyncpg.Connection, key: str, row, reason: str) -> None:
        """Move a held event to the dead-letter stream, through the outbox so that both happen or neither. Its inbox row
        goes as well: a replay is a new attempt."""
        event = parse_event(row["payload"])
        attempts = row["attempts"] + 1
        spec = CONSUMERS[self.durable]
        values = (self.subject(event), reason, str(attempts), self.durable, event.id)
        await self._forget(conn, key, row["seq"])
        await conn.execute("DELETE FROM inbox WHERE consumer = $1 AND event_id = $2", self.durable, event.id)
        await outbox.add(
            conn,
            f"dlq.{spec.stream}.{self.durable}",
            event,
            msg_id=f"dlq-{self.durable}-{uuid.uuid4().hex}",
            headers={k: v.replace("\r", " ").replace("\n", " ") for k, v in zip(DLQ_HEADERS, values, strict=True)},
        )
        self.metrics.consumed.labels(self.durable, "dead_lettered").inc()
        log.error(
            "held event dead-lettered",
            extra={"ctx": {"scope": self.scope, "key": key, "seq": row["seq"], "event_id": event.id, "reason": reason}},
        )

    async def skip_gap(self, conn: asyncpg.Connection, key: str, actor: str) -> tuple[int, int] | None:
        """Give up on the missing events before the first held one. Returns the skipped range."""
        async with conn.transaction():
            last = await self._lock(conn, key)
            first = await conn.fetchval("SELECT min(seq) FROM holdback WHERE scope = $1 AND key = $2", self.scope, key)
            if first is None or first <= last + 1:
                return None
            await conn.execute(
                "INSERT INTO gap_skips (scope, key, from_seq, to_seq, actor) VALUES ($1, $2, $3, $4, $5)",
                self.scope,
                key,
                last + 1,
                first - 1,
                actor,
            )
            await self._advance(conn, key, first - 1)
            await self._drain(conn, key, first - 1)
        self.metrics.skipped.labels(self.scope, "auto" if actor == "auto" else "operator").inc()
        log.error(
            "sequence gap skipped",
            extra={"ctx": {"scope": self.scope, "key": key, "from": last + 1, "to": first - 1, "actor": actor}},
        )
        return last + 1, first - 1

    async def status(self, conn: asyncpg.Connection) -> list[dict]:
        rows = await conn.fetch(
            "SELECT h.key, p.last_seq, min(h.seq) AS first_held, count(*) AS held, "
            "extract(epoch FROM now() - min(h.held_at))::float8 AS waiting_s, max(h.error) AS error "
            "FROM holdback h JOIN stream_position p USING (scope, key) WHERE h.scope = $1 "
            "GROUP BY h.key, p.last_seq ORDER BY waiting_s DESC LIMIT 500",
            self.scope,
        )
        return [
            {
                "key": r["key"],
                "last_applied": r["last_seq"],
                "missing": [r["last_seq"] + 1, r["first_held"] - 1] if r["first_held"] > r["last_seq"] + 1 else None,
                "held": r["held"],
                "waiting_s": round(r["waiting_s"], 3),
                "blocked": r["waiting_s"] >= self.blocked_s,
                "error": r["error"],
            }
            for r in rows
        ]

    async def sweep(self, pool: asyncpg.Pool) -> None:
        async with pool.acquire() as conn:
            ready = await conn.fetch(
                "SELECT h.key FROM holdback h JOIN stream_position p USING (scope, key) "
                "WHERE h.scope = $1 AND h.seq = p.last_seq + 1 AND h.retry_at <= now() LIMIT 200",
                self.scope,
            )
            for r in ready:
                async with conn.transaction():
                    await self._drain(conn, r["key"], await self._lock(conn, r["key"]))
            rows = await self.status(conn)
            for r in rows:
                if r["missing"] and r["waiting_s"] >= self.skip_s:
                    await self.skip_gap(conn, r["key"], "auto")
            totals = await conn.fetchrow(
                "SELECT count(*) AS held, count(DISTINCT key) FILTER "
                "(WHERE held_at < now() - make_interval(secs => $2)) AS blocked FROM holdback WHERE scope = $1",
                self.scope,
                self.blocked_s,
            )
        self.metrics.held.labels(self.scope).set(totals["held"])
        self.metrics.blocked.labels(self.scope).set(totals["blocked"])

    async def run_sweeper(self, pool: asyncpg.Pool, period_s: float = 1.0) -> None:
        while True:
            try:
                await self.sweep(pool)
            except (*UNAVAILABLE, *CONTENTION) as e:
                log.warning("hold-back sweep postponed (%s)", type(e).__name__)
            self.on_round()
            await asyncio.sleep(period_s)
