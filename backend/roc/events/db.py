"""PostgreSQL access: one database per service, schema applied at start-up, error classification."""

from __future__ import annotations

import asyncio
import hashlib
import logging

import asyncpg
from asyncpg.exceptions import _base

log = logging.getLogger("roc.events.db")

# Tables every consuming/publishing service needs, created in that service's own database.
MESSAGING_SQL = """
CREATE TABLE IF NOT EXISTS inbox (
  consumer    text NOT NULL,
  event_id    text NOT NULL,
  source_time double precision NOT NULL,
  received_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (consumer, event_id)
);
CREATE INDEX IF NOT EXISTS inbox_received_idx ON inbox (consumer, received_at);
CREATE TABLE IF NOT EXISTS failed_attempts (
  consumer   text NOT NULL,
  event_id   text NOT NULL,
  attempts   int NOT NULL,
  last_error text NOT NULL,
  updated_at timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (consumer, event_id)
);
CREATE TABLE IF NOT EXISTS outbox (
  id           bigserial PRIMARY KEY,
  event_id     text NOT NULL UNIQUE,
  subject      text NOT NULL,
  payload      text NOT NULL,
  trace        jsonb NOT NULL,
  created_at   timestamptz NOT NULL DEFAULT now(),
  published_at timestamptz
);
ALTER TABLE outbox ADD COLUMN IF NOT EXISTS headers jsonb;  -- extra message headers, for dead letters
CREATE INDEX IF NOT EXISTS outbox_pending_idx ON outbox (id) WHERE published_at IS NULL;
CREATE TABLE IF NOT EXISTS stream_position (
  scope    text NOT NULL,
  key      text NOT NULL,
  last_seq bigint NOT NULL,
  PRIMARY KEY (scope, key)
);
CREATE TABLE IF NOT EXISTS holdback (
  scope    text NOT NULL,
  key      text NOT NULL,
  seq      bigint NOT NULL,
  payload  text NOT NULL,
  trace    jsonb NOT NULL,
  held_at  timestamptz NOT NULL DEFAULT now(),
  attempts int NOT NULL DEFAULT 0,
  retry_at timestamptz NOT NULL DEFAULT now(),
  error    text,
  PRIMARY KEY (scope, key, seq)
);
CREATE TABLE IF NOT EXISTS gap_skips (
  id       bigserial PRIMARY KEY,
  scope    text NOT NULL,
  key      text NOT NULL,
  from_seq bigint NOT NULL,
  to_seq   bigint NOT NULL,
  actor    text NOT NULL,
  at       timestamptz NOT NULL DEFAULT now()
);
"""


class DatabaseGoneError(Exception):
    """Something unexpected was raised and the connection turned out to be closed."""


# asyncpg refuses a value before it is sent, a number out of range for example. It derives from InterfaceError, which
# otherwise means trouble with the connection, so it has to be told apart first.
InvalidValueError = _base.DataError

# The database is unreachable, restarting or out of resources: stop consuming and wait. Not the event's fault.
UNAVAILABLE = (
    DatabaseGoneError,
    asyncpg.PostgresConnectionError,
    asyncpg.InterfaceError,
    asyncpg.InternalClientError,  # a session cut in the middle of an exchange: "cannot switch to state ..."
    asyncpg.CannotConnectNowError,
    asyncpg.AdminShutdownError,
    asyncpg.CrashShutdownError,
    asyncpg.InsufficientResourcesError,  # disk full, out of memory, too many connections
    asyncpg.PostgresIOError,
    asyncpg.ReadOnlySQLTransactionError,
    OSError,
    asyncio.TimeoutError,
)
# Lost a race with another transaction: redeliver soon, do not count as a failed attempt.
CONTENTION = (asyncpg.DeadlockDetectedError, asyncpg.SerializationError, asyncpg.LockNotAvailableError)


async def open_pool(dsn: str, schema_sql: str, attempts: int = 60, **kw) -> asyncpg.Pool:
    for i in range(attempts):
        try:
            pool = await asyncpg.create_pool(dsn, min_size=2, max_size=10, timeout=3, command_timeout=30, **kw)
            break
        except UNAVAILABLE:
            if i == attempts - 1:
                raise
            await asyncio.sleep(0.5)
    async with pool.acquire() as conn, conn.transaction():
        await conn.execute("SELECT pg_advisory_xact_lock(7201)")  # replicas starting together take turns
        # Skipped when nothing is new. CREATE INDEX IF NOT EXISTS locks its table against writers even if the index is
        # there, and in one transaction with the others that can deadlock with requests on the running replicas.
        sql = MESSAGING_SQL + schema_sql
        digest = hashlib.sha256(sql.encode()).hexdigest()
        await conn.execute("CREATE TABLE IF NOT EXISTS schema_applied (digest text PRIMARY KEY)")
        if not await conn.fetchval("SELECT true FROM schema_applied WHERE digest = $1", digest):
            await conn.execute(sql)
            await conn.execute("INSERT INTO schema_applied VALUES ($1)", digest)
    return pool


async def ping(pool: asyncpg.Pool, timeout: float = 1.0) -> bool:
    try:
        async with asyncio.timeout(timeout):
            async with pool.acquire() as conn:
                return await conn.fetchval("SELECT 1") == 1
    except UNAVAILABLE:
        return False
