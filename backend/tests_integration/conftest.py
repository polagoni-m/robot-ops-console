"""Integration fixtures: a real NATS server with the deployed configuration and a real PostgreSQL, both in
throwaway containers on random local ports. Each test gets fresh databases and streams."""

from __future__ import annotations

import asyncio
import os
import secrets
import subprocess
import time
import uuid
from contextlib import asynccontextmanager
from pathlib import Path

import asyncpg
import httpx
import pytest

from roc.auth import TokenService, User
from roc.events import alerts, dispatch, ingest, topology
from roc.events.broker import Broker
from roc.events.config import EventSettings

ROOT = Path(__file__).resolve().parents[2]
SECRET = secrets.token_hex(32)
USERS = ("admin", "ingest", "dispatch", "alerts", "console")
PASSWORDS = {u: secrets.token_hex(16) for u in USERS}


def docker(*args: str) -> str:
    return subprocess.run(["docker", *args], check=True, capture_output=True, text=True).stdout.strip()


def host_port(cid: str, port: int) -> int:
    return int(docker("port", cid, f"{port}/tcp").splitlines()[0].rsplit(":", 1)[1])


class Infra:
    def __init__(self):
        tag = uuid.uuid4().hex[:8]
        env = [f"-eNATS_{u.upper()}_PASSWORD={p}" for u, p in PASSWORDS.items()]
        conf = ROOT / "deploy/events/nats.conf"
        self.nats = docker(
            "run", "-d", "--rm", "--name", f"roc-it-nats-{tag}", "-p", "127.0.0.1::4222", "-eNATS_SYNC_INTERVAL=2m",
            *env, "-v", f"{conf}:/etc/nats/nats.conf:ro", "--tmpfs", "/data", "nats:2.14.11-alpine", "-c",
            "/etc/nats/nats.conf",
        )  # fmt: skip
        self.pg_password = secrets.token_hex(16)
        self.pg = docker(
            "run", "-d", "--rm", "--name", f"roc-it-pg-{tag}", "-p", "127.0.0.1::5432",
            f"-ePOSTGRES_PASSWORD={self.pg_password}", "--tmpfs", "/var/lib/postgresql/data", "postgres:16-alpine",
            "-c", "fsync=off",
        )  # fmt: skip
        self.nats_url = f"nats://127.0.0.1:{host_port(self.nats, 4222)}"
        self.pg_port = host_port(self.pg, 5432)

    def dsn(self, db: str) -> str:
        return f"postgresql://postgres:{self.pg_password}@127.0.0.1:{self.pg_port}/{db}"

    def stop(self):
        subprocess.run(["docker", "rm", "-f", "-v", self.nats, self.pg], capture_output=True)


@pytest.fixture(scope="session")
def infra():
    i = Infra()
    try:
        for _ in range(100):
            # pg_isready answers during initdb as well, so ask over TCP, where only the final server listens
            r = subprocess.run(["docker", "exec", i.pg, "pg_isready", "-h", "127.0.0.1"], capture_output=True)
            if r.returncode == 0:
                break
            time.sleep(0.2)
        yield i
    finally:
        i.stop()


def settings_for(infra: Infra, user: str, db: str = "", **over) -> EventSettings:
    s = EventSettings()
    s.jwt_secret, s.nats_url, s.nats_user, s.nats_password = SECRET, infra.nats_url, user, PASSWORDS[user]
    s.pg_dsn = infra.dsn(db) if db else ""
    s.trace_file = os.environ.get("ROC_TEST_TRACE_FILE", "")
    s.backoff_base_s, s.max_attempts, s.gap_blocked_s = 0.02, 3, 1.0
    s.outbox_poll_s = 0.1
    for k, v in over.items():
        setattr(s, k, v)
    return s


class Proxy:
    """TCP forwarder in front of a server. cut() drops every connection and refuses new ones."""

    def __init__(self, port: int):
        self.target, self.server, self.port, self.pairs = port, None, 0, set()

    async def open(self) -> None:
        self.server = await asyncio.start_server(self._serve, "127.0.0.1", self.port)
        self.port = self.server.sockets[0].getsockname()[1]

    async def cut(self) -> None:
        self.server.close()
        for w in list(self.pairs):
            w.transport.abort()

    async def _serve(self, r, w):
        try:
            r2, w2 = await asyncio.open_connection("127.0.0.1", self.target)
        except OSError:
            w.transport.abort()
            return
        self.pairs |= {w, w2}

        async def pump(src, dst):
            try:
                while data := await src.read(65536):
                    dst.write(data)
                    await dst.drain()
            except OSError:
                pass
            finally:
                dst.close()

        await asyncio.gather(pump(r, w2), pump(r2, w))
        self.pairs -= {w, w2}


class Service:
    def __init__(self, app):
        self.app = app
        self.http = httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url="http://svc", timeout=20)

    @property
    def rt(self):
        return self.app.state.runtime

    @property
    def pool(self):
        return self.rt.pool


class World:
    """One set of databases and streams, and the services a test starts on them."""

    def __init__(self, infra: Infra):
        self.infra = infra
        tag = uuid.uuid4().hex[:8]
        self.db = {"dispatch": f"dispatch_{tag}", "alerts": f"alerts_{tag}"}
        self.admin: Broker | None = None

    async def setup(self):
        conn = await asyncpg.connect(self.infra.dsn("postgres"))
        for d in self.db.values():
            await conn.execute(f'CREATE DATABASE "{d}"')
        await conn.close()
        self.admin = Broker(settings_for(self.infra, "admin"), "test-admin")
        await self.admin.connect()
        for s in await self.admin.js.streams_info():
            await self.admin.js.delete_stream(s.config.name)
        await topology.ensure_topology(self.admin.js)

    async def close(self):
        await self.admin.close()

    def settings(self, name: str, **over) -> EventSettings:
        return settings_for(self.infra, name, self.db.get(name, ""), **over)

    @asynccontextmanager
    async def service(self, name: str, **over):
        app = {"ingest": ingest, "dispatch": dispatch, "alerts": alerts}[name].create_app(self.settings(name, **over))
        async with app.router.lifespan_context(app):
            svc = Service(app)
            try:
                yield svc
            finally:
                await svc.http.aclose()

    @asynccontextmanager
    async def connect(self, name: str):
        """Plain connection to a service's database, for checks and injected faults."""
        conn = await asyncpg.connect(self.infra.dsn(self.db[name]))
        try:
            yield conn
        finally:
            await conn.close()

    @asynccontextmanager
    async def cuttable_database(self, name: str):
        """A proxy in front of PostgreSQL and the setting that sends a service through it."""
        proxy = Proxy(self.infra.pg_port)
        await proxy.open()
        try:
            yield proxy, self.infra.dsn(self.db[name]).replace(f":{self.infra.pg_port}/", f":{proxy.port}/")
        finally:
            await proxy.cut()

    async def lag(self, durable: str) -> int:
        i = await self.admin.js.consumer_info(topology.CONSUMERS[durable].stream, durable)
        return i.num_pending + i.num_ack_pending

    async def settled(self, *durables: str, timeout: float = 15.0) -> None:
        for d in durables:
            await until(lambda d=d: self.lag(d), lambda n: n == 0, timeout, f"{d} to drain")


async def until(fn, pred=bool, timeout: float = 10.0, what: str = "condition"):
    t0 = time.monotonic()
    while True:
        v = await fn()
        if pred(v):
            return v
        if time.monotonic() - t0 > timeout:
            raise AssertionError(f"timed out waiting for {what}; last value: {v!r}")
        await asyncio.sleep(0.02)


@pytest.fixture()
async def world(infra):
    w = World(infra)
    await w.setup()
    try:
        yield w
    finally:
        await w.close()


def auth(user: str = "op", role: str = "operator") -> dict:
    s = EventSettings()
    s.jwt_secret = SECRET
    return {"authorization": f"Bearer {TokenService(s).issue(User(user, role))}"}
