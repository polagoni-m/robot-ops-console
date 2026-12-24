"""Mission and alert view for the console, rebuilt from the retained streams.

The console keeps no database. On start it reads both streams from the beginning, and after a lost
connection it carries on from the last sequence it saw. Events hold full snapshots with a version, so
applying one twice or out of order leaves the newest version in place.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable

import nats
from nats.js import api

from ..tracing import extract_ctx
from . import telemetry
from .broker import Broker, cancel_all
from .config import EventSettings
from .envelope import TERMINAL, Event, PermanentError, parse_event

log = logging.getLogger("roc.events.console")

MAX_FINISHED = 2000  # finished missions kept in memory


class ConsoleFeed:
    def __init__(self, settings: EventSettings, publish: Callable[[dict], None]):
        self.broker = Broker(settings, "console")
        self.publish = publish
        self.missions: dict[str, dict] = {}
        self.alerts: dict[str, dict] = {}
        self.applied = self.ignored = self.invalid = 0
        self.last_seq = {"MISSIONS": 0, "ALERTS": 0}
        self.caught_up = {"MISSIONS": False, "ALERTS": False}
        self._tasks: list[asyncio.Task] = []

    def start(self) -> None:
        self._tasks = [asyncio.create_task(self._start())]

    async def _start(self) -> None:
        await self.broker.connect(attempts=1_000_000)
        self._tasks += [asyncio.create_task(self._follow(s)) for s in self.last_seq]

    async def stop(self) -> None:
        await cancel_all(self._tasks)
        await self.broker.close()

    @property
    def connected(self) -> bool:
        return self.broker.connected

    def apply(self, ev: Event) -> bool:
        """Returns True if the event changed the view."""
        d = ev.data.model_dump()
        if ev.type == "mission.changed":
            cur = self.missions.get(d["mission_id"])
            if cur and cur["version"] >= d["version"]:
                self.ignored += 1
                return False
            self.missions[d["mission_id"]] = {**d, "updated_at": ev.time}
            self._forget_finished()
        elif ev.type == "alert.changed":
            cur = self.alerts.get(d["alert_id"])
            if cur and (cur["state"] == d["state"] or cur["state"] == "CLEARED"):
                self.ignored += 1
                return False
            self.alerts[d["alert_id"]] = {**d, "updated_at": ev.time}
        else:
            return False
        self.applied += 1
        return True

    def _forget_finished(self) -> None:
        if len(self.missions) <= 2 * MAX_FINISHED:
            return
        done = sorted((m["updated_at"], k) for k, m in self.missions.items() if m["state"] in TERMINAL)
        for _, k in done[: max(0, len(done) - MAX_FINISHED)]:
            del self.missions[k]

    async def _follow(self, stream: str) -> None:
        sub = None
        while True:
            try:
                if sub is None:
                    sub = await self._subscribe(stream)
                msgs = await sub.fetch(1, timeout=1.0)
                try:
                    msgs += await sub.fetch(255, timeout=0.005)
                except asyncio.TimeoutError:
                    pass
            except nats.js.errors.FetchDisconnectedError:
                sub = None
                await asyncio.sleep(0.25)
                continue
            except asyncio.TimeoutError:
                self.caught_up[stream] = True
                # an ephemeral consumer does not survive every broker restart: check it is still there
                try:
                    await sub.consumer_info()
                except (nats.errors.Error, asyncio.TimeoutError):
                    sub = None
                continue
            except (nats.errors.Error, OSError) as e:
                log.warning("feed interrupted (%s)", type(e).__name__)
                sub = None
                await asyncio.sleep(0.25)
                continue
            for m in msgs:
                self._handle(stream, m)

    async def _subscribe(self, stream: str):
        last = (await self.broker.js.stream_info(stream)).state.last_seq
        if last < self.last_seq[stream]:  # the stream was recreated
            self.last_seq[stream] = 0
        start = self.last_seq[stream] + 1
        info = await self.broker.js.add_consumer(
            stream,
            api.ConsumerConfig(
                deliver_policy=api.DeliverPolicy.BY_START_SEQUENCE,
                opt_start_seq=start,
                ack_policy=api.AckPolicy.NONE,
                inactive_threshold=30.0,
                mem_storage=True,
            ),
        )
        return await self.broker.js.pull_subscribe_bind(info.name, stream=stream)

    def _handle(self, stream: str, m) -> None:
        self.last_seq[stream] = m.metadata.sequence.stream
        try:
            ev = parse_event(m.data)
        except PermanentError as e:
            self.invalid += 1
            log.error("event not understood: %s", e)
            return
        ctx = extract_ctx(dict(m.headers or {}))
        with telemetry.span(f"consume {ev.type}", ctx, {"event.id": ev.id}, kind="consumer"):
            changed = self.apply(ev)
            if m.metadata.num_pending == 0:
                self.caught_up[stream] = True
            # history replayed at start-up is not news to connected browsers
            if changed and self.caught_up[stream]:
                self.publish({"type": ev.type, "event_id": ev.id, "event_time": ev.time, **ev.data.model_dump()})
