"""Background loops that must not end unnoticed.

Nobody awaits a background task, so an exception that ends one leaves a process that answers its health check and does
no work. Every long-running loop of the services therefore runs inside a `Loop`:

  * whatever unexpected exception ends the body is logged and counted, and the body starts again after a backoff;
  * the body calls `beat()` after each completed round. Waiting for a broker or a database that is away is a completed
    round, failing in a way nobody planned for is not;
  * a loop without a beat for `stall_s` is dead: `/healthz` answers 503, `roc_events_loop_up` drops to 0, and the
    `Watchdog` ends the process a little later, so that the container runtime starts a new one.
"""

from __future__ import annotations

import asyncio
import logging
import os
import threading
import time
from collections.abc import Awaitable, Callable, Iterable

log = logging.getLogger("roc.events.supervise")

STALL_S = 90.0  # longer than any single round: database statements are cut off after 30 s, broker calls after 2 s
BACKOFF_S, BACKOFF_MAX_S = 0.25, 5.0


class Loop:
    def __init__(self, name: str, body: Callable[[], Awaitable[None]], metrics=None, stall_s: float = STALL_S):
        self.name, self.body, self.metrics, self.stall_s = name, body, metrics, stall_s
        self.crashes = 0
        self.task: asyncio.Task | None = None
        self._beat = time.monotonic()
        self._stopping = False
        if metrics:
            metrics.loop_up.labels(name).set_function(lambda: float(self.alive))
            metrics.loop_crashes.labels(name)  # the series exists from the start, so an increase is visible

    def start(self) -> Loop:
        self._beat = time.monotonic()
        self.task = asyncio.create_task(self._supervise(), name=self.name)
        return self

    def beat(self) -> None:
        self._beat = time.monotonic()

    @property
    def alive(self) -> bool:
        return self.task is not None and not self.task.done() and time.monotonic() - self._beat < self.stall_s

    def finish(self) -> None:
        """The body may return now."""
        self._stopping = True

    async def stop(self, timeout_s: float = 0.0) -> None:
        """Let the body return by itself for `timeout_s`, then cancel it."""
        self._stopping = True
        if self.task is None:
            return
        if timeout_s:
            await asyncio.wait([self.task], timeout=timeout_s)
        self.task.cancel()
        await asyncio.gather(self.task, return_exceptions=True)

    async def _supervise(self) -> None:
        delay = BACKOFF_S
        while True:
            started = self._beat
            try:
                await self.body()
                if self._stopping:
                    return
                reason = "returned"
                log.error("loop %s returned, starting it again", self.name)
            except asyncio.CancelledError:
                # A library can leak a cancellation of its own. Only one that was meant for this task ends it.
                if self._stopping or asyncio.current_task().cancelling():
                    raise
                reason = "CancelledError"
                log.exception("loop %s was cancelled from inside, starting it again", self.name)
            except Exception as e:
                if self._stopping:
                    return
                reason = type(e).__name__
                log.exception("loop %s failed, starting it again", self.name)
            self.crashes += 1
            if self.metrics:
                self.metrics.loop_crashes.labels(self.name).inc()
            log.warning("loop restart", extra={"ctx": {"loop": self.name, "reason": reason, "crashes": self.crashes}})
            delay = BACKOFF_S if self._beat > started else min(delay * 2, BACKOFF_MAX_S)
            await asyncio.sleep(delay)


def dead(loops: Iterable[Loop]) -> list[str]:
    return [x.name for x in loops if not x.alive]


class Watchdog(threading.Thread):
    """Ends the process when a loop has been dead for `grace_s`. A thread, so it also sees an event loop that hangs:
    then no loop beats any more."""

    def __init__(self, loops: Callable[[], Iterable[Loop]], grace_s: float = 30.0, period_s: float = 5.0, end=os._exit):
        super().__init__(daemon=True, name="watchdog")
        self.loops, self.grace_s, self.period_s, self.end = loops, grace_s, period_s, end

    def run(self) -> None:
        since = None
        while True:
            time.sleep(self.period_s)
            names = dead(list(self.loops()))
            if not names:
                since = None
                continue
            since = since or time.monotonic()
            if time.monotonic() - since >= self.grace_s:
                log.critical("ending the process: %s made no progress", ", ".join(names))
                self.end(70)
                return
