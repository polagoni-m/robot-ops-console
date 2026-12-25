"""Loops that restart, loops that are dead, and the watchdog that ends the process."""

from __future__ import annotations

import asyncio
import os
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

import roc
from roc.events import telemetry
from roc.events.supervise import Loop, Watchdog, dead
from roc.events.web import create_service


@pytest.fixture(autouse=True)
def _fast(monkeypatch):
    monkeypatch.setattr("roc.events.supervise.BACKOFF_S", 0.01)
    monkeypatch.setattr("roc.events.supervise.BACKOFF_MAX_S", 0.05)


@pytest.mark.parametrize(
    "fault", [RuntimeError("x"), asyncio.CancelledError(), None], ids=["error", "cancel", "return"]
)
async def test_whatever_ends_the_body_it_runs_again(fault):
    rounds, m = [], telemetry.ServiceMetrics("t")

    async def body():
        rounds.append(1)
        loop.beat()
        if len(rounds) < 4:
            if fault:
                raise fault
            return
        await asyncio.sleep(3600)

    loop = Loop("l", body, m).start()
    await asyncio.sleep(0.3)
    assert (len(rounds), loop.crashes, loop.alive) == (4, 3, True)
    text = m.render().decode()
    assert 'roc_events_loop_crashes_total{loop="l"} 3.0' in text and 'roc_events_loop_up{loop="l"} 1.0' in text
    await loop.stop()
    assert loop.task.done() and not loop.alive


async def test_a_loop_that_keeps_crashing_without_a_completed_round_is_dead():
    async def body():
        raise RuntimeError("every time")

    loop = Loop("l", body, stall_s=0.2).start()
    assert loop.alive
    await asyncio.sleep(0.4)
    assert dead([loop]) == ["l"] and loop.crashes >= 3
    await loop.stop()


async def test_stop_lets_the_body_finish():
    stop, finished = asyncio.Event(), []

    async def body():
        await stop.wait()
        await asyncio.sleep(0.05)
        finished.append(1)

    loop = Loop("l", body).start()
    await asyncio.sleep(0)
    stop.set()
    await loop.stop(1.0)
    assert finished == [1] and loop.crashes == 0


class Fake:
    name = "x"

    def __init__(self):
        self.alive = True


def test_watchdog_ends_the_process_only_when_a_loop_stays_dead():
    ended, x = threading.Event(), Fake()
    w = Watchdog(lambda: [x], grace_s=0.2, period_s=0.02, end=lambda code: ended.set())
    w.start()
    x.alive = False
    time.sleep(0.1)
    x.alive = True  # it recovered within the grace period
    assert not ended.wait(0.3)
    x.alive = False
    assert ended.wait(1.0)


def test_the_real_watchdog_ends_a_process_whose_event_loop_hangs():
    """Exit code 70, while the main thread blocks the event loop and no signal handler or `finally` could run."""
    code = (
        "import asyncio, time\n"
        "from roc.events.supervise import Loop, Watchdog\n"
        "async def body():\n"
        "    time.sleep(60)\n"
        "async def main():\n"
        "    loop = Loop('l', body, stall_s=0.2).start()\n"
        "    Watchdog(lambda: [loop], grace_s=0.2, period_s=0.05).start()\n"
        "    await asyncio.sleep(60)\n"
        "asyncio.run(main())\n"
    )
    env = {**os.environ, "PYTHONPATH": str(Path(roc.__file__).parents[1])}
    assert subprocess.run([sys.executable, "-c", code], env=env, timeout=30, capture_output=True).returncode == 70


def test_liveness_answers_503_while_a_loop_is_dead(monkeypatch):
    monkeypatch.setenv("ROC_JWT_SECRET", "unit-test-secret-" + "x" * 32)
    from roc.events.config import EventSettings

    async def nothing(_app):
        return {}

    x = Fake()
    app = create_service("t", EventSettings(), telemetry.ServiceMetrics("t"), nothing, nothing, nothing, lambda: [x])
    with TestClient(app) as c:
        assert c.get("/healthz").status_code == 200
        x.alive = False
        r = c.get("/healthz")
        assert r.status_code == 503 and r.json()["dead_loops"] == ["x"]
