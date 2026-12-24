"""The clock for all measurements: CLOCK_MONOTONIC_RAW, which no time synchronisation touches.

The other two clocks are not good enough on every machine. On the laptop used here the wall clock was stepped
forward by 1.5 s about every 32 s, and CLOCK_MONOTONIC, which is slewed, ran 4.5% slow against the raw clock.
A latency taken from wall-clock stamps was then 1.5 s too long for every event in flight at a step.

RAW counts from boot and is the same for every process on the machine, so ledgers and samples can be compared.
PostgreSQL's commit timestamps are wall-clock times; WallClock turns them into raw times.
"""

from __future__ import annotations

import bisect
import threading
import time


def now() -> float:
    return time.clock_gettime(time.CLOCK_MONOTONIC_RAW)


def to_raw(table: list[tuple[float, float]], wall: float) -> float:
    """table: (wall, raw) samples in order, with the wall clock never going back. Linear in between."""
    i = min(max(bisect.bisect_right(table, (wall, float("inf"))), 1), len(table) - 1)
    (w0, r0), (w1, r1) = table[i - 1], table[i]
    return r0 + (wall - w0) * (r1 - r0) / (w1 - w0)


class WallClock(threading.Thread):
    """Samples both clocks every 2 ms."""

    def __init__(self):
        super().__init__(daemon=True)
        self.table = [(time.time(), now())]
        self.steps: list[tuple[float, float]] = []  # (raw time, seconds)
        self.start()

    def run(self) -> None:
        while True:
            time.sleep(0.002)
            w, r = time.time(), now()
            w0, r0 = self.table[-1]
            if abs((w - w0) - (r - r0)) > 0.05:
                self.steps.append((r, (w - w0) - (r - r0)))
            if w > w0:
                self.table.append((w, r))

    def raw(self, wall: float) -> float:
        return to_raw(self.table, wall)

    def went_back(self, since: float) -> bool:
        return any(s < 0 for r, s in self.steps if r >= since)

    def forget(self) -> None:
        """Between trials: the table grows by 500 rows a second."""
        del self.table[:-10]
