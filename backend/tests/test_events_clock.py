"""The measurement clock maps database commit stamps correctly when the wall clock is stepped."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts/events"))

from clock import WallClock, now, to_raw  # noqa: E402


def test_commit_stamps_map_to_raw_time_across_a_step():
    # wall runs 4.5% slow and jumps by 1.5 s at raw time 10
    def wall(raw: float) -> float:
        return 1000 + 0.955 * raw + (1.5 if raw >= 10 else 0)

    table = [(wall(k * 0.002), k * 0.002) for k in range(10_000)]
    for raw in (0.5, 9.99, 10.01, 15.0, 19.9):
        assert abs(to_raw(table, wall(raw)) - raw) < 0.003
    # an event 20 ms long that spans the step looks 1.5 s long on the wall clock
    assert wall(10.01) - wall(9.99) > 1.5
    assert abs(to_raw(table, wall(10.01)) - to_raw(table, wall(9.99)) - 0.02) < 0.005


def test_live_table_agrees_with_the_raw_clock():
    import time

    c = WallClock()
    time.sleep(0.05)
    w, r = time.time(), now()
    time.sleep(0.05)
    assert abs(c.raw(w) - r) < 0.02
