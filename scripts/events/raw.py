"""Raw data of single trials, compressed, so the published numbers can be computed again (rederive.py)."""

from __future__ import annotations

import json
import lzma
from pathlib import Path


def save(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(lzma.compress(json.dumps(data, separators=(",", ":")).encode(), preset=9))


def load(path: Path) -> dict:
    return json.loads(lzma.decompress(path.read_bytes()))


def pct(xs: list[float]) -> dict:
    if not xs:
        return {"n": 0}
    xs = sorted(xs)
    at = lambda q: round(1000 * xs[min(len(xs) - 1, int(q * len(xs)))], 1)  # noqa: E731
    return {"n": len(xs), "p50_ms": at(0.50), "p99_ms": at(0.99), "max_ms": round(1000 * xs[-1], 1)}


def recovery_and_drain(rows: list, ledger: list[dict], affected, acked: dict, base: dict, t_heal: float) -> tuple:
    """Seconds from `t_heal` until useful work resumed, and until every consumer was back at its usual lag for a second.

    rows      [time, {consumer: [lag, acknowledged position]}], every 50 ms
    affected  consumers whose position has to move, or "ingest": then the next accepted reading counts
    acked     last position known before the fault was removed
    base      highest lag of each consumer before the fault
    """
    after = [(t, r) for t, r in rows if t >= t_heal]
    if affected == "ingest":
        readings = {e["id"] for e in ledger if e["k"] == "reading"}  # progress goes to the other broker
        oks = (e["t"] for e in ledger if e["k"] == "accepted" and e["ids"][0] in readings)
        recovery = next((t - t_heal for t in oks if t > t_heal), None)
    else:
        moved = (t for t, r in after if any(c in r and r[c][1] > acked.get(c, 0) for c in affected))
        recovery = next((t - t_heal for t in moved), None)
    if recovery is None:
        return None, None
    for i, (t, _) in enumerate(after):
        if t < t_heal + recovery:
            continue  # nothing queues behind a service that is still down
        window = [r for t2, r in after[i:] if t2 <= t + 1.0]
        if len(window) >= 5 and all(c in r and r[c][0] <= base[c] for r in window for c in base):
            return round(recovery, 3), round(t - t_heal, 3)
    return round(recovery, 3), None
