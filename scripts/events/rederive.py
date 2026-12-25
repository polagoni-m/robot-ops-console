#!/usr/bin/env python3
"""Compute published results again from the raw data kept in results/events/raw, and compare. Runs in CI.

  scripts/events/rederive.py [directory with chaos.json, load.json and raw/]

chaos_<scenario>.json.xz      first trial of each fault: the load generator's ledger, the final state read from the
                              services, and the consumers' positions every 50 ms. check.py's comparison runs again on it.
<file>_<path>_<rate>.json.xz  first trial of each load step: scheduled time and latency of every event
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import raw
from check import compare, parse_ledger, summarise

RES = Path(sys.argv[1] if len(sys.argv) > 1 else Path(__file__).resolve().parents[2] / "results/events")


def chaos(f: Path, results: dict) -> list[str]:
    d = raw.load(f)
    want = results["scenarios"][d["scenario"]]["trials"][0]
    led = parse_ledger(d["ledger"])
    got = summarise(led, compare(led, d["observed"]), d["observed"])
    r = d["recovery"]
    got["recovery_s"], got["drain_s"] = raw.recovery_and_drain(
        r["rows"], d["ledger"], r["affected"], r["acked"], r["base"], r["t_heal"]
    )
    keys = ("events_sent", "missions", "misfits", "violations", "unanswered_requests", "recovery_s", "drain_s")
    return [f"{k}: {got[k]} instead of {want[k]}" for k in keys if got[k] != want[k]]


def load(f: Path) -> list[str]:
    d = raw.load(f)
    step = next(
        s for s in json.loads((RES / d["results"]).read_text())[d["path"]]["steps"] if s["offered_per_s"] == d["rate"]
    )
    want, bad = step["raw"][0], []
    ev = d["events"]  # [scheduled, latency, ...] in units of 10 us
    got = {k: raw.pct([e[i + 1] / 1e5 for e in ev]) for i, k in enumerate(d["latencies"])}
    for k, p in got.items():
        bad += [f"{k} {q}: {p[q]} instead of {want[k][q]}" for q in p if abs(p[q] - want[k][q]) > 0.11]
    in_time = sum(e[0] + e[-1] <= d["seconds"] * 1e5 for e in ev)
    if abs(in_time / d["seconds"] - want["committed_per_s"]) > 0.2:
        bad.append(f"committed/s: {in_time / d['seconds']} instead of {want['committed_per_s']}")
    return bad


def main() -> int:
    files = sorted((RES / "raw").glob("*.json.xz"))
    results, failed = json.loads((RES / "chaos.json").read_text()), 0
    scenarios = {f.name.removeprefix("chaos_").split(".")[0] for f in files if f.name.startswith("chaos_")}
    if missing := set(results["scenarios"]) - scenarios:
        print("no raw data for", ", ".join(sorted(missing)))
        failed += 1
    for f in files:
        bad = chaos(f, results) if f.name.startswith("chaos_") else load(f)
        failed += bool(bad)
        if bad:
            print(f"DIFFERS {f.name}: {'; '.join(bad)}")
    size = sum(f.stat().st_size for f in files) / 1e6
    print(f"{len(files)} raw files ({size:.1f} MB), {failed} problems")
    return 1 if failed or not files else 0


if __name__ == "__main__":
    sys.exit(main())
