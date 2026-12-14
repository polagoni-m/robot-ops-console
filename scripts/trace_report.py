#!/usr/bin/env python3
"""Assemble one command trace (UI -> API -> gRPC -> bridge) from the per-process span files."""

from __future__ import annotations

import argparse
import json
from collections import defaultdict
from pathlib import Path


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--traces", type=Path, default=Path("traces"))
    ap.add_argument("--root-name", default="ui.confirm_command")
    ap.add_argument("--out", type=Path, default=Path("results/otel_trace_example.txt"))
    a = ap.parse_args()
    spans = []
    for f in sorted(a.traces.glob("*.jsonl")):
        for line in f.read_text().splitlines():
            if line.strip():
                spans.append(json.loads(line))
    by_trace = defaultdict(list)
    for s in spans:
        by_trace[s["trace_id"]].append(s)
    # pick the most recent trace that has a UI root and a bridge span
    candidates = [
        t
        for t, ss in by_trace.items()
        if any(s["name"] == a.root_name for s in ss) and any(s["name"].startswith("bridge.") for s in ss)
    ]
    if not candidates:
        raise SystemExit("no complete trace found")
    tid = max(candidates, key=lambda t: max(s["start_ns"] for s in by_trace[t]))
    ss = by_trace[tid]
    kids = defaultdict(list)
    ids = {s["span_id"] for s in ss}
    roots = []
    for s in ss:
        if s["parent_span_id"] in ids:
            kids[s["parent_span_id"]].append(s)
        else:
            roots.append(s)
    t0 = min(s["start_ns"] for s in ss)
    lines = [
        f"trace_id {tid}  ({len(ss)} spans, services: {sorted({s['service'] for s in ss})})",
        f"{'offset_ms':>9} {'dur_ms':>8}  span",
    ]

    def walk(s, depth):
        lines.append(
            f"{(s['start_ns'] - t0) / 1e6:9.3f} {(s['end_ns'] - s['start_ns']) / 1e6:8.3f}  "
            f"{'  ' * depth}{s['service']}: {s['name']}"
        )
        for c in sorted(kids[s["span_id"]], key=lambda x: x["start_ns"]):
            walk(c, depth + 1)

    for r in sorted(roots, key=lambda x: x["start_ns"]):
        walk(r, 0)
    text = "\n".join(lines) + "\n"
    a.out.parent.mkdir(parents=True, exist_ok=True)
    a.out.write_text(text)
    print(text)


if __name__ == "__main__":
    main()
