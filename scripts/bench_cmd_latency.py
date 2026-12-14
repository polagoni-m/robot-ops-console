#!/usr/bin/env python3
"""Scripted operator client: command round-trip latency through API -> gRPC -> bridge -> ack.

Cycles arm (confirmed) -> estop (immediate) -> reset (confirmed) on one simulated robot so
every command is valid and gets an accepted ack. For confirmed commands both the confirm
request alone and prepare+confirm are timed.
"""

from __future__ import annotations

import argparse
import json
import platform
import time
from pathlib import Path

import httpx


def pct(v: list[float], p: float) -> float:
    s = sorted(v)
    if not s:
        return float("nan")
    k = max(0, min(len(s) - 1, int(-(-p / 100 * len(s) // 1)) - 1))
    return s[k]


def stats(v: list[float]) -> dict:
    return {
        "n": len(v),
        "p50_ms": pct(v, 50),
        "p95_ms": pct(v, 95),
        "p99_ms": pct(v, 99),
        "min_ms": min(v) if v else None,
        "max_ms": max(v) if v else None,
        "mean_ms": sum(v) / len(v) if v else None,
    }


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--api", default="http://127.0.0.1:17000")
    ap.add_argument("--robot", default="demo-000")
    ap.add_argument("-n", "--cycles", type=int, default=400)
    ap.add_argument("--label", default="loopback")
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--timeout", type=float, default=10.0)
    a = ap.parse_args()

    c = httpx.Client(base_url=a.api, timeout=a.timeout)
    tok = c.post("/api/auth/login", json={"username": "operator", "password": "operator-pass"}).json()["access_token"]
    c.headers["authorization"] = f"Bearer {tok}"

    confirm_only: list[float] = []
    prepare_confirm: list[float] = []
    estop: list[float] = []
    server_ms: list[float] = []
    errors: dict[str, int] = {}
    rejected = 0

    def confirmed(kind: str) -> None:
        nonlocal rejected
        t0 = time.perf_counter()
        r = c.post("/api/commands", json={"robot_id": a.robot, "kind": kind})
        r.raise_for_status()
        t1 = time.perf_counter()
        r2 = c.post("/api/commands/confirm", json={"confirm_token": r.json()["confirm_token"]})
        t2 = time.perf_counter()
        r2.raise_for_status()
        j = r2.json()
        if not j["accepted"]:
            rejected += 1
        confirm_only.append((t2 - t1) * 1000)
        prepare_confirm.append((t2 - t0) * 1000)
        server_ms.append(j["server_ms"])

    # get into a known state
    c.post(f"/api/robots/{a.robot}/estop")
    confirmed("reset")
    confirm_only.clear(), prepare_confirm.clear(), server_ms.clear()

    t_start = time.time()
    for _ in range(a.cycles):
        for step in ("arm", "estop", "reset"):
            try:
                if step == "estop":
                    t0 = time.perf_counter()
                    r = c.post(f"/api/robots/{a.robot}/estop")
                    r.raise_for_status()
                    estop.append((time.perf_counter() - t0) * 1000)
                    server_ms.append(r.json()["server_ms"])
                else:
                    confirmed(step)
            except Exception as e:  # noqa: BLE001 - count and continue
                errors[type(e).__name__] = errors.get(type(e).__name__, 0) + 1
    dur = time.time() - t_start
    out = {
        "label": a.label,
        "robot": a.robot,
        "cycles": a.cycles,
        "duration_s": dur,
        "path": "HTTP client -> FastAPI -> gRPC stream -> simulated robot -> ack -> HTTP response",
        "confirm_request_ms": stats(confirm_only),
        "prepare_plus_confirm_ms": stats(prepare_confirm),
        "estop_request_ms": stats(estop),
        "all_dispatch_requests_ms": stats(confirm_only + estop),
        "server_dispatch_to_ack_ms": stats(server_ms),
        "rejected_acks": rejected,
        "errors": errors,
        "host": platform.node(),
        "time": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
    }
    a.out.parent.mkdir(parents=True, exist_ok=True)
    a.out.write_text(json.dumps(out, indent=2))
    s = out["all_dispatch_requests_ms"]
    print(f"[{a.label}] n={s['n']} p50={s['p50_ms']:.2f} p95={s['p95_ms']:.2f} p99={s['p99_ms']:.2f} ms", errors)


if __name__ == "__main__":
    main()
