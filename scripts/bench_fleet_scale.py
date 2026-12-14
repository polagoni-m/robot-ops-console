#!/usr/bin/env python3
"""Fleet scale: N simulated robots (10 Hz telemetry each) -> API ingest rate, CPU, metric series.

Run with only the API (and optionally monitoring) up, e.g.
  scripts/stack.sh up --fleet 0 --monitoring && python scripts/bench_fleet_scale.py
Each step starts one sim_fleet process with N robots, waits for warm-up, then measures for
--window seconds: telemetry messages/s received by the API (roc_telemetry_messages_total),
API and fleet-process CPU (from /proc), and samples per Prometheus scrape of /metrics.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path

import httpx

API = "http://127.0.0.1:17000"
PROM = "http://127.0.0.1:17090"
CLK = os.sysconf("SC_CLK_TCK")


def cpu_s(pid: int) -> float:
    total = 0.0
    for p in [pid, *children(pid)]:
        try:
            f = Path(f"/proc/{p}/stat").read_text().rsplit(")", 1)[1].split()
            total += (int(f[11]) + int(f[12])) / CLK
        except FileNotFoundError:
            pass
    return total


def children(pid: int) -> list[int]:
    try:
        return [int(x) for x in Path(f"/proc/{pid}/task/{pid}/children").read_text().split()]
    except FileNotFoundError:
        return []


def telemetry_total() -> float:
    m = re.search(r"^roc_telemetry_messages_total (\S+)$", httpx.get(f"{API}/metrics").text, re.M)
    return float(m.group(1))


def scrape_samples() -> float | None:
    try:
        r = httpx.get(f"{PROM}/api/v1/query", params={"query": 'scrape_samples_scraped{job="roc-api"}'}, timeout=2)
        return float(r.json()["data"]["result"][0]["value"][1])
    except Exception:  # noqa: BLE001 - monitoring optional
        return None


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--sizes", type=int, nargs="+", default=[0, 20, 50, 100, 200])
    ap.add_argument("--rate-hz", type=float, default=10.0)
    ap.add_argument("--window", type=float, default=20.0)
    ap.add_argument("--warmup", type=float, default=8.0)
    ap.add_argument("--out", type=Path, default=Path("results/fleet_scale.json"))
    a = ap.parse_args()
    api_pid = int(Path(".run/roc-api.pid").read_text())
    rows = []
    for n in a.sizes:
        # n == 0 measures the baseline (whatever else is streaming, e.g. the 2 demo robots)
        proc = (
            subprocess.Popen(
                [
                    "nice",
                    "-n",
                    "10",
                    sys.executable,
                    "-m",
                    "roc.bridges.sim_fleet",
                    "-n",
                    str(n),
                    "--prefix",
                    f"scale{n}",
                    "--rate-hz",
                    str(a.rate_hz),
                    "--control-port",
                    "0",
                    "--trace-file",
                    "",
                ],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            if n
            else subprocess.Popen(["sleep", "3600"])
        )
        time.sleep(a.warmup)
        t0, m0, ca0, cf0 = time.time(), telemetry_total(), cpu_s(api_pid), cpu_s(proc.pid)
        time.sleep(a.window)
        t1, m1, ca1, cf1 = time.time(), telemetry_total(), cpu_s(api_pid), cpu_s(proc.pid)
        samples = scrape_samples()
        proc.terminate()
        proc.wait(timeout=10)
        dt = t1 - t0
        row = {
            "robots_streaming": n,
            "rate_hz_per_robot": a.rate_hz,
            "expected_msgs_per_s": n * a.rate_hz,
            "api_received_msgs_per_s_total": (m1 - m0) / dt,
            "api_cpu_percent_of_one_core": 100 * (ca1 - ca0) / dt,
            "fleet_sim_cpu_percent_of_one_core": 100 * (cf1 - cf0) / dt,
            "prometheus_samples_per_scrape": samples,
            "note": "baseline row (0) = 2 demo robots at 10 Hz; robots from earlier steps stay registered "
            "(disconnected) and are still exported, so samples/scrape grows cumulatively",
        }
        if rows:
            row["api_received_msgs_per_s_minus_baseline"] = (
                row["api_received_msgs_per_s_total"] - rows[0]["api_received_msgs_per_s_total"]
            )
        rows.append(row)
        print(json.dumps(row))
        time.sleep(3)
    a.out.parent.mkdir(parents=True, exist_ok=True)
    a.out.write_text(
        json.dumps({"window_s": a.window, "rows": rows, "time": time.strftime("%Y-%m-%dT%H:%M:%S%z")}, indent=2)
    )


if __name__ == "__main__":
    main()
