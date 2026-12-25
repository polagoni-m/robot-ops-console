#!/usr/bin/env python3
"""Follow one request through every service in the running stack, the way an operator would.

  ROC_OTLP_ENDPOINT=http://jaeger:4318/v1/traces docker compose -f deploy/events/compose.yaml --profile observability up -d --wait
  scripts/events/observe_check.py --out results/events/trace_example.json

Sends a fault reading for a robot with an active mission. The reading makes alerts raise an alert, the alert makes
dispatch fail the mission, and the console shows both. All of it must be one trace in Jaeger, the same trace id must
be in the services' logs, and Prometheus must have the lag of every consumer.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

from clock import now
from measure_env import provenance
from stack import CONSOLE, CONSUMERS, DISPATCH, INGEST, cid, get_json, login, sh

JAEGER, PROMETHEUS = "http://127.0.0.1:18686", "http://127.0.0.1:18090"


def post(url: str, body: dict, headers: dict) -> tuple[dict, dict]:
    req = urllib.request.Request(url, json.dumps(body).encode(), {"content-type": "application/json", **headers})
    with urllib.request.urlopen(req, timeout=10) as r:
        return json.load(r), {k.lower(): v for k, v in r.headers.items()}


def wait(what: str, f, timeout: float = 30.0):
    t0 = now()
    while now() - t0 < timeout:
        try:
            if v := f():
                return v
        except (urllib.error.URLError, KeyError, IndexError):
            pass
        time.sleep(0.3)
    raise SystemExit(f"timed out waiting for {what}")


def tree(trace: dict) -> list[dict]:
    procs = {k: v["serviceName"] for k, v in trace["processes"].items()}
    spans = {s["spanID"]: s for s in trace["spans"]}
    t0 = min(s["startTime"] for s in spans.values())
    kids: dict[str, list] = {}
    for s in spans.values():
        parent = next((r["spanID"] for r in s["references"] if r["refType"] == "CHILD_OF" and r["spanID"] in spans), "")
        kids.setdefault(parent, []).append(s)
    out = []

    def walk(parent: str, depth: int) -> None:
        for s in sorted(kids.get(parent, []), key=lambda s: s["startTime"]):
            out.append({"depth": depth, "service": procs[s["processID"]], "span": s["operationName"],
                        "offset_ms": round((s["startTime"] - t0) / 1000, 2), "duration_ms": round(s["duration"] / 1000, 2)})  # fmt: skip
            walk(s["spanID"], depth + 1)

    walk("", 0)
    return out


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--out", type=Path, required=True)
    a = p.parse_args()
    op, gw = login("operator"), login("gateway")
    robot = f"trace-{uuid.uuid4().hex[:6]}"
    m, _ = post(
        f"{DISPATCH}/v1/missions",
        {"pickup": "pit-1", "dropoff": "crusher-1"},
        {**op, "Idempotency-Key": uuid.uuid4().hex},
    )
    mid = m["mission_id"]
    post(f"{DISPATCH}/v1/missions/{mid}/assign", {"robot_id": robot}, {**op, "If-Match": '"1"'})
    reading = {"event_id": uuid.uuid4().hex, "robot_id": robot, "seq": 1, "stamp": time.time(), "lat": 42.34, "lon": -71.09,
               "battery_pct": 60.0, "status": "FAULT", "mission_id": mid}  # fmt: skip
    trace_id = f"{uuid.uuid4().int:032x}"
    post(
        f"{INGEST}/v1/telemetry",
        {"readings": [reading]},
        {**gw, "traceparent": f"00-{trace_id}-{uuid.uuid4().hex[:16]}-01"},
    )

    def seen() -> bool:
        view = get_json(f"{CONSOLE}/api/missions", op)["missions"]
        return any(x["mission_id"] == mid and x["state"] == "FAILED" for x in view)

    wait("the console to show the failed mission", seen)

    want = {"roc-ingest", "roc-alerts", "roc-dispatch", "roc-api"}

    def fetch():
        t = get_json(f"{JAEGER}/api/traces/{trace_id}")["data"][0]
        return t if want <= {v["serviceName"] for v in t["processes"].values()} else None

    spans = tree(wait("the whole trace in Jaeger", fetch))
    logs = {
        s: sum(trace_id in line for line in sh("docker", "logs", "--since", "2m", cid(s)).splitlines())
        for s in ("ingest", "alerts", "dispatch")
    }
    lag = wait(
        "consumer lag in Prometheus",
        lambda: get_json(f"{PROMETHEUS}/api/v1/query?query=roc_events_consumer_lag")["data"]["result"],
    )
    lagging = sorted(x["metric"]["consumer"] for x in lag)
    up = get_json(f"{PROMETHEUS}/api/v1/query?query=up")["data"]["result"]
    ok = lagging == sorted(CONSUMERS) and all(x["value"][1] == "1" for x in up) and logs["alerts"] > 0
    for s in spans:
        print(
            f"{s['offset_ms']:9.2f} {s['duration_ms']:8.2f}  {'  ' * s['depth']}{s['service']}: {re.sub('^consume', 'consume', s['span'])}"
        )
    print("log lines with this trace id:", logs, " scraped targets up:", len(up), " lag series:", lagging)
    a.out.parent.mkdir(parents=True, exist_ok=True)
    a.out.write_text(
        json.dumps(
            {
                **provenance(),
                "ok": ok,
                "spans": spans,
                "log_lines_with_trace_id": logs,
                "lag_series": lagging,
                "targets_up": len(up),
            },
            indent=1,
        )
        + "\n"
    )
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
