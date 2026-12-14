#!/usr/bin/env python3
"""Alert detection time: inject a fault into one simulated robot, time until the alert fires.

Two observation points per trial:
  prom_firing_s  - Prometheus /api/v1/alerts shows the alert in state "firing" (polled every 50 ms)
  am_webhook_s   - Alertmanager delivered the notification to a local webhook receiver (:17099)
Faults:
  heartbeat - robot stops sending telemetry (RobotHeartbeatLost, threshold 2 s of silence)
  battery   - battery state of charge drops to 15 % (RobotBatteryLow, threshold < 20 %)
Settings (deploy/monitoring): scrape 1 s, rule evaluation 1 s, for: 0s, Alertmanager group_wait 0s.
Requires: scripts/stack.sh up --fleet N --monitoring
"""

from __future__ import annotations

import argparse
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import httpx

PROM = "http://127.0.0.1:17090"
FLEET = "http://127.0.0.1:17081"
received: list[tuple[float, dict]] = []
lock = threading.Lock()


class Hook(BaseHTTPRequestHandler):
    def do_POST(self):  # noqa: N802
        body = json.loads(self.rfile.read(int(self.headers["content-length"])))
        now = time.time()
        with lock:
            for a in body.get("alerts", []):
                received.append((now, a))
        self.send_response(200)
        self.end_headers()

    def log_message(self, *a):
        pass


def firing(alertname: str, robot: str) -> bool:
    r = httpx.get(f"{PROM}/api/v1/alerts", timeout=2).json()
    return any(
        a["labels"].get("alertname") == alertname and a["labels"].get("robot") == robot and a["state"] == "firing"
        for a in r["data"]["alerts"]
    )


def active(robot: str) -> bool:
    r = httpx.get(f"{PROM}/api/v1/alerts", timeout=2).json()
    return any(a["labels"].get("robot") == robot for a in r["data"]["alerts"])


def pct(v, p):
    s = sorted(v)
    k = max(0, min(len(s) - 1, int(-(-p / 100 * len(s) // 1)) - 1))
    return s[k]


def trial(kind: str, robot: str, timeout: float = 20.0) -> dict:
    alertname = {"heartbeat": "RobotHeartbeatLost", "battery": "RobotBatteryLow"}[kind]
    path = {"heartbeat": "heartbeat", "battery": "battery?pct=15"}[kind]
    t0 = time.time()
    httpx.post(f"{FLEET}/fault/{robot}/{path}", timeout=2).raise_for_status()
    t_prom = t_am = None
    while time.time() - t0 < timeout and (t_prom is None or t_am is None):
        if t_prom is None and firing(alertname, robot):
            t_prom = time.time()
        if t_am is None:
            with lock:
                for t, a in received:
                    if t >= t0 and a["labels"].get("alertname") == alertname and a["labels"].get("robot") == robot:
                        t_am = t
                        break
        time.sleep(0.05)
    httpx.post(f"{FLEET}/fault/{robot}/clear", timeout=2)
    return {
        "fault": kind,
        "robot": robot,
        "t_inject": t0,
        "prom_firing_s": None if t_prom is None else t_prom - t0,
        "am_webhook_s": None if t_am is None else t_am - t0,
    }


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--trials", type=int, default=10)
    ap.add_argument("--out", type=Path, default=Path("results/alert_detection.json"))
    a = ap.parse_args()
    srv = HTTPServer(("127.0.0.1", 17099), Hook)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    robots = sorted(httpx.get(f"{FLEET}/robots").json())
    results = []
    for kind in ("heartbeat", "battery"):
        for i in range(a.trials):
            robot = robots[i % len(robots)]
            # wait until this robot has no active alerts (previous trial resolved)
            t_wait = time.time()
            while active(robot) and time.time() - t_wait < 30:
                time.sleep(0.2)
            time.sleep(1.0 + (i % 5) * 0.137)  # de-correlate from the 1 s scrape/eval phase
            r = trial(kind, robot)
            results.append(r)
            print(json.dumps(r))
    summary = {}
    for kind in ("heartbeat", "battery"):
        for key in ("prom_firing_s", "am_webhook_s"):
            v = [r[key] for r in results if r["fault"] == kind and r[key] is not None]
            summary[f"{kind}.{key}"] = {
                "n": len(v),
                "p50": pct(v, 50) if v else None,
                "p95": pct(v, 95) if v else None,
                "min": min(v) if v else None,
                "max": max(v) if v else None,
            }
    out = {
        "settings": {
            "scrape_interval_s": 1,
            "evaluation_interval_s": 1,
            "heartbeat_threshold_s": 2,
            "battery_threshold_pct": 20,
            "for": "0s",
            "alertmanager_group_wait_s": 0,
        },
        "summary": summary,
        "trials": results,
        "time": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
    }
    a.out.parent.mkdir(parents=True, exist_ok=True)
    a.out.write_text(json.dumps(out, indent=2))
    print(json.dumps(summary, indent=2))
    srv.shutdown()


if __name__ == "__main__":
    main()
