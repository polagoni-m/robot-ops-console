"""Simulated haul vehicles for the demo profile: each takes missions and reports telemetry over the public APIs.

The operator account creates and assigns missions, the gateway account reports for the vehicles. A request
that fails or gets no answer is sent again unchanged, with the same event ids.
"""

from __future__ import annotations

import json
import os
import random
import threading
import time
import urllib.error
import urllib.request
import uuid

INGEST = os.environ.get("ROC_INGEST_URL", "http://ingest:18000")
DISPATCH = os.environ.get("ROC_DISPATCH_URL", "http://dispatch:18000")
CONSOLE = os.environ.get("ROC_CONSOLE_URL", "http://console:17000")


def call(method: str, url: str, body: dict | None, headers: dict) -> dict:
    """Repeat until the service gives a definite answer."""
    while True:
        req = urllib.request.Request(
            url,
            method=method,
            data=json.dumps(body).encode() if body is not None else None,
            headers={"content-type": "application/json", **headers},
        )
        try:
            with urllib.request.urlopen(req, timeout=5) as r:
                return json.load(r)
        except urllib.error.HTTPError as e:
            if e.code not in (429, 503):
                raise
        except OSError:
            pass
        time.sleep(0.5)


class Accounts:
    def __init__(self, spec: str):
        self.passwords = {role: (name, pw) for name, pw, role in (u.split(":") for u in spec.split(","))}
        self._tokens: dict[str, tuple[str, float]] = {}
        self._lock = threading.Lock()

    def header(self, role: str) -> dict:
        with self._lock:
            tok, until = self._tokens.get(role, ("", 0.0))
            if time.time() > until:
                name, pw = self.passwords[role]
                r = call("POST", f"{CONSOLE}/api/auth/login", {"username": name, "password": pw}, {})
                tok = r["access_token"]
                self._tokens[role] = (tok, time.time() + r["expires_in"] / 2)
        return {"authorization": f"Bearer {tok}"}


def drive(robot: str, accounts: Accounts, rng: random.Random) -> None:
    battery = rng.uniform(40, 100)
    seq = int(time.time() * 1000)  # keeps increasing across restarts

    def report(status: str = "OK", mission: str | None = None) -> None:
        nonlocal seq, battery
        seq += 1
        battery = 100.0 if battery < 15 else battery - rng.uniform(0.1, 0.6)
        r = {
            "event_id": uuid.uuid4().hex,
            "robot_id": robot,
            "seq": seq,
            "stamp": time.time(),
            "lat": 42.34 + rng.uniform(-0.01, 0.01),
            "lon": -71.09 + rng.uniform(-0.01, 0.01),
            "battery_pct": round(battery, 2),
            "status": status,
            "mission_id": mission,
        }
        call("POST", f"{INGEST}/v1/telemetry", {"readings": [r]}, accounts.header("gateway"))

    while True:
        op = accounts.header("operator")
        route = {"pickup": f"pit-{rng.randint(1, 4)}", "dropoff": f"crusher-{rng.randint(1, 2)}"}
        m = call("POST", f"{DISPATCH}/v1/missions", route, {**op, "Idempotency-Key": uuid.uuid4().hex})
        mid, ver = m["mission_id"], m["version"]
        try:
            call("POST", f"{DISPATCH}/v1/missions/{mid}/assign", {"robot_id": robot}, {**op, "If-Match": str(ver)})
        except urllib.error.HTTPError:  # still busy with a mission from an earlier run
            time.sleep(5)
            continue
        fault = rng.random() < 0.05
        for phase in ("EN_ROUTE", "LOADED", "COMPLETED"):
            for _ in range(rng.randint(3, 8)):
                report(mission=mid)
                time.sleep(0.5)
            if fault and phase == "LOADED":
                report("FAULT", mid)
                time.sleep(3)
                report()
                break
            p = {"event_id": uuid.uuid4().hex, "robot_id": robot, "mission_id": mid, "phase": phase}
            call("POST", f"{INGEST}/v1/progress", {**p, "stamp": time.time()}, accounts.header("gateway"))
        time.sleep(1)


def main() -> None:
    accounts = Accounts(os.environ["ROC_USERS"])
    for i in range(int(os.environ.get("ROC_VEHICLES", "8"))):
        threading.Thread(target=drive, args=(f"haul-{i:02d}", accounts, random.Random(i)), daemon=True).start()
    threading.Event().wait()


if __name__ == "__main__":
    main()
