"""Handles on the running stack for the experiment scripts: endpoints, accounts, docker commands.

ROC_STACK=kind talks to the kind cluster of kind_test.sh, the default is the compose stack."""

from __future__ import annotations

import json
import os
import subprocess
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
COMPOSE = ["docker", "compose", "-f", str(ROOT / "deploy/events/compose.yaml")]
KIND = os.environ.get("ROC_STACK") == "kind"
KUBECTL = ["kubectl", "--kubeconfig", str(ROOT / ".run/kind/kubeconfig"), "-n", "roc-events"]
INGEST, DISPATCH, ALERTS = (f"http://127.0.0.1:{p}" for p in (18000, 18001, 18002))
CONSOLE = "http://127.0.0.1:18003"
NATS_MONITORS = ("http://127.0.0.1:18222", "http://127.0.0.1:18223")  # core, telemetry
CONSUMERS = ("alerts-telemetry", "alerts-missions", "dispatch-progress", "dispatch-alerts")


def env() -> dict[str, str]:
    lines = (ROOT / "deploy/events/.env").read_text().splitlines()
    return dict(x.split("=", 1) for x in lines if "=" in x)


def sh(*args: str, check: bool = True, stdin: str | None = None) -> str:
    r = subprocess.run(args, capture_output=True, text=True, input=stdin)
    if check and r.returncode:
        raise RuntimeError(f"{' '.join(args[:6])}... failed: {r.stderr[-800:]}")
    return r.stdout.strip()


def cid(service: str) -> str:
    return sh(*COMPOSE, "ps", "-a", "-q", service)


def get_json(url: str, headers: dict | None = None, timeout: float = 5.0):
    with urllib.request.urlopen(urllib.request.Request(url, headers=headers or {}), timeout=timeout) as r:
        return json.load(r)


def login(role: str) -> dict[str, str]:
    name, pw, _ = next(u.split(":") for u in env()["ROC_USERS"].split(",") if u.endswith(":" + role))
    req = urllib.request.Request(
        f"{CONSOLE}/api/auth/login",
        data=json.dumps({"username": name, "password": pw}).encode(),
        headers={"content-type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=10) as r:
        return {"authorization": f"Bearer {json.load(r)['access_token']}"}


def psql(db: str, sql: str) -> str:
    """Run SQL as the database owner inside the database container. Output: unaligned, '|' separated."""
    run_in = [*KUBECTL, "exec", "-i", f"{db}-db-0", "--"] if KIND else ["docker", "exec", "-i", cid(f"{db}-db")]
    return sh(*run_in, "psql", "-qAt", "-v", "ON_ERROR_STOP=1", "-U", "roc", "-d", db, stdin=sql)


def query(db: str, sql: str) -> list[dict]:
    return json.loads(psql(db, f"SELECT coalesce(json_agg(q), '[]') FROM ({sql}) q") or "[]")


def consumer_state(timeout: float = 1.0) -> dict[str, dict]:
    """Per consumer: lag (not yet acknowledged) and the highest contiguous acknowledged stream sequence."""
    out = {}
    for base in NATS_MONITORS:
        try:
            j = get_json(f"{base}/jsz?consumers=true", timeout=timeout)
        except OSError:  # one server down: report the other
            continue
        for acc in j.get("account_details", []):
            for s in acc.get("stream_detail", []):
                for c in s.get("consumer_detail") or []:
                    out[c["name"]] = {
                        "lag": c["num_pending"] + c["num_ack_pending"],
                        "ack_pending": c["num_ack_pending"],
                        "acked": c["ack_floor"]["stream_seq"],
                        "redelivered": c["num_redelivered"],
                    }
    return out


def dlq_tool(*args: str) -> str:
    """Run the dead-letter tool in a one-off container with the admin account."""
    run_in = (
        [*KUBECTL, "exec", "deploy/admin", "--"] if KIND else [*COMPOSE, "run", "--rm", "-T", "--no-deps", "topology"]
    )
    return sh(*run_in, "python", "-m", "roc.events.dlq", *args)
