#!/usr/bin/env python3
"""Rolling restarts and pod kills under load on Kubernetes, checked against the load generator's ledger.

scripts/events/kind_test.sh        creates the cluster, runs this, deletes the cluster

rolling_restart   ingest, dispatch and alerts are restarted one after another while events flow
kill_pods         one pod of each of them is force-deleted, 2 s apart
kill_broker       both broker pods are force-deleted and come back on their volumes
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
import uuid
from pathlib import Path

os.environ["ROC_STACK"] = "kind"
from clock import now  # noqa: E402
from measure_env import OtherLoad, check_disk, provenance  # noqa: E402
from stack import CONSUMERS, KUBECTL, consumer_state, query, sh  # noqa: E402

HERE = Path(__file__).resolve().parent
APPS = ("ingest", "dispatch", "alerts")


def pods(app: str) -> list[str]:
    return sh(*KUBECTL, "get", "pods", "-l", f"app={app}", "-o", "name").split()


def kill(pod: str) -> None:
    sh(*KUBECTL, "delete", pod, "--grace-period=0", "--force", "--wait=false")


def rolling_restart() -> None:
    for a in APPS:
        sh(*KUBECTL, "rollout", "restart", f"deploy/{a}")
        sh(*KUBECTL, "rollout", "status", f"deploy/{a}", "--timeout=120s")


def kill_pods() -> None:
    for a in APPS:
        kill(pods(a)[0])
        time.sleep(2)
    for a in APPS:
        sh(*KUBECTL, "rollout", "status", f"deploy/{a}", "--timeout=120s")


def kill_broker() -> None:
    for a in ("nats-core", "nats-telemetry"):
        kill(pods(a)[0])
    for a in ("nats-core", "nats-telemetry"):
        sh(*KUBECTL, "rollout", "status", f"statefulset/{a}", "--timeout=120s")


def drained() -> bool:
    try:
        st = consumer_state()
        quiet = all(c in st and st[c]["lag"] == 0 for c in CONSUMERS)
        return quiet and not any(
            query(d, "SELECT count(*) AS n FROM outbox WHERE published_at IS NULL")[0]["n"]
            for d in ("dispatch", "alerts")
        )
    except (OSError, ValueError, KeyError, RuntimeError):
        return False


def reachable(app: str, db: str) -> bool:
    code = f"import socket\ntry:\n socket.create_connection(('{db}', 5432), 2); print('open')\nexcept OSError: print('closed')"
    return sh(*KUBECTL, "exec", f"deploy/{app}", "--", "python", "-c", code) == "open"


def trial(name: str, disturb, seconds: float) -> dict:
    check_disk()
    other = OtherLoad()
    run = f"k{uuid.uuid4().hex[:7]}"
    ledger = HERE.parents[1] / f".run/kind/{run}.jsonl"
    load = subprocess.Popen(
        [sys.executable, str(HERE / "loadgen.py"), "--run", run, "--ledger", str(ledger), "--seconds", str(seconds)]
    )
    time.sleep(4)
    t = now()
    disturb()
    took, overlapped = now() - t, load.poll() is None
    assert load.wait(180) == 0
    deadline = time.time() + 90
    while time.time() < deadline and not (drained() and (time.sleep(1.5) or drained())):
        time.sleep(0.3)
    chk = subprocess.run(
        [sys.executable, str(HERE / "check.py"), "--ledger", str(ledger)], capture_output=True, text=True
    )
    if not chk.stdout:
        raise RuntimeError(chk.stderr[-1500:])
    r = json.loads(chk.stdout)
    ok = r["ok"] and overlapped
    print(
        f"{'ok  ' if ok else 'FAIL'} {name}: sent={r['events_sent']} missions={r['missions']} disturbance={took:.0f} s under_load={overlapped} {r['examples'] or ''}",
        flush=True,
    )
    return {
        "ok": ok,
        "disturbance_s": round(took, 1),
        "load_ran_throughout": overlapped,
        "other_load": other.result(),
        **{k: r[k] for k in ("events_sent", "missions", "unanswered_requests", "violations")},
    }


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--trials", type=int, default=3)
    p.add_argument("--out", type=Path, required=True)
    a = p.parse_args()
    network = {f"{x} -> {db}": reachable(x, db) for x in (*APPS, "console") for db in ("dispatch-db", "alerts-db")}
    isolated = network == {k: k in ("dispatch -> dispatch-db", "alerts -> alerts-db") for k in network}
    print(f"{'ok  ' if isolated else 'FAIL'} each database is reachable from its own service alone")
    out = {**provenance(), "kubernetes": json.loads(sh(*KUBECTL, "version", "-o", "json"))["serverVersion"]["gitVersion"],
           "replicas": {x: len(pods(x)) for x in APPS}, "database_reachable_from": network, "scenarios": {}}  # fmt: skip
    for f, seconds in ((rolling_restart, 75), (kill_pods, 25), (kill_broker, 25)):
        out["scenarios"][f.__name__] = [trial(f.__name__, f, seconds) for _ in range(a.trials)]
    a.out.parent.mkdir(parents=True, exist_ok=True)
    a.out.write_text(json.dumps(out, indent=1) + "\n")
    return 0 if isolated and all(t["ok"] for ts in out["scenarios"].values() for t in ts) else 1


if __name__ == "__main__":
    sys.exit(main())
