#!/usr/bin/env python3
"""Check that the running compose stack has the settings the documentation relies on. Exit 1 if one is missing.

  scripts/events/stack_check.py [--out results/events/stack.json]

Durability: the core broker flushes before it acknowledges, and full streams refuse instead of dropping.
Hardening: no root user, read-only root file systems, no capabilities, ports on the loopback address, no secret
baked into an image, and no network path from a service to another service's database.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from measure_env import provenance
from stack import NATS_MONITORS, cid, env, get_json, sh

SERVICES = ("ingest", "dispatch", "alerts", "console", "nats-core", "nats-telemetry", "dispatch-db", "alerts-db")
OWN_DB = {"dispatch": "dispatch-db", "alerts": "alerts-db"}


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--out", type=Path)
    a = p.parse_args()
    rows: list[tuple[str, bool, str]] = []

    def check(name: str, ok: bool, seen: object = "") -> None:
        rows.append((name, bool(ok), str(seen)))

    core, tele = (get_json(f"{m}/varz")["jetstream"]["config"] for m in NATS_MONITORS)
    check(
        "core broker flushes every write before acknowledging it",
        core.get("sync_always") is True,
        core.get("sync_always"),
    )
    check(
        "telemetry broker flushes once a second",
        tele.get("sync_interval") == 10**9 and not tele.get("sync_always"),
        tele.get("sync_interval"),
    )
    for base in NATS_MONITORS:
        for acc in get_json(f"{base}/jsz?streams=true&config=true")["account_details"]:
            for s in acc["stream_detail"]:
                c = s["config"]
                check(
                    f"stream {s['name']}: on disk, bounded, refuses when full",
                    c["storage"] == "file" and c["discard"] == "new" and c["max_bytes"] > 0,
                    (c["storage"], c["discard"], c["max_bytes"]),
                )

    secrets = [v for k, v in env().items() if k != "ROC_USERS"] + [
        u.split(":")[1] for u in env()["ROC_USERS"].split(",")
    ]
    for s in SERVICES:
        i = json.loads(sh("docker", "inspect", cid(s)))[0]
        h = i["HostConfig"]
        uid = sh("docker", "exec", cid(s), "id", "-u")
        check(f"{s}: not root", uid != "0", f"uid {uid}")
        check(
            f"{s}: read-only root, no capabilities, no new privileges",
            h["ReadonlyRootfs"] and h["CapDrop"] == ["ALL"] and "no-new-privileges:true" in h["SecurityOpt"],
        )
        hosts = {b["HostIp"] for bs in (h["PortBindings"] or {}).values() for b in bs}
        check(f"{s}: published on loopback at most", hosts <= {"127.0.0.1"}, sorted(hosts))
        image = sh("docker", "image", "inspect", i["Image"]) + sh("docker", "history", "--no-trunc", i["Image"])
        check(f"{s}: no secret in the image", not any(x in image for x in secrets))
    for s in ("ingest", "dispatch", "alerts", "console"):
        for db in ("dispatch-db", "alerts-db"):
            code = f"import socket\ntry:\n socket.create_connection(('{db}', 5432), 1); print('open')\nexcept OSError: print('closed')"
            seen = sh("docker", "exec", cid(s), "python", "-c", code)
            check(f"{s} -> {db}", (seen == "open") == (OWN_DB.get(s) == db), seen)

    bad = [r for r in rows if not r[1]]
    for name, ok, seen in rows:
        print(f"{'ok  ' if ok else 'FAIL'} {name}  {seen}")
    print(f"{len(rows) - len(bad)} of {len(rows)} settings as documented")
    if a.out:
        a.out.parent.mkdir(parents=True, exist_ok=True)
        a.out.write_text(
            json.dumps({**provenance(), "checks": len(rows), "failed": len(bad), "rows": rows}, indent=1) + "\n"
        )
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
