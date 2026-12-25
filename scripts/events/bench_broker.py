#!/usr/bin/env python3
"""What the broker's flush policy costs, measured on throwaway NATS containers.

  scripts/events/bench_broker.py --out results/events/broker_sync.json [--repeats 5]

Publishes and consumes 400-byte messages with JetStream file storage for each combination of sync_interval and
retention, and measures the disk's own fsync time for comparison. This is where the split into a flushed and an
interval-flushed server in backend/roc/events/topology.py comes from.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import statistics
import subprocess
import uuid
from pathlib import Path

import nats
from clock import now
from measure_env import Journal, OtherLoad, check_disk, commit
from nats.js import api

IMAGE = "nats:2.14.11-alpine"
CASES = (("always", "interest"), ("always", "limits"), ("1s", "interest"), ("1s", "limits"))
N = {"always": 2000, "1s": 20000}


def docker(*a: str) -> str:
    return subprocess.run(["docker", *a], check=True, capture_output=True, text=True).stdout.strip()


async def one(sync: str, retention: str) -> dict:
    name, n = f"roc-bench-{uuid.uuid4().hex[:8]}", N[sync]
    conf = f'jetstream {{ store_dir: "/data", sync_interval: {sync} }}\n'
    docker("run", "-d", "--rm", "--name", name, "--cpus", "1", "-v", "/data", "-p", "127.0.0.1::4222", "--entrypoint", "sh", IMAGE,
           "-c", f"printf '%s' '{conf}' > /tmp/n.conf && exec nats-server -c /tmp/n.conf")  # fmt: skip
    try:
        port = docker("port", name, "4222").splitlines()[0].rsplit(":", 1)[1]
        nc = await nats.connect(
            f"nats://127.0.0.1:{port}", connect_timeout=2, max_reconnect_attempts=20, reconnect_time_wait=0.25
        )
        js = nc.jetstream(timeout=30)
        await js.add_stream(api.StreamConfig(name="B", subjects=["b"], retention=retention, storage="file"))
        await js.add_consumer("B", api.ConsumerConfig(durable_name="c", ack_policy="explicit", max_ack_pending=2000))
        body, gate = os.urandom(400), asyncio.Semaphore(200)

        async def pub():
            async with gate:
                await js.publish("b", body)

        t = now()
        await asyncio.gather(*(pub() for _ in range(n)))
        published = n / (now() - t)
        sub = await js.pull_subscribe_bind("c", stream="B")
        t, got = now(), 0
        while got < n:
            for m in await sub.fetch(min(200, n - got), timeout=10):
                await m.ack()
                got += 1
        while (await js.consumer_info("B", "c")).num_ack_pending:
            await asyncio.sleep(0.005)
        consumed = n / (now() - t)
        await nc.close()
        return {"publish_per_s": published, "consume_per_s": consumed}
    finally:
        docker("rm", "-f", "-v", name)


def fsync_ms(directory: Path, n: int = 500) -> dict:
    f = directory / f".fsync-{uuid.uuid4().hex}"
    out = []
    with f.open("wb", buffering=0) as h:
        for _ in range(n):
            h.write(b"x" * 4096)
            t = now()
            os.fdatasync(h.fileno())
            out.append(1000 * (now() - t))
    f.unlink()
    out.sort()
    return {"n": n, "p50_ms": round(out[n // 2], 2), "p99_ms": round(out[int(n * 0.99)], 2)}


async def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--repeats", type=int, default=5)
    p.add_argument("--journal", type=Path, help="record every attempt here and resume from it")
    a = p.parse_args()
    a.out.parent.mkdir(parents=True, exist_ok=True)
    journal = Journal(a.journal, {"repeats": a.repeats})
    res = {
        "image": IMAGE,
        **commit(),
        "message_bytes": 400,
        "publishes_in_flight": 200,
        "repeats": a.repeats,
        "fdatasync_4k": fsync_ms(a.out.parent),
        "cases": [],
    }
    for sync, retention in CASES:
        runs, aside = [], []
        for i in range(a.repeats):
            trial = f"{sync}/{retention}/{i + 1}"
            while (r := journal.final(trial)) is None:
                check_disk()
                journal.started(trial)
                other = OtherLoad()
                try:
                    r = await one(sync, retention)
                except Exception as e:
                    journal.error(trial, e)
                    raise
                r["other_load"] = other.result()
                if not journal.ended(trial, r):
                    print(f"repeating: {journal.set_aside(trial)[-1]['reason']}", flush=True)
            aside += journal.set_aside(trial)
            runs.append(r)
        row = {"sync_interval": sync, "retention": retention, "runs": runs, "disturbed_and_repeated": aside}
        for k in ("publish_per_s", "consume_per_s"):
            xs = [r[k] for r in runs]
            row[k] = {"median": round(statistics.median(xs)), "min": round(min(xs)), "max": round(max(xs))}
        res["cases"].append(row)
        print({k: v for k, v in row.items() if k != "runs"}, flush=True)
    res["session"] = journal.summary()
    a.out.write_text(json.dumps(res, indent=1) + "\n")


if __name__ == "__main__":
    asyncio.run(main())
