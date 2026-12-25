#!/usr/bin/env python3
"""Throughput and end-to-end latency against offered load, on the running compose stack.

  scripts/events/bench_load.py --out results/events/load.json [--repeats 3] [--only telemetry|missions]

Open loop: every request has a scheduled time and is sent then, whatever happened to the earlier ones. Latency
counts from the scheduled time, so waiting caused by a slow system is included. The end of the measurement is
the commit timestamp PostgreSQL recorded for the transaction that contains the effect, converted to this script's
clock (clock.py). PostgreSQL takes it just before it flushes the commit record, so that last flush is not included.

  telemetry  readings/s in requests of 10, from 100 robots. Reading scheduled -> robot state committed by alerts.
  missions   create and assign commands over REST, then progress reports, all at the same rate. The rate and the
             sustained load are those of the progress reports, three per mission.
             command      scheduled -> HTTP answer
             progress     scheduled -> mission change committed by dispatch (ingest, broker, dispatch)
             full path    scheduled -> that change committed by alerts (plus outbox, broker, alerts)

A step is sustained when at least 97% of the events due in it were committed by the end of the step. For each
step the CPU time and CPU-quota throttling of every container are recorded; that is what names the bottleneck.
A separate thread flushes 4 KB to the same disk ten times a second and records how long it takes, so a latency tail
caused by the disk can be told from one caused by the services.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import platform
import statistics
import sys
import threading
import time
import uuid
from pathlib import Path

import raw
from clock import WallClock, now
from httpc import Client, NoAnswer
from measure_env import Journal, OtherLoad, check_disk, provenance
from stack import ALERTS, CONSUMERS, DISPATCH, INGEST, cid, consumer_state, get_json, login, query

SERVICES = ("ingest", "dispatch", "alerts", "console", "nats-core", "nats-telemetry", "dispatch-db", "alerts-db")
BATCH, ROBOTS = 10, 100
SUSTAINED = 0.97


class CpuMeter:
    """cgroup v2 CPU time of each container."""

    def __init__(self):
        self.path = {}
        for s in SERVICES:
            full = cid(s)
            hits = [
                p
                for p in (f"/sys/fs/cgroup/system.slice/docker-{full}.scope", f"/sys/fs/cgroup/docker/{full}")
                if os.path.exists(p)
            ]
            if hits:
                self.path[s] = hits[0]

    def read(self) -> dict[str, dict[str, int]]:
        out = {}
        for s, p in self.path.items():
            st = dict(x.split() for x in Path(p, "cpu.stat").read_text().splitlines())
            io = Path(p, "io.stat").read_text().split() if Path(p, "io.stat").exists() else []
            writes = sum(int(x[5:]) for x in io if x.startswith("wios="))
            out[s] = {"usage": int(st["usage_usec"]), "throttled": int(st.get("throttled_usec", 0)), "writes": writes}
        return out

    @staticmethod
    def diff(a: dict, b: dict, seconds: float) -> dict[str, dict]:
        return {
            s: {
                "cpu_pct": round((b[s]["usage"] - a[s]["usage"]) / seconds / 1e4, 1),
                "throttled_pct": round((b[s]["throttled"] - a[s]["throttled"]) / seconds / 1e4, 1),
                "disk_writes_per_s": round((b[s]["writes"] - a[s]["writes"]) / seconds, 1),
            }
            for s in b
            if s in a
        }


class DiskProbe(threading.Thread):
    def __init__(self, path: Path):
        super().__init__(daemon=True)
        path.parent.mkdir(parents=True, exist_ok=True)
        self.f = path.open("wb", buffering=0)
        self.rows: list[tuple[float, float]] = []

    def run(self) -> None:
        while True:
            t = now()
            self.f.seek(0)
            self.f.write(b"x" * 4096)
            os.fdatasync(self.f.fileno())
            self.rows.append((t, now() - t))
            time.sleep(0.1)

    def since(self, t0: float) -> dict:
        d = [x for t, x in self.rows if t >= t0]
        return {**raw.pct(d), "over_100ms": sum(x > 0.1 for x in d)}


async def open_loop(n: int, per_s: float, send) -> tuple[float, list[float]]:
    """Call send(i, scheduled time) for i in 0..n-1 at a fixed rate. Returns start and how late each send began."""
    late, tasks = [], []
    t0 = now() + 0.05
    for i in range(n):
        due = i / per_s
        delay = t0 + due - now()
        if delay > 0:
            await asyncio.sleep(delay)
        late.append(now() - t0 - due)
        tasks.append(asyncio.create_task(send(i, t0 + due)))
    await asyncio.gather(*tasks)
    return t0, late


async def drained(timeout: float = 240.0) -> float:
    """Seconds until nothing is queued any more."""
    t0 = now()
    while now() - t0 < timeout:
        st = await asyncio.to_thread(consumer_state)
        if len([c for c in CONSUMERS if c in st]) == 4 and all(st[c]["lag"] == 0 for c in CONSUMERS):
            pend = sum(
                query(d, "SELECT count(*) AS n FROM outbox WHERE published_at IS NULL")[0]["n"]
                for d in ("dispatch", "alerts")
            )
            if pend == 0:
                return now() - t0
        await asyncio.sleep(0.2)
    raise RuntimeError("the backlog did not drain")


async def telemetry_step(rate: float, seconds: float, gw: dict, cpu: CpuMeter, wall: WallClock) -> dict:
    run = f"b{uuid.uuid4().hex[:7]}"
    client, answered, refused, due_at = Client(INGEST, timeout=30), [], [], {}
    seqs = [0] * ROBOTS
    n = int(rate * seconds / BATCH)

    async def send(i: int, due: float) -> None:
        readings = []
        for k in range(BATCH):
            r = (i * BATCH + k) % ROBOTS
            seqs[r] += 1
            cid = uuid.uuid4().hex
            due_at[f"{run}-{r:03d}.{cid}"] = due
            readings.append(
                {"event_id": cid, "robot_id": f"{run}-{r:03d}", "seq": seqs[r], "stamp": time.time(), "lat": 42.34,
                 "lon": -71.09, "battery_pct": 80.0, "status": "OK", "mission_id": None}
            )  # fmt: skip
        try:
            status, _, _ = await client.request("POST", "/v1/telemetry", {"readings": readings}, gw)
        except NoAnswer:
            status = 0
        (answered if status == 202 else refused).append((due, now() - due, status))

    a = cpu.read()
    started = now()
    w0, late = await open_loop(n, rate / BATCH, send)
    end = w0 + seconds
    await asyncio.sleep(max(0.0, end - now()))
    usage = CpuMeter.diff(a, cpu.read(), now() - started)
    drain = await drained()
    client.close()
    rows = query(
        "alerts",
        "SELECT event_id AS id, extract(epoch FROM pg_xact_commit_timestamp(xmin))::float8 AS c FROM inbox "
        f"WHERE consumer = 'alerts-telemetry' AND event_id LIKE '{run}-%'",
    )
    accepted = BATCH * len(answered)
    if not refused and len(rows) != accepted:
        raise RuntimeError(f"{accepted} readings accepted, {len(rows)} effects")
    done = {r["id"]: wall.raw(r["c"]) for r in rows}
    in_time = sum(c <= end for c in done.values())
    return {
        "offered_per_s": rate,
        "seconds": seconds,
        "requests": n,
        "refused_requests": len(refused),
        "accepted": accepted,
        "effects": len(rows),
        "committed_per_s": round(in_time / seconds, 1),
        "sustained": in_time >= SUSTAINED * n * BATCH,
        "end_to_end": raw.pct([c - due_at[i] for i, c in done.items()]),
        "http": raw.pct([x[1] for x in answered]),
        "drain_s": round(drain, 2),
        "send_lateness_p99_ms": raw.pct(late)["p99_ms"],
        "containers": usage,
        "events": [(round((due_at[i] - w0) * 1e5), round((c - due_at[i]) * 1e5)) for i, c in done.items()],
    }


async def missions_step(rate: float, seconds: float, gw: dict, op: dict, cpu: CpuMeter, wall: WallClock) -> dict:
    """n missions: n creates, n assigns, then 3n progress reports, all at the same rate. The measurement covers the
    progress reports, which take `seconds`."""
    run = f"b{uuid.uuid4().hex[:7]}"
    ingest, dispatch = Client(INGEST, timeout=30), Client(DISPATCH, timeout=30)
    n = round(rate * seconds / 3)
    ids: list[str] = [""] * n
    commands: list[float] = []
    retries = 0

    async def until_answered(client, path, body, headers):
        nonlocal retries
        while True:
            try:
                status, _, j = await client.request("POST", path, body, headers)
                if status not in (429, 503):
                    return status, j
            except NoAnswer:
                pass
            retries += 1
            await asyncio.sleep(0.2)

    async def create(i, due):
        status, j = await until_answered(
            dispatch,
            "/v1/missions",
            {"pickup": "pit-1", "dropoff": "crusher-1"},
            {**op, "Idempotency-Key": uuid.uuid4().hex},
        )
        assert status == 201, (status, j)
        ids[i] = j["mission_id"]
        commands.append(now() - due)

    async def assign(i, due):
        status, j = await until_answered(
            dispatch, f"/v1/missions/{ids[i]}/assign", {"robot_id": f"{run}-{i:05d}"}, {**op, "If-Match": '"1"'}
        )
        assert status == 200, (status, j)
        commands.append(now() - due)

    due_at: dict[tuple[str, str], float] = {}

    async def report(i, due):
        phase = ("EN_ROUTE", "LOADED", "COMPLETED")[i // n]
        due_at[ids[i % n], phase] = due
        p = {
            "event_id": uuid.uuid4().hex,
            "robot_id": f"{run}-{i % n:05d}",
            "mission_id": ids[i % n],
            "phase": phase,
            "stamp": time.time(),
        }
        status, j = await until_answered(ingest, "/v1/progress", p, gw)
        assert status == 202, (status, j)

    await open_loop(n, rate, create)
    await open_loop(n, rate, assign)
    await drained()
    a = cpu.read()
    started = now()
    w0, late = await open_loop(3 * n, rate, report)
    end = w0 + 3 * n / rate
    await asyncio.sleep(max(0.0, end - now()))
    usage = CpuMeter.diff(a, cpu.read(), now() - started)
    drain = await drained()
    ingest.close()
    dispatch.close()
    commit = "extract(epoch FROM pg_xact_commit_timestamp(xmin))::float8 AS c"
    at_dispatch = {
        (r["mission_id"], r["state"]): wall.raw(r["c"])
        for r in query(
            "dispatch", f"SELECT mission_id, state, {commit} FROM mission_history WHERE robot_id LIKE '{run}-%'"
        )
    }
    at_alerts = {
        (r["mission_id"], r["state"]): wall.raw(r["c"])
        for r in query(
            "alerts", f"SELECT mission_id, state, {commit} FROM robot_timeline WHERE robot_id LIKE '{run}-%'"
        )
    }
    if not set(due_at) <= set(at_dispatch) or not set(due_at) <= set(at_alerts):
        raise RuntimeError("some progress events had no effect")
    in_time = sum(at_alerts[k] <= end for k in due_at)
    return {
        "offered_per_s": rate,
        "missions": n,
        "progress_events": 3 * n,
        "retried_requests": retries,
        "committed_per_s": round(in_time * rate / (3 * n), 1),
        "sustained": in_time >= SUSTAINED * 3 * n,
        "command": raw.pct(commands),
        "progress": raw.pct([at_dispatch[k] - t for k, t in due_at.items()]),
        "full_path": raw.pct([at_alerts[k] - t for k, t in due_at.items()]),
        "drain_s": round(drain, 2),
        "send_lateness_p99_ms": raw.pct(late)["p99_ms"],
        "containers": usage,
        "events": [
            (round((t - w0) * 1e5), round((at_dispatch[k] - t) * 1e5), round((at_alerts[k] - t) * 1e5))
            for k, t in due_at.items()
        ],
    }


def spread(xs: list[float]) -> dict:
    return {"median": round(statistics.median(xs), 1), "min": round(min(xs), 1), "max": round(max(xs), 1)}


def save_events(keep: tuple[Path, str], name: str, rate: float, r: dict, events: list) -> None:
    raw.save(
        keep[0] / f"{Path(keep[1]).stem}_{name}_{rate:g}.json.xz",
        {
            "results": keep[1],
            "path": name,
            "rate": rate,
            "seconds": 3 * r["missions"] / rate if name == "missions" else r["seconds"],
            "latencies": ("end_to_end",) if name == "telemetry" else ("progress", "full_path"),
            "events": sorted(events),
        },
    )


async def ramp(
    wall: WallClock,
    name: str,
    rates: list[float],
    repeats: int,
    step,
    keys: tuple[str, ...],
    keep: tuple[Path, str] | None,
    journal: Journal,
) -> dict:
    """Raise the rate until a step is not sustained in any repeat, then do one more to see the plateau."""
    out, over = [], 0
    disk = DiskProbe(Path(".run/flush_probe"))
    disk.start()
    for rate in rates:
        runs, aside = [], []
        for i in range(repeats):
            trial = f"{name}/{rate:g}/{i + 1}"
            while (r := journal.final(trial)) is None:
                check_disk()
                journal.started(trial)
                await asyncio.sleep(2)
                other, t0 = OtherLoad(), now()
                try:
                    r = await step(rate)
                except Exception as e:
                    journal.error(trial, e)
                    raise
                r["other_load"], events = other.result(), r.pop("events")
                r["wall_clock_steps_ms"] = [round(1000 * x) for t, x in wall.steps if t >= t0]
                if wall.went_back(t0):  # commit stamps are ambiguous
                    r["other_load"].update(disturbed=True, wall_clock_went_back=True)
                wall.forget()
                r["disk_flush"] = disk.since(t0)
                if keep and i == 0:
                    save_events(keep, name, rate, r, events)
                if not journal.ended(trial, r):
                    print(f"repeating: {journal.set_aside(trial)[-1]['reason']}", flush=True)
            aside += journal.set_aside(trial)
            runs.append(r)
            print(
                f"{name} {rate:>6g}/s -> {r['committed_per_s']:>7g}/s "
                + " ".join(f"{k} p50 {r[k]['p50_ms']} p99 {r[k]['p99_ms']}" for k in keys)
                + f" ms, late {r['send_lateness_p99_ms']} ms "
                + f"disk max {r['disk_flush']['max_ms']} ms "
                + " ".join(f"{s}={u['cpu_pct']:.0f}%" for s, u in r["containers"].items() if u["cpu_pct"] > 25),
                flush=True,
            )
        s = {
            "offered_per_s": rate,
            "sustained_runs": sum(r["sustained"] for r in runs),
            "runs": repeats,
            "committed_per_s": spread([r["committed_per_s"] for r in runs]),
            **{k: {q: spread([r[k][q] for r in runs]) for q in ("p50_ms", "p99_ms")} for k in keys},
            "repeated_requests": spread([r.get("retried_requests", r.get("refused_requests")) for r in runs]),
            "disk_flush_max_ms": spread([r["disk_flush"]["max_ms"] for r in runs]),
            "containers": {
                c: {m: spread([r["containers"][c][m] for r in runs]) for m in runs[0]["containers"][c]}
                for c in runs[0]["containers"]
            },
            "raw": runs,
            "disturbed_and_repeated": aside,
        }
        out.append(s)
        over += s["sustained_runs"] == 0
        if over == 2:
            break
    return {"steps": out}


async def main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--repeats", type=int, default=3)
    p.add_argument("--seconds", type=float, default=15)
    p.add_argument("--only", choices=("telemetry", "missions"))
    p.add_argument("--telemetry-rates", default="100,250,500,750,1000,1250,1500,2000,3000,4000")
    p.add_argument("--mission-rates", default="10,25,50,75,100,150,200,300,400,600")
    p.add_argument(
        "--raw", type=Path, help="keep every event's latency in the first trial of each step, in this directory"
    )
    p.add_argument("--raw-for", default="load.json", help="the result file the raw data belongs to")
    p.add_argument("--journal", type=Path, help="record every attempt here and resume from it")
    a = p.parse_args()
    plan = {k: str(v) for k, v in vars(a).items() if k != "journal"}
    journal = Journal(a.journal, plan)
    keep = (a.raw, a.raw_for) if a.raw else None
    for base in (INGEST, DISPATCH, ALERTS):
        get_json(f"{base}/readyz")
    gw, op, cpu, wall = login("gateway"), login("operator"), CpuMeter(), WallClock()
    monitors = {
        b: get_json(f"http://127.0.0.1:{p}/varz")["jetstream"]["config"]
        for b, p in (("core", 18222), ("telemetry", 18223))
    }
    out = {
        "setup": {
            **provenance(),
            "host_cpus": os.cpu_count(),
            "kernel": platform.release(),
            "load_avg_before": round(os.getloadavg()[0], 2),
            "cpu_limit_per_container": 1.0,
            "seconds_per_step": a.seconds,
            "robots": ROBOTS,
            "readings_per_request": BATCH,
            "broker_sync": {
                k: "always" if v.get("sync_always") else f"{v.get('sync_interval', 0) / 1e9:g}s"
                for k, v in monitors.items()
            },
        }
    }
    if a.only != "missions":
        rates = [float(x) for x in a.telemetry_rates.split(",")]
        out["telemetry"] = await ramp(
            wall,
            "telemetry",
            rates,
            a.repeats,
            lambda r: telemetry_step(r, a.seconds, gw, cpu, wall),
            ("end_to_end", "http"),
            keep,
            journal,
        )
    if a.only != "telemetry":
        rates = [float(x) for x in a.mission_rates.split(",")]
        out["missions"] = await ramp(
            wall,
            "missions",
            rates,
            a.repeats,
            lambda r: missions_step(r, a.seconds, gw, op, cpu, wall),
            ("command", "progress", "full_path"),
            keep,
            journal,
        )
    out["setup"]["session"] = journal.summary()
    a.out.parent.mkdir(parents=True, exist_ok=True)
    a.out.write_text(json.dumps(out, indent=1) + "\n")


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
