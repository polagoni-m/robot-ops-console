#!/usr/bin/env python3
"""Fault injection against the running compose stack.

  scripts/events/chaos.py --trials 5 --out results/events/chaos.json [--only a,b] [--seconds 14]

Each trial starts the load generator (a separate process with its own ledger), injects one fault while
events are flowing, removes it, waits for the backlog to drain and runs check.py against the ledger.

  recovery_s  from removing the fault until the affected part does useful work again: a consumer's
              acknowledged position moves, or ingest accepts a reading
  drain_s     from removing the fault until, after recovery, every consumer stays within its own pre-fault
              lag for a full second. The load keeps running meanwhile. Then the run ends, everything must
              drain to zero, and the outboxes must be empty.
"""

from __future__ import annotations

import argparse
import json
import platform
import random
import statistics
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path

import raw
from check import MISFITS, read_lines
from clock import now
from measure_env import Journal, OtherLoad, check_disk, provenance
from stack import (
    ALERTS,
    COMPOSE,
    CONSOLE,
    CONSUMERS,
    DISPATCH,
    INGEST,
    ROOT,
    cid,
    consumer_state,
    dlq_tool,
    get_json,
    psql,
    query,
    sh,
)

HERE = Path(__file__).resolve().parent
WORK = ROOT / ".run/chaos"
NETEM_IMAGE = "roc-events/netem:local"
RESTARTS = 5


class Sampler(threading.Thread):
    """Consumer lag every 50 ms from the brokers' own monitoring endpoints."""

    def __init__(self):
        super().__init__(daemon=True)
        self.rows: list[tuple[float, dict]] = []
        self.stop = False

    def run(self) -> None:
        while not self.stop:
            t = now()
            try:
                self.rows.append((t, consumer_state(timeout=0.5)))
            except (OSError, ValueError, KeyError):
                pass
            time.sleep(max(0.0, 0.05 - (now() - t)))

    def lag(self, row: dict) -> int:
        return sum(row[c]["lag"] for c in CONSUMERS if c in row)


def outbox_pending() -> int:
    n = 0
    for base in (DISPATCH, ALERTS):
        with urllib.request.urlopen(f"{base}/metrics", timeout=1) as r:
            for line in r.read().decode().splitlines():
                if line.startswith("roc_events_outbox_pending "):
                    n += int(float(line.split()[1]))
    return n


# ---------------------------------------------------------------- faults
def kill(service: str) -> None:
    sh("docker", "kill", "-s", "KILL", cid(service))


def start(service: str) -> None:
    sh("docker", "start", cid(service))


def broker_iface(service: str, network: str) -> tuple[str, str]:
    c = cid(service)
    nets = json.loads(sh("docker", "inspect", c, "--format", "{{json .NetworkSettings.Networks}}"))
    ip = next(v["IPAddress"] for k, v in nets.items() if k.endswith(f"_{network}"))
    lines = sh(
        "docker", "run", "--rm", "--network", f"container:{c}", NETEM_IMAGE, "ip", "-o", "-4", "addr"
    ).splitlines()
    return c, next(x.split()[1] for x in lines if f" {ip}/" in x)


def netem(service: str, network: str, *args: str) -> tuple[str, str]:
    """Shape what the service sends to the broker. Its database and HTTP traffic use other interfaces."""
    c, dev = broker_iface(service, network)
    tc = ["docker", "run", "--rm", "--network", f"container:{c}", "--cap-add", "NET_ADMIN", NETEM_IMAGE, "tc", "qdisc"]
    sh(*tc, "replace", "dev", dev, "root", "netem", *args)
    return c, dev


def netem_clear(where: tuple[str, str]) -> None:
    c, dev = where
    sh(
        "docker",
        "run",
        "--rm",
        "--network",
        f"container:{c}",
        "--cap-add",
        "NET_ADMIN",
        NETEM_IMAGE,
        "tc",
        "qdisc",
        "del",
        "dev",
        dev,
        "root",
    )


SLOW_SQL = """
CREATE OR REPLACE FUNCTION injected_delay() RETURNS trigger LANGUAGE plpgsql AS
$$ BEGIN PERFORM pg_sleep(0.02); RETURN NEW; END $$;
CREATE TRIGGER injected_delay BEFORE UPDATE ON robot_state FOR EACH ROW EXECUTE FUNCTION injected_delay();
"""
# The next event of the robot, whatever it is: the lock keeps the position from moving while the trigger goes in.
POISON_SQL = """
BEGIN;
LOCK TABLE robot_timeline IN SHARE ROW EXCLUSIVE MODE;
DO $do$ BEGIN EXECUTE format($f$
  CREATE OR REPLACE FUNCTION injected_poison() RETURNS trigger LANGUAGE plpgsql AS
  $$ BEGIN IF NEW.robot_id = '{robot}' AND NEW.robot_seq = %s THEN RAISE EXCEPTION 'injected poison'; END IF; RETURN NEW; END $$
$f$, (SELECT max(robot_seq) + 1 FROM robot_timeline WHERE robot_id = '{robot}')); END $do$;
CREATE TRIGGER injected_poison BEFORE INSERT ON robot_timeline FOR EACH ROW EXECUTE FUNCTION injected_poison();
SELECT max(robot_seq) + 1 FROM robot_timeline WHERE robot_id = '{robot}';
COMMIT;
"""


class Trial:
    down_s = 3.0
    affected: tuple[str, ...] = CONSUMERS  # consumers whose progress counts as recovery
    via_ingest = False
    heal_ends_fault = False  # heal() itself disturbs the service, so the clock starts when it returns

    def __init__(self, run: str):
        self.run = run
        self.notes: dict = {}

    def inject(self) -> None: ...

    def heal(self) -> None: ...


def kill_trial(service: str, affected: tuple[str, ...] = (), via_ingest: bool = False) -> type[Trial]:
    class T(Trial):
        def inject(self):
            kill(service)

        def heal(self):
            start(service)

    T.affected, T.via_ingest = affected or CONSUMERS, via_ingest
    T.__doc__ = f"SIGKILL {service} while events flow, start it again {Trial.down_s:g} s later"
    return T


def net_trial(service: str, network: str, affected=(), via_ingest=False, partition=False) -> type[Trial]:
    class T(Trial):
        down_s = 8.0

        def inject(self):
            self.where = netem(
                service, network, *(["loss", "100%"] if partition else ["delay", "100ms", "20ms", "loss", "5%"])
            )

        def heal(self):
            netem_clear(self.where)

    T.affected, T.via_ingest = affected or CONSUMERS, via_ingest
    what = "partition (100% loss)" if partition else "100 ms ±20 ms delay and 5% loss"
    T.__doc__ = f"{what} on {service} -> {network} broker for {T.down_s:g} s"
    return T


class SlowConsumer(Trial):
    """every robot-state write takes 20 ms longer for 8 s (trigger in the alerts database)"""

    down_s = 8.0
    affected = ("alerts-telemetry",)

    def inject(self):
        psql("alerts", SLOW_SQL)

    def heal(self):
        psql("alerts", "DROP TRIGGER injected_delay ON robot_state")


class Poison(Trial):
    """one mission event of one robot cannot be stored; it is dead-lettered, then replayed after the cause is fixed"""

    down_s = 8.0
    affected = ("alerts-missions",)
    heal_ends_fault = True

    def inject(self):
        rows = query(
            "alerts",
            f"SELECT robot_id FROM robot_timeline WHERE robot_id LIKE '{self.run}-%' GROUP BY 1",
        )
        busy = {
            r["robot_id"]
            for r in query("alerts", "SELECT robot_id FROM alerts WHERE rule = 'ROBOT_FAULT' AND state = 'OPEN'")
        }
        r = min((r for r in rows if r["robot_id"] not in busy), key=lambda r: r["robot_id"])
        self.robot = r["robot_id"]
        self.seq = int(psql("alerts", POISON_SQL.format(robot=self.robot)))
        self.garbage()

    def garbage(self):
        """Bytes that are no event at all, straight to the broker."""
        code = (
            "import asyncio\nfrom roc.events.broker import Broker\nfrom roc.events.config import EventSettings\n"
            "async def m():\n b = Broker(EventSettings(), 'chaos'); await b.connect()\n"
            f" await b.publish('fleet.progress.v1.{self.run}-x', b'{{not an event of {self.run}-x', msg_id='{self.run}-garbage')\n"
            " await b.close()\nasyncio.run(m())"
        )
        sh(*COMPOSE, "run", "--rm", "-T", "--no-deps", "topology", "python", "-c", code)

    def heal(self):
        applied = query("alerts", f"SELECT max(robot_seq) AS s FROM robot_timeline WHERE robot_id = '{self.robot}'")[0][
            "s"
        ]
        held = query("alerts", f"SELECT count(*) AS n FROM holdback WHERE key = '{self.robot}'")[0]["n"]
        others = query("alerts", f"SELECT count(DISTINCT key) AS n FROM holdback WHERE key <> '{self.robot}'")[0]["n"]
        blocked = [x for x in get_metrics(ALERTS) if x.startswith("roc_events_holdback_blocked_keys")]
        letters = [json.loads(x) for x in dlq_tool("list").splitlines()]
        mine = [x for x in letters if self.run in x["data"] and not x["reason"].startswith(tuple(MISFITS.values()))]
        self.notes = {
            "applied_up_to": applied,
            "poison_seq": self.seq,
            "held_behind_it": held,
            "other_robots_held": others,
            "dead_letters": len(mine),
            "blocked_metric": float(blocked[0].rsplit(" ", 1)[1]),
        }
        assert applied == self.seq - 1 and others == 0 and len(mine) == 2, self.notes
        psql("alerts", "DROP TRIGGER injected_poison ON robot_timeline")
        for x in mine:
            verb = "replay" if "injected poison" in x["reason"] else "discard"
            dlq_tool(verb, "--stream", x["stream"], "--seq", str(x["seq"]))


def restart_db_trial(name: str, affected: tuple[str, ...]) -> type[Trial]:
    class T(Trial):
        down_s = 0.0
        heal_ends_fault = True

        def restart(self):
            sh("docker", "restart", cid(f"{name}-db"))

        def inject(self):
            for _ in range(RESTARTS - 1):
                self.restart()
                time.sleep(1.2)

        def heal(self):
            self.restart()

    T.affected = affected
    T.__doc__ = f"{RESTARTS} ordinary restarts of {name}-db (docker restart), 1.2 s apart"
    return T


CUT_SQL = """
DO $$ DECLARE n int := 0; k int; ending timestamptz := clock_timestamp() + interval '8 s'; BEGIN
  WHILE clock_timestamp() < ending LOOP
    PERFORM pg_stat_clear_snapshot();
    SELECT count(pg_terminate_backend(pid)) INTO k FROM pg_stat_activity
      WHERE datname = current_database() AND pid <> pg_backend_pid() AND backend_type = 'client backend';
    n := n + k;
    PERFORM pg_sleep(0.05);
  END LOOP;
  PERFORM set_config('chaos.cut', n::text, false);
END $$;
SELECT current_setting('chaos.cut');
"""


def cut_sessions_trial(name: str, affected: tuple[str, ...]) -> type[Trial]:
    class T(Trial):
        down_s = 0.0

        def inject(self):
            self.notes = {"sessions_cut": int(psql(name, CUT_SQL))}

    T.affected = affected
    T.__doc__ = f"every session of {name} on its database is ended every 50 ms, for 8 s"
    return T


class DuplicatedAndReordered(Trial):
    """alerts is stopped, its whole backlog is replaced by a shuffled copy with 50% duplicates, alerts starts"""

    affected = ("alerts-telemetry", "alerts-missions")
    after_load = True
    heal_ends_fault = True

    def inject(self):
        sh("docker", "stop", cid("alerts"))

    def heal(self):
        self.notes = shuffle_backlog(random.Random(self.run))
        start("alerts")


SHUFFLE = """
import asyncio, json, random, sys, uuid
from roc.events.broker import Brokers
from roc.events.config import EventSettings
from roc.events.topology import CONSUMERS, STREAMS
async def main():
    rng = random.Random(int(sys.argv[1])); bs = Brokers(EventSettings(), "chaos"); await bs.connect(); out = {}
    for durable in ("alerts-telemetry", "alerts-missions"):
        spec = CONSUMERS[durable]; b = bs[STREAMS[spec.stream].tier]
        info = await b.js.consumer_info(spec.stream, durable); st = (await b.js.stream_info(spec.stream)).state
        backlog = []
        for seq in range(info.ack_floor.stream_seq + 1, st.last_seq + 1):
            try: m = await b.js.get_msg(spec.stream, seq)
            except Exception: continue
            if not m.subject.endswith(".pool"): backlog.append((seq, m))
        copies = backlog + rng.sample(backlog, len(backlog) // 2); rng.shuffle(copies)
        for seq, _ in backlog: await b.js.delete_msg(spec.stream, seq)
        for k in range(0, len(copies), 100):
            await asyncio.gather(*(b.publish(m.subject, m.data, msg_id=uuid.uuid4().hex,
                trace={k: v for k, v in (m.headers or {}).items() if k == "traceparent"}) for _, m in copies[k:k+100]))
        out[durable] = {"events": len(backlog), "delivered": len(copies)}
    await bs.close(); print(json.dumps(out))
asyncio.run(main())
"""


def shuffle_backlog(rng: random.Random) -> dict:
    out = sh(
        *COMPOSE, "run", "--rm", "-T", "--no-deps", "topology", "python", "-c", SHUFFLE, str(rng.randrange(1 << 30))
    )
    return json.loads(out.splitlines()[-1])


def get_metrics(base: str) -> list[str]:
    with urllib.request.urlopen(f"{base}/metrics", timeout=3) as r:
        return [x for x in r.read().decode().splitlines() if not x.startswith("#")]


A, D = ("alerts-telemetry", "alerts-missions"), ("dispatch-progress",)
SCENARIOS: dict[str, type[Trial]] = {
    "kill_ingest": kill_trial("ingest", via_ingest=True),
    "kill_dispatch": kill_trial("dispatch", D),
    "kill_alerts": kill_trial("alerts", A),
    "kill_console": kill_trial("console"),
    "kill_core_broker": kill_trial("nats-core", ("dispatch-progress", "alerts-missions")),
    "kill_telemetry_broker": kill_trial("nats-telemetry", ("alerts-telemetry",)),
    "kill_dispatch_db": kill_trial("dispatch-db", D),
    "kill_alerts_db": kill_trial("alerts-db", A),
    "restart_dispatch_db": restart_db_trial("dispatch", D),
    "restart_alerts_db": restart_db_trial("alerts", A),
    "cut_sessions_dispatch": cut_sessions_trial("dispatch", D),
    "cut_sessions_alerts": cut_sessions_trial("alerts", A),
    "delay_loss_dispatch": net_trial("dispatch", "core", D),
    "delay_loss_alerts": net_trial("alerts", "telemetry", ("alerts-telemetry",)),
    "partition_ingest": net_trial("ingest", "telemetry", via_ingest=True, partition=True),
    "partition_dispatch": net_trial("dispatch", "core", D, partition=True),
    "partition_alerts": net_trial("alerts", "core", ("alerts-missions",), partition=True),
    "duplicated_and_reordered": DuplicatedAndReordered,
    "poison_event": Poison,
    "slow_consumer": SlowConsumer,
}


def loops() -> dict[str, dict]:
    """Liveness, unexpected ends of background loops, and restarts of the container by Docker (after the watchdog)."""
    out = {}
    for name, base in (("ingest", INGEST), ("dispatch", DISPATCH), ("alerts", ALERTS), ("console", CONSOLE)):
        try:
            live = "ok" in get_json(f"{base}/healthz")
        except urllib.error.HTTPError:
            live = False
        crashes = [x for x in get_metrics(base) if x.startswith("roc_events_loop_crashes_total")]
        out[name] = {
            "live": live,
            "loop_crashes": sum(int(float(x.rsplit(" ", 1)[1])) for x in crashes),
            "restarts": int(sh("docker", "inspect", "-f", "{{.RestartCount}}", cid(name))),
        }
    return out


def run_trial(name: str, seconds: float, vehicles: int, seed: int, keep: Path | None = None) -> dict:
    run = f"c{uuid.uuid4().hex[:7]}"
    ledger = WORK / f"{run}.jsonl"
    WORK.mkdir(parents=True, exist_ok=True)
    trial = SCENARIOS[name](run)
    s = Sampler()
    s.start()
    before = {k: v["redelivered"] for k, v in consumer_state().items()}
    loops_before = loops()
    load = subprocess.Popen(
        [sys.executable, str(HERE / "loadgen.py"), "--run", run, "--ledger", str(ledger), "--seconds", str(seconds),
         "--vehicles", str(vehicles), "--seed", str(seed)],
    )  # fmt: skip
    try:
        time.sleep(4.0)
        steady = [r for _, r in s.rows[len(s.rows) // 2 :]]
        base = {c: max([r[c]["lag"] for r in steady if c in r] + [5]) for c in CONSUMERS}
        t_fault = now()
        trial.inject()
        if getattr(trial, "after_load", False):
            load.wait(120)
        else:
            time.sleep(trial.down_s)
        acked = {c: v["acked"] for _, row in s.rows for c, v in row.items()}  # last known, also with a broker down
        trial_heal_start = now()
        trial.heal()
        t_heal = now() if trial.heal_ends_fault else trial_heal_start
        if name.startswith("restart"):  # work done between the restarts is no recovery from the last one
            acked = {c: v["acked"] for t, row in s.rows if t < t_heal for c, v in row.items()}
        load.wait(180)
        assert load.returncode == 0, "load generator failed"
        drained = None
        deadline = now() + 120
        while now() < deadline:
            time.sleep(0.25)
            try:
                quiet = [r for t, r in s.rows if t > now() - 1.0]
                if len(quiet) > 5 and all(s.lag(r) == 0 for r in quiet) and outbox_pending() == 0:
                    drained = True
                    break
            except OSError:
                continue
        time.sleep(1.5)  # the console polls the streams
    finally:
        s.stop = True
        if name in ("poison_event", "slow_consumer"):  # also when the trial broke off half-way
            psql(
                "alerts",
                "DROP TRIGGER IF EXISTS injected_poison ON robot_timeline; DROP TRIGGER IF EXISTS injected_delay ON robot_state",
            )
        if load.poll() is None:
            load.kill()
    state = ledger.with_suffix(".state.json")
    chk = subprocess.run(
        [sys.executable, str(HERE / "check.py"), "--ledger", str(ledger), "--save-state", str(state)],
        capture_output=True, text=True,
    )  # fmt: skip
    if not chk.stdout:
        raise RuntimeError(chk.stderr[-2000:])
    res = json.loads(chk.stdout)
    rows = [(t, {c: [v["lag"], v["acked"]] for c, v in r.items() if c in CONSUMERS}) for t, r in s.rows if t >= t_fault]
    timing = {
        "affected": "ingest" if trial.via_ingest else trial.affected,
        "acked": acked,
        "base": base,
        "t_heal": t_heal,
    }
    lines = read_lines(ledger)
    recovery, drain = raw.recovery_and_drain(rows, lines, **timing)
    faulted = [s.lag(r) for t, r in s.rows if t >= t_fault]
    redelivered = {k: v["redelivered"] for k, v in consumer_state().items() if k in CONSUMERS}
    dup = sum(
        int(float(x.rsplit(" ", 1)[1]))
        for b in (DISPATCH, ALERTS)
        for x in get_metrics(b)
        if x.startswith("roc_events_consumed_total") and 'result="duplicate"' in x
    )
    health = loops()
    for k, h in health.items():
        for c in ("loop_crashes", "restarts"):  # counted since the service started, which may have been in this trial
            h[c] -= loops_before[k][c] if h[c] >= loops_before[k][c] else 0
    ok = res["ok"] and bool(drained) and all(h["live"] for h in health.values())
    if ok:
        if keep:
            observed = json.loads(state.read_text())
            raw.save(
                keep, {"scenario": name, "ledger": lines, "observed": observed, "recovery": {"rows": rows, **timing}}
            )
        ledger.unlink()
        state.unlink()
    return {
        "run": run,
        "ok": ok,
        "events_sent": res["events_sent"],
        "missions": res["missions"],
        "misfits": res["misfits"],
        "dead_letter_copies": res["dead_letter_copies"],
        "loops": health,
        "unanswered_requests": res["unanswered_requests"],
        "violations": res["violations"],
        "examples": res["examples"],
        "peak_backlog": max(faulted or [0]),
        "recovery_s": recovery,
        "drain_s": drain,
        "still_redelivering": {k: v - before.get(k, 0) for k, v in redelivered.items() if v - before.get(k, 0) > 0},
        "duplicates_seen_since_service_start": dup,
        "notes": trial.notes,
    }


def spread(xs: list) -> dict | None:
    xs = [x for x in xs if x is not None and x is not False]
    if not xs:
        return None
    return {"median": round(statistics.median(xs), 2), "min": round(min(xs), 2), "max": round(max(xs), 2), "n": len(xs)}


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--trials", type=int, default=1)
    p.add_argument("--only", default="")
    p.add_argument("--seconds", type=float, default=14)
    p.add_argument("--vehicles", type=int, default=20)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--raw", type=Path, help="keep the raw data of each scenario's first trial in this directory")
    p.add_argument("--journal", type=Path, help="record every attempt here and resume from it")
    a = p.parse_args()
    names = a.only.split(",") if a.only else list(SCENARIOS)
    sh(
        "docker",
        "build",
        "-q",
        "-t",
        NETEM_IMAGE,
        "-f",
        str(ROOT / "deploy/docker/netem.Dockerfile"),
        str(ROOT / "deploy/docker"),
    )
    get_json(f"{INGEST}/readyz")
    out = {
        "setup": {
            **provenance(),
            "vehicles": a.vehicles,
            "seconds": a.seconds,
            "kernel": platform.release(),
            "cpus_per_container": 1,
        },
        "scenarios": {},
    }
    bad = 0
    journal = Journal(a.journal, {"names": names, "trials": a.trials, "seconds": a.seconds, "vehicles": a.vehicles})
    for name in names:
        trials, aside = [], []
        for i in range(a.trials):
            t0, trial = now(), f"{name}/{i + 1}"
            while (r := journal.final(trial)) is None:
                check_disk()
                journal.started(trial)
                other, t0 = OtherLoad(), now()
                keep = a.raw / f"chaos_{name}.json.xz" if a.raw and i == 0 else None
                try:
                    r = run_trial(name, a.seconds, a.vehicles, 1000 + i, keep)
                except Exception as e:
                    journal.error(trial, e)
                    raise
                r["other_load"] = other.result()
                if not journal.ended(trial, r, r["ok"]):
                    print(f"repeating: {journal.set_aside(trial)[-1]['reason']}", flush=True)
            aside += journal.set_aside(trial)
            trials.append(r)
            bad += not r["ok"]
            print(
                f"{'ok  ' if r['ok'] else 'FAIL'} {name} {i + 1}/{a.trials} sent={r['events_sent']} peak={r['peak_backlog']} "
                f"recovery={r['recovery_s']} drain={r['drain_s']} "
                f"loop crashes={sum(h['loop_crashes'] for h in r['loops'].values())} ({now() - t0:.0f} s) {r['examples'] or ''}",
                flush=True,
            )
        out["scenarios"][name] = {
            "fault": SCENARIOS[name].__doc__,
            "trials": trials,
            "disturbed_and_repeated": aside,
            "passed": sum(t["ok"] for t in trials),
            "events_sent": sum(t["events_sent"] for t in trials),
            "lost": sum(t["violations"]["lost_events"] for t in trials),
            "duplicate_effects": sum(t["violations"]["duplicate_effects"] for t in trials),
            "order_errors": sum(t["violations"]["order_errors"] for t in trials),
            "recovery_s": spread([t["recovery_s"] for t in trials]),
            "drain_s": spread([t["drain_s"] for t in trials]),
            "peak_backlog": spread([t["peak_backlog"] for t in trials]),
        }
        out["setup"]["session"] = journal.summary()
        a.out.parent.mkdir(parents=True, exist_ok=True)
        a.out.write_text(json.dumps(out, indent=1) + "\n")
    print(f"{bad} of {len(names) * a.trials} trials failed")
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main())
