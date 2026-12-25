#!/usr/bin/env python3
"""Write every measured number in the documentation from results/events/*.json.

  scripts/events/report.py            update README.md and docs/EVENT_SERVICES.md
  scripts/events/report.py --check    exit 1 if a document differs from the result files (runs in CI)

A document marks where a value goes: <!--v:NAME-->...<!--/v--> . NAME is a key of values() below, or
json.FILE.PATH for one number in results/events/FILE.json, for example json.load.missions.steps.4.raw.2.drain_s.
"""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
RES = ROOT / "results/events"
DOCS = (ROOT / "README.md", ROOT / "docs/EVENT_SERVICES.md")
MARK = re.compile(r"(<!--v:([a-z0-9_.]+)-->)(.*?)(<!--/v-->)", re.S)


def load(name: str) -> dict:
    return json.loads((RES / name).read_text())


def table(head: list[str], rows: list[list]) -> str:
    lines = [
        "| " + " | ".join(head) + " |",
        "|" + "|".join("---" if i == 0 else "---:" for i in range(len(head))) + "|",
    ]
    return "\n" + "\n".join(lines + ["| " + " | ".join(str(c) for c in r) + " |" for r in rows]) + "\n"


def num(x: float) -> str:
    return (
        f"{x:,.0f}"
        if x >= 100
        else f"{x:.1f}".rstrip("0").rstrip(".")
        if x >= 10
        else f"{x:.2f}".rstrip("0").rstrip(".")
    )


def sp(s: dict | None, f=num) -> str:
    """median (min to max)"""
    return "-" if not s else f"{f(s['median'])} ({f(s['min'])} to {f(s['max'])})"


def ms(s: dict) -> str:
    return sp(s, lambda v: f"{v / 1000:.1f} s" if v >= 10_000 else f"{v:.0f} ms" if v >= 10 else f"{v:.1f} ms")


FAULT_NAMES = {
    "kill_ingest": "SIGKILL ingest",
    "kill_dispatch": "SIGKILL dispatch",
    "kill_alerts": "SIGKILL alerts",
    "kill_console": "SIGKILL console",
    "kill_core_broker": "SIGKILL core broker",
    "kill_telemetry_broker": "SIGKILL telemetry broker",
    "kill_dispatch_db": "SIGKILL dispatch database",
    "kill_alerts_db": "SIGKILL alerts database",
    "restart_dispatch_db": "5 ordinary restarts of the dispatch database",
    "restart_alerts_db": "5 ordinary restarts of the alerts database",
    "cut_sessions_dispatch": "dispatch's database sessions ended every 50 ms, for 8 s",
    "cut_sessions_alerts": "alerts' database sessions ended every 50 ms, for 8 s",
    "delay_loss_dispatch": "100 ms ±20 ms and 5% loss, dispatch to core broker",
    "delay_loss_alerts": "100 ms ±20 ms and 5% loss, alerts to telemetry broker",
    "partition_ingest": "partition, ingest from telemetry broker",
    "partition_dispatch": "partition, dispatch from core broker",
    "partition_alerts": "partition, alerts from core broker",
    "duplicated_and_reordered": "backlog shuffled, 50% duplicated",
    "poison_event": "poison event, dead-lettered and replayed",
    "slow_consumer": "slow consumer (+20 ms per robot-state write)",
}


MEASURED = (
    "chaos.json",
    "load.json",
    "load_core_1s.json",
    "broker_sync.json",
    "stack.json",
    "checker_selftest.json",
    "mutations.json",
    "kind.json",
    "trace_example.json",
)

STREAMS_INBOX_DAYS = 5  # TELEMETRY_INBOX_S in backend/roc/events/config.py

# the consumers never stop in these, so there is no moment of recovery
KEPT_RUNNING = ("kill_console", "poison_event", "delay_loss_dispatch", "delay_loss_alerts", "slow_consumer")


def last_sustained(steps: list[dict]) -> dict:
    """The highest rate before the first one that was not sustained in every repeat."""
    best = steps[0]
    for s in steps:
        if s["sustained_runs"] < s["runs"]:
            break
        best = s
    return best


def busiest(step: dict, k: int = 3) -> str:
    c = sorted(step["containers"].items(), key=lambda x: -x[1]["cpu_pct"]["median"])[:k]
    return ", ".join(f"{n} {v['cpu_pct']['median']:.0f}%" for n, v in c)


def load_table(steps: list[dict], cols: list[tuple[str, str, str]]) -> str:
    return table(
        [
            "offered/s",
            "committed/s",
            *(c[0] for c in cols),
            "runs sustained",
            "requests repeated",
            "slowest disk flush",
            "CPU (100% = the container's limit)",
        ],
        [
            [
                num(s["offered_per_s"]),
                sp(s["committed_per_s"]),
                *(ms(s[a][b]) for _, a, b in cols),
                f"{s['sustained_runs']}/{s['runs']}",
                sp(s["repeated_requests"]),
                ms(s["disk_flush_max_ms"]),
                busiest(s),
            ]
            for s in steps
        ],
    )


def one_commit() -> str:
    """Every result file has to come from the same code, with nothing uncommitted and the containers running it."""
    seen = {}
    for f in MEASURED:
        d = load(f)
        d = d.get("setup", d)
        assert not d["uncommitted_changes"] and d.get("containers_run_this_code") is not False, f
        seen[f] = d["commit"]
    seen["ci_local.log"] = re.search(r" git (\w+)", (RES / "ci_local.log").read_text())[1]
    assert len(set(seen.values())) == 1, f"results of different commits: {seen}"
    return seen["chaos.json"]


def one_number(name: str) -> str:
    _, file, *path = name.split(".")
    x = load(f"{file}.json")
    for p in path:
        x = x[int(p)] if isinstance(x, list) else x[p]
    return num(x)


def values() -> dict[str, str]:
    v: dict[str, str] = {"commit": one_commit()}
    chaos = load("chaos.json")
    sc = chaos["scenarios"]
    assert set(sc) == set(FAULT_NAMES), "chaos.json does not cover every scenario"
    trials = [t for s in sc.values() for t in s["trials"]]
    v["chaos.table"] = table(
        [
            "fault",
            "trials passed",
            "events sent",
            "lost",
            "duplicate effects",
            "out of order",
            "peak backlog",
            "recovery (s)",
            "backlog drained (s)",
        ],
        [
            [
                FAULT_NAMES[k],
                f"{s['passed']}/{len(s['trials'])}",
                num(s["events_sent"]),
                s["lost"],
                s["duplicate_effects"],
                s["order_errors"],
                sp(s["peak_backlog"]),
                "kept running" if k in KEPT_RUNNING else sp(s["recovery_s"]),
                sp(s["drain_s"]),
            ]
            for k, s in sc.items()
        ],
    )
    v["chaos.trials"] = str(len(trials))
    assert all(t["ok"] for t in trials), "the text says that every trial passed"
    v["chaos.bound"] = f"{100 * (1 - 0.05 ** (1 / len(trials))):.1f}%"  # no failure in n trials
    v["chaos.wrong_robot"] = num(sum(t["misfits"]["wrong robot"] for t in trials))
    v["chaos.unknown_mission"] = num(sum(t["misfits"]["unknown mission"] for t in trials))
    v["chaos.loop_crashes"] = str(sum(h["loop_crashes"] for t in trials for h in t["loops"].values()))
    v["chaos.watchdog"] = str(sum(h["restarts"] for t in trials for h in t["loops"].values()))
    v["chaos.db_restarts"] = str(5 * len(sc["restart_alerts_db"]["trials"]))
    for d in ("dispatch", "alerts"):
        v[f"chaos.cut_{d}"] = num(sum(t["notes"]["sessions_cut"] for t in sc[f"cut_sessions_{d}"]["trials"]))
    v["chaos.passed"] = str(sum(t["ok"] for t in trials))
    v["chaos.scenarios"] = str(len(sc))
    v["chaos.per_scenario"] = str(min(len(s["trials"]) for s in sc.values()))
    v["chaos.events"] = num(sum(t["events_sent"] for t in trials))
    v["chaos.missions"] = num(sum(t["missions"] for t in trials))
    v["chaos.unanswered"] = num(sum(t["unanswered_requests"] for t in trials))
    v["chaos.lost"] = str(sum(s["lost"] for s in sc.values()))
    v["chaos.duplicates"] = str(sum(s["duplicate_effects"] for s in sc.values()))
    v["chaos.order"] = str(sum(s["order_errors"] for s in sc.values()))
    v["chaos.vehicles"] = str(chaos["setup"]["vehicles"])
    worst = max(
        ((k, s) for k, s in sc.items() if k not in KEPT_RUNNING),
        key=lambda x: (x[1]["recovery_s"] or {"max": 0})["max"],
    )
    v["chaos.worst_recovery"] = f"{num(worst[1]['recovery_s']['max'])} s ({FAULT_NAMES[worst[0]]})"

    ld = load("load.json")
    su, te, mi = ld["setup"], ld["telemetry"]["steps"], ld["missions"]["steps"]
    v["load.telemetry_table"] = load_table(
        te,
        [
            ("end-to-end p50", "end_to_end", "p50_ms"),
            ("end-to-end p99", "end_to_end", "p99_ms"),
            ("HTTP p99", "http", "p99_ms"),
        ],
    )
    v["load.missions_table"] = load_table(
        mi,
        [
            ("command p50", "command", "p50_ms"),
            ("command p99", "command", "p99_ms"),
            ("full path p50", "full_path", "p50_ms"),
            ("full path p99", "full_path", "p99_ms"),
        ],
    )
    for name, steps, key in (("telemetry", te, "end_to_end"), ("missions", mi, "full_path")):
        b = last_sustained(steps)
        top = max(steps, key=lambda s: s["committed_per_s"]["median"])
        v[f"load.{name}_rate"] = num(b["offered_per_s"])
        v[f"load.{name}_p50"] = f"{b[key]['p50_ms']['median']:.0f} ms"
        v[f"load.{name}_p99"] = f"{b[key]['p99_ms']['median']:.0f} ms"
        v[f"load.{name}_peak"] = num(top["committed_per_s"]["median"])
        over = next((s for s in steps if s["sustained_runs"] < s["runs"]), steps[-1])
        v[f"load.{name}_busiest"] = busiest(over)
        v[f"load.{name}_over"] = num(over["offered_per_s"])
        v[f"load.{name}_core_writes"] = num(over["containers"]["nats-core"]["disk_writes_per_s"]["median"])
        v[f"load.{name}_p50_worst"] = f"{b[key]['p50_ms']['max']:.0f} ms"
        v[f"load.{name}_p99_worst"] = f"{b[key]['p99_ms']['max']:.0f} ms"
        busy = max((s for s in steps), key=lambda s: s["repeated_requests"]["max"])
        v[f"load.{name}_most_repeated"] = num(busy["repeated_requests"]["max"])
        v[f"load.{name}_most_repeated_at"] = num(busy["offered_per_s"])
    top = next(s for s in te if num(s["offered_per_s"]) == v["load.telemetry_over"])["containers"]
    v["load.telemetry_serial"] = f"{top['alerts']['cpu_pct']['median'] + top['alerts-db']['cpu_pct']['median']:.0f}%"
    full = [x for x in mi if x["sustained_runs"] == x["runs"] and x["offered_per_s"] >= 50]
    ratio = [x["containers"]["nats-core"]["disk_writes_per_s"]["median"] / x["offered_per_s"] for x in full]
    v["load.flush_ratio"] = f"{min(ratio):.1f} to {max(ratio):.1f}"
    v["load.flush_need"] = f"{round(100 * min(ratio), -1):.0f} to {round(100 * max(ratio), -1):.0f}"
    jumps = [j / 1000 for s in te + mi for x in s["raw"] for j in x["wall_clock_steps_ms"]]
    v["clock.steps"] = str(len(jumps))
    v["clock.size"] = f"{min(jumps):.1f} to {max(jumps):.1f} s" if jumps else "0 s"
    v["clock.runs"] = str(sum(len(s["raw"]) for s in te + mi))
    v["inbox.rows"] = num(last_sustained(te)["offered_per_s"] * STREAMS_INBOX_DAYS * 86_400 / 1e6)
    v["load.flush_peak"] = num(max(x["containers"]["nats-core"]["disk_writes_per_s"]["median"] for x in mi))
    v["load.repeated"] = str(sum(len(s["disturbed_and_repeated"]) for s in te + mi))
    v["chaos.repeated"] = str(sum(len(s["disturbed_and_repeated"]) for s in sc.values()))
    v["load.setup"] = (
        f"{su['host_cpus']} hardware threads, kernel {su['kernel']}, one CPU per container, {su['seconds_per_step']:g} s per step, "
        f"{te[0]['runs']} repeats, broker sync core={su['broker_sync']['core']} telemetry={su['broker_sync']['telemetry']}, "
        f"load average before the run {su['load_avg_before']}"
    )
    limit = last_sustained(mi)["offered_per_s"]
    near = [
        (s["offered_per_s"], i, x)
        for s in mi
        if limit <= s["offered_per_s"] <= 3 * limit
        for i, x in enumerate(s["raw"], 1)
    ]
    v["load.trials_table"] = table(
        ["offered/s, trial", "committed/s", "sustained", "full path p99", "median disk flush", "core broker disk writes/s", "requests repeated"],
        [
            [f"{o:g}, #{i}", num(x["committed_per_s"]), "yes" if x["sustained"] else "no", f"{x['full_path']['p99_ms']:,.0f} ms",
             f"{x['disk_flush']['p50_ms']} ms", num(x["containers"]["nats-core"]["disk_writes_per_s"]), num(x["retried_requests"])]
            for o, i, x in near
        ],
    )  # fmt: skip
    fast = load("load_core_1s.json")
    fm = fast["missions"]["steps"]
    b = last_sustained(fm)
    v["fast.rate"], v["fast.p50"], v["fast.p99"] = (
        num(b["offered_per_s"]),
        f"{b['full_path']['p50_ms']['median']:.0f} ms",
        f"{b['full_path']['p99_ms']['median']:.0f} ms",
    )
    v["fast.missions_table"] = load_table(
        fm,
        [
            ("command p50", "command", "p50_ms"),
            ("command p99", "command", "p99_ms"),
            ("full path p50", "full_path", "p50_ms"),
            ("full path p99", "full_path", "p99_ms"),
        ],
    )

    br = load("broker_sync.json")
    v["broker.table"] = table(
        ["sync_interval", "retention", "publish/s", "consume and ack/s"],
        [
            [f"`{c['sync_interval']}`", c["retention"], sp(c["publish_per_s"]), sp(c["consume_per_s"])]
            for c in br["cases"]
        ],
    )
    v["broker.fsync"] = f"p50 {br['fdatasync_4k']['p50_ms']} ms, p99 {br['fdatasync_4k']['p99_ms']} ms"
    v["broker.repeats"] = str(br["repeats"])

    # attempts that do not count, each with its reason
    sets = [("readings", s["offered_per_s"], s) for s in te] + [("missions", s["offered_per_s"], s) for s in mi]
    sets += [("missions, core broker flushing every 1 s", s["offered_per_s"], s) for s in fm]
    aside = [(f"{n}, {o:g}/s", r) for n, o, s in sets for r in s["disturbed_and_repeated"]]
    aside += [(FAULT_NAMES[k], r) for k, s in sc.items() for r in s["disturbed_and_repeated"]]
    aside += [
        (f"broker, {c['sync_interval']}, {c['retention']}", r) for c in br["cases"] for r in c["disturbed_and_repeated"]
    ]
    v["repeated.count"] = str(len(aside))
    v["repeated.table"] = table(["trial set aside", "reason"], [[n, r["reason"]] for n, r in aside]) if aside else ""
    sessions = {
        **su["session"],
        "core_1s": fast["setup"]["session"],
        "broker": br["session"],
        "chaos": chaos["setup"]["session"],
    }
    v["sessions.resumed"] = str(sum(s["sessions"] - 1 for s in sessions.values()))
    cut = [t for s in sessions.values() for t in s["interrupted"]]
    v["sessions.interrupted"] = f"{len(cut)} ({', '.join(cut)})" if cut else "0"
    counted = [x for _, _, s in sets for x in s["raw"]] + trials + [r for c in br["cases"] for r in c["runs"]]
    v["counted.disturbed"] = str(sum(x["other_load"]["disturbed"] for x in counted))

    mu = load("mutations.json")
    v["mutations.table"] = table(
        ["mutation", "caught by"],
        [[f"{r['breaks']} (`{r['mutation']}`)", f"`{r['test'].split('::')[-1]}`"] for r in mu["rows"]],
    )
    v["mutations.caught"], v["mutations.total"] = str(mu["caught"]), str(mu["mutations"])

    st = load("checker_selftest.json")
    v["selftest.table"] = table(
        ["seeded fault", "reported as"],
        [[c["seeded"], ", ".join(f"`{k}`" for k in c["reported"])] for c in st["cases"]],
    )
    v["selftest.caught"] = f"{sum(c['caught'] for c in st['cases'])} of {len(st['cases'])}"

    sk = load("stack.json")
    v["stack.checks"] = f"{sk['checks'] - sk['failed']} of {sk['checks']}"

    tr = load("trace_example.json")
    v["trace.tree"] = "\n```\noffset_ms   dur_ms  span\n" + "\n".join(
        f"{s['offset_ms']:9.2f} {s['duration_ms']:8.2f}  {'  ' * s['depth']}{s['service']}: {s['span']}" for s in tr["spans"]
    ) + "\n```\n"  # fmt: skip
    files = list((RES / "raw").glob("*.xz"))
    v["raw.files"], v["raw.mb"] = str(len(files)), f"{sum(f.stat().st_size for f in files) / 1e6:.1f} MB"
    v["trace.services"] = str(len({s["service"] for s in tr["spans"]}))

    log = (RES / "ci_local.log").read_text()
    assert "ci_local result: PASS" in log
    for step, key in (
        ("pytest", "backend"),
        ("vitest", "vitest"),
        ("e2e", "e2e"),
        ("events-integration", "integration"),
        ("events-e2e", "events_e2e"),
    ):
        part = log.split(f"=== {step}: ")[1].split("--- PASS")[0]
        v[f"tests.{key}"] = re.findall(r"(?:Tests\s+)?(\d+) passed", part)[-1]

    kd = load("kind.json")
    names = {
        "rolling_restart": "rolling restart of ingest, dispatch and alerts",
        "kill_pods": "one pod of each force-deleted",
        "kill_broker": "both broker pods force-deleted",
    }
    v["kind.table"] = table(
        ["disturbance", "trials passed", "events sent", "missions", "lost", "duplicate effects", "out of order"],
        [
            [
                names[k],
                f"{sum(t['ok'] for t in ts)}/{len(ts)}",
                num(sum(t["events_sent"] for t in ts)),
                num(sum(t["missions"] for t in ts)),
                *(sum(t["violations"][c] for t in ts) for c in ("lost_events", "duplicate_effects", "order_errors")),
            ]
            for k, ts in kd["scenarios"].items()
        ],
    )
    v["kind.version"] = kd["kubernetes"]
    v["kind.note"] = kd.get("note", "")
    console_only = re.findall(r"(\d+) passed", (ROOT / "results/ci_local.log").read_text().split("=== pytest: ")[1])[0]
    v["tests.events_unit"] = str(int(v["tests.backend"]) - int(console_only))
    return v


def main() -> int:
    v, stale, used = values(), [], set()
    for d in DOCS:
        old = d.read_text()

        def put(m: re.Match) -> str:
            used.add(m[2])
            return m[1] + (one_number(m[2]) if m[2].startswith("json.") else v[m[2]]) + m[4]

        new = MARK.sub(put, old)
        if new != old:
            stale.append(d.name)
            if "--check" not in sys.argv:
                d.write_text(new)
    if "--check" in sys.argv:
        print(f"differs from the result files: {', '.join(stale)}" if stale else "documents match the result files")
        return 1 if stale else 0
    print("updated:", ", ".join(stale) or "nothing", " unused values:", ", ".join(sorted(set(v) - used)) or "none")
    return 0


if __name__ == "__main__":
    sys.exit(main())
