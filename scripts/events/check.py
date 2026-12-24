#!/usr/bin/env python3
"""Compare the load generator's ledger with what the services ended up with. Exit 1 on any difference.

  scripts/events/check.py --ledger L.jsonl [--json out.json] [--dead-letters N]

The ledger says what was sent and answered. The services' databases, the console's REST view and the
dead-letter stream say what happened. Neither side is derived from the other. compare() has no I/O, so the
tests can feed it a seeded lost event and a seeded duplicate; check_selftest.py does the same to a live stack.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter, defaultdict
from pathlib import Path

CHECKS = (
    "lost_events",
    "phantom_events",
    "duplicate_effects",
    "wrong_robot_state",
    "wrong_mission_state",
    "missing_or_extra_missions",
    "history_errors",
    "order_errors",
    "counter_errors",
    "alert_errors",
    "console_errors",
    "not_drained",
    "dead_letter_errors",
)
PATHS = {
    "COMPLETED": [["CREATED", "ASSIGNED", "EN_ROUTE", "LOADED", "COMPLETED"]],
    # these end by a command or an alert that races the progress events
    "CANCELLED": [["CREATED", "ASSIGNED", "CANCELLED"], ["CREATED", "ASSIGNED", "EN_ROUTE", "CANCELLED"]],
    "FAILED": [["CREATED", "ASSIGNED", "FAILED"], ["CREATED", "ASSIGNED", "EN_ROUTE", "FAILED"]],
}


def read_ledger(path: Path) -> dict:
    led = {
        "readings": {},
        "progress": {},
        "accepted": set(),
        "resent": 0,
        "missions": {},
        "unanswered": 0,
        "ended": False,
    }
    for line in path.read_text().splitlines():
        e = json.loads(line)
        k = e["k"]
        if k == "start":
            led["run"] = e["run"]
        elif k == "reading":
            led["readings"][f"{e['robot']}.{e['id']}"] = e
        elif k == "progress":
            led["progress"][f"{e['robot']}.{e['id']}"] = e
        elif k == "accepted":
            led["accepted"].update(e["ids"])
            led["resent"] += len(e["ids"]) if e["resend"] else 0
        elif k == "mission":
            led["missions"][e["id"]] = e
        elif k == "unanswered":
            led["unanswered"] += 1
        elif k == "end":
            led["ended"] = True
    return led


def compare(led: dict, obs: dict, dead_letters: int = 0) -> dict:
    """obs: inbox_telemetry, inbox_progress (event ids), robots, timeline, alerts, missions, history,
    console, holdback, outbox_pending, dead_letters."""
    v: dict[str, list[str]] = {c: [] for c in CHECKS}
    if not led["ended"]:
        v["not_drained"].append("the ledger is incomplete")

    # 1. every accepted event was handled, nothing else was
    for sent, inbox, what in (
        (led["readings"], obs["inbox_telemetry"], "reading"),
        (led["progress"], obs["inbox_progress"], "progress"),
    ):
        got = Counter(inbox)
        accepted = {i for i in sent if i.rsplit(".", 1)[1] in led["accepted"]}
        if len(accepted) != len(sent):
            v["not_drained"].append(f"{len(sent) - len(accepted)} {what} events were never accepted")
        v["lost_events"] += [f"{what} {i}" for i in sorted(accepted - set(got))]
        v["phantom_events"] += [f"{what} {i}" for i in sorted(set(got) - set(sent))]
        v["duplicate_effects"] += [f"{what} {i} handled {n} times" for i, n in got.items() if n > 1]

    # 2. robot state: one count per distinct reading, and the values of the newest one
    per_robot: dict[str, list[dict]] = defaultdict(list)
    for r in led["readings"].values():
        per_robot[r["robot"]].append(r)
    robots = {r["robot_id"]: r for r in obs["robots"]}
    for name, rs in per_robot.items():
        s = robots.get(name)
        if s is None:
            v["wrong_robot_state"].append(f"{name}: no state")
            continue
        if s["readings"] > len(rs):
            v["duplicate_effects"].append(f"{name}: {s['readings']} readings counted, {len(rs)} sent")
        elif s["readings"] < len(rs):
            v["lost_events"].append(f"{name}: {s['readings']} readings counted, {len(rs)} sent")
        last = max(rs, key=lambda r: r["seq"])
        if (s["last_seq"], s["battery_pct"], s["status"]) != (last["seq"], last["battery"], last["status"]):
            v["wrong_robot_state"].append(f"{name}: does not match reading {last['seq']}")

    # 3. missions: exactly the ones the vehicles created, each with its planned ending
    missions = {m["id"]: m for m in obs["missions"]}
    v["missing_or_extra_missions"] += [f"missing {i}" for i in sorted(set(led["missions"]) - set(missions))]
    v["missing_or_extra_missions"] += [f"extra {i}" for i in sorted(set(missions) - set(led["missions"]))]
    hist: dict[str, list[dict]] = defaultdict(list)
    for h in obs["history"]:
        hist[h["mission_id"]].append(h)
    for mid, m in led["missions"].items():
        if mid not in missions:
            continue
        if missions[mid]["state"] != m["plan"]:
            v["wrong_mission_state"].append(f"{mid}: {missions[mid]['state']}, expected {m['plan']}")
        hs = sorted(hist[mid], key=lambda h: h["version"])
        if [h["version"] for h in hs] != list(range(1, len(hs) + 1)) or [h["state"] for h in hs] not in PATHS[
            m["plan"]
        ]:
            v["history_errors"].append(f"{mid}: {[h['state'] for h in hs]}")

    # 4. the alert service saw each robot's mission changes once and in order
    expected: dict[str, Counter] = defaultdict(Counter)
    ends: dict[str, Counter] = defaultdict(Counter)
    for mid, m in led["missions"].items():
        for h in hist[mid]:
            if h["robot_id"]:
                expected[m["robot"]][(mid, h["state"])] += 1
        ends[m["robot"]][m["plan"]] += 1
    seen: dict[str, list[dict]] = defaultdict(list)
    for t in sorted(obs["timeline"], key=lambda t: t["id"]):
        seen[t["robot_id"]].append(t)
    for name in sorted(set(expected) | set(seen)):
        seqs = [t["robot_seq"] for t in seen[name]]
        if seqs != list(range(1, len(seqs) + 1)):
            v["order_errors"].append(f"{name}: applied {seqs}")
        got = Counter((t["mission_id"], t["state"]) for t in seen[name])
        v["lost_events"] += [f"mission change {name} {k}" for k in (expected[name] - got)]
        v["duplicate_effects"] += [f"mission change {name} {k}" for k in (got - expected[name])]
        s = robots.get(name, {})
        have = {k: s.get(k.lower(), 0) for k in ("COMPLETED", "CANCELLED", "FAILED")}
        want = {k: ends[name][k] for k in have}
        if have != want:
            v["counter_errors"].append(f"{name}: {have}, expected {want}")

    # 5. one open fault alert for each vehicle that ended in a fault, none elsewhere
    faults = Counter(a["robot_id"] for a in obs["alerts"] if a["rule"] == "ROBOT_FAULT")
    want_faults = {m["robot"] for m in led["missions"].values() if m["plan"] == "FAILED"}
    for name in sorted(want_faults | set(faults)):
        if faults[name] != (1 if name in want_faults else 0):
            v["alert_errors"].append(f"{name}: {faults[name]} fault alerts")

    # 6. the console's view agrees with the dispatch database
    console = {m["mission_id"]: m for m in obs["console"]}
    for mid in led["missions"]:
        c, m = console.get(mid), missions.get(mid)
        if m and (c is None or (c["state"], c["version"]) != (m["state"], m["version"])):
            v["console_errors"].append(f"{mid}: console has {c and (c['state'], c['version'])}")

    if obs["holdback"] or obs["outbox_pending"]:
        v["not_drained"].append(f"held {obs['holdback']}, unpublished {obs['outbox_pending']}")
    if obs["dead_letters"] != dead_letters:
        v["dead_letter_errors"].append(f"{obs['dead_letters']} dead letters, expected {dead_letters}")
    return v


def observe(run: str) -> dict:
    """Read the final state from every service. `run` is a vehicle name prefix made by our own scripts."""
    from stack import CONSOLE, dlq_tool, get_json, login, query

    assert run.replace("-", "").isalnum()
    like = f"LIKE '{run}-%'"
    ids = f"(SELECT mission_id FROM mission_history WHERE robot_id {like})"
    dead = sum(
        len([x for x in dlq_tool("list", "--stream", s).splitlines() if f'"{run}-' in x or f"{run}-" in x])
        for s in ("DLQ", "DLQ_TELEMETRY")
    )
    return {
        "inbox_telemetry": [r["event_id"] for r in query("alerts", f"SELECT event_id FROM inbox WHERE consumer = 'alerts-telemetry' AND event_id {like}")],
        "inbox_progress": [r["event_id"] for r in query("dispatch", f"SELECT event_id FROM inbox WHERE consumer = 'dispatch-progress' AND event_id {like}")],
        "robots": query("alerts", f"SELECT * FROM robot_state WHERE robot_id {like}"),
        "timeline": query("alerts", f"SELECT id, robot_id, robot_seq, mission_id, state FROM robot_timeline WHERE robot_id {like}"),
        "alerts": query("alerts", f"SELECT robot_id, rule, state FROM alerts WHERE robot_id {like}"),
        "missions": query("dispatch", f"SELECT id, state, version, robot_id FROM missions WHERE robot_id {like}"),
        "history": query("dispatch", f"SELECT mission_id, version, state, robot_id FROM mission_history WHERE mission_id IN {ids}"),
        "console": get_json(f"{CONSOLE}/api/missions", login("operator"))["missions"],
        "holdback": query("alerts", "SELECT count(*) AS n FROM holdback")[0]["n"] + query("dispatch", "SELECT count(*) AS n FROM holdback")[0]["n"],
        "outbox_pending": sum(query(d, "SELECT count(*) AS n FROM outbox WHERE published_at IS NULL")[0]["n"] for d in ("alerts", "dispatch")),
        "dead_letters": dead,
    }  # fmt: skip


def summarise(led: dict, v: dict) -> dict:
    return {
        "events_sent": len(led["readings"]) + len(led["progress"]),
        "missions": len(led["missions"]),
        "vehicles": len({r["robot"] for r in led["readings"].values()}),
        "deliberate_resends": led["resent"],
        "unanswered_requests": led["unanswered"],
        "violations": {k: len(x) for k, x in v.items()},
        "examples": {k: x[:5] for k, x in v.items() if x},
        "ok": not any(v.values()),
    }


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--ledger", type=Path, required=True)
    p.add_argument("--json", type=Path)
    p.add_argument("--dead-letters", type=int, default=0)
    a = p.parse_args()
    led = read_ledger(a.ledger)
    res = summarise(led, compare(led, observe(led["run"]), a.dead_letters))
    if a.json:
        a.json.write_text(json.dumps(res, indent=2) + "\n")
    print(json.dumps(res, indent=2))
    return 0 if res["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
