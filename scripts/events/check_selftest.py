#!/usr/bin/env python3
"""Show that check.py fails when it should: seed faults in the live databases after a clean run.

Each case makes one change behind the services' backs, runs the checker, expects it to name the right kind
of violation, and puts the data back. The checker has to pass before the first case and after the last one.
"""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

from check import compare, observe, read_ledger
from measure_env import commit
from stack import psql, query

HERE = Path(__file__).resolve().parent


def main() -> int:
    ledger, out = Path(sys.argv[1]), Path(sys.argv[2])
    led = read_ledger(ledger)
    run = led["run"]

    def violations() -> dict[str, int]:
        return {k: len(x) for k, x in compare(led, observe(run)).items() if x}

    robot = query("alerts", f"SELECT robot_id FROM robot_state WHERE robot_id LIKE '{run}-%' ORDER BY 1 LIMIT 1")[0][
        "robot_id"
    ]
    ev = query("alerts", f"SELECT event_id FROM inbox WHERE event_id LIKE '{robot}.%' LIMIT 1")[0]["event_id"]
    tl = f"(SELECT max(id) FROM robot_timeline WHERE robot_id = '{robot}')"
    misfit = next(i for i, m in led["misfits"].items() if m["why"] == "wrong robot")
    cases = [
        (
            "lost telemetry event",
            "lost_events",
            "alerts",
            f"DELETE FROM inbox WHERE event_id = '{ev}'; UPDATE robot_state SET readings = readings - 1 WHERE robot_id = '{robot}'",
            f"INSERT INTO inbox (consumer, event_id, source_time) VALUES ('alerts-telemetry', '{ev}', 0); "
            f"UPDATE robot_state SET readings = readings + 1 WHERE robot_id = '{robot}'",
        ),
        (
            "telemetry event counted twice",
            "duplicate_effects",
            "alerts",
            f"UPDATE robot_state SET readings = readings + 1 WHERE robot_id = '{robot}'",
            f"UPDATE robot_state SET readings = readings - 1 WHERE robot_id = '{robot}'",
        ),
        (
            "mission change applied twice",
            "duplicate_effects",
            "alerts",
            f"INSERT INTO robot_timeline (robot_id, robot_seq, mission_id, state) SELECT robot_id, robot_seq, mission_id, state FROM robot_timeline WHERE id = {tl}",
            f"DELETE FROM robot_timeline WHERE id = {tl}",
        ),
        (
            "lost mission change",
            "lost_events",
            "alerts",
            f"UPDATE robot_timeline SET robot_id = 'hidden' WHERE id = {tl}",
            f"UPDATE robot_timeline SET robot_id = '{robot}' WHERE robot_id = 'hidden'",
        ),
        (
            "mission changes applied out of order",
            "order_errors",
            "alerts",
            f"UPDATE robot_timeline SET robot_seq = 3 - robot_seq WHERE robot_id = '{robot}' AND robot_seq IN (1, 2)",
            f"UPDATE robot_timeline SET robot_seq = 3 - robot_seq WHERE robot_id = '{robot}' AND robot_seq IN (1, 2)",
        ),
        (
            "extra mission",
            "missing_or_extra_missions",
            "dispatch",
            "INSERT INTO missions (id, state, robot_id, pickup, dropoff, priority, created_by) "
            f"VALUES ('m-extra', 'COMPLETED', '{robot}', 'a', 'b', 5, 'x')",
            "DELETE FROM missions WHERE id = 'm-extra'",
        ),
        (
            "report of the wrong robot handled",
            "phantom_events",
            "dispatch",
            f"INSERT INTO inbox (consumer, event_id, source_time) VALUES ('dispatch-progress', '{misfit}', 0)",
            f"DELETE FROM inbox WHERE event_id = '{misfit}'",
        ),
    ]  # fmt: skip
    clean_before = violations()
    # the other half of the dead-letter check, on a copy: the letters are in the broker, not in a database
    obs = observe(run)
    obs["dead_letters"] = [x for x in obs["dead_letters"] if x["event_id"] != misfit]
    silent = {k: len(x) for k, x in compare(led, obs).items() if x}
    rows = [
        {"seeded": "report of the wrong robot without a dead letter", "expected": "lost_events", "reported": silent,
         "caught": "lost_events" in silent}
    ]  # fmt: skip
    for name, expect, db, seed, undo in cases:
        psql(db, seed)
        try:
            got = violations()
        finally:
            psql(db, undo)
        rows.append({"seeded": name, "expected": expect, "reported": got, "caught": expect in got})
        print(f"{'caught' if expect in got else 'MISSED'}  {name}: {got}")
    clean_after = violations()
    # the command itself must exit non-zero, not only the function
    psql("alerts", cases[1][3])
    code = subprocess.run(
        [sys.executable, str(HERE / "check.py"), "--ledger", str(ledger)], capture_output=True
    ).returncode
    psql("alerts", cases[1][4])
    ok = not clean_before and not clean_after and all(r["caught"] for r in rows) and code == 1
    out.write_text(
        json.dumps({**commit(), "clean_before": not clean_before, "clean_after": not clean_after, "exit_code_when_seeded": code, "cases": rows, "ok": ok}, indent=2)
        + "\n"
    )  # fmt: skip
    print("self-test", "PASS" if ok else f"FAIL {clean_before} {clean_after} exit={code}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
