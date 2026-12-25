#!/usr/bin/env python3
"""Break one guarantee at a time in a copy of the code and check that the tests notice.

  scripts/events/mutation_check.py --out results/events/mutations.json [--only name,name]

Each mutation replaces one exact piece of source and runs the named tests, which must then fail. The same tests
are first run on the unchanged copy, where they must pass, so a broken environment cannot look like a caught
mutation.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

from measure_env import commit

ROOT = Path(__file__).resolve().parents[2]
E = "backend/roc/events/"
IT, UT = "backend/tests_integration/", "backend/tests/"

# name, what breaks, file, old, new, tests. Tuples of old and new are applied pairwise.
MUTATIONS = [
    ("no_dedupe", "the inbox lookup is ignored: every delivery is applied", E + "consumer.py",
     'or "applied") if new else "duplicate"', 'or "applied") if True else "duplicate"',
     IT + "test_delivery.py::test_duplicate_events_have_one_effect"),
    ("dedupe_outside_transaction", "the inbox row is committed on its own, before the effect", E + "consumer.py",
     "            new = await conn.fetchval(\n", "            other = await asyncpg.connect(self.settings.pg_dsn)\n            new = await other.fetchval(\n",
     IT + "test_delivery.py::test_crash_before_commit_redelivers_and_crash_after_commit_does_not_repeat"),
    ("ack_before_commit", "messages are acknowledged before they are processed", E + "consumer.py",
     "        results = []\n        async with self.pool.acquire() as conn:", "        results = []\n        for it in items:\n            await self._ack(it)\n        async with self.pool.acquire() as conn:",
     IT + "test_delivery.py::test_crash_before_commit_redelivers_and_crash_after_commit_does_not_repeat"),
    ("publish_before_commit", "dispatch publishes directly inside the transaction and skips the outbox", E + "dispatch.py",
     ('    await outbox.add(conn, topology.mission_subject(m["robot_id"]), ev)',
      '        await rt.start({"dispatch-progress": handle_progress, "dispatch-alerts": on_alert}, [progress_order])'),
     ('    await BROKER.publish(topology.mission_subject(m["robot_id"]), ev.encode(), msg_id=ev.id)',
      '        global BROKER\n        await rt.start({"dispatch-progress": handle_progress, "dispatch-alerts": on_alert}, [progress_order])\n        BROKER = rt.brokers.core'),
     IT + "test_outbox.py::test_rolled_back_change_publishes_nothing"),
    ("mark_before_confirm", "outbox rows are marked published although the broker did not confirm", E + "outbox.py",
     "if not isinstance(res, BaseException)]", "]",
     IT + "test_outbox.py::test_events_committed_while_the_broker_is_away_are_published_later"),
    ("no_version_check", "the UPDATE no longer compares the mission version", E + "dispatch.py",
     "WHERE id = $1 AND version = $2 RETURNING *", "WHERE id = $1 AND $2::int > 0 RETURNING *",
     IT + "test_dispatch_api.py::test_concurrent_changes_to_one_version_let_exactly_one_win"),
    ("no_if_match_check", "the version sent by the client is ignored", E + "dispatch.py",
     'if m["version"] != expected:', 'expected = m["version"]\n                if False:',
     IT + "test_dispatch_api.py::test_if_match_is_required_and_checked"),
    ("schema_always_applied", "every starting replica runs the whole schema again", E + "db.py",
     'if not await conn.fetchval("SELECT true FROM schema_applied WHERE digest = $1", digest):', "if True:\n            await conn.execute(\"DELETE FROM schema_applied\")",
     IT + "test_dispatch_api.py::test_a_starting_replica_does_not_wait_for_open_transactions"),
    ("lost_race_is_an_error", "a request that loses a deadlock answers 500", E + "stateful.py",
     "    for cls in CONTENTION:\n", "    for cls in ():\n",
     IT + "test_dispatch_api.py::test_create_that_loses_a_deadlock_asks_for_a_retry"),
    ("no_holdback", "events are applied in arrival order", E + "sequencing.py",
     "        if seq > last + 1:\n", "        if False:\n",
     IT + "test_ordering.py::test_shuffled_and_duplicated_history_is_applied_in_order"),
    ("holdback_never_released", "held events stay held after the gap is filled", E + "sequencing.py",
     "        while True:\n            row = await conn.fetchrow(", "        while True:\n            return last\n            row = await conn.fetchrow(",
     IT + "test_ordering.py::test_shuffled_and_duplicated_history_is_applied_in_order"),
    ("late_event_overwrites", "an event that arrives after its gap was skipped is applied as if it were new", E + "sequencing.py",
     "await self.apply_late(conn, event)", "await self.apply(conn, event)",
     IT + "test_ordering.py::test_operator_skip_is_recorded_and_a_later_replay_does_not_overwrite_newer_state"),
    ("silent_skip", "gaps are skipped without a record", E + "sequencing.py",
     '"INSERT INTO gap_skips (scope, key, from_seq, to_seq, actor) VALUES ($1, $2, $3, $4, $5)"', '"SELECT $1::text, $2::text, $3::bigint, $4::bigint, $5::text"',
     IT + "test_ordering.py::test_gap_is_skipped_automatically_after_the_deadline_and_leaves_a_record"),
    ("old_reading_wins", "a late reading replaces newer robot state", E + "alerts.py",
     "WHERE r.last_seq < excluded.last_seq RETURNING", "RETURNING",
     IT + "test_ordering.py::test_late_readings_are_counted_and_do_not_overwrite_newer_state"),
    ("dead_letter_dropped", "a failing event is acknowledged without a copy in the dead-letter stream", E + "consumer.py",
     "            await self.broker.publish(\n                f\"dlq.", "            await asyncio.sleep(0)\n            0 and await self.broker.publish(\n                f\"dlq.",
     IT + "test_delivery.py::test_failing_event_is_retried_with_backoff_then_dead_lettered_and_replayed"),
    ("no_retry", "the first failure is final", E + "consumer.py",
     "if attempts >= self.settings.max_attempts:", "if attempts >= 1:",
     IT + "test_delivery.py::test_failing_event_is_retried_with_backoff_then_dead_lettered_and_replayed"),
    ("no_delivery_cap", "a message that kills the process is retried for ever", E + "consumer.py",
     "often = m.metadata.num_delivered > self.settings.delivery_cap", "often = False",
     IT + "test_delivery.py::test_message_that_kills_the_process_is_dead_lettered_and_its_neighbours_are_not"),
    ("replay_with_old_id", "a replay reuses the broker message id and is dropped as a duplicate", E + "dlq.py",
     "msg_id=f\"replay-{stream}-{e['seq']}\"", "msg_id=e[\"event_id\"]",
     IT + "test_ordering.py::test_dead_lettered_event_blocks_one_robot_and_replay_restores_order"),
    ("expired_ids_accepted", "events older than the age limit are processed", E + "consumer.py",
     "if ev.time < time.time() - self.age_s:", "if False:",
     IT + "test_delivery.py::test_late_replay_is_ignored_until_the_window_ends_and_refused_after_it"),
    ("outage_spins", "consumption is not paused while the database is away", E + "consumer.py",
     ("        self.db_ok = False\n", "            await self._nak(it, 1.0)\n        self.metrics"),
     ("", "            await self._nak(it, 0.0)\n        self.metrics"),
     IT + "test_delivery.py::test_database_outage_does_not_fill_the_dead_letter_stream"),
    ("no_back_pressure", "ingest answers 202 although the broker refused the event", E + "ingest.py",
     ("            if isinstance(r, BrokerUnavailableError):\n", "                raise r\n", '"duplicates": sum(results)'),
     ("            if False:\n", "                pass\n", '"duplicates": 0'),
     IT + "test_delivery.py::test_back_pressure_full_stream_refuses_and_recovers"),
    ("trace_not_forwarded", "publishing drops the trace context", E + "broker.py",
     "**(trace if trace is not None else inject_dict()), ", "",
     IT + "test_observability.py::test_one_trace_from_a_telemetry_request_to_the_console"),
    ("feed_dies_with_broker", "the console feed ends at the first error, without anyone noticing", E + "console_feed.py",
     ("                self.caught_up[stream] = False\n            await asyncio.sleep(0.25)", "                log.warning(\"feed interrupted"),
     ("                pass\n            await asyncio.sleep(3600)", "                await asyncio.sleep(3600)\n                log.warning(\"feed interrupted"),
     IT + "test_observability.py::test_console_view_follows_again_after_the_broker_was_killed"),
    ("role_check_removed", "any signed-in account may use any endpoint", "backend/roc/auth.py",
     "        if user.role not in roles:", "        if False:",
     IT + "test_dispatch_api.py::test_roles"),
    ("robot_impersonation", "a robot token may report for other robots", E + "ingest.py",
     'if user.role == "robot" and robot_ids != {user.username}:', "if False:",
     IT + "test_dispatch_api.py::test_roles"),
    ("schema_drift", "a required event field becomes optional without a new version", E + "envelope.py",
     "battery_pct: float = Field(ge=0,", "battery_pct: float = Field(default=0, ge=0,",
     UT + "test_events_contract.py"),
    ("server_side_event_id", "ingest makes up the event id, so a client resend is a new event", E + "ingest.py",
     'return f"{robot_id}.{client_id}"', 'return f"{robot_id}.{time.time_ns()}"',
     IT + "test_delivery.py::test_client_resend_after_lost_response_is_recognised"),
    ("dead_letter_lost", "an event is acknowledged although its dead-letter copy was not stored", E + "consumer.py",
     "            await self._nak(Item(msg, None), 1.0)  # type: ignore[arg-type]\n", "            await msg.ack()\n",
     IT + "test_faults.py::test_a_dead_letter_that_cannot_be_stored_keeps_the_event"),
    ("position_not_locked", "two transactions may read the position of one key at the same time", E + "sequencing.py",
     "WHERE scope = $1 AND key = $2 FOR UPDATE\"", "WHERE scope = $1 AND key = $2\"",
     IT + "test_misfits.py::test_two_transactions_for_one_key_take_turns"),
    ("prune_unpublished", "pruning the outbox deletes old rows that were never published", E + "outbox.py",
     "WHERE published_at < now()", "WHERE coalesce(published_at, created_at) < now()",
     IT + "test_outbox.py::test_pruning_leaves_unpublished_rows_alone"),
    ("idempotency_key_of_anyone", "the lookup of an Idempotency-Key ignores whose key it is", E + "dispatch.py",
     "WHERE k.username = $1 AND k.key = $2", "WHERE $1::text <> '' AND k.key = $2",
     IT + "test_dispatch_api.py::test_idempotency_keys_belong_to_their_user"),
    ("viewer_skips_gaps", "a viewer may skip a gap", E + "stateful.py",
     "async def skip(scope: str, key: str, user: User = Depends(require_operator)):", "async def skip(scope: str, key: str, user: User = Depends(current_user)):",
     IT + "test_dispatch_api.py::test_viewers_cannot_skip_gaps_or_acknowledge_alerts"),
    ("viewer_acknowledges", "a viewer may acknowledge an alert", E + "alerts.py",
     "async def ack(alert_id: Ident, user: User = Depends(require_operator)):", "async def ack(alert_id: Ident, user: User = Depends(current_user)):",
     IT + "test_dispatch_api.py::test_viewers_cannot_skip_gaps_or_acknowledge_alerts"),
    ("partial_batch_accepted", "a batch is answered 202 when some of its events were stored", E + "ingest.py",
     ("            if isinstance(r, BrokerUnavailableError):\n", '"duplicates": sum(results)'),
     ("            if isinstance(r, BrokerUnavailableError) and not any(isinstance(x, bool) for x in results):\n", '"duplicates": 0'),
     IT + "test_faults.py::test_a_partly_accepted_batch_is_not_reported_as_accepted"),
    ("loop_not_supervised", "an unexpected exception ends a background loop", E + "supervise.py",
     "            await asyncio.sleep(delay)\n", "            return\n",
     IT + "test_faults.py::test_an_unexpected_exception_restarts_the_loop_and_is_counted"),
    ("dead_loop_is_live", "liveness ignores the background loops", E + "web.py",
     "        stuck = dead(loops())\n", "        stuck = []\n",
     IT + "test_faults.py::test_a_loop_that_hangs_fails_the_liveness_check"),
    ("client_error_not_an_outage", "a session cut in the middle of an exchange counts as the event's fault", E + "db.py",
     ("    asyncpg.InternalClientError,", "    asyncpg.PostgresConnectionError,\n"), ("    #", ""),
     IT + "test_faults.py::test_dispatch_keeps_working_while_its_database_sessions_are_cut"),
    ("full_disk_dead_letters", "a full database disk counts as the event's fault", E + "db.py",
     "    asyncpg.InsufficientResourcesError,", "    #",
     IT + "test_faults.py::test_a_full_database_disk_is_an_outage_and_no_reason_to_dead_letter"),
    ("owner_not_checked", "a report is held before anyone asks whether the robot has this mission", E + "dispatch.py",
     "        await mission_of(conn, ev.data.mission_id, ev.data.robot_id)\n", "",
     IT + "test_misfits.py::test_a_foreign_event_changes_nothing_for_the_mission"),
    ("conflict_dropped", "a second event for a held position disappears", E + "sequencing.py",
     "                raise PermanentError(f\"another event is already held", "                return \"held\"\n                raise PermanentError(f\"another event is already held",
     IT + "test_misfits.py::test_a_second_event_for_a_held_position_is_dead_lettered"),
    ("window_forgets_resend", "the start-up check leaves out the time in which a client can send an event again", E + "topology.py",
     "        needed = s.resend_s + s.age_s + WINDOW_MARGIN_S", "        needed = s.age_s + WINDOW_MARGIN_S",
     UT + "test_events_units.py::test_start_up_refuses_a_dedupe_window_that_is_too_short"),
    ("isdigit_versions", "If-Match accepts whatever isdigit() calls a digit", E + "dispatch.py",
     'if not re.fullmatch(r"[0-9]{1,9}", v):', "if not v.isdigit():",
     IT + "test_dispatch_api.py::test_if_match_is_required_and_checked"),
    ("token_without_user", "a signed token without a user is accepted as far as the role check", "backend/roc/auth.py",
     "        if not isinstance(sub, str) or not sub or not sub.isprintable():", "        if False:",
     UT + "test_events_units.py::test_signed_token_without_a_usable_user_or_role"),
]  # fmt: skip


def pairs(m: tuple) -> list[tuple[str, str]]:
    return [(m[3], m[4])] if isinstance(m[3], str) else list(zip(m[3], m[4], strict=True))


def run(copy: Path, tests: str) -> tuple[int, str]:
    env = {**os.environ, "PYTHONPATH": str(copy / "backend"), "PYTHONDONTWRITEBYTECODE": "1"}
    where = subprocess.run(
        [sys.executable, "-c", "import roc; print(roc.__file__)"], env=env, cwd=copy, capture_output=True, text=True
    )
    assert where.stdout.startswith(str(copy)), "the tests would import the original code"
    try:
        r = subprocess.run(
            [sys.executable, "-m", "pytest", "-q", "-x", "-p", "no:cacheprovider", *tests.split()],
            cwd=copy, env=env, capture_output=True, text=True, timeout=400,
        )  # fmt: skip
        return r.returncode, r.stdout + r.stderr
    except subprocess.TimeoutExpired:
        return -1, "timeout"


def reason(out: str) -> str:
    hit = re.findall(r"^(?:FAILED|ERROR) (\S+::.+)$", out, re.M)
    return re.sub(r"\s+", " ", hit[0])[:200] if hit else out.strip().splitlines()[-1][:200]


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--out", type=Path)
    p.add_argument("--only", default="")
    p.add_argument("--resume", action="store_true", help="keep the rows already in --out and run the others")
    a = p.parse_args()
    rows = json.loads(a.out.read_text())["rows"] if a.resume else []
    done = {r["mutation"] for r in rows}
    todo = [m for m in MUTATIONS if (not a.only or m[0] in a.only.split(",")) and m[0] not in done]
    if not todo:
        print("nothing left to run")
        return 0
    with tempfile.TemporaryDirectory(prefix="roc-mut-") as d:
        copy = Path(d) / "repo"
        shutil.copytree(
            ROOT,
            copy,
            ignore=shutil.ignore_patterns(
                ".git", ".venv", "node_modules", ".run", "tools", "data", "build", "__pycache__", ".env"
            ),
        )
        for m in todo:
            for old, _ in pairs(m):
                n = (copy / m[2]).read_text().count(old)
                assert n == 1, f"{m[0]}: the text to replace occurs {n} times in {m[2]}: {old}"
        for where in (IT, UT):  # one run each: both directories have a conftest.py
            if tests := " ".join(sorted({m[5] for m in todo if m[5].startswith(where)})):
                code, out = run(copy, tests)
                assert code == 0, "the tests fail on the unchanged code:\n" + out[-3000:]
        print("unchanged code: tests pass", flush=True)
        for m in todo:
            name, what, file, _, _, tests = m
            f = copy / file
            src = mutated = f.read_text()
            for old, new in pairs(m):
                mutated = mutated.replace(old, new)
            f.write_text(mutated)
            compile(f.read_text(), file, "exec")
            code, out = run(copy, tests)
            f.write_text(src)
            caught = code == 1  # 1: tests ran and failed; anything else is not evidence
            rows.append(
                {
                    "mutation": name,
                    "breaks": what,
                    "file": file,
                    "caught": caught,
                    "test": tests.split("/")[-1],
                    "failure": reason(out).replace(str(copy), ""),
                }
            )
            print(f"{'caught  ' if caught else 'SURVIVED'} {name}: {rows[-1]['failure']}", flush=True)
            res = {**commit(), "mutations": len(rows), "caught": sum(r["caught"] for r in rows), "rows": rows}
            if a.out:
                a.out.parent.mkdir(parents=True, exist_ok=True)
                a.out.write_text(json.dumps(res, indent=1) + "\n")
    print(f"{res['caught']} of {res['mutations']} caught")
    return 0 if res["caught"] == res["mutations"] else 1


if __name__ == "__main__":
    sys.exit(main())
