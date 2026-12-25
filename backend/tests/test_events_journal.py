"""The record of measurement attempts: nothing is lost, repeated or hidden when a session is interrupted."""

import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts/events"))
import measure_env  # noqa: E402
from measure_env import MAX_REPEATS, Journal  # noqa: E402

QUIET = {"other_cpu_pct": 3.0, "steal_pct": 0.0, "top": {}, "disturbed": False}
BUSY = {"other_cpu_pct": 120.0, "steal_pct": 0.0, "top": {"compiler": 118.0}, "disturbed": True}


@pytest.fixture(autouse=True)
def clean_tree(monkeypatch):
    monkeypatch.setattr(measure_env, "commit", lambda: {"commit": "abc", "uncommitted_changes": False})


def attempt(j: Journal, trial: str, load: dict, passed: bool = True, **result) -> bool:
    j.started(trial)
    return j.ended(trial, {"other_load": load, **result}, passed)


def test_a_disturbed_trial_is_set_aside_with_its_reason():
    j = Journal(None, {})
    assert not attempt(j, "a", BUSY, n=1)
    assert attempt(j, "a", QUIET, n=2)
    assert j.final("a")["n"] == 2
    (r,) = j.set_aside("a")
    assert r["n"] == 1 and "120.0% of a CPU" in r["reason"] and "compiler 118.0%" in r["reason"]


def test_a_failed_trial_counts_even_when_disturbed_and_repeats_are_limited():
    j = Journal(None, {})
    assert attempt(j, "failed", BUSY, passed=False)
    for _ in range(MAX_REPEATS):
        assert not attempt(j, "busy", BUSY)
    assert attempt(j, "busy", BUSY)


def test_a_resumed_session_keeps_results_and_lists_the_interrupted_attempt(tmp_path):
    f = tmp_path / "j.jsonl"
    j = Journal(f, {"trials": 2})
    attempt(j, "a", BUSY, n=1)
    attempt(j, "a", QUIET, n=2)
    j.started("b")  # and the power goes while the result is being written
    with f.open("a") as h:
        h.write('{"trial": "b", "cou')
    j = Journal(f, {"trials": 2})
    assert j.final("a")["n"] == 2 and len(j.set_aside("a")) == 1 and j.final("b") is None
    attempt(j, "b", QUIET)
    assert j.summary() == {"sessions": 2, "interrupted": ["b"]}


def test_a_journal_of_another_plan_or_commit_is_refused(tmp_path, monkeypatch):
    f = tmp_path / "j.jsonl"
    Journal(f, {"trials": 2})
    with pytest.raises(SystemExit, match="other code or another plan"):
        Journal(f, {"trials": 3})
    monkeypatch.setattr(measure_env, "commit", lambda: {"commit": "def", "uncommitted_changes": False})
    with pytest.raises(SystemExit, match="other code or another plan"):
        Journal(f, {"trials": 2})


def test_an_error_is_not_skipped_by_starting_again(tmp_path):
    f = tmp_path / "j.jsonl"
    j = Journal(f, {})
    j.started("a")
    j.error("a", RuntimeError("some progress events had no effect"))
    assert "no effect" in json.loads(f.read_text().splitlines()[-1])["error"]
    with pytest.raises(SystemExit, match="ended in an error"):
        Journal(f, {})
