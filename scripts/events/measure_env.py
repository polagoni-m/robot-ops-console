"""What else was going on during a measurement: free disk space, code version, CPU used by other processes.

Repeat rule, fixed before the measurements: a trial is disturbed when processes outside this experiment used more
than half a CPU on average, or the hypervisor withheld more than 5% of the machine. A disturbed trial that passed is
set aside, kept in the result file and run again, at most twice. A slow trial is never repeated for being slow, and
a trial that lost or duplicated anything always counts.

Journal: with --journal, every attempt is on disk as soon as it ends, so a session that was stopped goes on with the
first trial it has no result for. An attempt that was cut off is listed as interrupted; one that ended in an error
stops the session until somebody has looked at it.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import subprocess
from pathlib import Path

from stack import KIND, ROOT, cid, sh

OTHER_LIMIT_PCT, STEAL_LIMIT_PCT = 50.0, 5.0
MAX_REPEATS = 2
TICKS = os.sysconf("SC_CLK_TCK")


def check_disk() -> None:
    """Stop before a long run fills a disk. ROC_DISK_GUARD="path:GB", for example "/:20". Unset: no check."""
    path, _, gb = os.environ.get("ROC_DISK_GUARD", "").rpartition(":")
    if path and (free := shutil.disk_usage(path).free / 2**30) < float(gb):
        raise SystemExit(f"stopping: {free:.1f} GB free, {gb} GB required")


def commit() -> dict:
    def git(*a: str) -> str:
        return subprocess.run(["git", "-C", str(ROOT), *a], capture_output=True, text=True).stdout.strip()

    return {
        "commit": git("rev-parse", "--short", "HEAD"),
        "uncommitted_changes": bool(git("status", "--porcelain", "--", "backend", "scripts", "deploy", "schemas")),
    }


def provenance() -> dict:
    """Which code produced a result file, and whether the running containers hold that code."""
    same = []
    for service in () if KIND else ("ingest", "dispatch", "alerts"):
        listing = sh("docker", "exec", cid(service), "sh", "-c", "cd /app/roc && find . -name '*.py' | xargs sha256sum")
        for line in listing.splitlines():
            digest, name = line.split()
            f = ROOT / "backend/roc" / name
            same.append(f.exists() and hashlib.sha256(f.read_bytes()).hexdigest() == digest)
    return {**commit(), "containers_run_this_code": all(same) if same else None}


def why_repeat(load: dict) -> str | None:
    """The reason to set a trial aside, or None."""
    if load.get("wall_clock_went_back"):
        return "the wall clock went back, so commit times are ambiguous"
    if load["steal_pct"] > STEAL_LIMIT_PCT:
        return f"the hypervisor withheld {load['steal_pct']}% of the machine (limit {STEAL_LIMIT_PCT:g}%)"
    if load["other_cpu_pct"] > OTHER_LIMIT_PCT:
        names = ", ".join(f"{k} {v}%" for k, v in load["top"].items())
        return f"other processes used {load['other_cpu_pct']}% of a CPU (limit {OTHER_LIMIT_PCT:g}%): {names}"
    return None


class Journal:
    """Every attempt of every trial, in order. In memory, and also in a file when a session can be resumed."""

    def __init__(self, path: Path | None, plan: dict):
        self.path, self.rows = path, []
        head = {"plan": json.loads(json.dumps(plan)), **commit()}
        if path and path.exists():
            text = path.read_text()
            path.write_text(text := text[: text.rfind("\n") + 1])  # a line cut off by a power loss
            lines = [json.loads(x) for x in text.splitlines()]
            if lines[0] != head or head["uncommitted_changes"]:
                raise SystemExit(f"{path} belongs to other code or another plan; move it away to start again")
            self.rows = lines[1:]
            errors = [f"{r['trial']}: {r['error']}" for r in self.rows if "error" in r]
            if errors:
                raise SystemExit(f"{path} has trials that ended in an error: {errors}")
        elif path:
            path.parent.mkdir(parents=True, exist_ok=True)
            self._append(head)
        self._write({"session": sum("session" in r for r in self.rows) + 1})

    def _append(self, row: dict) -> None:
        with self.path.open("a") as f:
            f.write(json.dumps(row) + "\n")
            f.flush()
            os.fsync(f.fileno())

    def _write(self, row: dict) -> None:
        self.rows.append(row)
        if self.path:
            self._append(row)

    def final(self, trial: str) -> dict | None:
        return next((r["result"] for r in self.rows if r.get("trial") == trial and r.get("counts")), None)

    def set_aside(self, trial: str) -> list[dict]:
        rows = (r for r in self.rows if r.get("trial") == trial and r.get("counts") is False)
        return [{"reason": r["reason"], **r["result"]} for r in rows]

    def started(self, trial: str) -> None:
        self._write({"trial": trial, "started": True})

    def error(self, trial: str, e: Exception) -> None:
        self._write({"trial": trial, "error": repr(e)[:2000]})

    def ended(self, trial: str, result: dict, passed: bool = True) -> bool:
        """Records an attempt; True when it counts."""
        reason = why_repeat(result["other_load"])
        counts = not (passed and reason and len(self.set_aside(trial)) < MAX_REPEATS)
        self._write({"trial": trial, "counts": counts, "reason": reason, "result": result})
        return counts

    def summary(self) -> dict:
        """How the session went: interruptions are attempts that started and have no record of an end."""
        open_, cut = None, []
        for r in self.rows:
            if r.get("started") or "session" in r:
                if open_:
                    cut.append(open_)
                open_ = r.get("trial")
            else:
                open_ = None
        return {"sessions": sum("session" in r for r in self.rows), "interrupted": cut}


class OtherLoad:
    """CPU used by processes that belong neither to this experiment nor to its containers, Docker or the kernel."""

    def __init__(self):
        self.before = self._processes()
        self.stat = self._stat()

    @staticmethod
    def _stat() -> list[int]:
        return [int(x) for x in Path("/proc/stat").read_text().splitlines()[0].split()[1:9]]

    @staticmethod
    def _processes() -> dict[int, tuple[int, int, str, bool]]:
        out = {}
        for d in Path("/proc").iterdir():
            if not d.name.isdigit():
                continue
            try:
                head, _, rest = (d / "stat").read_text().rpartition(")")
                f = rest.split()
                cgroup = (d / "cgroup").read_text()
                kernel = not (d / "cmdline").read_bytes()
            except (OSError, ValueError):
                continue
            mine = kernel or "docker" in cgroup or "containerd" in cgroup or "kubelet" in cgroup
            out[int(d.name)] = (int(f[1]), int(f[11]) + int(f[12]), head.split("(", 1)[1], mine)
        return out

    def result(self) -> dict:
        now, stat = self._processes(), self._stat()
        delta = [b - a for a, b in zip(self.stat, stat, strict=True)]
        seconds = sum(delta) / TICKS / (os.cpu_count() or 1)
        family = {os.getpid()}
        while more := {p for p, v in now.items() if v[0] in family} - family:
            family |= more
        used: dict[str, float] = {}
        for pid, (_, ticks, name, mine) in now.items():
            if not mine and pid not in family:
                used[name] = used.get(name, 0) + (ticks - self.before.get(pid, (0, 0))[1]) / TICKS / seconds * 100
        top = sorted(used.items(), key=lambda x: -x[1])[:3]
        r = {
            "other_cpu_pct": round(sum(used.values()), 1),
            "steal_pct": round(100 * delta[7] / max(1, sum(delta)), 2),
            "top": {k: round(v, 1) for k, v in top if v >= 1},
        }
        r["disturbed"] = r["other_cpu_pct"] > OTHER_LIMIT_PCT or r["steal_pct"] > STEAL_LIMIT_PCT
        return r
