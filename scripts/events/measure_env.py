"""What else was going on during a measurement: free disk space, code version, CPU used by other processes.

Repeat rule, fixed before the measurements: a trial is disturbed when processes outside this experiment used more
than half a CPU on average, or the hypervisor withheld more than 5% of the machine. A disturbed trial that passed is
set aside, kept in the result file and run again, at most twice. A slow trial is never repeated for being slow, and
a trial that lost or duplicated anything always counts.
"""

from __future__ import annotations

import hashlib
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
