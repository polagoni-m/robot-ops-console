"""Remote diagnostics: a zip bundle with recent logs, metrics, config and version for one robot."""

from __future__ import annotations

import io
import json
import platform
import subprocess
import sys
import time
import zipfile

from . import __version__
from .config import REPO_ROOT, Settings
from .hub import Hub


def _git_sha() -> str:
    import os

    if os.environ.get("ROC_GIT_SHA"):
        return os.environ["ROC_GIT_SHA"]
    try:
        return (
            subprocess.check_output(
                ["git", "-C", str(REPO_ROOT), "rev-parse", "--short", "HEAD"], stderr=subprocess.DEVNULL, timeout=2
            )
            .decode()
            .strip()
        )
    except Exception:
        return "unknown"


def version_info() -> dict:
    return {
        "roc_version": __version__,
        "git_sha": _git_sha(),
        "python": sys.version.split()[0],
        "platform": platform.platform(),
    }


def build_bundle(hub: Hub, robot_id: str, settings: Settings, metrics_text: str) -> bytes:
    r = hub.robots[robot_id]
    robot_metrics = [
        line
        for line in metrics_text.splitlines()
        if line.startswith("#") or f'robot="{robot_id}"' in line or "robot=" not in line
    ]
    manifest = {
        "robot_id": robot_id,
        "generated_at": time.time(),
        "files": ["logs.txt", "events.jsonl", "metrics.prom", "telemetry.json", "config.json", "version.json"],
    }
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
        z.writestr("manifest.json", json.dumps(manifest, indent=2))
        z.writestr(
            "logs.txt",
            "\n".join(
                f"{time.strftime('%Y-%m-%dT%H:%M:%S', time.gmtime(e['stamp']))}Z {e['level']:5s} {e['text']}"
                for e in r.logs
            )
            + "\n",
        )
        z.writestr("events.jsonl", "\n".join(json.dumps(e) for e in r.events) + "\n")
        z.writestr("metrics.prom", "\n".join(robot_metrics) + "\n")
        z.writestr("telemetry.json", json.dumps({"summary": hub.summary(robot_id), "latest": r.telemetry}, indent=2))
        z.writestr("config.json", json.dumps(settings.public_dict(), indent=2))
        z.writestr("version.json", json.dumps({**version_info(), "bridge_kind": r.kind}, indent=2))
    return buf.getvalue()
