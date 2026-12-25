#!/usr/bin/env python3
"""Two diagnosis blocks on the measured code: older against current service code, and load beyond the flushed limit.

  python results/events/diagnosis/summarise.py          write results/events/diagnosis.json from the runs in this directory
  python results/events/diagnosis/summarise.py --check  exit 1 if it would change

The rules were written down before the first run: RULES_versions.txt and RULES_overload.txt. diag.sh ran both blocks, with overload.py and
pair.py; windows_log.ps1 recorded the host's load, CPU speed and temperature (names of other programs are left out of the log here).
"""

from __future__ import annotations

import bisect
import json
import lzma
import statistics as st
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
RES = HERE.parent


def read(p: Path):
    return json.loads(lzma.decompress(p.read_bytes()) if p.suffix == ".xz" else p.read_bytes())


def lo_hi(xs) -> dict:
    return {"min": min(xs), "max": max(xs)}


def versions() -> dict:
    host = [tuple(map(float, x.split(","))) for x in (HERE / "windows_log.csv").read_text().splitlines()[1:]]
    rows = {"old": [], "new": []}
    pairs = []
    for n in (1, 2, 3):
        d = HERE / f"pair{n}"
        p = {}
        for w in rows:
            trials = read(d / f"{w}.json")["telemetry"]["steps"][0]["raw"]
            a, b = (float((d / f"{w}.{x}").read_text()) for x in ("start", "end"))
            log = [h for h in host if a <= h[0] <= b]
            cpu = {
                s: st.median(1e4 * t["containers"][s]["cpu_pct"] / t[per] for t in trials)
                for s, per in (("ingest", "offered_per_s"), ("alerts", "committed_per_s"), ("alerts-db", "committed_per_s"))
            }
            p[w] = {
                "cpu_us_per_event": cpu,
                "cores_outside_wsl": round(st.mean(h[1] for h in log), 2),
                "cpu_speed_pct": round(st.mean(h[2] for h in log), 1),
                "temperature_c": round(st.mean(h[4] for h in log) - 273, 1),
            }
            rows[w] += trials
        p["new_over_old"] = {k: round(v / p["old"]["cpu_us_per_event"][k], 2) for k, v in p["new"]["cpu_us_per_event"].items()}
        pairs.append(p)
    ingest = lambda ts: lo_hi([round(1e4 * t["containers"]["ingest"]["cpu_pct"] / t["offered_per_s"]) for t in ts])  # noqa: E731
    session = next(s for s in read(RES / "load.json")["telemetry"]["steps"] if s["offered_per_s"] == 1250)["raw"]
    ratios = [r for p in pairs for r in p["new_over_old"].values()]
    return {
        "trials": sum(map(len, rows.values())),
        "sustained": sum(t["sustained"] for ts in rows.values() for t in ts),
        "committed_per_s": lo_hi([t["committed_per_s"] for ts in rows.values() for t in ts]),
        "new_over_old_pct": {k: round(100 * v) for k, v in lo_hi(ratios).items()},
        "code_cost": any(all(p["new_over_old"][k] >= 1.10 for p in pairs) for k in pairs[0]["new_over_old"]),
        "ingest_us_per_event_new": ingest(rows["new"]),
        "ingest_us_per_event_full_session": ingest(session),
        "pairs": pairs,
    }


def done_times(events: list) -> list[float]:
    return sorted((e[0] + e[1]) / 1e5 for e in events)


def window(done: list[float], length: float, end: float) -> int:
    """Fewest dispatch commits in any stretch of `length` seconds while reports were being sent."""
    steps = range(int(10 * (end - length)) + 1)
    return min(bisect.bisect(done, x / 10 + length) - bisect.bisect(done, x / 10) for x in steps)


def overload() -> dict:
    out: dict = {}
    for v, name in (("A", "published"), ("B", "patient"), ("C", "limit_50")):
        runs = []
        for n in (1, 2, 3):
            d = read(HERE / f"round{n}" / f"{v}.json.xz")
            done, r = done_times(d["events"]), d["result"]
            late = [x for x in done if x > 15]
            runs.append(
                {
                    "fewest_in_5s": window(done, 5, 15),
                    "standstill_s": round(max(b - a for a, b in zip([0.0, *done], done, strict=False)), 2),
                    "committed_per_s": r["committed_per_s"],
                    "repeats": r["retried_requests"],
                    "drain_s": r["drain_s"],
                    "drain_per_s": round(len(late) / (done[-1] - 15)),
                    "ingest_cpu_pct": r["containers"]["ingest"]["cpu_pct"],
                    "every_effect_once": d["all_effects_once"],
                }
            )
        out[name] = {"runs": runs, **{k: lo_hi([x[k] for x in runs]) for k in runs[0] if k != "every_effect_once"}}
    every = [x for v in out.values() for x in v["runs"]]  # all nine
    out["runs"] = len(every)
    out["collapses"] = sum(x["fewest_in_5s"] < 150 for x in every)
    out["effects_once"] = sum(x["every_effect_once"] for x in every)
    # the full session, first trial of each rate
    for rate in (100, 150):
        d = read(RES / f"raw/load_missions_{rate}.json.xz")
        done = done_times(d["events"])
        late = [x for x in done if x > d["seconds"]]
        out[f"session_{rate}"] = {"fewest_in_8s": window(done, 8, d["seconds"]), "offered_in_8s": 8 * rate, "drain_per_s": round(len(late) / (done[-1] - d["seconds"]))}
        out[f"session_{rate}"].update({"fewest_in_12s": window(done, 12, d["seconds"]), "offered_in_12s": 12 * rate})
    out["cost_at_1000"] = {
        k: lo_hi([read(p)["telemetry"]["steps"][0]["raw"][0]["committed_per_s"] for p in sorted((HERE / "cost").glob(f"*-{k}.json"))])
        for k in ("2000", "50")
    }
    return out


def main() -> int:
    text = json.dumps({"versions": versions(), "overload": overload()}, indent=1) + "\n"
    f = RES / "diagnosis.json"
    if "--check" in sys.argv:
        same = f.exists() and f.read_text() == text
        print("diagnosis.json follows from the runs" if same else "diagnosis.json differs from the runs")
        return 0 if same else 1
    f.write_text(text)
    print(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
