#!/usr/bin/env python3
"""JSON Schemas of the events, generated from the models in roc.events.envelope.

scripts/events/schemas.py check            compare models with schemas/events/ (exit 1 on a difference)
scripts/events/schemas.py write            regenerate; refuses a breaking change to an existing version
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

from roc.events.envelope import REGISTRY, Envelope

OUT = Path(__file__).resolve().parents[2] / "schemas/events"


def schema_for(type_: str, version: int) -> dict:
    s = Envelope.model_json_schema()
    s["$schema"] = "https://json-schema.org/draft/2020-12/schema"
    s["title"] = f"{type_} v{version}"
    s["properties"]["type"] = {"const": type_}
    s["properties"]["schema_version"] = {"const": version}
    s["properties"]["data"] = REGISTRY[(type_, version)].model_json_schema()
    s["required"] = sorted({*s["required"], "time"})
    return s


def breaking_changes(old: dict, new: dict) -> list[str]:
    """Changes that need a new schema_version. Old readers must accept new events and the other way round."""
    o, n = old["properties"]["data"], new["properties"]["data"]
    out = []
    if set(o["required"]) != set(n["required"]):
        out.append(f"required fields differ: {sorted(set(o['required']) ^ set(n['required']))}")
    for k, v in o["properties"].items():
        if k not in n["properties"]:
            out.append(f"field removed: {k}")
        elif {a: b for a, b in v.items() if a != "description"} != {
            a: b for a, b in n["properties"][k].items() if a != "description"
        }:
            out.append(f"field changed: {k}")
    return out


def main() -> int:
    write = sys.argv[1:] == ["write"]
    if not write and sys.argv[1:] != ["check"]:
        print(__doc__)
        return 2
    bad = 0
    OUT.mkdir(parents=True, exist_ok=True)
    for t, v in sorted(REGISTRY):
        p = OUT / f"{t}.v{v}.json"
        new = schema_for(t, v)
        old = json.loads(p.read_text()) if p.exists() else None
        if old == new:
            continue
        breaks = breaking_changes(old, new) if old else []
        if write and not breaks:
            p.write_text(json.dumps(new, indent=2) + "\n")
            print(f"wrote {p.name}")
        else:
            bad = 1
            print(f"{p.name}: {'; '.join(breaks) or 'out of date'}")
    return bad


if __name__ == "__main__":
    sys.exit(main())
