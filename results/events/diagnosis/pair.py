"""One old/new pair: CPU time per event and the Windows log. Usage: pair.py DIR SCRATCH"""
import glob, json, statistics as st, sys
from pathlib import Path
P, S = Path(sys.argv[1]), sys.argv[2]
host = []
for f in glob.glob(S + "/hostlog_*.csv"):
    for l in open(f, encoding="ascii", errors="replace").read().splitlines()[1:]:
        x = l.split(",")
        try: host.append((int(x[0]), *map(float, x[1:5])))
        except (ValueError, IndexError): pass
out = {}
for w in ("old", "new"):
    raw = json.loads((P / f"{w}.json").read_text())["telemetry"]["steps"][0]
    rows = raw["raw"]; a, b = (int((P / f"{w}.{x}").read_text()) for x in ("start", "end"))
    h = [x for x in host if a <= x[0] <= b]
    us = lambda s, per: [1e4 * r["containers"][s]["cpu_pct"] / per(r) for r in rows]
    out[w] = {"committed": [r["committed_per_s"] for r in rows], "ingest_us": us("ingest", lambda r: r["offered_per_s"]),
              **{f"{s}_us": us(s, lambda r: r["committed_per_s"]) for s in ("alerts", "alerts-db")}, "set_aside": len(raw["disturbed_and_repeated"]),
              "cores_outside": st.mean(x[1] for x in h) if h else None, "speed": st.mean(x[2] for x in h) if h else None, "util": st.mean(x[3] for x in h) if h else None, "temp_c": st.mean(x[4] for x in h) - 273 if h else None}
    print(w, {k: [round(y, 1) for y in v] if isinstance(v, list) else v and round(v, 2) for k, v in out[w].items()})
for k in ("ingest_us", "alerts_us", "alerts-db_us"):
    print(k, "new/old", round(st.median(out["new"][k]) / st.median(out["old"][k]), 3))
c = [out[w]["cores_outside"] for w in ("old", "new")]
print("NO WINDOWS LOG" if None in c else f"DISTURBED: {c[0]:.2f} and {c[1]:.2f} cores outside WSL" if abs(c[0] - c[1]) > 1 else "pair ok")
(P / "summary.json").write_text(json.dumps(out))
