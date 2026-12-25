"""Diagnosis: what happens beyond the limit, and do the client's repeats keep it going? Run from the repo.
300 progress reports/s (always past the limit). Clients wait 0.2 s (as published) or 5 s before repeating. Alternating.
Every 0.2 s: messages stored in PROGRESS and MISSIONS, dispatch-progress acknowledged position, lag."""
import asyncio, json, sys, threading, time, types
from pathlib import Path
sys.path.insert(0, "scripts/events")
import bench_load
from clock import WallClock, now
from stack import get_json, login
src = Path("scripts/events/bench_load.py").read_text(); assert src.count("asyncio.sleep(0.2)") >= 1
print("sleep(0.2) occurrences", src.count("asyncio.sleep(0.2)"))
def variant(wait):
    a, b = src.split("async def until_answered", 1); b = b.replace("asyncio.sleep(0.2)", f"asyncio.sleep({wait})", 1)
    m = types.ModuleType("bl"); m.__file__ = bench_load.__file__; exec(compile(a + "async def until_answered" + b, "bl", "exec"), m.__dict__); return m
def jsz():
    d = get_json("http://127.0.0.1:18222/jsz?streams=true&consumers=true"); o = {}
    for acc in d.get("account_details", []):
        for s in acc.get("stream_detail", []):
            o[s["name"]] = s["state"]["last_seq"]
            for c in s.get("consumer_detail") or []: o[c["name"]] = [c["ack_floor"]["stream_seq"], c["num_pending"], c["num_ack_pending"], c["num_redelivered"]]
    return o
async def main():
    tag, wait, dest = sys.argv[1:4]; wall = WallClock(); m = variant(wait); rows = []; stop = threading.Event()
    def sample():
        while not stop.is_set():
            try: rows.append((now(), jsz()))
            except OSError: pass
            time.sleep(0.2)
    t = threading.Thread(target=sample, daemon=True); t.start()
    r = await m.missions_step(300, 15, login("gateway"), login("operator"), m.CpuMeter(), wall)
    stop.set(); t.join()
    ev = r.pop("events"); done = sorted((e[0] + e[1]) / 1e5 for e in ev); n = len(ev)
    import bisect
    win = min((bisect.bisect(done, x / 10 + 5) - bisect.bisect(done, x / 10)) for x in range(0, 101))
    gap = max(b - a for a, b in zip([0.0] + done, done)); late = [x for x in done if x > 15]
    dr = len(late) / (done[-1] - 15) if len(late) > 1 else None
    from stack import query
    P = "('EN_ROUTE','LOADED','COMPLETED')"  # the stack is fresh, so all rows belong to this run
    h = query("dispatch", f"SELECT count(*) AS n, count(DISTINCT (mission_id, state)) AS d FROM mission_history WHERE state IN {P}")[0]
    al = query("alerts", f"SELECT count(*) AS n, count(DISTINCT (mission_id, state)) AS d FROM robot_timeline WHERE state IN {P}")[0]
    fin = query("dispatch", "SELECT count(*) AS n FROM missions WHERE state = 'COMPLETED' AND version = 5")[0]["n"]
    once = h["n"] == h["d"] == al["n"] == al["d"] == n and fin == n // 3
    o = {"tag": tag, "collapse": win < 150, "min_5s_window": win, "longest_standstill_s": round(gap, 2), "committed_per_s": r["committed_per_s"], "repeats": r["retried_requests"],
         "drain_s": r["drain_s"], "drain_rate": dr and round(dr), "all_effects_once": once, "writes_s": r["containers"]["nats-core"]["disk_writes_per_s"], "ingest_cpu": r["containers"]["ingest"]["cpu_pct"], "p50_ms": r["full_path"]["p50_ms"]}
    Path(dest).write_text(json.dumps({**o, "wait": wait, "result": r, "samples": rows, "events": ev})); print(json.dumps(o), flush=True)
asyncio.run(main())
