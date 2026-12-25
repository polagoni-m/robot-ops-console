#!/usr/bin/env bash
# Every measurement in docs/EVENT_SERVICES.md, in one go, on an otherwise idle machine. Images must be built.
# The stack starts from empty volumes for each part, so data does not pile up.
#   ROC_DISK_GUARD=/:20 scripts/events/measure.sh
set -uo pipefail
cd "$(dirname "$0")/../.."
OUT=results/events; mkdir -p $OUT .run; rm -rf $OUT/raw
C="docker compose -f deploy/events/compose.yaml"
fresh() { $C down -v >/dev/null 2>&1; $C up -d --no-build --wait >/dev/null 2>&1 || { echo "stack did not start"; exit 1; }; }
say() { echo "== $(date +%T) $*"; }
say load; fresh
python scripts/events/bench_load.py --only telemetry --out .run/lt.json --raw $OUT/raw || exit 1
fresh
python scripts/events/bench_load.py --only missions --out .run/lm.json --raw $OUT/raw || exit 1
python - <<'P' || exit 1
import json
a, b = (json.load(open(f".run/{f}.json")) for f in ("lt", "lm"))
json.dump({**a, "missions": b["missions"]}, open("results/events/load.json", "w"), indent=1)
P
say "load, core broker flushing once a second"; export NATS_CORE_SYNC=1s; fresh
python scripts/events/bench_load.py --only missions --mission-rates "${FAST_RATES:-50,100,200,300,400,600}" --out $OUT/load_core_1s.json --raw $OUT/raw --raw-for load_core_1s.json || exit 1
unset NATS_CORE_SYNC; $C down -v >/dev/null 2>&1
say "broker flush cost"
python scripts/events/bench_broker.py --out $OUT/broker_sync.json || exit 1
say settings; fresh
python scripts/events/stack_check.py --out $OUT/stack.json | tail -1
python scripts/events/loadgen.py --run "st$(date +%s)" --ledger .run/selftest.jsonl && sleep 4
python scripts/events/check_selftest.py .run/selftest.jsonl $OUT/checker_selftest.json || exit 1
say faults
python scripts/events/chaos.py --trials "${TRIALS:-5}" --out $OUT/chaos.json --raw $OUT/raw
python scripts/events/rederive.py
$C down -v >/dev/null 2>&1
say done
