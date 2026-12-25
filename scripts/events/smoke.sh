#!/usr/bin/env bash
# Build and start the event services, then check settings, a clean run, the checker itself, and one trial of
# each kind of failure. Used by CI. Leaves the stack running.
#   scripts/events/smoke.sh [--all]        --all: every failure scenario instead of the short list
set -euo pipefail
cd "$(dirname "$0")/../.."
OUT=.run/smoke
BUILD=${BUILD---build}  # BUILD= uses the images as they are
mkdir -p "$OUT"
ONLY=kill_ingest,kill_dispatch,kill_alerts,kill_core_broker,restart_alerts_db,cut_sessions_dispatch,partition_dispatch,duplicated_and_reordered,poison_event,slow_consumer
[ "${1:-}" = --all ] && ONLY=
scripts/events/gen_env.sh
docker compose -f deploy/events/compose.yaml up -d $BUILD --wait
python scripts/events/stack_check.py
RUN=s$(date +%s)
python scripts/events/loadgen.py --run "$RUN" --ledger "$OUT/clean.jsonl" --seconds 12
sleep 3
python scripts/events/check.py --ledger "$OUT/clean.jsonl"
python scripts/events/check_selftest.py "$OUT/clean.jsonl" "$OUT/selftest.json"
python scripts/events/chaos.py --trials 1 --seconds 12 --only "$ONLY" --out "$OUT/chaos.json"
echo "smoke PASS"
