#!/usr/bin/env bash
# Build the web app, start backend + simulated robots, run Playwright (Chromium), stop everything.
# Playwright's webServer starts/stops `vite preview` on :17173.
#   scripts/e2e.sh [--project=e2e|bench] [playwright args...]
set -euo pipefail
cd "$(dirname "$0")/.."
ROOT=$PWD
[ -f data/kitti/index.json ] || python scripts/prepare_kitti.py ${KITTI_RAW:+--raw "$KITTI_RAW"}
trap '"$ROOT/scripts/stack.sh" down >/dev/null 2>&1 || true' EXIT
scripts/stack.sh up --fleet "${FLEET:-5}" ${STACK_ARGS:-}
(cd web && npm run build >/dev/null)
cd web
if [[ " $* " == *" --project="* ]]; then npx playwright test "$@"; else npx playwright test --project=e2e "$@"; fi
