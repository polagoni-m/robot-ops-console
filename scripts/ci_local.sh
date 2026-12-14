#!/usr/bin/env bash
# Run the steps of .github/workflows/ci.yml locally (no GitHub). Log: results/ci_local.log
set -uo pipefail
cd "$(dirname "$0")/.."
LOG=results/ci_local.log
mkdir -p results
: >"$LOG"
fail=0
step() {
  local name=$1; shift
  echo "=== $name: $*" | tee -a "$LOG"
  if (eval "$@") >>"$LOG" 2>&1; then echo "--- PASS $name" | tee -a "$LOG"; else echo "--- FAIL $name" | tee -a "$LOG"; fail=1; fi
}
echo "ci_local $(date -Is) git $(git rev-parse --short HEAD 2>/dev/null)" | tee -a "$LOG"
step proto        "bash scripts/gen_proto.sh"
step ruff         "ruff check backend scripts && ruff format --check backend scripts"
step pytest       "pytest -q -p no:cacheprovider"
step tsc          "cd web && npx tsc -b --noEmit"
step eslint       "cd web && npx eslint ."
step vitest       "cd web && npx vitest run"
step e2e          "bash scripts/e2e.sh"
step viewer-qt    "cmake -S viewer-qt -B viewer-qt/build -DCMAKE_BUILD_TYPE=Release && cmake --build viewer-qt/build -j4 && (cd viewer-qt/build && ctest --output-on-failure)"
echo "ci_local result: $([ $fail = 0 ] && echo PASS || echo FAIL)" | tee -a "$LOG"
exit $fail
