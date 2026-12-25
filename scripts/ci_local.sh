#!/usr/bin/env bash
# Run the steps of .github/workflows/ci.yml locally (no GitHub). Log: results/ci_local.log, or $CI_LOG.
# The event-service steps need Docker and are skipped with EVENTS=0.
set -uo pipefail
cd "$(dirname "$0")/.."
LOG=${CI_LOG:-results/ci_local.log}
mkdir -p "$(dirname "$LOG")"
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
if [ "${EVENTS:-1}" = 1 ]; then
  step events-schemas     "python scripts/events/schemas.py check"
  step events-rederive    "python scripts/events/rederive.py"
  step events-integration "pytest -q -p no:cacheprovider backend/tests_integration"
  step events-rules       "docker run --rm -v '$PWD/deploy/events:/r:ro' -w /r --entrypoint promtool prom/prometheus:v3.17.0 test rules rules_test.yml"
  step events-stack       "scripts/events/smoke.sh"
  step events-e2e         "(cd web && npm run build) && scripts/events/e2e.sh"
fi
sed -i "s#$PWD#.#g; s#$HOME#~#g" "$LOG"
echo "ci_local result: $([ $fail = 0 ] && echo PASS || echo FAIL)" | tee -a "$LOG"
exit $fail
