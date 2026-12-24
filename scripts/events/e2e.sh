#!/usr/bin/env bash
# Playwright tests of the Missions page against the running event services. Needs: (cd web && npm run build)
set -euo pipefail
cd "$(dirname "$0")/../../web"
export ROC_API_URL=http://127.0.0.1:18003 ROC_DISPATCH_URL=http://127.0.0.1:18001
E2E_USERS=$(sed -n 's/^ROC_USERS=//p' ../deploy/events/.env)
export E2E_USERS
npx playwright test --project=events "$@"
