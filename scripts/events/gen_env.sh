#!/usr/bin/env bash
# Write random secrets for the event services to deploy/events/.env (git-ignored, mode 600).
#   scripts/events/gen_env.sh [--force]
set -euo pipefail
cd "$(dirname "$0")/../.."
OUT=deploy/events/.env
if [ -f "$OUT" ] && [ "${1:-}" != "--force" ]; then echo "$OUT exists, keeping it"; exit 0; fi
r() { od -An -N"$1" -tx1 /dev/urandom | tr -d ' \n'; }
umask 077
{
  echo "ROC_JWT_SECRET=$(r 32)"
  for u in ADMIN INGEST DISPATCH ALERTS CONSOLE; do echo "NATS_${u}_PASSWORD=$(r 16)"; done
  echo "DISPATCH_DB_PASSWORD=$(r 16)"
  echo "ALERTS_DB_PASSWORD=$(r 16)"
  echo "ROC_USERS=operator:$(r 12):operator,viewer:$(r 12):viewer,gateway:$(r 12):gateway"
} >"$OUT"
echo "wrote $OUT"
