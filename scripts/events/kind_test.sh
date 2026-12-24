#!/usr/bin/env bash
# Run the event services in a local kind cluster and test rolling restarts and pod kills under load.
# Needs kind, kubectl and the images (docker compose -f deploy/events/compose.yaml build). The compose stack must be
# down: both use the same host ports. The cluster is deleted at the end; KEEP=1 leaves it running.
#   scripts/events/kind_test.sh [--trials N] [--out FILE]
set -euo pipefail
cd "$(dirname "$0")/../.."
CLUSTER=roc-events
export KUBECONFIG=$PWD/.run/kind/kubeconfig
mkdir -p .run/kind
scripts/events/gen_env.sh
[ "${KEEP:-0}" = 1 ] || trap 'kind delete cluster --name $CLUSTER' EXIT
kind create cluster --name $CLUSTER --config deploy/k8s/kind-events.yaml ${KIND_NODE_IMAGE:+--image "$KIND_NODE_IMAGE"} --wait 90s
docker image inspect postgres:16-alpine >/dev/null 2>&1 || docker pull -q postgres:16-alpine
for i in roc-events/{ingest,dispatch,alerts,console,nats}:local postgres:16-alpine; do
  # docker save, not "kind load": with the containerd image store the latter asks for every platform of an image
  docker save --platform "$(docker version -f '{{.Server.Os}}/{{.Server.Arch}}')" "$i" | docker exec -i $CLUSTER-control-plane ctr -n k8s.io images import - >/dev/null
done
kubectl create namespace roc-events --dry-run=client -o yaml | kubectl apply -f - >/dev/null
kubectl -n roc-events create secret generic roc-env --from-env-file=deploy/events/.env
kubectl apply -f deploy/k8s/events.yaml
kubectl -n roc-events wait --for=condition=complete job/topology --timeout=180s
for d in ingest dispatch alerts console admin; do kubectl -n roc-events rollout status deploy/$d --timeout=180s; done
kubectl -n roc-events get pods
python scripts/events/kind_test.py "$@"
