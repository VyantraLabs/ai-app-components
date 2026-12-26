#!/usr/bin/env bash
# deps.sh up|down|status : the dependencies in namespace aiplane-deps.
# CENTRIFUGO_BROKER=valkey (default) | redis picks the Centrifugo engine broker.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
guard
case "${1:-}" in
  up)
    kc apply -f "$HERE/deps/00-namespace.yaml"
    # Same dynamic config (fairness) as a self-hosted server and compose.
    kc -n aiplane-deps create configmap temporal-dynamicconfig \
      --from-file=dynamicconfig.yaml="$REPO/deploy/temporal/dynamicconfig.yaml" --dry-run=client -o yaml | kc apply -f -
    kc -n aiplane-deps delete deploy/nats --ignore-not-found   # NATS was a Deployment without a store; it is a StatefulSet now
    kc apply -f "$HERE/deps/"
    broker="${CENTRIFUGO_BROKER:-valkey}"
    case "$broker" in valkey|redis) ;; *) echo "CENTRIFUGO_BROKER must be valkey or redis" >&2; exit 2;; esac
    kc -n aiplane-deps set env deploy/centrifugo "CENTRIFUGO_ENGINE_REDIS_ADDRESS=redis://$broker.aiplane-deps.svc:6379"
    for w in statefulset/postgres deploy/valkey deploy/redis deploy/temporal statefulset/nats deploy/centrifugo deploy/minio; do
      kc -n aiplane-deps rollout status "$w" --timeout=300s
    done
    kc -n aiplane-deps wait --for=condition=complete job/minio-init job/temporal-ns-init --timeout=300s ;;
  down) kc delete ns aiplane-deps --ignore-not-found ;;   # also deletes the PVCs (data)
  status) kc -n aiplane-deps get pods,svc,pvc,job ;;
  *) echo "usage: deps.sh up|down|status" >&2; exit 2 ;;
esac
