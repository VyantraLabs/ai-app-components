#!/usr/bin/env bash
# Creates the local kind cluster aiplane-local with Calico and proves NetworkPolicy is enforced.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
CALICO_VERSION=v3.32.4

avail_gb=$(df -g /System/Volumes/Data 2>/dev/null | awk 'NR==2{print $4}' || echo 99)
[ "${avail_gb:-99}" -ge 8 ] || { echo "refusing: only ${avail_gb} GB free (< 8)" >&2; exit 3; }

if kind get clusters 2>/dev/null | grep -qx "$CLUSTER"; then
  echo "cluster $CLUSTER exists, skipping create"
else
  kind create cluster --name "$CLUSTER" --config "$HERE/kind-config.yaml"
fi
guard   # after create: kind has switched the current context to ours

kc apply -f "https://raw.githubusercontent.com/projectcalico/calico/${CALICO_VERSION}/manifests/calico.yaml"
kc -n kube-system rollout status ds/calico-node --timeout=300s
kc -n kube-system rollout status deploy/calico-kube-controllers --timeout=300s
kc -n kube-system rollout status deploy/coredns --timeout=300s
kc wait --for=condition=Ready nodes --all --timeout=300s

# NetworkPolicy enforcement proof in a throwaway namespace.
NS=aiplane-netpol-proof
kc delete ns "$NS" --ignore-not-found --wait >/dev/null
kc create ns "$NS"
trap 'kc delete ns "$NS" --ignore-not-found --wait=false >/dev/null' EXIT
kc -n "$NS" run server --image=nginx:alpine --port=80 --labels=app=server
kc -n "$NS" run client --image=busybox:1.37 --labels=app=client --command -- sleep 3600
kc -n "$NS" wait --for=condition=Ready pod/server pod/client --timeout=180s
IP=$(kc -n "$NS" get pod server -o jsonpath='{.status.podIP}')
echo "--- before policy (must connect)"
kc -n "$NS" exec client -- wget -q -T 5 -O /dev/null "http://$IP" && echo "BEFORE: connected"
kc -n "$NS" apply -f - <<YAML
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata: {name: deny-all}
spec: {podSelector: {}, policyTypes: [Ingress, Egress]}
YAML
sleep 5
echo "--- after deny-all (must be blocked)"
if kc -n "$NS" exec client -- wget -q -T 5 -O /dev/null "http://$IP"; then
  echo "AFTER: connected -> NetworkPolicy NOT enforced" >&2; exit 4
else
  echo "AFTER: blocked -> NetworkPolicy enforced"
fi
