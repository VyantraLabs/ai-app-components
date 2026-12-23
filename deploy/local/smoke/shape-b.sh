#!/usr/bin/env bash
# Shape B (durable-jobs) end to end. NATS, Centrifugo and MinIO are scaled to 0 for the whole run (restored on exit).
# Usage: shape-b.sh
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"; guard
NS=aiplane-shape-b; DB=aiplane_shape_b
trap 'echo "-- restoring dependencies"; deps_scale 1 nats centrifugo minio' EXIT
preclean $NS
ensure_roles; create_db $DB
echo "-- scaling NATS, Centrifugo, MinIO to 0"; deps_scale 0 nats centrifugo minio
ns_up $NS
secret $NS aiplane-owner-db "url=$(dsn aiplane_owner $DB)"
secret $NS aiplane-worker-db "url=$(dsn aiplane_worker $DB)"
secret $NS aiplane-redis url=redis://valkey.aiplane-deps.svc:6379
secret $NS aiplane-host-api token=stub-token
stub_up $NS
kc -n $NS set env deploy/stubhost STUBHOST_GATEWAY_DELAY_S=40 >/dev/null; kc -n $NS rollout status deploy/stubhost --timeout=60s >/dev/null
shape_install durable-jobs $NS
evidence $NS
"$PY" "$SMOKE/smoke_b.py" $NS 2>&1 | grep -v '^$' || { echo "SMOKE B FAIL"; exit 1; }
echo "-- worker logs mention of NATS / events (expect events off):"
kc -n $NS logs deploy/aiplane-worker-bulk --tail=200 2>&1 | grep -i -E "nats|event" | head -5 || true
echo "-- uninstall"; shape_down $NS $DB
