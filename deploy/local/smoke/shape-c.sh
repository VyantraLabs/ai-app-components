#!/usr/bin/env bash
# Shape C (realtime = the bridge) end to end. PostgreSQL, Temporal, MinIO and the second cache (redis) are scaled to 0 for the
# whole run (restored on exit): the bridge needs NATS, the cache and Centrifugo only. Usage: shape-c.sh
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"; guard
NS=aiplane-shape-c
trap 'echo "-- restoring dependencies"; deps_scale 1 postgres temporal minio redis' EXIT
preclean $NS
echo "-- scaling PostgreSQL, Temporal, MinIO, redis to 0"; deps_scale 0 temporal minio redis postgres
ns_up $NS
secret $NS aiplane-redis url=redis://valkey.aiplane-deps.svc:6379
secret $NS aiplane-nats url=nats://nats.aiplane-deps.svc:4222
secret $NS aiplane-centrifugo api-key=dev-api-key-change-me
secret $NS aiplane-host-api token=stub-token
stub_up $NS
shape_install realtime $NS
evidence $NS
"$PY" "$SMOKE/smoke_c.py" $NS 2>&1 | grep -v '^$' || { echo "SMOKE C FAIL"; exit 1; }
echo "-- bridge log (no ids, no secrets expected):"; kc -n $NS logs deploy/aiplane-bridge --tail=8 2>&1 | cut -c1-200
echo "-- restoring PostgreSQL before the uninstall"; deps_scale 1 postgres
echo "-- uninstall"; shape_down $NS ""
