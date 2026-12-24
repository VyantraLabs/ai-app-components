#!/usr/bin/env bash
# Shape E (chat application: chat-api + retrieval-api + bridge) end to end. Temporal and MinIO are scaled to 0 for the whole run
# (restored on exit): the shape needs PostgreSQL, the cache, NATS and Centrifugo only. Usage: shape-e.sh
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"; guard
NS=aiplane-shape-e; DB=aiplane_shape_e
trap 'echo "-- restoring dependencies"; deps_scale 1 temporal minio redis' EXIT
preclean $NS
ensure_roles; create_db $DB
echo "-- scaling Temporal, MinIO and the second cache (redis) to 0"; deps_scale 0 temporal minio redis
ns_up $NS
secret $NS aiplane-owner-db "url=$(dsn aiplane_owner $DB)"
secret $NS aiplane-retrieval-db "url=$(dsn aiplane_retrieval $DB)"
secret $NS aiplane-chat-db "url=$(dsn aiplane_chat $DB)"
secret $NS aiplane-worker-db "url=$(dsn aiplane_worker $DB)"   # read by the ingest Job below only, not by the chart
secret $NS aiplane-redis url=redis://valkey.aiplane-deps.svc:6379
secret $NS aiplane-nats url=nats://nats.aiplane-deps.svc:4222
secret $NS aiplane-centrifugo api-key=dev-api-key-change-me
secret $NS aiplane-host-api token=stub-token
stub_up $NS
shape_install chat $NS -f "$SMOKE/hostports-session.yaml"
evidence $NS
run_job $NS ingest aiplane-retrieval-api:local "$SMOKE/ingest.py" STUB_URL=http://stubhost.$NS.svc:8080 PG_URL=@aiplane-worker-db:url | grep -c INGESTED | sed 's/^/documents ingested: /'
"$PY" "$SMOKE/smoke_e.py" $NS 2>&1 | grep -v '^$' || { echo "SMOKE E FAIL"; exit 1; }
echo "-- chat-api log (no ids, no secrets expected):"; kc -n $NS logs deploy/aiplane-chat-api --tail=6 2>&1 | cut -c1-200
echo "-- uninstall"; shape_down $NS $DB
