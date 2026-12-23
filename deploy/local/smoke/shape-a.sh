#!/usr/bin/env bash
# Shape A (retrieval-only) end to end: install, smoke, uninstall. Every dependency except PostgreSQL is scaled to 0 for the
# whole run (restored on exit), which is the proof that the shape needs PostgreSQL only. Usage: shape-a.sh
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"; guard
NS=aiplane-shape-a; DB=aiplane_shape_a
trap 'echo "-- restoring dependencies"; deps_scale 1 temporal nats centrifugo valkey redis minio' EXIT
preclean $NS
ensure_roles; create_db $DB
echo "-- scaling every dependency except PostgreSQL to 0"; deps_scale 0 temporal nats centrifugo valkey redis minio
kc get deploy -n aiplane-deps --no-headers | awk '{print "   deps:", $1, $2}'
ns_up $NS
secret $NS aiplane-owner-db "url=$(dsn aiplane_owner $DB)"
secret $NS aiplane-retrieval-db "url=$(dsn aiplane_retrieval $DB)"
secret $NS aiplane-worker-db "url=$(dsn aiplane_worker $DB)"   # read by the ingest Job below only, not by the chart
secret $NS aiplane-host-api token=stub-token
stub_up $NS
shape_install retrieval-only $NS
evidence $NS
run_job $NS ingest aiplane-retrieval-api:local "$SMOKE/ingest.py" STUB_URL=http://stubhost.$NS.svc:8080 PG_URL=@aiplane-worker-db:url
"$PY" "$SMOKE/smoke_a.py" $NS 2>&1 | grep -v '^$' || { echo "SMOKE A FAIL"; exit 1; }
echo "-- uninstall"; shape_down $NS $DB
