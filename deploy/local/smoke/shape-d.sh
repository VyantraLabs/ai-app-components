#!/usr/bin/env bash
# Shape D (connectors-library): `helm install` deploys no pod; the library runs as a Job in the aiplane-worker image.
# Every dependency is scaled to 0 for the whole run (restored on exit). Usage: shape-d.sh
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"; guard
NS=aiplane-shape-d
trap 'echo "-- restoring dependencies"; deps_scale 1 postgres valkey redis temporal nats centrifugo minio' EXIT
preclean $NS
echo "-- scaling every dependency to 0"; deps_scale 0 temporal nats centrifugo valkey redis minio postgres
kc get pods -n aiplane-deps --no-headers | grep -v Completed | awk '{print "   deps pod:", $1}' || true
ns_up $NS
shape_install connectors-library $NS
echo "-- what the chart created (kubectl get all,netpol,cm,secret):"; kc get all,netpol,cm,secret -n $NS 2>&1 | grep -v "^$" | head -12
echo "-- pods of the release: $(kc -n $NS get pods --no-headers 2>/dev/null | wc -l | tr -d ' ')"
run_job $NS connector-demo aiplane-worker:local "$SMOKE/connector_demo.py $REPO/examples/connector-harness/app.py" || { echo "SMOKE D FAIL"; exit 1; }
echo "SMOKE D PASS"
echo "-- uninstall"; shape_down $NS ""
