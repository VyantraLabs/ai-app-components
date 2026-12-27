#!/usr/bin/env bash
# T69 on the cluster: install shape B or F WITHOUT the `database` switch and without connector manifests, WITH an aiplane-job-db Secret.
# job-api must become Ready and serve /v1/jobs (the old trap: URL without egress, never Ready). Then upgrade with
# components.job-api.database=true: the URL and the PostgreSQL egress appear together and the transcript route works.
# Usage: job-db.sh durable-jobs|document-pipeline
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"; guard
SHAPE=${1:?durable-jobs|document-pipeline}
NS=aiplane-shape-jobdb; DB=aiplane_shape_jobdb
trap 'echo "-- restoring dependencies"; deps_scale 1 nats centrifugo redis' EXIT
preclean $NS
ensure_roles; create_db $DB; ensure_bucket
deps_scale 0 nats centrifugo redis
ns_up $NS
for r in owner retrieval worker parse job; do db_secret $NS $r $DB; done
secret $NS aiplane-redis url=redis://valkey.aiplane-deps.svc:6379
secret $NS aiplane-host-api token=stub-token
secret $NS aiplane-staging-s3 access-key-id=aiplane secret-access-key=aiplane-dev-secret
stub_up $NS
show() {
  echo "job-api env has AIPLANE_PG_URL: $(kc -n $NS get deploy aiplane-job-api -o jsonpath='{range .spec.template.spec.containers[*].env[*]}{.name}{"\n"}{end}' | grep -c '^AIPLANE_PG_URL$')"
  echo "job-api egress ports: $(kc -n $NS get netpol aiplane-job-api -o jsonpath='{range .spec.egress[*].ports[*]}{.port}{" "}{end}')"
  kc -n $NS get deploy aiplane-job-api --no-headers | awk '{print "job-api deployment READY", $2}'
}
echo "== $SHAPE: Secret aiplane-job-db present, no database switch, no connector manifests"
shape_install $SHAPE $NS -f "$SMOKE/hostports-session.yaml"
kc -n $NS wait --for=condition=Ready pod -l app.kubernetes.io/component=job-api --timeout=120s
show
"$PY" "$SMOKE/job_db_check.py" $NS off 2>&1 | grep -v '^$'
echo "== $SHAPE: upgrade with components.job-api.database=true"
hm upgrade aiplane "$REPO/deploy/helm/aiplane" -n $NS --wait --timeout 6m \
  -f "$REPO/deploy/helm/aiplane/values-onprem.yaml" -f "$SHAPES_DIR/local.yaml" -f "$SHAPES_DIR/$SHAPE.yaml" -f "$SMOKE/hostports-session.yaml" \
  --set image.tag=local --set-file files.platformConfig="$REPO/config/default.yaml" --set components.job-api.database=true | grep -E "^(STATUS|REVISION)" | tr '\n' ' '; echo
"$HERE/verify-images.sh" $NS
kc -n $NS rollout status deploy/aiplane-job-api --timeout=120s
show
"$PY" "$SMOKE/job_db_check.py" $NS on 2>&1 | grep -v '^$'
echo "-- uninstall"; shape_down $NS $DB
