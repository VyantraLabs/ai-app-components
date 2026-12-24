#!/usr/bin/env bash
# Shape G (everything) on one install, staged in the order of docs/STAGING-RUNBOOK.md: migrate (chart hook), worker-parse, the other
# workers, then the job API and the other APIs, then the bridge. The release stays installed until `down`.
#   shape-g.sh up | smoke | redis | staging | sandbox | netpol | down
# `up` creates the roles, the database aiplane_shape_g, the secrets and the stub host; `smoke` runs F, E, B and C against the install;
# `redis`, `staging`, `sandbox` and `netpol` are the portability checks (docs in deploy/local/smoke/README.md). One shape at a time.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"; guard
NS=aiplane-shape-g; DB=aiplane_shape_g
HELM_ARGS=(-f "$REPO/deploy/helm/aiplane/values-onprem.yaml" -f "$SHAPES_DIR/local.yaml" -f "$SHAPES_DIR/everything.yaml" -f "$SMOKE/hostports-session.yaml"
           --set image.tag=local --set-file files.platformConfig="$REPO/config/default.yaml")
ALL_COMPONENTS="retrieval-api job-api chat-api worker-interactive worker-bulk worker-ingest bridge"
stage() {   # stage <name> <components to keep off>...   one helm upgrade --install --wait; prints the seconds
  local name=$1 off=(); shift
  for c in "$@"; do off+=(--set "components.$c.enabled=false"); done
  local t0; t0=$(now)
  hm upgrade --install aiplane "$REPO/deploy/helm/aiplane" -n $NS --wait --timeout 8m "${HELM_ARGS[@]}" ${off[@]+"${off[@]}"} | grep -E "^(STATUS|REVISION)" | tr '\n' ' '
  echo " STAGE $name READY_S=$(( $(now) - t0 ))"
}
case "${1:?up|smoke|redis|staging|sandbox|netpol|down}" in
up)
  preclean $NS; ensure_roles; create_db $DB; ensure_bucket; ns_up $NS
  for r in owner retrieval chat worker parse; do db_secret $NS $r $DB; done
  secret $NS aiplane-redis url=redis://valkey.aiplane-deps.svc:6379
  secret $NS aiplane-nats url=nats://nats.aiplane-deps.svc:4222
  secret $NS aiplane-centrifugo api-key=dev-api-key-change-me
  secret $NS aiplane-host-api token=stub-token
  secret $NS aiplane-staging-s3 access-key-id=aiplane secret-access-key=aiplane-dev-secret
  stub_up $NS
  T0=$(now)
  stage "1 migrate+worker-parse" $ALL_COMPONENTS
  stage "2 workers" retrieval-api job-api chat-api bridge
  stage "3 APIs" bridge
  stage "4 bridge"
  echo "TIME_TO_READY_TOTAL_S=$(( $(now) - T0 ))"
  evidence $NS ;;
smoke)   # SMOKE_STEPS="f e b c" (default) runs them in this order; a subset re-runs just those
  S=" ${SMOKE_STEPS:-f e b c} "
  for s in f e; do case "$S" in *" $s "*) ;; *) continue ;; esac; "$PY" "$SMOKE/smoke_$s.py" $NS 2>&1 | grep -v '^$' | grep -v InsecureKeyLength | grep -v "return self._jws" || { echo "SMOKE $(echo $s | tr a-z A-Z) FAIL"; exit 1; }; done
  case "$S" in *" b "*)
    kc -n $NS set env deploy/stubhost STUBHOST_GATEWAY_DELAY_S=40 >/dev/null; kc -n $NS rollout status deploy/stubhost --timeout=60s >/dev/null
    "$PY" "$SMOKE/smoke_b.py" $NS 2>&1 | grep -v '^$' || { echo "SMOKE B FAIL"; exit 1; }
    kc -n $NS set env deploy/stubhost STUBHOST_GATEWAY_DELAY_S=0 >/dev/null ;; esac
  case "$S" in *" c "*) ;; *) echo "SMOKE ($S) PASS"; exit 0 ;; esac
  SMOKE_CACHE=${SMOKE_CACHE:-valkey} "$PY" "$SMOKE/smoke_c.py" $NS 2>&1 | grep -v '^$' | grep -v InsecureKeyLength | grep -v "return self._jws" || { echo "SMOKE C FAIL"; exit 1; }
  echo "SMOKE ($S) PASS" ;;
down)
  shape_down $NS $DB ;;
*) echo "step not written yet" >&2; exit 2 ;;
esac
