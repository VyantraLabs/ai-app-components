#!/usr/bin/env bash
# Shape G (everything) on one install, staged in the order of docs/dev/STAGING-RUNBOOK.md: migrate (chart hook), worker-parse, the other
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
  "$HERE/verify-images.sh" $NS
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
redis|valkey)   # portability 1: `redis` swaps the cache (job API/workers/bridge/chat) and Centrifugo's broker to redis and runs the whole smoke
  # with valkey scaled to 0; `valkey` swaps everything back.
  to=$1; from=valkey; [ "$to" = valkey ] && from=redis
  cli() { kc -n aiplane-deps exec deploy/$1 -- redis-cli "${@:2}" 2>/dev/null; }
  echo "-- keys before: $from=$(cli $from dbsize) $to=$(cli $to dbsize)"
  deps_scale 1 $to
  CENTRIFUGO_BROKER=$to "$REPO/deploy/local/deps.sh" up >/dev/null
  echo "-- centrifugo engine address: $(kc -n aiplane-deps get deploy centrifugo -o jsonpath='{.spec.template.spec.containers[0].env[?(@.name=="CENTRIFUGO_ENGINE_REDIS_ADDRESS")].value}')"
  kc -n aiplane-deps logs deploy/centrifugo --tail=40 2>&1 | grep -E "engine|Centrifugo" | head -3 | cut -c1-200
  secret $NS aiplane-redis url=redis://$to.aiplane-deps.svc:6379
  hm upgrade aiplane "$REPO/deploy/helm/aiplane" -n $NS --wait --timeout 8m "${HELM_ARGS[@]}" >/dev/null
  kc -n $NS rollout restart $(kc -n $NS get deploy -o name | grep -v stubhost) >/dev/null   # a Secret is read at pod start
  for d in $(kc -n $NS get deploy -o name | grep -v stubhost); do kc -n $NS rollout status $d --timeout=300s >/dev/null; done
  for d in $(kc -n $NS get deploy -o name | grep -v stubhost); do kc -n $NS get $d -o jsonpath='{.metadata.name}: REDIS_URL secret={.spec.template.spec.containers[0].env[?(@.name=="AIPLANE_REDIS_URL")].valueFrom.secretKeyRef.name}{"\n"}'; done
  echo "-- redis url in the secret now points at: $(kc -n $NS get secret aiplane-redis -o jsonpath='{.data.url}' | base64 -d | sed 's#redis://##')"
  echo "-- scaling $from to 0 for the whole smoke"; deps_scale 0 $from
  kc get deploy -n aiplane-deps --no-headers | awk '{print "   deps:", $1, $2}'
  if [ -z "${NO_SMOKE:-}" ]; then SMOKE_CACHE=$to "$0" smoke; fi   # NO_SMOKE=1: just swap
  echo "-- keys after: $to=$(cli $to dbsize) (jobwatch keys: $(cli $to keys 'aiplane:jobwatch*' | wc -l | tr -d ' '), centrifugo keys: $(cli $to keys 'centrifugo.*' | wc -l | tr -d ' '))"
  echo "-- $from stays at 0 replicas until the next step restores it"; ;;
connectors)   # the sync workflows register only where connectors are configured: add a manifest (never approved, never called) and the job role
  db_secret $NS job $DB
  hm upgrade aiplane "$REPO/deploy/helm/aiplane" -n $NS --wait --timeout 8m "${HELM_ARGS[@]}" \
    --set-file 'files.connectorManifests.m365\.yaml'="$REPO/config/connectors/m365.yaml" | grep -E "^(STATUS|REVISION)" | tr '\n' ' '; echo
  kc -n $NS logs deploy/aiplane-worker-ingest --tail=200 2>&1 | grep -i -E "connector|manifest|sync" | head -5 | cut -c1-200 || true ;;
staging)   # portability 2 and 3 (sync path): staged bytes in MinIO during a sync, gone after commit, hostile document rejected
  "$PY" "$SMOKE/staging_check.py" $NS $DB ;;
sandbox)   # portability 3: the parse pod's sandbox report and a hostile document through pack_ingest
  "$PY" "$SMOKE/sandbox_check.py" $NS ;;
netpol)    # portability 4
  "$PY" "$SMOKE/netpol_check.py" $NS ;;
down)
  shape_down $NS $DB ;;
*) echo "step not written yet" >&2; exit 2 ;;
esac
