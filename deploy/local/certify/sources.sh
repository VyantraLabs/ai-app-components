#!/usr/bin/env bash
# Certification: install shape F (document pipeline), run the aiplane.certify CLI (component sources) against two port-forwards
# (job API, retrieval API) with the chaos hook on, then with it off, then once more with the source routes mounted (connector
# manifest added), and uninstall. Usage: sources.sh   Env: OUT (report directory), PY (python with aiplane's dev extra), SKIP_ROUTES=1.
# Holds the cluster lock (one shape at a time across agents) only while the shape is installed. Port-forwards run in restart loops:
# `kubectl port-forward` is bound to one pod and dies with it when the suite kills the pod.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/../smoke/lib.sh"; guard
NS=aiplane-shape-f; DB=aiplane_shape_f; JPORT="${JPORT:-18081}"; RPORT="${RPORT:-18082}"; OUT="${OUT:-$REPO/certify-reports}"
LOCK="${AIPLANE_CLUSTER_LOCK:-/private/tmp/claude-501/s/490894524300/scratchpad/aiplane-cluster.lock}"
PFS=(); TMPS=(); HAVE_LOCK=""
cleanup() {
  for p in ${PFS[@]+"${PFS[@]}"}; do kill "$p" 2>/dev/null || true; done; rm -f ${TMPS[@]+"${TMPS[@]}"}
  if [ -n "$HAVE_LOCK" ]; then
    echo "-- uninstall"; shape_down $NS $DB || true
    echo "-- restoring dependencies"; deps_scale 1 nats centrifugo redis || true
    rmdir "$LOCK" 2>/dev/null || true
  fi
}
trap cleanup EXIT
for _ in $(seq 180); do mkdir "$LOCK" 2>/dev/null && { HAVE_LOCK=1; break; }; sleep 20; done   # gives up after 60 minutes
[ -n "$HAVE_LOCK" ] || { echo "no cluster lock after 60 minutes" >&2; exit 1; }
[ "$(free_gb)" -ge 6 ] || { echo "host has under 6 GB free" >&2; exit 1; }
preclean $NS
ensure_roles; create_db $DB; ensure_bucket
deps_scale 0 nats centrifugo redis   # shape F must not need them; the suite runs without
ns_up $NS
for r in owner retrieval worker parse; do db_secret $NS $r $DB; done
secret $NS aiplane-redis url=redis://valkey.aiplane-deps.svc:6379
secret $NS aiplane-host-api token=stub-token
secret $NS aiplane-staging-s3 access-key-id=aiplane secret-access-key=aiplane-dev-secret
stub_up $NS
shape_install document-pipeline $NS
forward() { ( while true; do kc -n $NS port-forward "svc/$1" "$2:8080" >/dev/null 2>&1 || true; sleep 0.3; done ) & PFS+=($!); }
forward aiplane-job-api "$JPORT"; forward aiplane-retrieval-api "$RPORT"
for _ in $(seq 60); do curl -fs "http://127.0.0.1:$JPORT/healthz" >/dev/null 2>&1 && curl -fs "http://127.0.0.1:$RPORT/healthz" >/dev/null 2>&1 && break; sleep 1; done
CONF=$(mktemp); TMPS+=("$CONF"); sed -e "s/__RETRIEVAL_PORT__/$RPORT/" -e "/^upgrade:/d" "$HERE/certify/sources.local.yaml" > "$CONF"
certify() { PYTHONPATH="$REPO/src" "$PY" -m aiplane.certify --component sources --url "http://127.0.0.1:$JPORT" --out "$OUT" "$@"; }
NOCHAOS=$(mktemp); TMPS+=("$NOCHAOS"); sed 's/kind: kubectl/kind: none/' "$CONF" > "$NOCHAOS"
if [ -z "${ONLY_ROUTES:-}" ]; then
echo "== run 1: chaos hook on"; certify --config "$CONF" || echo "exit $?"
if [ -z "${CERTIFY_CHAOS_ONLY:-}" ]; then   # CI sets it: run 1 is the certification
echo "== run 2: chaos hook off (resilience must be reported not certified)"; certify --config "$NOCHAOS" || echo "exit $?"
fi
fi
if [ -z "${SKIP_ROUTES:-}" ]; then
  # Not shape F as shipped: /v1/sources is mounted only with connector manifests (and the job role's database Secret). Never approved or called.
  echo "== run 3: F plus the m365 connector manifest, so /v1/sources is mounted (chaos off)"
  db_secret $NS job $DB
  shape_upgrade document-pipeline $NS --set-file 'files.connectorManifests.m365\.yaml'="$REPO/config/connectors/m365.yaml"
  pkill -f "port-forward svc/aiplane-(job|retrieval)-api (${JPORT}|${RPORT}):8080" || true   # bound to the old pods: the loops reconnect to the new ones
  sleep 3; for _ in $(seq 60); do curl -fs "http://127.0.0.1:$JPORT/readyz" >/dev/null 2>&1 && break; sleep 2; done
  certify --config "$NOCHAOS" --shape "F document-pipeline plus connector manifest (source routes mounted)" || echo "exit $?"
fi
