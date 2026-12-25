#!/usr/bin/env bash
# Certification: install shape `connectors` (job-api with the connector routes) with a fake m365 manifest, seed approvals and connections,
# run the aiplane.certify CLI (component connectors) against a port-forward with the chaos hook on, then off, then the library mode against
# the reference connector, and uninstall. Usage: connectors.sh   Env: OUT (report directory), PY (python with aiplane's dev extra).
# The manifest is deploy/../config/connectors/m365.yaml with every host replaced by one ending in .test (RFC 6761: never resolves), so the
# egress guard refuses before any connection: nothing leaves the cluster, and no real Microsoft endpoint is named in the deployment.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/../smoke/lib.sh"; guard
NS=aiplane-shape-conn; DB=aiplane_shape_conn; PORT="${PORT:-18081}"; OUT="${OUT:-$REPO/certify-reports}"
CONF="$HERE/certify/connectors.local.yaml"; PF=""; TMP=$(mktemp -d)
# KEEP=1 leaves the shape installed on exit and ONLY_CERTIFY=1 reuses it: for re-running the suite while you work on it.
cleanup() { [ -n "$PF" ] && kill "$PF" 2>/dev/null || true; rm -rf "$TMP"
  [ -n "${KEEP:-}" ] && return
  echo "-- uninstall"; shape_down $NS $DB || true
  echo "-- restoring dependencies"; deps_scale 1 nats centrifugo minio; }
trap cleanup EXIT
install() {
preclean $NS
ensure_roles; create_db $DB
deps_scale 0 nats centrifugo minio   # the shape needs PostgreSQL, Temporal and the cache only
ns_up $NS
secret $NS aiplane-owner-db "url=$(dsn aiplane_owner $DB)"
secret $NS aiplane-job-db "url=$(dsn aiplane_job $DB)"
secret $NS aiplane-redis url=redis://valkey.aiplane-deps.svc:6379
secret $NS aiplane-host-api token=stub-token
secret $NS aiplane-connector-fake acme-client-id=fake-acme-client-id-7c2a41 acme-client-secret=fake-acme-client-secret-91b4e0 \
  globex-client-id=fake-globex-client-id-3e8d52 globex-client-secret=fake-globex-client-secret-5a07c9
stub_up $NS
sed -e 's#graph.microsoft.com#graph.fake-m365.test#g' -e 's#login.microsoftonline.com#login.fake-m365.test#g' \
    -e 's#\*.sharepoint.com#*.files.fake-m365.test#' "$REPO/config/connectors/m365.yaml" > "$TMP/m365.yaml"
if grep -vE '^ *#' "$TMP/m365.yaml" | grep -Eq 'microsoft\.com|microsoftonline|sharepoint\.com'; then echo "the fake manifest still names a real host"; exit 1; fi
shape_install connectors $NS -f "$HERE/certify/connectors.values.yaml" --set-file 'files.connectorManifests.m365\.yaml='"$TMP/m365.yaml"
run_job $NS connectors-seed aiplane-migrate:local "$HERE/certify/connectors_seed.py $TMP/m365.yaml" AIPLANE_PG_MIGRATE_URL=@aiplane-owner-db:url
kc -n $NS rollout restart deploy/aiplane-job-api >/dev/null; kc -n $NS rollout status deploy/aiplane-job-api --timeout=180s >/dev/null   # re-read approvals now
}
[ -n "${ONLY_CERTIFY:-}" ] || install
( while true; do kc -n $NS port-forward svc/aiplane-job-api "$PORT:8080" >/dev/null 2>&1 || true; sleep 0.3; done ) & PF=$!
for _ in $(seq 60); do curl -fs "http://127.0.0.1:$PORT/healthz" >/dev/null 2>&1 && break; sleep 1; done
certify() { PYTHONPATH="$REPO/src:$REPO/deploy/stubconnector" "$PY" -m aiplane.certify --component connectors --out "$OUT" "$@"; }
echo "== run 1: chaos hook on"; certify --url "http://127.0.0.1:$PORT" --config "$CONF" --connector-module wiki_connector || echo "exit $?"
NOCHAOS="$TMP/nochaos.yaml"; sed 's/kind: kubectl/kind: none/' "$CONF" > "$NOCHAOS"
echo "== run 2: chaos hook off (resilience and the pod log check must be reported not certified)"
certify --url "http://127.0.0.1:$PORT" --config "$NOCHAOS" --connector-module wiki_connector || echo "exit $?"
