#!/usr/bin/env bash
# Certification pilot: install shape A, seed it, run the aiplane.certify CLI (component retrieval) against a port-forward,
# then once more with the chaos hook off, and uninstall. Usage: retrieval.sh   Env: OUT (report directory), PY (python with aiplane's dev extra).
# The port-forward is restarted in a loop: `kubectl port-forward` is bound to one pod and dies with it when the suite kills the pod.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/../smoke/lib.sh"; guard
NS=aiplane-shape-a; DB=aiplane_shape_a; PORT="${PORT:-18080}"; OUT="${OUT:-$REPO/certify-reports}"
CONF=$(mktemp); grep -v "^upgrade:" "$HERE/certify/retrieval.local.yaml" > "$CONF"; PF=""   # the upgrade hook is for upgrade.sh only
cleanup() { [ -n "$PF" ] && kill "$PF" 2>/dev/null || true; rm -f "${NOCHAOS:-}"
  echo "-- uninstall"; shape_down $NS $DB || true
  echo "-- restoring dependencies"; deps_scale 1 temporal nats centrifugo valkey redis minio; }
trap cleanup EXIT
preclean $NS
ensure_roles; create_db $DB
deps_scale 0 temporal nats centrifugo valkey redis minio   # the shape needs PostgreSQL only: the suite runs without the rest
ns_up $NS
secret $NS aiplane-owner-db "url=$(dsn aiplane_owner $DB)"
secret $NS aiplane-retrieval-db "url=$(dsn aiplane_retrieval $DB)"
secret $NS aiplane-worker-db "url=$(dsn aiplane_worker $DB)"
secret $NS aiplane-host-api token=stub-token
stub_up $NS
shape_install retrieval-only $NS
# the supported local seed path for a shape without a job API: the host's documents indexed as the ingest worker does (smoke/ingest.py)
run_job $NS ingest aiplane-retrieval-api:local "$SMOKE/ingest.py" STUB_URL=http://stubhost.$NS.svc:8080 PG_URL=@aiplane-worker-db:url
( while true; do kc -n $NS port-forward svc/aiplane-retrieval-api "$PORT:8080" >/dev/null 2>&1 || true; sleep 0.3; done ) & PF=$!
for _ in $(seq 60); do curl -fs "http://127.0.0.1:$PORT/healthz" >/dev/null 2>&1 && break; sleep 1; done
certify() { PYTHONPATH="$REPO/src" "$PY" -m aiplane.certify --component retrieval --url "http://127.0.0.1:$PORT" --out "$OUT" "$@"; }
echo "== run 1: chaos hook on"; certify --config "$CONF" || echo "exit $?"
[ -z "${CERTIFY_CHAOS_ONLY:-}" ] || exit 0   # CI: the chaos-on run is the certification; run 2 only demonstrates the "not certified" path
NOCHAOS=$(mktemp); sed 's/kind: kubectl/kind: none/' "$CONF" > "$NOCHAOS"
echo "== run 2: chaos hook off (resilience must be reported not certified)"; certify --config "$NOCHAOS" || echo "exit $?"
