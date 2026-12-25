#!/usr/bin/env bash
# Certification of the chat component (agents): install shape E, seed it, run the aiplane.certify CLI (component agents) against
# port-forwards, then once more with the chaos hook off, and uninstall. Usage: agents.sh   Env: OUT (report directory), PY (python with aiplane's dev extra).
# Holds the cluster lock (one shape at a time on the 8 GB Docker VM) from install to uninstall. Port-forwards are restarted in loops:
# `kubectl port-forward` is bound to one pod and dies with it when the suite kills or scales it.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/../smoke/lib.sh"; guard
NS=aiplane-shape-e; DB=aiplane_shape_e; OUT="${OUT:-$REPO/certify-reports}"; CONF=$(mktemp); grep -v "^upgrade:" "$HERE/certify/agents.local.yaml" > "$CONF"
LOCK="${CLUSTER_LOCK:-/private/tmp/claude-501/s/490894524300/scratchpad/aiplane-cluster.lock}"   # shared by every agent that installs a shape
PFS=(); LOCKED=""
[ "$(free_gb)" -ge 6 ] || { echo "refusing: $(free_gb) GB free, need >= 6" >&2; exit 3; }
for _ in $(seq 180); do mkdir "$LOCK" 2>/dev/null && { LOCKED=1; break; }; sleep 20; done
[ -n "$LOCKED" ] || { echo "no cluster lock after 60 minutes" >&2; exit 4; }
cleanup() {
  for p in "${PFS[@]:-}"; do [ -n "$p" ] && kill "$p" 2>/dev/null || true; done; rm -f "${NOCHAOS:-}"
  echo "-- uninstall"; shape_down $NS $DB || true
  echo "-- restoring dependencies"; deps_scale 1 temporal minio redis || true
  rmdir "$LOCK" 2>/dev/null || true; }
trap cleanup EXIT
forward() { # <namespace> <svc> <local port> <remote port>
  ( while true; do kc -n "$1" port-forward "svc/$2" "$3:$4" >/dev/null 2>&1 || true; sleep 0.3; done ) & PFS+=($!); }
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
# the supported local seed path: the host's documents indexed as the ingest worker does (smoke/ingest.py)
run_job $NS ingest aiplane-retrieval-api:local "$SMOKE/ingest.py" STUB_URL=http://stubhost.$NS.svc:8080 PG_URL=@aiplane-worker-db:url | grep -c INGESTED | sed 's/^/documents ingested: /'
forward $NS aiplane-chat-api 18190 8080; forward $NS stubhost 18191 8080; forward aiplane-deps centrifugo 18192 8000
for _ in $(seq 60); do curl -fs http://127.0.0.1:18190/healthz >/dev/null 2>&1 && curl -fs http://127.0.0.1:18191/healthz >/dev/null 2>&1 && break; sleep 1; done
certify() { PYTHONPATH="$REPO/src" "$PY" -m aiplane.certify --component agents --url http://127.0.0.1:18190 --out "$OUT" "$@"; }
echo "== run 1: chaos hook on"; certify --config "$CONF" || echo "exit $?"
NOCHAOS=$(mktemp); sed 's/kind: kubectl/kind: none/' "$CONF" > "$NOCHAOS"
echo "== run 2: chaos hook off (resilience, host outage and neighbour checks must be reported not certified)"; certify --config "$NOCHAOS" || echo "exit $?"
