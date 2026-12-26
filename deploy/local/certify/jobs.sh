#!/usr/bin/env bash
# Certification: install shape B (durable jobs) on kind, run the aiplane.certify CLI (component jobs) against port-forwards,
# then once more with the chaos hook off, and uninstall. Usage: jobs.sh   Env: OUT (report directory), PY (python with aiplane's dev extra).
# The cluster is shared: takes the lock directory CLUSTER_LOCK for as long as the shape is installed (waits up to 60 min).
# Port-forwards are restarted in a loop: `kubectl port-forward` is bound to one pod and dies with it when the suite kills the pod.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/../smoke/lib.sh"; guard
NS=aiplane-shape-b; DB=aiplane_shape_b; PORT="${PORT:-18082}"; SEEN_PORT="${SEEN_PORT:-18083}"; OUT="${OUT:-$REPO/certify-reports}"
CONF="$HERE/certify/jobs.local.yaml"; PIDS=(); LOCKED=""; TMPCONF=""
CLUSTER_LOCK="${CLUSTER_LOCK:-}"
cleanup() { for p in "${PIDS[@]:-}"; do [ -n "$p" ] && kill "$p" 2>/dev/null || true; done; rm -f "$TMPCONF" "${NOCHAOS:-}"
  echo "-- uninstall"; shape_down $NS $DB || true
  echo "-- restoring dependencies"; deps_scale 1 nats centrifugo minio || true
  [ -n "$LOCKED" ] && rmdir "$CLUSTER_LOCK"; }
trap cleanup EXIT
if [ -n "$CLUSTER_LOCK" ]; then   # one shape at a time across every agent (8 GB node)
  for _ in $(seq 180); do mkdir "$CLUSTER_LOCK" 2>/dev/null && { LOCKED=1; break; }; sleep 20; done
  [ -n "$LOCKED" ] || { echo "no cluster lock after 60 minutes" >&2; exit 4; }
fi
cd "$REPO"
preclean $NS
ensure_roles; create_db $DB
deps_scale 0 nats centrifugo minio   # the shape must not need them (shape B "must not need")
ns_up $NS
secret $NS aiplane-owner-db "url=$(dsn aiplane_owner $DB)"
secret $NS aiplane-worker-db "url=$(dsn aiplane_worker $DB)"
secret $NS aiplane-redis url=redis://valkey.aiplane-deps.svc:6379
secret $NS aiplane-host-api token=stub-token
stub_up $NS
# session_context lets the suite's session checks run: a host port, not another component
shape_install durable-jobs $NS -f "$SMOKE/hostports-session.yaml"
fwd() { ( while true; do kc -n "$1" port-forward "svc/$2" "$3:8080" >/dev/null 2>&1 || true; sleep 0.3; done ) & PIDS+=($!); }
fwd $NS aiplane-job-api "$PORT"; fwd $NS stubhost "$SEEN_PORT"
for _ in $(seq 60); do curl -fs "http://127.0.0.1:$PORT/readyz" >/dev/null 2>&1 && curl -fs "http://127.0.0.1:$SEEN_PORT/healthz" >/dev/null 2>&1 && break; sleep 1; done
TMPCONF=$(mktemp); { grep -v "^upgrade:" "$CONF"; echo "urls: {seen: \"http://127.0.0.1:$SEEN_PORT\"}"; } > "$TMPCONF"
certify() { PYTHONPATH="$REPO/src" "$PY" -m aiplane.certify --component jobs --url "http://127.0.0.1:$PORT" --out "$OUT" "$@"; }
echo "== run 1: chaos hook on"; certify --config "$TMPCONF" || echo "exit $?"
NOCHAOS=$(mktemp); sed 's/kind: kubectl/kind: none/' "$TMPCONF" > "$NOCHAOS"
echo "== run 2: chaos hook off (resilience must be reported not certified)"; certify --config "$NOCHAOS" || echo "exit $?"
