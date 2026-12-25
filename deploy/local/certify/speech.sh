#!/usr/bin/env bash
# Certification of speech: install shape B with the transcript route (components.job-api.database=true) and the session host port,
# seed transcripts through the transcriber and store (speech_seed.py, FAKE engine), run the aiplane.certify CLI (component speech)
# with the chaos hook on and once off, uninstall. Library-mode checks run in the same suites (fake engines, no service).
# Usage: speech.sh   Env: OUT (report directory), PY (python with aiplane's dev extra), PORT, PGPORT.
# Holds the shared cluster lock while the shape is installed (8 GB node: one shape at a time across agents).
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/../smoke/lib.sh"; guard
NS=aiplane-shape-speech; DB=aiplane_shape_speech; PORT="${PORT:-18081}"; PGPORT="${PGPORT:-15433}"; OUT="${OUT:-$REPO/certify-reports}"
LOCK="${AIPLANE_CLUSTER_LOCK:-/private/tmp/claude-501/s/490894524300/scratchpad/aiplane-cluster.lock}"
CONF="$HERE/certify/speech.local.yaml"; PF=""; PGPF=""; TMPCONF=""; LOCKED=""
cleanup() { [ -n "$PF" ] && kill "$PF" 2>/dev/null || true; [ -n "$PGPF" ] && kill "$PGPF" 2>/dev/null || true; rm -f "${NOCHAOS:-}" "$TMPCONF"
  if [ -n "$LOCKED" ]; then echo "-- uninstall"; shape_down $NS $DB || true
    echo "-- restoring dependencies"; deps_scale 1 nats centrifugo minio || true; rmdir "$LOCK" 2>/dev/null || true; fi; }
trap cleanup EXIT
for _ in $(seq 180); do mkdir "$LOCK" 2>/dev/null && { LOCKED=1; break; }; sleep 20; done
[ -n "$LOCKED" ] || { echo "could not get the cluster lock within 60 minutes" >&2; exit 4; }
preclean $NS
ensure_roles; create_db $DB
deps_scale 0 nats centrifugo minio            # shape B needs PostgreSQL, Temporal and the cache only
ns_up $NS
for r in owner retrieval worker parse job; do db_secret $NS $r $DB; done
secret $NS aiplane-redis url=redis://valkey.aiplane-deps.svc:6379
secret $NS aiplane-host-api token=stub-token
stub_up $NS
shape_install durable-jobs $NS -f "$SMOKE/hostports-session.yaml" --set components.job-api.database=true
run_job $NS speech-seed aiplane-job-api:local "$HERE/certify/speech_seed.py" PG_URL=@aiplane-owner-db:url
( while true; do kc -n $NS port-forward svc/aiplane-job-api "$PORT:8080" >/dev/null 2>&1 || true; sleep 0.3; done ) & PF=$!
( while true; do kc -n aiplane-deps port-forward pod/postgres-0 "$PGPORT:5432" >/dev/null 2>&1 || true; sleep 0.3; done ) & PGPF=$!
for _ in $(seq 60); do curl -fs "http://127.0.0.1:$PORT/healthz" >/dev/null 2>&1 && break; sleep 1; done
TMPCONF=$(mktemp); sed "s/PGPORT/$PGPORT/" "$CONF" > "$TMPCONF"
certify() { PYTHONPATH="$REPO/src" "$PY" -m aiplane.certify --component speech --url "http://127.0.0.1:$PORT" --out "$OUT" "$@"; }
echo "== run 1: chaos hook on"; certify --config "$TMPCONF" || echo "exit $?"
for _ in $(seq 120); do curl -fs "http://127.0.0.1:$PORT/readyz" >/dev/null 2>&1 && break; sleep 1; done   # run 1 left PostgreSQL restarted
NOCHAOS=$(mktemp); sed 's/kind: kubectl/kind: none/' "$TMPCONF" > "$NOCHAOS"
echo "== run 2: chaos hook off (resilience must be reported not certified)"; certify --config "$NOCHAOS" || echo "exit $?"
