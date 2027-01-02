#!/usr/bin/env bash
# Certification: install shape C (the bridge), run the aiplane.certify CLI (component realtime) against port-forwards of Centrifugo,
# NATS and the cache, with the chaos hook on and then off, uninstall. Usage: realtime.sh   Env: OUT (report directory), PY (python with
# the dev extra plus websockets, nats-py, redis, pyjwt), LOCK (cluster lock directory shared by every certify script).
# Three runs: JetStream mode with the chaos hook on, JetStream mode with it off, then core mode (helm upgrade, events.durability=core)
# with it on. The report of each run states the mode; in core mode the bridge-outage check is "not certified: durability mode core".
# Shape C has no public token or event endpoint and no seed path: the suite signs tokens with the dev HMAC secret, writes the job API's
# "who asked" record to the cache and publishes job events on NATS itself (tests/certify/README.md, real-time).
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/../smoke/lib.sh"; guard
NS=aiplane-shape-c; DB=aiplane_shape_c; OUT="${OUT:-$REPO/certify-reports}"; CONF="$HERE/certify/realtime.local.yaml"
LOCK="${LOCK:-${TMPDIR:-/tmp}/aiplane-cluster.lock}"
PFS=(); HAVE_LOCK=""
cleanup() { for p in ${PFS[@]+"${PFS[@]}"}; do pkill -P "$p" 2>/dev/null || true; kill "$p" 2>/dev/null || true; done; rm -f "${CONFIG:-}" "${NOCHAOS:-}" "${COREONLY:-}"
  if [ -n "$HAVE_LOCK" ]; then
    echo "-- uninstall"; shape_down $NS $DB || true
    echo "-- restoring dependencies"; deps_scale 1 temporal minio redis || true
    rmdir "$LOCK"
  fi; }
trap cleanup EXIT
for _ in $(seq 180); do mkdir "$LOCK" 2>/dev/null && { HAVE_LOCK=1; break; }; sleep 20; done   # 60 minutes
[ -n "$HAVE_LOCK" ] || { echo "no cluster lock after 60 minutes" >&2; exit 2; }
# a bridge of another shape would join the same NATS queue group and Centrifugo: wait until no other shape is installed
for _ in $(seq 180); do [ -z "$(kc get ns -o name | grep 'namespace/aiplane-shape-' | grep -v "$NS" || true)" ] && break; sleep 20; done
[ "$(free_gb)" -ge 6 ] || { echo "host free space below 6 GB" >&2; exit 2; }
preclean $NS
echo "-- scaling Temporal, MinIO, redis to 0 (shape C needs NATS, the cache, Centrifugo and PostgreSQL for the job-watch table)"; deps_scale 0 temporal minio redis
ensure_roles; create_db $DB
ns_up $NS
secret $NS aiplane-owner-db "url=$(dsn aiplane_owner $DB)"
secret $NS aiplane-bridge-db "url=$(dsn aiplane_bridge $DB)"
secret $NS aiplane-redis url=redis://valkey.aiplane-deps.svc:6379
secret $NS aiplane-nats url=nats://nats.aiplane-deps.svc:4222
secret $NS aiplane-centrifugo api-key=dev-api-key-change-me
secret $NS aiplane-host-api token=stub-token
stub_up $NS
shape_install realtime $NS --set migrate.enabled=true --set components.bridge.database=true --set config.eventsDurability=jetstream   # JetStream named here, not left to the chart default; the migrate Job creates ai_job_watch and grants the bridge role
forward() {   # <local port> <namespace> <svc> <remote port>: restarted in a loop, a port-forward dies with the pod the suite kills
  ( while true; do kc -n "$2" port-forward "svc/$3" "$1:$4" >/dev/null 2>&1 || true; sleep 0.3; done ) & PFS+=($!)
}
CP=${CP:-18000}; NP=${NP:-14222}; RP=${RP:-16379}
PGP=${PGP:-15432}; forward $PGP aiplane-deps postgres 5432
forward $CP aiplane-deps centrifugo 8000; forward $NP aiplane-deps nats 4222; forward $RP aiplane-deps valkey 6379
for _ in $(seq 60); do curl -fs --max-time 2 "http://127.0.0.1:$CP/health" >/dev/null 2>&1 && break; sleep 1; done
CONFIG=$(mktemp); sed "s/@CENTRIFUGO@/$CP/; s/@NATS@/$NP/; s/@CACHE@/$RP/; s/@PG@/$PGP/; s/@DURABILITY@/jetstream/" "$CONF" > "$CONFIG"
certify() { PYTHONPATH="$REPO/src" "$PY" -m aiplane.certify --component realtime --out "$OUT" --config "$1"; }
echo "== run 1: jetstream mode, chaos hook on"; certify "$CONFIG" || echo "exit $?"
[ -z "${CERTIFY_CHAOS_ONLY:-}" ] || exit 0   # CI: the chaos-on run is the certification; run 2 only demonstrates the "not certified" path
NOCHAOS=$(mktemp); sed 's/kind: kubectl/kind: none/' "$CONFIG" > "$NOCHAOS"
echo "== run 2: jetstream mode, chaos hook off (resilience must be reported not certified)"; certify "$NOCHAOS" || echo "exit $?"
echo "== run 3: core mode, chaos hook on"
shape_upgrade realtime $NS --set migrate.enabled=true --set components.bridge.database=true --set config.eventsDurability=core
COREONLY=$(mktemp); sed 's/events_durability: jetstream/events_durability: core/' "$CONFIG" > "$COREONLY"
certify "$COREONLY" || echo "exit $?"
