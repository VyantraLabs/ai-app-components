#!/usr/bin/env bash
# Certification of telemetry (suite tests/certify/observability): install shape E with audit to NATS and OTLP export to this machine,
# run the aiplane.certify CLI (component observability) against port-forwards, then once more with the chaos hook off, and uninstall.
# Usage: observability.sh   Env: OUT (report directory), PY (python with aiplane's dev and bus extras).
# A real OpenTelemetry collector (otel-collector.yaml, image otel/opentelemetry-collector:0.167.0, pulled by the node unless already loaded) sits between the
# pods and the suite's receiver. Holds the cluster lock from install to uninstall.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/../smoke/lib.sh"; guard
NS=aiplane-shape-e; DB=aiplane_shape_e; OUT="${OUT:-$REPO/certify-reports}"; CONF="$HERE/certify/observability.local.yaml"
LOCK="${CLUSTER_LOCK:-${TMPDIR:-/tmp}/aiplane-cluster.lock}"
PFS=(); LOCKED=""
[ "$(free_gb)" -ge 6 ] || { echo "refusing: $(free_gb) GB free, need >= 6" >&2; exit 3; }
for _ in $(seq 180); do mkdir "$LOCK" 2>/dev/null && { LOCKED=1; break; }; sleep 20; done
[ -n "$LOCKED" ] || { echo "no cluster lock after 60 minutes" >&2; exit 4; }
cleanup() {
  for p in "${PFS[@]:-}"; do [ -n "$p" ] && kill "$p" 2>/dev/null || true; done; rm -f "${NOCHAOS:-}"
  pkill -f "port-forward svc/(aiplane-chat-api 18190|nats 18193|otel-collector 18194)" 2>/dev/null || true   # the loops' kubectl children outlive them
  echo "-- uninstall"; shape_down $NS $DB || true
  kc delete namespace aiplane-otel --ignore-not-found --wait=true 2>&1 | tail -1 || true
  echo "-- restoring dependencies"; deps_scale 1 temporal minio redis nats || true
  rmdir "$LOCK" 2>/dev/null || true; }
trap cleanup EXIT
forward() { ( while true; do kc -n "$1" port-forward "svc/$2" "$3:$4" >/dev/null 2>&1 || true; sleep 0.3; done ) & PFS+=($!); }
preclean $NS
ensure_roles; create_db $DB
echo "-- scaling Temporal, MinIO and the second cache (redis) to 0"; deps_scale 0 temporal minio redis
ns_up $NS
# host.docker.internal answers an IPv6 address first and the collector's exporter times out on it: give it the IPv4 one
HOST_IP=$(docker exec "$CLUSTER-worker" getent ahostsv4 host.docker.internal 2>/dev/null | awk 'NR==1{print $1}' || true)
# Linux Docker (a CI runner) has no host.docker.internal: the host is the kind network's gateway (the suite's receiver listens on 0.0.0.0)
[ -n "$HOST_IP" ] || HOST_IP=$(docker network inspect kind -f '{{range .IPAM.Config}}{{println .Gateway}}{{end}}' | grep -E '^[0-9]+(\.[0-9]+){3}$' | head -1 || true)
[ -n "$HOST_IP" ] || { echo "no IPv4 address for the host (host.docker.internal, kind network gateway)" >&2; exit 5; }
sed "s/host.docker.internal/$HOST_IP/" "$HERE/certify/otel-collector.yaml" | kc apply -f - >/dev/null
if ! kc -n aiplane-otel rollout status deploy/otel-collector --timeout=180s; then   # the cleanup trap deletes the namespace: show why first
  kc -n aiplane-otel describe pods 2>&1 | tail -60; kc -n aiplane-otel logs deploy/otel-collector --tail=50 2>&1 || true; exit 6
fi
secret $NS aiplane-owner-db "url=$(dsn aiplane_owner $DB)"
secret $NS aiplane-retrieval-db "url=$(dsn aiplane_retrieval $DB)"
secret $NS aiplane-chat-db "url=$(dsn aiplane_chat $DB)"
secret $NS aiplane-redis url=redis://valkey.aiplane-deps.svc:6379
secret $NS aiplane-nats url=nats://nats.aiplane-deps.svc:4222
secret $NS aiplane-centrifugo api-key=dev-api-key-change-me
secret $NS aiplane-host-api token=stub-token
stub_up $NS
shape_install chat $NS -f "$SMOKE/hostports-session.yaml" -f "$HERE/certify/observability.values.yaml"
forward $NS aiplane-chat-api 18190 8080; forward aiplane-deps nats 18193 4222; forward aiplane-otel otel-collector 18194 8888
for _ in $(seq 60); do curl -fs http://127.0.0.1:18190/healthz >/dev/null 2>&1 && break; sleep 1; done
certify() { PYTHONPATH="$REPO/src" "$PY" -m aiplane.certify --component observability --url http://127.0.0.1:18190 --out "$OUT" "$@"; }
echo "== run 1: chaos hook on"; certify --config "$CONF" || echo "exit $?"
NOCHAOS=$(mktemp); sed 's/kind: kubectl/kind: none/' "$CONF" > "$NOCHAOS"
echo "== run 2: chaos hook off (log and bus-outage checks must be reported not certified)"; certify --config "$NOCHAOS" || echo "exit $?"
echo "== what the collector received (its own counters; spans, metric points, log records)"
curl -fs http://127.0.0.1:18194/metrics | grep -E '^otelcol_(receiver_(accepted|refused)|exporter_(sent|send_failed))_(spans|metric_points|log_records)' || echo "collector counters unreachable"
