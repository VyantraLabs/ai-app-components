#!/usr/bin/env bash
# model_delay hook for the local stub host: every model call takes <seconds> (0 = normal). Usage: stub-delay.sh <namespace> <seconds>
# The stub keeps its record in memory, so each change restarts it and the record starts again from empty: read /seen before the next change.
# Returns once exactly one stub pod is left and ready (no old pod can still answer with the old delay).
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/../lib.sh"; guard
NS=$1; SECONDS_=$2
kc -n "$NS" set env deploy/stubhost "STUBHOST_GATEWAY_DELAY_S=$SECONDS_" >/dev/null
kc -n "$NS" rollout status deploy/stubhost --timeout=120s >/dev/null
for _ in $(seq 60); do [ "$(kc -n "$NS" get pods -l app=stubhost -o name | wc -l)" -eq 1 ] && exit 0; sleep 1; done
echo "stub host: more than one pod after the rollout" >&2; exit 1
