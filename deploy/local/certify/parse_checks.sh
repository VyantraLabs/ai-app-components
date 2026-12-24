#!/usr/bin/env bash
# T63 certify: the parse sandbox with Landlock REQUIRED, inside the chart's worker-parse pod.
# Needs the cluster, the dependencies and the images (slim, parse, stubhost) from deploy/local/. Env:
#   CERTIFY_MEM_LIMIT_MIB   parse memory limit for the kill step (between the measured scan and bigscan peaks)
#   CERTIFY_MEASURE=1       print the peaks of board, roadmap, memo, scan and bigscan first
# Landlock is required by the repo rule when parse_slots > 1 (the pod has no token env or /var/run/secrets), so this
# sets config.parseSlots=2, the pod CPU request to 1 (the runner has 4 vCPU and the upgrade needs room for its migrate hook) and the pod memory limit to 2 x parseMemoryMib (3072) + 1024 as values.yaml says.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/../smoke/lib.sh"; guard
NS=aiplane-shape-f; DB=aiplane_shape_f
export PY="${PY:-python3}" F_KEEP=1 F_MEM_LIMIT_MIB="${CERTIFY_MEM_LIMIT_MIB:-1900}" F_MEASURE="${CERTIFY_MEASURE:-}"
export F_EXTRA_HELM="--set config.parseSlots=2 --set components.worker-parse.resources.requests.cpu=1 --set components.worker-parse.resources.requests.memory=4Gi --set components.worker-parse.resources.limits.memory=7500Mi"
echo "== shape F (document pipeline), parseSlots 2 so Landlock is required; text PDF, scanned PDF (OCR), memory kill"
"$SMOKE/shape-f.sh"
echo "== Landlock in the worker-parse pod"
"$PY" "$HERE/certify/pod_checks.py" $NS
echo "== hostile pptx killed, pod stays Ready, next document parses"
"$PY" "$SMOKE/sandbox_check.py" $NS
echo "== uninstall"
shape_down $NS $DB
echo "CERTIFY PARSE CHECKS PASS"
