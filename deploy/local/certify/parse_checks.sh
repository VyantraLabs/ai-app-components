#!/usr/bin/env bash
# T63 certify: the parse sandbox with Landlock REQUIRED, inside the chart's worker-parse pod.
# Needs the cluster, the dependencies and the images (slim, parse, stubhost) from deploy/local/. Env:
#   CERTIFY_MEM_LIMIT_MIB   parse memory limit for the kill step (between the measured scan and bigscan peaks)
#   CERTIFY_MEASURE=1       print the peaks of report, roadmap, memo, scan and bigscan first
# Landlock is required by the repo rule when parse_slots > 1 (the pod has no token env or /var/run/secrets), so this
# sets config.parseSlots=2. The pod memory limit is 6Gi because the runner has 8 GB: 2 x 2300 (the kill step's limit)
# + 1024 fits; the first stages keep parseMemoryMib 3072, but their children run one at a time (peak 2.4 GB).
# The runner has 2 vCPU: CPU requests of worker-parse, retrieval-api and job-api are lowered so the upgrade's migrate hook still schedules.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/../smoke/lib.sh"; guard
NS=aiplane-shape-f; DB=aiplane_shape_f
export PY="${PY:-python3}" F_KEEP=1 F_MEM_LIMIT_MIB="${CERTIFY_MEM_LIMIT_MIB:-1900}" F_MEASURE="${CERTIFY_MEASURE:-}"
export F_EXTRA_HELM="--set config.parseSlots=2 --set components.worker-parse.resources.limits.memory=6Gi --set components.worker-parse.resources.requests.cpu=250m --set components.retrieval-api.resources.requests.cpu=100m --set components.job-api.resources.requests.cpu=100m"
echo "== shape F (document pipeline), parseSlots 2 so Landlock is required; text PDF, scanned PDF (OCR), memory kill"
"$SMOKE/shape-f.sh"
echo "== Landlock in the worker-parse pod"
"$PY" "$HERE/certify/pod_checks.py" $NS
echo "== hostile pptx killed, pod stays Ready, next document parses"
"$PY" "$SMOKE/sandbox_check.py" $NS
echo "== uninstall"
shape_down $NS $DB
echo "CERTIFY PARSE CHECKS PASS"
