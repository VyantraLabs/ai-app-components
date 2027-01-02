#!/usr/bin/env bash
# Shape F (document pipeline: job API, worker-interactive/bulk/ingest/parse, retrieval API, staging bucket in MinIO) end to end.
# NATS, Centrifugo and the second cache (redis) are scaled to 0 for the whole run (restored on exit). Events are off in this shape.
# Usage: [F_KEEP=1] [F_MEASURE=1] [F_MEM_LIMIT_MIB=1900] [F_EXTRA_HELM='--set ...'] shape-f.sh      Needs `deploy/local/build-images.sh slim`, `parse` and `stubhost` first.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"; guard
NS=aiplane-shape-f; DB=aiplane_shape_f
trap 'echo "-- restoring dependencies"; deps_scale 1 nats centrifugo redis' EXIT
preclean $NS
ensure_roles; create_db $DB; ensure_bucket
echo "-- scaling NATS, Centrifugo and the second cache (redis) to 0"; deps_scale 0 nats centrifugo redis
ns_up $NS
# no aiplane-job-db: without files.connectorManifests the job API has no PostgreSQL egress (the chart opens it only for connectors)
for r in owner retrieval worker parse; do db_secret $NS $r $DB; done
secret $NS aiplane-redis url=redis://valkey.aiplane-deps.svc:6379
secret $NS aiplane-host-api token=stub-token
secret $NS aiplane-staging-s3 access-key-id=aiplane secret-access-key=aiplane-dev-secret
stub_up $NS
shape_install document-pipeline $NS ${F_EXTRA_HELM:-}
evidence $NS
echo "-- worker-parse start-up (sandbox self-report, Landlock status on this kernel):"
kc -n $NS logs deploy/aiplane-worker-parse 2>&1 | grep -i -E "sandbox|landlock|seccomp|ready|started|polling" | head -8 | cut -c1-240 || true
kc -n $NS exec deploy/aiplane-worker-parse -- python -c "
import asyncio, os; from aiplane.retrieval.isolated import ParseLimits, check_sandbox
print('check_sandbox (probe child, no document):', asyncio.run(check_sandbox(ParseLimits(slots=int(os.environ['AIPLANE_PARSE_SLOTS'])))))"
"$PY" "$SMOKE/smoke_f.py" $NS 2>&1 | grep -v '^$' || { echo "SMOKE F FAIL"; exit 1; }
"$PY" "$SMOKE/smoke_pdf.py" $NS 2>&1 | grep -v '^$' || { echo "SMOKE PDF FAIL"; exit 1; }
# Memory kill: peaks measured here (RSS+swap of the parse child's group): docx 50 MiB, pptx 55, text PDF 1204, scanned PDF with OCR 1643,
# `bigscan` (a 4960x7016 px page) 2121. The limit goes between the scan and bigscan; the pod's own limit (4Gi) is never reached.
[ -z "${F_MEASURE:-}" ] || "$PY" "$SMOKE/memory_check.py" $NS measure report roadmap memo scan bigscan 2>&1 | grep -v '^$' | grep -v '^  job'
LIMIT=${F_MEM_LIMIT_MIB:-1900}
echo "-- parse memory limit lowered to $LIMIT MiB (config.parseMemoryMib)"
shape_upgrade document-pipeline $NS ${F_EXTRA_HELM:-} --set config.parseMemoryMib=$LIMIT
"$PY" "$SMOKE/memory_check.py" $NS kill bigscan scan 2>&1 | grep -v '^$' | grep -v '^  job' || { echo "MEMORY CHECK FAIL"; exit 1; }
[ -z "${F_KEEP:-}" ] || { echo "-- F_KEEP set: shape F stays installed in $NS (database $DB)"; exit 0; }
echo "-- worker-parse log lines of the run (no ids, no secrets expected):"; kc -n $NS logs deploy/aiplane-worker-parse --tail=6 2>&1 | cut -c1-200
echo "-- uninstall"; shape_down $NS $DB
