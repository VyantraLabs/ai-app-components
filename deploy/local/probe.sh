#!/usr/bin/env bash
# One-line probes of every dependency, run from a pod in another namespace (aiplane-probe).
set -uo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
guard
D=aiplane-deps.svc
kc create ns aiplane-probe >/dev/null 2>&1
trap 'kc delete ns aiplane-probe --wait=false >/dev/null' EXIT
run() { n=$1; img=$2; shift 2; echo "== $n"; kc -n aiplane-probe run "p-$n" --rm -i --restart=Never --image="$img" --command -- "$@" 2>&1 | grep -v -E '^(pod .* deleted|If you don)'; }
run psql pgvector/pgvector:pg16 sh -c "PGPASSWORD=aiplane-dev psql -h postgres.$D -U aiplane aiplane -tAc 'select 1' -c 'CREATE EXTENSION IF NOT EXISTS vector' -c \"select extversion from pg_extension where extname='vector'\" -c 'select rolsuper from pg_roles where rolname=current_user'"
run valkey valkey/valkey:8.1.13-alpine valkey-cli -h valkey.$D ping
run redis redis:7.4.12-alpine redis-cli -h redis.$D ping
run temporal temporalio/temporal:1.11.0 temporal operator cluster health --address temporal.$D:7233
run nats nats:2.15.4-alpine sh -c "wget -q -O - http://nats.$D:8222/healthz; echo \" rc=\$?\""
run nats-tcp nats:2.15.4-alpine sh -c "nc -z -w3 nats.$D 4222 && echo 4222 open"
run centrifugo nats:2.15.4-alpine sh -c "wget -q -O - http://centrifugo.$D:8000/health; echo \" rc=\$?\""
echo "== minio bucket"
kc -n aiplane-probe run p-mc --rm -i --restart=Never --image=cgr.dev/chainguard/minio@sha256:e4d7e793dd1057d6b5c1157100022f00b3f78ca562aded06e88a6c32f75cb9a6 --env="MC_HOST_local=http://aiplane:aiplane-dev-secret@minio.$D:9000" --command -- mc ls local 2>&1 | grep -v -E '^(pod .* deleted|If you don)'
