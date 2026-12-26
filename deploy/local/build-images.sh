#!/usr/bin/env bash
# build-images.sh [slim|parse|stubhost|obs|all]   (default: slim = everything except worker-parse)
# Builds for this machine (arm64) with deploy/docker/build.sh (tags aiplane-<name>:local, label
# com.docker.compose.project=aiplane), then loads each into the WORKER node of aiplane-local only
# (the control plane runs no workloads; loading it too would double the disk use).
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
guard
TAG=local
cd "$REPO"

need() { [ "$(free_gb)" -ge "$1" ] || { echo "refusing: $(free_gb) GB free, need >= $1 before this step" >&2; exit 3; }; }
load() { kind load docker-image --name "$CLUSTER" --nodes "$CLUSTER-worker" "$@"; }

case "${1:-slim}" in
  slim)
    need 10
    imgs="retrieval-api job-api chat-api worker bridge migrate"
    ONLY="$imgs" sh deploy/docker/build.sh "$TAG"
    for i in $imgs; do load "aiplane-$i:$TAG"; done ;;
  obs)  # the telemetry certification (certify/observability.sh): the pods that export OTLP and audit to NATS need the otel and bus extras
    need 6
    imgs="retrieval-api chat-api bridge"
    ONLY="$imgs" EXTRA_EXTRAS="otel,bus" sh deploy/docker/build.sh "$TAG"
    for i in $imgs; do load "aiplane-$i:$TAG"; done ;;
  parse)
    need 16   # image 2.4 GB + 2.4 GB in the node + uncached build layers (est. 3+ GB); must leave >= 8 GB after
    ONLY="worker-parse" sh deploy/docker/build.sh "$TAG"
    load "aiplane-worker-parse:$TAG" ;;
  stubhost)  # hook: the stub host image is owned by deploy/stubhost/Dockerfile
    [ -f deploy/stubhost/Dockerfile ] || { echo "deploy/stubhost/Dockerfile does not exist yet" >&2; exit 1; }
    need 6   # a 210 MB image
    docker build -f deploy/stubhost/Dockerfile --label com.docker.compose.project=aiplane \
      -t "aiplane-stubhost:$TAG" deploy/stubhost
    load "aiplane-stubhost:$TAG" ;;
  all) "$0" slim; "$0" parse ;;
  *) echo "usage: build-images.sh [slim|parse|stubhost|obs|all]" >&2; exit 2 ;;
esac
docker images --filter "reference=aiplane-*:$TAG" --format '{{.Repository}}:{{.Tag}}  {{.Size}}'
echo "free: $(free_gb) GB"
