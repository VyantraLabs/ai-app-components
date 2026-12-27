#!/usr/bin/env bash
# build-images.sh [slim|parse|stubhost|all]   (default: slim = everything except worker-parse)
# Builds for this machine (arm64) with deploy/docker/build.sh (tags aiplane-<name>:local, label
# com.docker.compose.project=aiplane), then loads each into the WORKER node of aiplane-local only
# (the control plane runs no workloads; loading it too would double the disk use).
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
guard
TAG=local
cd "$REPO"

need() { [ "$(free_gb)" -ge "$1" ] || { echo "refusing: $(free_gb) GB free, need >= $1 before this step" >&2; exit 3; }; }
NODE="$CLUSTER-worker"
# Load, then prove the node's image under that name is the one just built (crictl image id = docker config digest). If the node kept an
# older image under the same tag, remove that one by its exact id (never a prune) and load again.
load() {
  for ref in "$@"; do
    want=$(docker image inspect "$ref" --format '{{.Id}}'); want=${want#sha256:}
    for attempt in 1 2; do
      kind load docker-image --name "$CLUSTER" --nodes "$NODE" "$ref"
      have=$(docker exec "$NODE" crictl images --digests | awk -v r="docker.io/library/${ref%:*}" -v t="${ref##*:}" '$1==r && $2==t {print $4}')
      case "$want" in "$have"*) continue 2 ;; esac
      [ "$attempt" = 1 ] || { echo "node $NODE holds $ref as '$have', built $want" >&2; exit 4; }
      echo "node holds a stale $ref ($have): removing that image id, loading again" >&2
      docker exec "$NODE" crictl rmi "$have"
    done
  done
}

case "${1:-slim}" in
  slim)
    need 10
    imgs="retrieval-api job-api chat-api worker bridge migrate"
    ONLY="$imgs" sh deploy/docker/build.sh "$TAG"
    for i in $imgs; do load "aiplane-$i:$TAG"; done ;;
  parse)
    need 16   # image 2.4 GB + 2.4 GB in the node + uncached build layers (est. 3+ GB); must leave >= 8 GB after
    ONLY="worker-parse" sh deploy/docker/build.sh "$TAG"
    load "aiplane-worker-parse:$TAG" ;;
  stubhost)  # hook: the stub host image is owned by deploy/stubhost/Dockerfile
    [ -f deploy/stubhost/Dockerfile ] || { echo "deploy/stubhost/Dockerfile does not exist yet" >&2; exit 1; }
    need 6   # a 210 MB image
    docker build -f deploy/stubhost/Dockerfile --label com.docker.compose.project=aiplane \
      --label "org.aiplane.git-sha=$(deploy/docker/git-sha.sh)" \
      -t "aiplane-stubhost:$TAG" deploy/stubhost
    load "aiplane-stubhost:$TAG" ;;
  all) "$0" slim; "$0" parse ;;
  *) echo "usage: build-images.sh [slim|parse|stubhost|all]" >&2; exit 2 ;;
esac
docker images --filter "reference=aiplane-*:$TAG" --format '{{.Repository}}:{{.Tag}}  {{.Size}}'
echo "free: $(free_gb) GB"
