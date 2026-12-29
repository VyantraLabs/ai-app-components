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
# Load, then prove the node's image under that name is the one just built. The node reports an image id that is the config digest or the
# manifest digest depending on how it imported the image, and the host's .Id is likewise one or the other; so the built image counts as
# loaded when any of its digests (.Id, containerd manifest .Descriptor.digest) is the node's id or one of its repoDigests (the same node
# image list verify-images.sh resolves pods against). With the containerd image store (CI) the host's ids are index digests that never equal
# the node's, so the image also counts as loaded when the node image's org.aiplane.git-sha label (crictl inspecti) equals the host image's.
# If the node kept an older image under the same tag, remove that one by its exact id
# (never a prune) and load again.
PY="${PY:-$REPO/.venv/bin/python}"
node_has() {   # node_has <ref> prints the node's id for <ref>; exit 0 when that image is the one built on this host
  NODE_IMAGES=$(docker exec "$NODE" crictl images -o json) HOST_IMAGE=$(docker image inspect "$1") "$PY" -I -c '
import json, os, sys
ref = sys.argv[1]
host = json.loads(os.environ["HOST_IMAGE"])[0]
built = {host["Id"], (host.get("Descriptor") or {}).get("digest")}
images = json.loads(os.environ["NODE_IMAGES"])["images"]
ids = lambda i: {i["id"], *(r.rsplit("@", 1)[-1] for r in i.get("repoDigests", []))}
# containerd names a loaded image <ref>, docker.io/library/<ref> or localhost/<ref> depending on version and image store.
tagged = [i for i in images if any(t == ref or t.endswith("/" + ref) for t in i.get("repoTags", []))]
# some imports keep no tag at all: then the built image counts as loaded when its digest is on the node
found = tagged or [i for i in images if built & ids(i)]
if not found:
    name = ref.split(":")[0].rsplit("/", 1)[-1]
    print("node image list has no entry for " + ref + "; entries naming " + name + ":", file=sys.stderr)
    for i in images:
        if name in json.dumps(i):
            print(json.dumps({k: i.get(k) for k in ("id", "repoTags", "repoDigests")}), file=sys.stderr)
    sys.exit(1)
pick = next((i for i in found if built & ids(i)), found[0])
print(pick["id"])
if built & ids(pick):
    sys.exit(0)
import subprocess
L = "org.aiplane.git-sha"
hl = ((host.get("Config") or {}).get("Labels") or {}).get(L)
try:
    spec = json.loads(subprocess.run(["docker", "exec", sys.argv[2], "crictl", "inspecti", pick["id"]], capture_output=True, text=True, check=True).stdout)
    nl = (((spec.get("info") or {}).get("imageSpec") or {}).get("config") or {}).get("Labels", {}).get(L)
except Exception:
    nl = None
if hl and nl and hl == nl:
    sys.exit(0)
print("host image " + host["Id"] + " label " + str(hl) + "; node image " + pick["id"] + " label " + str(nl), file=sys.stderr)
sys.exit(1)' "$1" "$NODE"
}
# load <ref>...: docker save to a temp archive, import it into the node, then prove the node lists it (node_has). Try 1 is `kind load
# image-archive`; try 2 imports through ctr directly (the same command kind runs) so that its stderr is ours to print. A stale image the node
# lists under that name is removed by its exact id between the tries (never a prune). On the second miss: the real errors, exit 4.
load() {
  tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
  for ref in "$@"; do
    for attempt in 1 2; do
      rm -f "$tmp/image.tar"; : > "$tmp/err"
      docker save "$ref" -o "$tmp/image.tar"
      if [ "$attempt" = 1 ]; then
        kind load image-archive --name "$CLUSTER" --nodes "$NODE" "$tmp/image.tar" 2>"$tmp/err" || echo "kind load exited $?" >> "$tmp/err"
      else
        docker exec -i "$NODE" ctr --namespace=k8s.io images import --all-platforms --digests --snapshotter=overlayfs - <"$tmp/image.tar" 2>"$tmp/err" || echo "ctr import exited $?" >> "$tmp/err"
      fi
      rm -f "$tmp/image.tar"
      have=$(node_has "$ref" 2>"$tmp/why") && continue 2
      cat "$tmp/why" >&2
      if [ "$attempt" = 2 ]; then
        echo "load error output (try $attempt): $(cat "$tmp/err")" >&2
        echo "node $NODE crictl images naming $ref:" >&2; docker exec "$NODE" crictl images 2>&1 | grep "${ref%%:*}" >&2 || true
        echo "node $NODE disk:" >&2; docker exec "$NODE" df -h /var/lib/containerd >&2 || true
        if [ -n "$have" ]; then echo "node $NODE holds $ref as '$have', which is not the image built on this host" >&2
        else echo "node $NODE does not list $ref after loading it" >&2; fi
        exit 4
      fi
      echo "load error output (try 1): $(cat "$tmp/err")" >&2
      if [ -n "$have" ]; then
        echo "node holds a stale $ref ($have): removing that image id, loading again" >&2
        docker exec "$NODE" crictl rmi "$have"
      else echo "node does not list $ref: loading again through ctr" >&2; fi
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
