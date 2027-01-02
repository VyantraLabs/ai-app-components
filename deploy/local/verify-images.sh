#!/usr/bin/env bash
# verify-images.sh [namespace...]   (default: every aiplane* namespace except aiplane-deps)
# Fail closed: every aiplane-* image a pod runs must be the image just built on this host (same config digest) and carry a git-sha
# label that matches the tree (HEAD, or an older commit with no change under src/ pyproject.toml deploy/docker deploy/stubhost: what goes into an image; "-dirty" only while dirty).
# The pod's imageID is the manifest digest or the config digest depending on how the node imported the image: the node's own image list
# (crictl) resolves either to the config digest, which is what `docker image inspect` calls .Id.
# With the containerd image store (CI) the host .Id is an index digest that never equals the node's: then the pod's node image counts as the
# built one when its org.aiplane.git-sha label (crictl inspecti) equals the host image's label. Digest equality stays an accepting path.
# An image with another tag than `local` (the old v0.2.0 build of the upgrade suites) must carry the label of that tag's commit.
# Prints pod | image | built sha | imageID digest | OK/STALE. Escape hatch: AIPLANE_SKIP_IMAGE_CHECK=1 (loud warning).
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"
guard
if [ -n "${AIPLANE_SKIP_IMAGE_CHECK:-}" ]; then
  echo "WARNING: AIPLANE_SKIP_IMAGE_CHECK is set: pods may run STALE images; results of this run are not evidence" >&2; exit 0
fi
PY="${PY:-$REPO/.venv/bin/python}"
if [ $# -gt 0 ]; then nss="$*"; else nss=$(kc get ns -o name | sed 's|.*/||' | grep '^aiplane' | grep -vx aiplane-deps || true); fi
head=$(git -C "$REPO" rev-parse HEAD); want_dirty=""; [[ "$("$REPO/deploy/docker/git-sha.sh")" == *-dirty ]] && want_dirty=1
rows=0; bad=0
export NODE_IMAGES; NODE_IMAGES=$(docker exec "$CLUSTER-worker" crictl images -o json)
printf '%-48s %-34s %-14s %-14s %s\n' POD IMAGE BUILT_SHA IMAGE_ID RESULT
for ns in $nss; do
  while IFS=$'\t' read -r pod image digest; do
    name=${image##*/}; built=""; id=""; result=OK; note=""
    if out=$(docker image inspect "$name" --format '{{.Id}} {{index .Config.Labels "org.aiplane.git-sha"}}' 2>/dev/null); then
      read -r id built <<<"$out" || true
      [ "$built" = "<no value>" ] && built=""
    else result=STALE; note=" (no build of $name on this host)"; fi
    if [ "$result" = OK ] && [ "$id" != "$digest" ] && [ -n "$built" ] \
       && [ "$built" = "$(docker exec "$CLUSTER-worker" crictl inspecti "$digest" 2>/dev/null | "$PY" -I -c '
import json, sys
try:
    print(json.load(sys.stdin)["info"]["imageSpec"]["config"]["Labels"].get("org.aiplane.git-sha", ""))
except Exception:
    pass')" ]; then id=$digest; fi
    if [ "$result" = OK ] && [ "$id" != "$digest" ]; then result=STALE; note=" (pod runs a different image than the host build)"; fi
    if [ "$result" = OK ] && [ "${name##*:}" != local ]; then   # a pinned old tag (v0.2.0): upgrade.sh labels its build with the tag's commit
      tagsha=$(git -C "$REPO" rev-parse --verify -q "${name##*:}^{commit}" 2>/dev/null || true)
      if [ -z "$tagsha" ] || [ "$built" != "$tagsha" ]; then result=STALE; note=" (built from ${built:-no label}, tag ${name##*:} is ${tagsha:-unknown})"; fi
    fi
    if [ "$result" = OK ] && [ "${name##*:}" = local ]; then
      base=${built%-dirty}; dirty=""; [ "$base" != "$built" ] && dirty=1
      if [ -z "$base" ] || [ "$dirty" != "$want_dirty" ] \
         || { [ "$base" != "$head" ] && ! git -C "$REPO" diff --quiet "$base" HEAD -- src pyproject.toml deploy/docker deploy/stubhost 2>/dev/null; }; then
        result=STALE; note=" (built from ${built:-no label}, tree is at $head)"
      fi
    fi
    [ "$result" = OK ] || bad=$((bad + 1)); rows=$((rows + 1))
    printf '%-48s %-34s %-14s %-14s %s%s\n' "$pod" "$name" "${built:0:12}" "${digest:7:12}" "$result" "$note"
  done < <(kc -n "$ns" get pods -o json | "$PY" -I -c '
import json, os, sys
resolve = {}
for i in json.loads(os.environ["NODE_IMAGES"])["images"]:
    for d in [i["id"], *(r.rsplit("@", 1)[-1] for r in i["repoDigests"])]:
        resolve[d] = i["id"]
for p in json.load(sys.stdin)["items"]:
    if p["metadata"].get("deletionTimestamp"):
        continue   # a replaced pod still terminating after the helm wait
    for s in p["status"].get("initContainerStatuses", []) + p["status"].get("containerStatuses", []):
        if s["image"].rsplit("/", 1)[-1].startswith("aiplane-"):
            print(p["metadata"]["name"], s["image"], resolve.get(s["imageID"].rsplit("@", 1)[-1], s["imageID"].rsplit("@", 1)[-1]), sep="\t")')
done
echo "verify-images: $rows aiplane image(s) checked, $bad stale"
[ "$bad" -eq 0 ]
