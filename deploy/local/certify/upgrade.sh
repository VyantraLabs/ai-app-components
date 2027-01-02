#!/usr/bin/env bash
# Upgrade recipe on kind-aiplane-local: install the v0.2.0 chart and images of a component's shape, load data, upgrade in place to the
# CURRENT chart and images, with the certification suite's upgrade checks driving both steps through the `upgrade:` hook.
#   upgrade.sh <retrieval|jobs|sources|agents|all>   outer: lock, build images, port-forwards, run the upgrade checks, uninstall
#   upgrade.sh <component> prepare_old|upgrade       the two hooks (called by the suite; refuse to run outside the outer run)
# Not offered: connectors and speech (v0.2.0 has no `connectors` shape and no job-api `database` value: nothing old to install).
# Env: OUT (reports), PY (python with aiplane's dev extra), AIPLANE_CLUSTER_LOCK, AIPLANE_UPGRADE_WORK (v0.2.0 tree), OLD_REF (default v0.2.0).
# Images: old = aiplane-<name>:v0.2.0 (built from `git archive`), new = aiplane-<name>:local (rebuilt from the working tree). Never prunes.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/../smoke/lib.sh"; guard
COMP=${1:?usage: upgrade.sh <retrieval|jobs|sources|agents|all> [prepare_old|upgrade]}; PHASE=${2:-}
OLD_REF="${OLD_REF:-v0.2.0}"; OUT="${OUT:-$REPO/certify-reports}"
LOCK="${AIPLANE_CLUSTER_LOCK:-${TMPDIR:-/tmp}/aiplane-cluster.lock}"
WORK="${AIPLANE_UPGRADE_WORK:-$(dirname "$LOCK")/upgrade-$OLD_REF}"; OLD="$WORK/tree"
export PY; cd "$REPO"

# --- per component: namespace, database, chart shape, dependencies scaled to 0, secrets, seed, certify URL
conf() {
  case "$1" in
    retrieval) NS=aiplane-shape-a; DB=aiplane_shape_a; SHAPE=retrieval-only; OFF="temporal nats centrifugo valkey redis minio"; HP=() ;;
    jobs)      NS=aiplane-shape-b; DB=aiplane_shape_b; SHAPE=durable-jobs;   OFF="nats centrifugo minio"; HP=(hostports-session.yaml) ;;
    sources)   NS=aiplane-shape-f; DB=aiplane_shape_f; SHAPE=document-pipeline; OFF="nats centrifugo redis"; HP=() ;;
    agents)    NS=aiplane-shape-e; DB=aiplane_shape_e; SHAPE=chat;           OFF="temporal minio redis"; HP=(hostports-session.yaml) ;;
    *) echo "unknown component $1 (retrieval, jobs, sources, agents)" >&2; exit 2 ;;
  esac
}
secrets() {   # the same Secrets the component's certify script makes
  secret $NS aiplane-owner-db "url=$(dsn aiplane_owner $DB)"; secret $NS aiplane-worker-db "url=$(dsn aiplane_worker $DB)"
  secret $NS aiplane-host-api token=stub-token
  case "$COMP" in
    retrieval) db_secret $NS retrieval $DB ;;
    jobs) secret $NS aiplane-redis url=redis://valkey.aiplane-deps.svc:6379 ;;
    sources) for r in retrieval parse; do db_secret $NS $r $DB; done
      secret $NS aiplane-redis url=redis://valkey.aiplane-deps.svc:6379
      secret $NS aiplane-staging-s3 access-key-id=aiplane secret-access-key=aiplane-dev-secret ;;
    agents) db_secret $NS retrieval $DB; db_secret $NS chat $DB
      secret $NS aiplane-redis url=redis://valkey.aiplane-deps.svc:6379; secret $NS aiplane-nats url=nats://nats.aiplane-deps.svc:4222
      secret $NS aiplane-centrifugo api-key=dev-api-key-change-me ;;
  esac
}
seed() {   # the supported seed of the component's script, run with the OLD image; jobs and sources create their data inside the checks
  case "$COMP" in retrieval|agents) run_job $NS ingest aiplane-retrieval-api:$OLD_REF "$SMOKE/ingest.py" \
    STUB_URL=http://stubhost.$NS.svc:8080 PG_URL=@aiplane-worker-db:url | grep -c INGESTED | sed 's/^/documents ingested: /' ;; esac
}
helm_shape() {   # <install|upgrade> <tree> <tag> <hostports file or ''>
  local root=$2 args=()
  [ -n "$4" ] && args+=(-f "$4")
  [ "$COMP" = sources ] && ensure_bucket
  hm "$1" aiplane "$root/deploy/helm/aiplane" -n "$NS" --wait --timeout 8m \
    -f "$root/deploy/helm/aiplane/values-onprem.yaml" -f "$root/deploy/helm/aiplane/shapes/local.yaml" -f "$root/deploy/helm/aiplane/shapes/$SHAPE.yaml" \
    --set image.tag="$3" --set-file files.platformConfig="$root/config/default.yaml" ${args[@]+"${args[@]}"} | grep -E "^(STATUS|REVISION)" | tr '\n' ' '
  echo
  "$HERE/verify-images.sh" "$NS"   # old tag: digest, or the label of the tag's commit, against the v0.2.0 build; new: digest and git sha against the tree
}
# the session_context entry of the host ports file changed after v0.2.0 (static audience -> http adapter): each side gets its own tree's file
hostports() { [ ${#HP[@]} -gt 0 ] && echo "$1/deploy/local/smoke/${HP[0]}" || true; }

# A forward is bound to one pod: after an install or upgrade restart them (the outer loops reconnect) and wait until they answer,
# or the check's first request lands on a dead forward ("server disconnected").
refresh_forwards() {
  pkill -f "kubectl.* -n $NS port-forward" 2>/dev/null || true
  local ports; case "$COMP" in retrieval) ports=18080;; jobs) ports="18082 18083";; sources) ports="18081 18082";; agents) ports="18190 18191";; esac
  sleep 2; for p in $ports; do for _ in $(seq 60); do curl -fs --max-time 2 "http://127.0.0.1:$p/healthz" >/dev/null 2>&1 && break; sleep 1; done; done
}

hook() {
  [ -n "${AIPLANE_UPGRADE_OUTER:-}" ] || { echo "refusing: this hook runs only under 'upgrade.sh $COMP' (it holds the cluster lock and the port-forwards)" >&2; exit 2; }
  conf "$COMP"
  case "$PHASE" in
    prepare_old)   # a clean slate each time: a check may call it again after a finished upgrade
      echo "-- prepare_old: $COMP at $OLD_REF"
      preclean $NS; ensure_roles; create_db $DB; [ "$COMP" = sources ] && ensure_bucket
      deps_scale 0 $OFF; ns_up $NS; secrets; stub_up $NS
      helm_shape install "$OLD" "$OLD_REF" "$(hostports "$OLD")"; seed; refresh_forwards ;;
    upgrade)
      echo "-- upgrade: $COMP to the working tree"
      helm_shape upgrade "$REPO" local "$(hostports "$REPO")"
      refresh_forwards ;;
    *) echo "unknown phase $PHASE" >&2; exit 2 ;;
  esac
}

build_old() {   # old images from `git archive`, a distinct tag; the old tree is reused between runs
  [ -d "$OLD" ] || { mkdir -p "$OLD"; git -C "$REPO" archive "$OLD_REF" | tar -x -C "$OLD"; }
  local names="retrieval-api job-api chat-api worker bridge migrate" missing=""
  [ "$1" = sources ] && names="$names worker-parse"
  local sha; sha=$(git -C "$REPO" rev-parse "$OLD_REF^{commit}")
  # the v0.2.0 build.sh predates the label: add it to the extracted copy, so verify-images.sh can check the old images by the tag's commit
  grep -q org.aiplane.git-sha "$OLD/deploy/docker/build.sh" || sed -i.bak "s|--label com.docker.compose.project=aiplane|& --label org.aiplane.git-sha=$sha|" "$OLD/deploy/docker/build.sh"
  for n in $names; do [ "$(docker image inspect "aiplane-$n:$OLD_REF" --format '{{index .Config.Labels "org.aiplane.git-sha"}}' 2>/dev/null)" = "$sha" ] || missing="$missing $n"; done
  [ -n "$missing" ] || return 0
  [ "$(free_gb)" -ge 10 ] || { echo "refusing: $(free_gb) GB free, need >= 10 to build the old images" >&2; exit 3; }
  ( cd "$OLD" && ONLY="${missing# }" sh deploy/docker/build.sh "$OLD_REF" )
  for n in $missing; do kind load docker-image --name "$CLUSTER" --nodes "$CLUSTER-worker" "aiplane-$n:$OLD_REF"; done
  [ "$(free_gb)" -ge 6 ] || { echo "stopping: $(free_gb) GB free after the old images" >&2; exit 3; }
}

run_one() {
  conf "$1"; COMP=$1
  local tmp url cfg="$HERE/certify/$1.local.yaml" comp=$1; tmp=$(mktemp); TMP=$tmp
  fwd() { ( while true; do kc -n "$1" port-forward "svc/$2" "$3:$4" >/dev/null 2>&1 || true; sleep 0.3; done ) & PIDS+=($!); }
  case $1 in
    retrieval) fwd $NS aiplane-retrieval-api 18080 8080; url=http://127.0.0.1:18080; cp "$cfg" "$tmp" ;;
    jobs) fwd $NS aiplane-job-api 18082 8080; fwd $NS stubhost 18083 8080; url=http://127.0.0.1:18082
      { cat "$cfg"; echo 'urls: {seen: "http://127.0.0.1:18083"}'; } > "$tmp" ;;
    sources) fwd $NS aiplane-job-api 18081 8080; fwd $NS aiplane-retrieval-api 18082 8080; url=http://127.0.0.1:18081
      sed "s/__RETRIEVAL_PORT__/18082/" "$cfg" > "$tmp" ;;
    agents) fwd $NS aiplane-chat-api 18190 8080; fwd $NS stubhost 18191 8080; fwd aiplane-deps centrifugo 18192 8000
      url=http://127.0.0.1:18190; cp "$cfg" "$tmp" ;;
  esac
  # some suites' fixtures call the API before the check runs prepare_old (it installs the old version again, from scratch)
  AIPLANE_UPGRADE_OUTER=1 "$0" "$comp" prepare_old
  for _ in $(seq 60); do curl -fs --max-time 2 "$url/healthz" >/dev/null 2>&1 && break; sleep 2; done   # the forward loops need a moment
  echo "== $comp: upgrade checks ($OLD_REF -> working tree)"
  AIPLANE_UPGRADE_OUTER=1 PYTEST_ADDOPTS="-k upgrade" PYTHONPATH="$REPO/src" \
    "$PY" -m aiplane.certify --component "$comp" --url "$url" --config "$tmp" --out "$OUT" || echo "exit $?"
  down
}
PIDS=(); TMP=""
down() { for p in ${PIDS[@]+"${PIDS[@]}"}; do kill "$p" 2>/dev/null || true; done; PIDS=(); rm -f "$TMP"
  echo "-- uninstall"; shape_down $NS $DB || true; echo "-- restoring dependencies"; deps_scale 1 $OFF || true; }

if [ -n "$PHASE" ]; then hook; exit; fi

LOCKED=""; trap 'down 2>/dev/null || true; [ -n "$LOCKED" ] && rmdir "$LOCK" 2>/dev/null || true' EXIT
until mkdir "$LOCK" 2>/dev/null; do sleep 20; done; LOCKED=1
[ "$(free_gb)" -ge 6 ] || { echo "refusing: $(free_gb) GB free, need >= 6" >&2; exit 3; }
list=$COMP; [ "$COMP" = all ] && list="retrieval jobs agents sources"
for c in $list; do
  conf "$c"; build_old "$c"
  img=slim   # rebuilt from the working tree (cached layers); the 2.4 GB parse image is built only when absent
  [ "$c" = sources ] && ! docker image inspect aiplane-worker-parse:local >/dev/null 2>&1 && img=all
  if [ "$(free_gb)" -ge 10 ]; then deploy/local/build-images.sh $img >/dev/null; deploy/local/build-images.sh stubhost >/dev/null
  else echo "NOTE: $(free_gb) GB free (< 10): not rebuilding; the upgrade uses the :local images already loaded (built by an earlier build-images.sh)"; fi
  run_one "$c"
done
