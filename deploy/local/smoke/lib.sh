# Sourced by deploy/local/smoke/shape-*.sh. Public dev credentials only (the compose/dep values).
export PYTHONDONTWRITEBYTECODE=1   # deploy/ is scanned as text by tests/deploy: no .pyc may land in it
source "$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)/lib.sh"
SMOKE="$HERE/smoke"
PY="${PY:-$REPO/.venv/bin/python}"   # a CI runner sets PY=python3 (the smoke scripts use the standard library only)
SHAPES_DIR="$REPO/deploy/helm/aiplane/shapes"
ROLES="aiplane_owner aiplane_retrieval aiplane_chat aiplane_job aiplane_worker aiplane_parse aiplane_bridge"
pw() { echo "$1-dev"; }                                    # role password
dsn() { echo "postgresql://$1:$(pw "$1")@postgres.aiplane-deps.svc:5432/$2"; }
now() { date +%s; }

psql_su() { kc -n aiplane-deps exec -i postgres-0 -- psql -U aiplane -v ON_ERROR_STOP=1 -q "$@"; }

# Roles are cluster-wide in PostgreSQL: created once, idempotently (docs/dev/STAGING-RUNBOOK.md section 5 SQL).
ensure_roles() {
  for r in $ROLES; do
    psql_su -d aiplane -tA -c "DO \$\$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='$r') THEN CREATE ROLE $r LOGIN NOSUPERUSER NOBYPASSRLS PASSWORD '$(pw $r)'; END IF; END \$\$;" -c "ALTER ROLE $r LOGIN NOSUPERUSER NOBYPASSRLS PASSWORD '$(pw $r)'"
  done
}
create_db() {   # $1 = database name; owner role, pgvector from the superuser as the runbook says
  psql_su -d aiplane -c "DROP DATABASE IF EXISTS $1 WITH (FORCE)" -c "CREATE DATABASE $1 OWNER aiplane_owner"
  psql_su -d "$1" -c "CREATE EXTENSION IF NOT EXISTS vector"
}
drop_db() { psql_su -d aiplane -c "DROP DATABASE IF EXISTS $1 WITH (FORCE)"; }

secret() {      # secret <ns> <name> <key>=<value>...  (replaces; the value never reaches a log line)
  local ns=$1 name=$2; shift 2
  local args=(); for kv in "$@"; do args+=(--from-literal="$kv"); done
  kc -n "$ns" create secret generic "$name" "${args[@]}" --dry-run=client -o yaml | kc -n "$ns" apply -f - >/dev/null
}
db_secret() { secret "$1" "aiplane-$2-db" "url=$(dsn "aiplane_$2" "$3")"; }   # <ns> <role suffix> <db>

ns_up() { kc create namespace "$1" --dry-run=client -o yaml | kc apply -f - >/dev/null; }

# One-shot in-cluster Job running a script of this directory in an aiplane image (ConfigMap-mounted, python on PATH).
# run_job <ns> <name> <image> "<script> [more files]" [NAME=value | NAME=@secret:key]...   runs the first file, mounts all; prints the logs.
run_job() {
  local ns=$1 name=$2 image=$3 files=$4; shift 4
  local ffiles=() script; for f in $files; do ffiles+=(--from-file="$f"); done; script=${files%% *}
  local env=""
  for kv in "$@"; do
    n=${kv%%=*}; v=${kv#*=}
    if [[ $v == @* ]]; then   # @secret:key
      local sref=${v#@}
      env+="            - {name: $n, valueFrom: {secretKeyRef: {name: ${sref%%:*}, key: ${sref##*:}}}}"$'\n'
    else env+="            - {name: $n, value: \"$v\"}"$'\n'; fi
  done
  kc -n "$ns" delete job "$name" --ignore-not-found >/dev/null
  kc -n "$ns" create configmap "$name-script" "${ffiles[@]}" --dry-run=client -o yaml | kc -n "$ns" apply -f - >/dev/null
  kc -n "$ns" apply -f - >/dev/null <<YAML
apiVersion: batch/v1
kind: Job
metadata: {name: $name}
spec:
  backoffLimit: 0
  template:
    spec:
      restartPolicy: Never
      containers:
        - name: run
          image: $image
          imagePullPolicy: Never
          command: [python, /smoke/$(basename "$script")]
          env:
            - {name: PYTHONDONTWRITEBYTECODE, value: "1"}
${env}          volumeMounts: [{name: script, mountPath: /smoke}]
      volumes: [{name: script, configMap: {name: $name-script}}]
YAML
  kc -n "$ns" wait --for=condition=complete "job/$name" --timeout=300s >/dev/null || { kc -n "$ns" logs "job/$name" | tail -20; return 1; }
  kc -n "$ns" logs "job/$name"
}

stub_up() {     # <ns>
  kc -n "$1" apply -f "$SMOKE/stubhost.yaml" >/dev/null
  kc -n "$1" rollout status deploy/stubhost --timeout=120s
}

# Scale dependency deployments/statefulsets in aiplane-deps; `deps_scale 0 nats centrifugo` ... `deps_scale 1 nats centrifugo`.
deps_scale() {
  local n=$1; shift
  for d in "$@"; do
    target=deploy/$d; case "$d" in postgres|nats) target=statefulset/$d;; esac   # nats is a StatefulSet since the volume change
    kc -n aiplane-deps scale "$target" --replicas="$n" >/dev/null
  done
  for d in "$@"; do
    target=deploy/$d; case "$d" in postgres|nats) target=statefulset/$d;; esac
    if [ "$n" -gt 0 ]; then kc -n aiplane-deps rollout status "$target" --timeout=180s >/dev/null
      if [ "$d" = minio ]; then ensure_bucket; fi
    else for _ in $(seq 60); do [ -z "$(kc -n aiplane-deps get pods -l "app=${d}" --no-headers 2>/dev/null)" ] && break; sleep 1; done; fi
  done
}

# MinIO keeps its data in an emptyDir: a restart (scale 0 -> 1) loses the bucket the deps' minio-init Job made once. Make it again.
ensure_bucket() {
  kc -n aiplane-deps delete job minio-init --ignore-not-found >/dev/null
  kc apply -f "$REPO/deploy/local/deps/minio.yaml" >/dev/null
  kc -n aiplane-deps wait --for=condition=complete job/minio-init --timeout=120s >/dev/null
}

# helm install of a shape; prints TIME_TO_READY_S. $1 shape file, $2 namespace, rest = extra helm args
shape_install() {
  local shape=$1 ns=$2; shift 2
  local t0; t0=$(now)
  hm install aiplane "$REPO/deploy/helm/aiplane" -n "$ns" --wait --timeout 6m \
    -f "$REPO/deploy/helm/aiplane/values-onprem.yaml" -f "$SHAPES_DIR/local.yaml" -f "$SHAPES_DIR/$shape.yaml" \
    --set image.tag=local --set-file files.platformConfig="$REPO/config/default.yaml" "$@"
  echo "TIME_TO_READY_S=$(( $(now) - t0 ))"
  "$HERE/verify-images.sh" "$ns"   # fail closed: never certify a stale image
}

# helm upgrade of an installed shape with the same files as shape_install; $1 shape file, $2 namespace, rest = extra helm args
shape_upgrade() {
  local shape=$1 ns=$2; shift 2
  hm upgrade aiplane "$REPO/deploy/helm/aiplane" -n "$ns" --wait --timeout 6m \
    -f "$REPO/deploy/helm/aiplane/values-onprem.yaml" -f "$SHAPES_DIR/local.yaml" -f "$SHAPES_DIR/$shape.yaml" \
    --set image.tag=local --set-file files.platformConfig="$REPO/config/default.yaml" "$@" | grep -E "^(STATUS|REVISION)" | tr '\n' ' '
  echo
  "$HERE/verify-images.sh" "$ns"
}

# What the shape really has: env variable NAMES (never values), egress ports per policy, who is running.
evidence() {    # <ns>
  echo "-- pods"; kc -n "$1" get pods -o wide --no-headers | awk '{print $1, $2, $3}'
  echo "-- env names per workload (AIPLANE_* only, names not values)"
  for w in $(kc -n "$1" get deploy -o name | grep -v stubhost) $(kc -n "$1" get job -o name 2>/dev/null); do
    echo "$w: $(kc -n "$1" get "$w" -o jsonpath='{range .spec.template.spec.containers[*].env[*]}{.name}{"\n"}{end}' | sort | tr '\n' ' ')"
  done
  echo "-- configmap env names (aiplane-env)"
  kc -n "$1" get cm aiplane-env -o json | "$PY" -c "import json,sys; print(' '.join(sorted(json.load(sys.stdin)['data'])))"
  echo "-- egress ports per NetworkPolicy"
  kc -n "$1" get netpol -o json | "$PY" -c "
import json,sys
for p in json.load(sys.stdin)['items']:
    ports=sorted({str(x.get('port')) for r in p['spec'].get('egress',[]) for x in r.get('ports',[])})
    print(p['metadata']['name'], 'egress ports:', ','.join(ports) or '-')"
}

# Remove what an earlier, failed run left behind (a failed smoke keeps its namespace for debugging).
preclean() { hm uninstall aiplane -n "$1" >/dev/null 2>&1 || true; kc delete namespace "$1" --ignore-not-found --wait=true >/dev/null; }

# Uninstall and prove nothing of the shape is left.
shape_down() {  # <ns> <db or ''>
  hm uninstall aiplane -n "$1" --wait 2>&1 | tail -1 || true
  kc delete namespace "$1" --wait=true --timeout=120s 2>&1 | tail -1 || true
  [ -n "${2:-}" ] && drop_db "$2"
  echo "-- left over:"
  kc get ns "$1" 2>&1 | tail -1 || true
  kc get all,netpol,secret,cm -n "$1" 2>&1 | tail -1 || true
  if [ -n "${2:-}" ]; then psql_su -d aiplane -tAc "SELECT count(*) || ' database(s) named $2' FROM pg_database WHERE datname='$2'"; fi
  echo "helm releases in $1: $(hm list -A --no-headers | grep -c "$1" || true)"
}
