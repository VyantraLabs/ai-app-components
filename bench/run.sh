#!/usr/bin/env bash
# bench/run.sh <command>: benchmarks on the local kind cluster. See bench/README.md.
#   install                      shape G with production-like settings, tuned Postgres, metrics-server, k6 image (once; `install` again resets the database)
#   seed                         corpus up to the largest step of BENCH_SCALE (retrieval and scaling do this themselves)
#   retrieval|jobs|fairness|realtime|chat|parsing|scaling|all
# Refuses any kube context but kind-aiplane-local, holds the cluster lock for the whole run, samples `kubectl top` every 5 s into a CSV and
# writes bench/results/<scenario>-<timestamp>.json. BENCH_SCALE=laptop (default) | full: the table below.
set -euo pipefail
BENCH="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$BENCH/../deploy/local/smoke/lib.sh"   # guard, kc, hm, ensure_roles, create_db, secret, db_secret, stub_up, now; sets REPO
guard
NS=aiplane; DB=aiplane_bench; RELEASE=aiplane
LOCK="${AIPLANE_CLUSTER_LOCK:-/private/tmp/claude-501/s/490894524300/scratchpad/aiplane-cluster.lock}"
RESULTS="$BENCH/results"; TS="$(date -u +%Y%m%dT%H%M%SZ)"
PY="${PY:-$REPO/.venv/bin/python}"; [ -x "$PY" ] || PY=python3
K6_IMAGE="${K6_IMAGE:-grafana/k6:latest}"

# ---- scale table: what BENCH_SCALE means. The laptop column is what an 8 GB Docker VM holds next to the dependencies.
BENCH_SCALE="${BENCH_SCALE:-laptop}"
case "$BENCH_SCALE" in
laptop)
  CORPUS_STEPS="500 1000 2000"          # chunks per tenant; x 20 tenants = 10,000 / 20,000 / 40,000 chunks
  RETR_VUS="5 20 40"; RAMP_S=20; SOAK_S=60
  SUBMIT_RATE=10; FLOOD_JOBS=40; SMALL_JOBS=5
  RT_CONNS="300 1000"; RT_CHANNELS=50; SOCKETS_PER_VU=50; RT_MESSAGES=60; K6_MEM=1Gi
  CHAT_VUS=10; GW_VUS=20; MODEL_DELAY_S=1; CHAT_LOW_TPM=30000
  PARSE_TEXT_DOCS=10; PARSE_TEXT_PAGES=10; PARSE_SCAN_DOCS=4; PARSE_SCAN_PAGES=1; PARSE_TIME_PAGES=60
  SCALING_STEPS="1 2"; SCALING_JOBS=30
  PG_PATCH="$BENCH/deps/postgres-tuned.yaml"; SCALE_VALUES=(-f "$BENCH/values-laptop.yaml") ;;
full)
  CORPUS_STEPS="2500 5000 10000"        # 50,000 / 100,000 / 200,000 chunks
  RETR_VUS="10 50 200"; RAMP_S=60; SOAK_S=300
  SUBMIT_RATE=50; FLOOD_JOBS=200; SMALL_JOBS=10
  RT_CONNS="1000 5000"; RT_CHANNELS=100; SOCKETS_PER_VU=100; RT_MESSAGES=120; K6_MEM=4Gi
  CHAT_VUS=50; GW_VUS=100; MODEL_DELAY_S=1; CHAT_LOW_TPM=100000
  PARSE_TEXT_DOCS=40; PARSE_TEXT_PAGES=20; PARSE_SCAN_DOCS=10; PARSE_SCAN_PAGES=2; PARSE_TIME_PAGES=150
  SCALING_STEPS="1 2 4"; SCALING_JOBS=200
  PG_PATCH="$BENCH/deps/postgres-tuned-full.yaml"; SCALE_VALUES=() ;;
*) echo "BENCH_SCALE must be laptop or full" >&2; exit 2 ;;
esac
TENANTS=20
HELM_FILES=(-f "$REPO/deploy/helm/aiplane/values-onprem.yaml" -f "$SHAPES_DIR/local.yaml" -f "$SHAPES_DIR/everything.yaml"
            -f "$SMOKE/hostports-session.yaml" -f "$BENCH/values-prod-like.yaml" ${SCALE_VALUES[@]+"${SCALE_VALUES[@]}"})

PIDS=(); HAVE_LOCK=""; DIRTY=""
cleanup() {
  for p in ${PIDS[@]+"${PIDS[@]}"}; do kill "$p" 2>/dev/null || true; done
  [ -z "$DIRTY" ] || { echo "-- restoring baseline settings"; restore_baseline || true; }
  kc -n "$NS" delete pod bench-k6 --ignore-not-found --wait=false >/dev/null 2>&1 || true
  [ -z "$HAVE_LOCK" ] || rmdir "$LOCK" 2>/dev/null || true
}
trap cleanup EXIT

take_lock() {
  until mkdir "$LOCK" 2>/dev/null; do echo "cluster lock held ($LOCK); waiting"; sleep 20; done
  HAVE_LOCK=1
}

now_ms() { python3 -c 'import time; print(int(time.time() * 1000))'; }
port_forward() {   # <ns> <svc> <local> <remote>
  kc -n "$1" port-forward "svc/$2" "$3:$4" >/dev/null 2>&1 & PIDS+=($!)
  for _ in $(seq 30); do nc -z 127.0.0.1 "$3" 2>/dev/null && return 0; sleep 1; done
  echo "port-forward to $2 did not open" >&2; return 1
}

# ---- install
helm_apply() {   # extra helm args after the shared ones; one release, shape G, every value file in order
  hm upgrade --install $RELEASE "$REPO/deploy/helm/aiplane" -n $NS --wait --timeout 10m "${HELM_FILES[@]}" \
    --set image.tag=local --set-file files.platformConfig="$REPO/config/default.yaml" "$@" >/dev/null
  "$REPO/deploy/local/verify-images.sh" $NS
}
ensure_metrics_server() {
  if ! kc -n kube-system get deploy metrics-server >/dev/null 2>&1; then
    kc apply -f "https://github.com/kubernetes-sigs/metrics-server/releases/download/v0.7.2/components.yaml" >/dev/null
    kc -n kube-system patch deploy metrics-server --type=json \
      -p '[{"op":"add","path":"/spec/template/spec/containers/0/args/-","value":"--kubelet-insecure-tls"}]' >/dev/null
  fi
  kc -n kube-system rollout status deploy/metrics-server --timeout=180s
  for _ in $(seq 30); do kc top nodes >/dev/null 2>&1 && return 0; sleep 5; done
  echo "metrics-server does not answer; kubectl top needs it" >&2; return 1
}
ensure_k6_image() {
  docker image inspect "$K6_IMAGE" >/dev/null 2>&1 || docker pull "$K6_IMAGE"
  kind load docker-image --name "$CLUSTER" --nodes "$CLUSTER-worker" "$K6_IMAGE"
}
install() {
  ensure_metrics_server
  kc -n aiplane-deps patch statefulset postgres --patch-file "$PG_PATCH" >/dev/null
  kc -n aiplane-deps rollout status statefulset/postgres --timeout=300s
  "$REPO/deploy/local/build-images.sh" stubhost >/dev/null
  ensure_k6_image
  ensure_roles; create_db $DB; ns_up $NS
  for r in owner retrieval chat worker parse job; do db_secret $NS $r $DB; done
  secret $NS aiplane-redis url=redis://valkey.aiplane-deps.svc:6379
  secret $NS aiplane-nats url=nats://nats.aiplane-deps.svc:4222
  secret $NS aiplane-centrifugo api-key=dev-api-key-change-me
  secret $NS aiplane-host-api token=stub-token
  secret $NS aiplane-staging-s3 access-key-id=aiplane secret-access-key=aiplane-dev-secret
  stub_up $NS
  kc -n $NS set env deploy/stubhost STUBHOST_BENCH_TENANTS=$TENANTS >/dev/null
  kc -n $NS set resources deploy/stubhost --requests=cpu=100m,memory=128Mi --limits=memory=768Mi >/dev/null
  kc -n $NS rollout status deploy/stubhost --timeout=120s
  helm_apply
  kc -n $NS get pods
}
installed() { hm status $RELEASE -n $NS >/dev/null 2>&1 || { echo "not installed: run bench/run.sh install first" >&2; exit 2; }; }

# ---- knobs the scenarios turn (all restored by restore_baseline)
stub_env() { kc -n $NS set env deploy/stubhost "$@" >/dev/null; kc -n $NS rollout status deploy/stubhost --timeout=120s >/dev/null; }
workers_restart() { for w in worker-interactive worker-bulk worker-ingest; do kc -n $NS rollout restart deploy/$RELEASE-$w >/dev/null; done
  for w in worker-interactive worker-bulk worker-ingest; do kc -n $NS rollout status deploy/$RELEASE-$w --timeout=300s >/dev/null; done; }
set_fairness() {   # on|off: Temporal's per-tenant fair queueing on the bulk, ingest and parse queues, and the per-tenant job cap in the workers
  local value cap; if [ "$1" = on ]; then value=true; cap=4; else value=false; cap=1000; fi
  DIRTY=1
  sed "s/value: true/value: $value/" "$REPO/deploy/temporal/dynamicconfig.yaml" > "$WORK/dynamicconfig.yaml"
  kc -n aiplane-deps create configmap temporal-dynamicconfig --from-file=dynamicconfig.yaml="$WORK/dynamicconfig.yaml" --dry-run=client -o yaml | kc apply -f - >/dev/null
  kc -n aiplane-deps rollout restart deploy/temporal >/dev/null; kc -n aiplane-deps rollout status deploy/temporal --timeout=300s >/dev/null
  helm_apply --set config.tenantJobCap=$cap
  workers_restart; sleep 20
}
set_rate_limit() { DIRTY=1; helm_apply --set-string "files.rateLimits=default_tpm: $1"; }   # aiplane's own token budget (per tenant and model)
scale_component() {   # <component> <n>: an API with an HPA is pinned (min = max = n), a worker is scaled
  DIRTY=1
  if kc -n $NS get hpa $RELEASE-$1 >/dev/null 2>&1; then
    kc -n $NS patch hpa $RELEASE-$1 --type=merge -p "{\"spec\":{\"minReplicas\":$2,\"maxReplicas\":$2}}" >/dev/null
  fi
  kc -n $NS scale deploy/$RELEASE-$1 --replicas="$2" >/dev/null
  kc -n $NS rollout status deploy/$RELEASE-$1 --timeout=300s >/dev/null
}
restore_baseline() {
  DIRTY=""
  kc -n aiplane-deps create configmap temporal-dynamicconfig --from-file=dynamicconfig.yaml="$REPO/deploy/temporal/dynamicconfig.yaml" --dry-run=client -o yaml | kc apply -f - >/dev/null
  kc -n aiplane-deps rollout restart deploy/temporal >/dev/null
  kc -n $NS set env deploy/stubhost STUBHOST_GATEWAY_DELAY_S=0 STUBHOST_TPM- STUBHOST_GATEWAY_DELAY_CHAT_ONLY- STUBHOST_ANSWER_TOKENS- >/dev/null
  helm_apply
  kc -n aiplane-deps rollout status deploy/temporal --timeout=300s >/dev/null
}
wait_idle() {   # the workers have finished what earlier runs queued: summed worker CPU under 60m three samples in a row
  local quiet=0
  for _ in $(seq 120); do
    local cpu; cpu=$(kc -n $NS top pods --no-headers 2>/dev/null | awk '$1 ~ /worker-(interactive|bulk|ingest|parse)/ {sub("m","",$2); s+=$2} END {print s+0}')
    if [ "$cpu" -lt 60 ]; then quiet=$((quiet + 1)); else quiet=0; fi
    [ "$quiet" -ge 3 ] && return 0; sleep 10
  done
  echo "workers did not go idle within 20 minutes; continuing" >&2
}

check_clean() {   # no leftover work: workers idle, no running workflow in Temporal (its own schedules and the two sweep workflows excepted), every pod of the release Ready, baseline stub settings
  wait_idle
  local running; running=$(kc -n aiplane-deps exec postgres-0 -- psql -U aiplane -d temporal_visibility -Atc "select count(*) from executions_visibility where status=1 and workflow_type_name not like 'temporal-sys-%' and workflow_type_name <> 'SourceSweepWorkflow'" 2>/dev/null || echo "?")
  local notready; notready=$(kc -n $NS get pods --no-headers | awk '{split($2, r, "/")} $1 !~ /^bench-k6/ && $3 != "Completed" && r[1] != r[2]' | wc -l | tr -d ' ')
  echo "-- clean check before $1: running workflows=$running, pods not ready=$notready"
  [ "$running" = 0 ] && [ "$notready" = 0 ] || return 1
}

# ---- corpus
seed() {   # seed <chunks per tenant> [verify]
  port_forward aiplane-deps postgres 15432 5432
  "$PY" "$BENCH/seed_corpus.py" --pg-url "postgresql://aiplane_owner:$(pw aiplane_owner)@127.0.0.1:15432/$DB" --tenants $TENANTS --per-tenant "$1"
  if [ "${2:-}" = verify ]; then
    port_forward $NS $RELEASE-retrieval-api 18081 8080
    "$PY" "$BENCH/seed_corpus.py" --tenants $TENANTS --verify http://127.0.0.1:18081
  fi
}
largest_step() { echo "$CORPUS_STEPS" | awk '{print $NF}'; }

# ---- running k6 inside the cluster, so a Service spreads the load over its pods (a port-forward would pin one pod)
k6start() {   # <script> NAME=value...   (a pod named bench-k6; k6wait collects it)
  local script=$1; shift
  local env_lines=""; for kv in "RUN_ID=$TS" "VOCAB=/scripts/vocab.json" "TENANTS=$TENANTS" "RAMP_S=$RAMP_S" "SOAK_S=$SOAK_S" "$@"; do
    env_lines+="        - {name: ${kv%%=*}, value: \"${kv#*=}\"}"$'\n'
  done
  kc -n $NS delete pod bench-k6 --ignore-not-found --wait=true >/dev/null
  kc -n $NS create configmap bench-k6-scripts --from-file="$BENCH/k6" --from-file=vocab.json="$BENCH/vocab.json" --dry-run=client -o yaml | kc apply -f - >/dev/null
  kc -n $NS apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata: {name: bench-k6, labels: {app: bench-k6}}
spec:
  restartPolicy: Never
  containers:
    - name: k6
      image: $K6_IMAGE
      imagePullPolicy: Never
      args: [run, --quiet, /scripts/$script]
      env:
${env_lines}      resources: {requests: {cpu: 500m, memory: 256Mi}, limits: {memory: $K6_MEM}}
      volumeMounts: [{name: scripts, mountPath: /scripts}]
  volumes: [{name: scripts, configMap: {name: bench-k6-scripts}}]
YAML
  kc -n $NS wait --for=jsonpath='{.status.phase}'=Running pod/bench-k6 --timeout=120s >/dev/null
}
k6wait() {   # <variant>: waits for the pod, keeps its log, cuts the BENCH_RESULT line out. A crossed threshold is a result, not a failure.
  local variant=$1
  for _ in $(seq 720); do
    phase=$(kc -n $NS get pod bench-k6 -o jsonpath='{.status.phase}'); [ "$phase" = Succeeded ] || [ "$phase" = Failed ] && break; sleep 5
  done
  kc -n $NS logs bench-k6 > "$WORK/$variant.log" 2>&1 || true
  grep '^BENCH_RESULT ' "$WORK/$variant.log" | tail -1 | sed 's/^BENCH_RESULT //' > "$WORK/$variant.json" || true
  [ -s "$WORK/$variant.json" ] || { echo "k6 gave no result for $variant; log tail:" >&2; tail -15 "$WORK/$variant.log" >&2; rm -f "$WORK/$variant.json"; return 1; }
  note "k6_exit_$variant" "$phase"
  note "replicas_$variant" "$(kc -n $NS get deploy -o jsonpath='{range .items[*]}{.metadata.name}={.status.readyReplicas},{end}')"
  echo "-- $variant done ($phase)"
}
k6run() { local variant=$1 script=$2; shift 2; k6start "$script" "NAME=$variant" "$@"; k6wait "$variant"; }
note() { echo "$1=$2" >> "$WORK/extra.env"; }

sample_pods() {   # raw `kubectl top` into a CSV every 5 s: ts,pod,cpu,memory
  echo "ts,pod,cpu,memory" > "$1"
  while true; do
    ts=$(date +%s)
    for n in $NS aiplane-deps; do
      kc -n $n top pods --no-headers 2>/dev/null | awk -v ts="$ts" -v n="$n" '{print ts "," n "/" $1 "," $2 "," $3}' >> "$1" || true
    done
    sleep 5
  done
}

# ---- scenarios
scn_retrieval() {
  local first=1
  for step in $CORPUS_STEPS; do
    seed "$step" ${first:+verify}; first=""
    for vus in $RETR_VUS; do k6run "c$((step * TENANTS))-vu$vus" 1-retrieval.js VUS=$vus; done
  done
}
scn_jobs() {
  stub_env STUBHOST_GATEWAY_DELAY_S=0
  k6run doc200 2-jobs.js JOBS_PART=doc200
  k6run bulk20 2-jobs.js JOBS_PART=bulk20
  stub_env STUBHOST_GATEWAY_DELAY_S=40   # mid-call at the kill (25 s in); keep it under gateway_timeout_s (60), or every retry times out too (T99)
  k6start 2-jobs.js NAME=recovery JOBS_PART=recovery
  sleep 25
  local victim; victim=$(kc -n $NS get pods -o name | grep "$RELEASE-worker-bulk" | head -1)
  note kill_epoch_ms_recovery "$(now_ms)"
  kc -n $NS delete "$victim" --grace-period=0 --force >/dev/null 2>&1
  k6wait recovery
  stub_env STUBHOST_GATEWAY_DELAY_S=0
  wait_idle
  k6run submit 2-jobs.js JOBS_PART=submit RATE=$SUBMIT_RATE
}
scn_fairness() {
  stub_env STUBHOST_GATEWAY_DELAY_S=2
  for mode in on off; do
    set_fairness $mode
    k6run "fairness-$mode" 3-fairness.js FLOOD_JOBS=$FLOOD_JOBS SMALL_JOBS=$SMALL_JOBS
    wait_idle
  done
  restore_baseline
}
scn_realtime() {
  local per_vu=$SOCKETS_PER_VU
  for conns in $RT_CONNS; do
    k6start 4-realtime.js "NAME=conns-$conns" CONNS=$conns CHANNELS=$RT_CHANNELS SOCKETS_PER_VU=$per_vu MESSAGES=$RT_MESSAGES
    sleep $((RAMP_S + 5 + RT_MESSAGES / 3))   # a third of the way through the publishing
    note "kill_epoch_ms_conns-$conns" "$(now_ms)"
    kc -n aiplane-deps delete pod -l app=centrifugo --grace-period=0 --force >/dev/null 2>&1
    k6wait "conns-$conns"
    kc -n aiplane-deps rollout status deploy/centrifugo --timeout=180s >/dev/null
  done
}
scn_chat() {
  k6run gateway-stream 5-chat.js MODE=gateway VUS=$GW_VUS MODEL_DELAY_S=$MODEL_DELAY_S TOKENS=100
  stub_env STUBHOST_GATEWAY_DELAY_S=$MODEL_DELAY_S
  set_rate_limit 100000000
  k6run turn-no-limit 5-chat.js MODE=turn VUS=$CHAT_VUS
  set_rate_limit $CHAT_LOW_TPM
  k6run turn-aiplane-limit 5-chat.js MODE=turn VUS=$CHAT_VUS CHAT_TENANTS=2
  set_rate_limit 100000000
  stub_env STUBHOST_TPM=$CHAT_LOW_TPM
  k6run turn-gateway-429 5-chat.js MODE=turn VUS=$CHAT_VUS CHAT_TENANTS=2
  stub_env STUBHOST_TPM-
  restore_baseline
}
scn_chat-e2e() { [ "${E2E_VUS:-3}" -le 20 ] || { echo "E2E_VUS above 20: a bench tenant has 20 users and every VU needs its own" >&2; return 1; }; stub_env STUBHOST_GATEWAY_DELAY_S=$MODEL_DELAY_S STUBHOST_GATEWAY_DELAY_CHAT_ONLY=1 STUBHOST_ANSWER_TOKENS=${E2E_TOKENS:-40}; DIRTY=1; set_rate_limit 100000000; k6run e2e 5b-chat-e2e.js VUS=${E2E_VUS:-3} MODEL_DELAY_S=$MODEL_DELAY_S TOKENS=${E2E_TOKENS:-40}; stub_env STUBHOST_ANSWER_TOKENS- STUBHOST_GATEWAY_DELAY_CHAT_ONLY-; restore_baseline; }   # first token end to end vs the gateway's own: bench/k6/5b-chat-e2e.js; VU n is user u<n> of tenant t<n>, so its own partial channel
scn_parsing() {
  note parse_replicas "$(kc -n $NS get deploy $RELEASE-worker-parse -o jsonpath='{.spec.replicas}')"
  k6run text 6-parsing.js PART=text DOCS=$PARSE_TEXT_DOCS PAGES=$PARSE_TEXT_PAGES
  k6run scanned 6-parsing.js PART=scanned DOCS=$PARSE_SCAN_DOCS PAGES=$PARSE_SCAN_PAGES
  local restarts; restarts() { kc -n $NS get pods -o jsonpath='{range .items[*]}{.metadata.name} {.status.containerStatuses[0].restartCount} {.status.containerStatuses[0].ready}{"\n"}{end}' | grep worker-parse; }
  note parse_pod_before_memory "$(restarts)"
  k6run memory 6-parsing.js PART=memory
  note parse_pod_after_memory "$(restarts)"
  k6run time 6-parsing.js PART=time PAGES=$PARSE_TIME_PAGES
  note parse_pod_after_time "$(restarts)"
}
scn_stub() {   # the stub host alone: its share of a search (verify + principal + embedding); compare with retrieval
  k6run stub 8-stub.js VUS=$(echo "$RETR_VUS" | awk '{print $NF}')
}
scn_scaling() {
  seed "$(largest_step)"
  stub_env STUBHOST_GATEWAY_DELAY_S=$MODEL_DELAY_S
  local vus; vus=$(echo "$RETR_VUS" | awk '{print $NF}')
  for n in $SCALING_STEPS; do
    scale_component retrieval-api "$n"; k6run "retrieval-api-r$n" 7-scaling.js TARGET=retrieval VUS=$vus
  done
  for n in $SCALING_STEPS; do
    scale_component chat-api "$n"; k6run "chat-api-r$n" 7-scaling.js TARGET=chat VUS=$CHAT_VUS
  done
  for n in $SCALING_STEPS; do
    scale_component worker-bulk "$n"; k6run "worker-bulk-r$n" 7-scaling.js TARGET=workers JOBS=$SCALING_JOBS; wait_idle
  done
  restore_baseline
}

run_scenario() {
  WORK="$RESULTS/.work/$1-$TS"; mkdir -p "$WORK"
  sample_pods "$WORK/pods.csv" & PIDS+=($!)
  local sampler=$!
  note scale "$BENCH_SCALE"; note started "$(date -u +%FT%TZ)"
  "scn_$1" || { kill $sampler 2>/dev/null; echo "scenario $1 failed; partial results in $WORK" >&2; return 1; }
  kill $sampler 2>/dev/null || true
  note finished "$(date -u +%FT%TZ)"
  "$PY" "$BENCH/report.py" collect "$1" "$WORK" -o "$RESULTS/$1-$TS.json"
}

cmd="${1:?usage: run.sh install|seed|retrieval|jobs|fairness|realtime|chat|chat-e2e|parsing|scaling|all}"
take_lock
case "$cmd" in
  install) install ;;
  seed) installed; seed "$(largest_step)" verify ;;
  seq) installed; ensure_metrics_server >/dev/null; shift   # several scenarios under one lock; the state is checked clean before each
       for s in "$@"; do check_clean "$s" || { echo "scenario $s: NOT RUN (state not clean)"; continue; }; run_scenario "$s" || echo "scenario $s: FAILED (see above)"; done ;;
  retrieval|jobs|fairness|realtime|chat|chat-e2e|parsing|scaling|stub) installed; ensure_metrics_server >/dev/null; run_scenario "$cmd" ;;
  all) installed; ensure_metrics_server >/dev/null
       for s in retrieval jobs fairness realtime chat parsing scaling; do run_scenario $s || echo "scenario $s: NOT RUN (see above)"; done
       "$PY" "$BENCH/report.py" report ;;
  *) echo "unknown command $cmd" >&2; exit 2 ;;
esac
