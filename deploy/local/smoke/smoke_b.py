"""Shape B smoke (durable jobs): submit a translation job, SIGKILL the bulk worker pod while its model call is in flight,
watch the same job id finish on the replacement pod within KILL_TO_COMPLETE_MAX_S (the activity heartbeats, so Temporal notices the lost
worker after the 15 s heartbeat timeout, not after the 5 min activity timeout). Then, with NO worker pod up, the status endpoint must
still answer in seconds from the server's record (`source: describe`). Usage: smoke_b.py <namespace>. Needs the stub's gateway delay (shape-b.sh sets it)."""
import asyncio
import json
import sys
import time
import urllib.request

from temporalio.api.enums.v1 import EventType, TimeoutType
from temporalio.client import Client

from _k8s import check, kubectl, port_forward

NS = sys.argv[1]
KILL_TO_COMPLETE_MAX_S = 30   # 4 kind runs: 18, 19, 21, 23 s (15 s heartbeat timeout + the replacement pod, which starts meanwhile)
NO_WORKER_STATUS_MAX_S = 6    # STATUS_QUERY_TIMEOUT is 2 s, plus the describe call and port-forward
H = {"authorization": "Bearer dev-alice", "content-type": "application/json"}


def call(port: int, method: str, path: str, body: dict | None = None):
    req = urllib.request.Request(f"http://127.0.0.1:{port}{path}", method=method, headers=H, data=json.dumps(body).encode() if body else None)
    return json.load(urllib.request.urlopen(req, timeout=30))


def stub_delay(seconds: int) -> None:
    """Set the gateway delay and return only when one stub pod is left, so no old pod can still answer."""
    kubectl("-n", NS, "set", "env", "deploy/stubhost", f"STUBHOST_GATEWAY_DELAY_S={seconds}")
    kubectl("-n", NS, "rollout", "status", "deploy/stubhost", "--timeout=90s")
    for _ in range(60):
        if len(kubectl("-n", NS, "get", "pods", "-l", "app=stubhost", "-o", "name").split()) == 1:
            return
        time.sleep(1)
    check(False, "one stub pod left")


def worker_pods() -> list[str]:
    return kubectl("-n", NS, "get", "pods", "-l", "app.kubernetes.io/component=worker-bulk", "-o", "name").split()


async def main() -> None:
    key = f"kill-{int(time.time())}"
    art = {"artifact_id": "a1", "tenant_id": "acme", "type": "note", "language": "en", "content": {"title": "Hello", "body": f"World {key}"}}  # unique: the activity cache would answer a repeat at once
    with port_forward(NS, "svc/aiplane-job-api", 8080) as api, port_forward("aiplane-deps", "svc/temporal", 7233) as tport:
        job = call(api, "POST", "/v1/jobs", {"type": "translation", "idempotency_key": key, "inputs": {"artifacts": [art], "language": "fr"}})
        job_id = job["job_id"]
        print("submitted", job_id)
        handle = (await Client.connect(f"127.0.0.1:{tport}")).get_workflow_handle(job_id)
        victim = None
        for _ in range(120):  # until the model call (activity translate_artifact) is running on a worker
            pend = (await handle.describe()).raw_description.pending_activities
            run = [p for p in pend if p.activity_type.name == "translate_artifact" and p.attempt == 1 and p.last_started_time.seconds]
            if run:
                first_worker = run[0].last_worker_identity
                break
            await asyncio.sleep(1)
        else:
            check(False, "translate_artifact started")
        victim = worker_pods()
        check(len(victim) == 1, f"one worker-bulk pod runs it: {victim[0]}")
        t_kill = time.time()
        print(f"activity translate_artifact attempt 1 is running on worker {first_worker}; state before kill: {call(api, 'GET', f'/v1/jobs/{job_id}')['state']}")
        kubectl("-n", NS, "delete", victim[0], "--grace-period=0", "--force")  # SIGKILL: nothing reports the lost activity
        kubectl("-n", NS, "set", "env", "deploy/stubhost", "STUBHOST_GATEWAY_DELAY_S=0")  # the retry need not be slow
        print("killed", victim[0])
        timeline, last = [], None
        while time.time() - t_kill < 540:
            try:
                st = call(api, "GET", f"/v1/jobs/{job_id}")
            except (TimeoutError, OSError):   # the status is a Temporal query: it waits while no worker pod is up (the replacement is starting)
                print(f"  t+{round(time.time() - t_kill):>3}s status query pending: no worker answers yet")
                continue
            if st["state"] != last:
                last = st["state"]
                timeline.append((round(time.time() - t_kill), last, st["percent"]))
                print(f"  t+{timeline[-1][0]:>3}s state={last} percent={st['percent']}")
            if last in ("completed", "completed_with_gaps", "failed", "cancelled"):
                break
            await asyncio.sleep(3)
        took = round(time.time() - t_kill)
        check(last == "completed", f"job {job_id} completed after the worker was killed (same job id, {took}s after the kill)")
        check(took < KILL_TO_COMPLETE_MAX_S, f"kill to completion {took}s is under {KILL_TO_COMPLETE_MAX_S}s")
        check(bool(st["result_refs"]), f"result present: result_refs={st['result_refs']}")
        events = [ev async for ev in handle.fetch_history_events()]
        kinds = [EventType.Name(e.event_type).removeprefix("EVENT_TYPE_") for e in events]
        print("Temporal history:", len(kinds), "events; workflow task timeouts:", kinds.count("WORKFLOW_TASK_TIMED_OUT"),
              "; WORKFLOW_EXECUTION_COMPLETED:", "WORKFLOW_EXECUTION_COMPLETED" in kinds)
        attempts = []   # a retried activity writes its started event only for the attempt that ends; it carries the failure of the one before
        for e in events:
            if e.HasField("activity_task_started_event_attributes"):
                a = e.activity_task_started_event_attributes
                reason = TimeoutType.Name(a.last_failure.timeout_failure_info.timeout_type) if a.HasField("last_failure") else "-"
                attempts.append((a.attempt, a.identity, reason, round(e.event_time.seconds + e.event_time.nanos / 1e9 - t_kill, 1)))
        for attempt, identity, reason, at in attempts:
            print(f"  activity attempt {attempt} started on {identity} at t+{at}s; failure of the attempt before: {reason}")
        check(any(n >= 2 and why == "TIMEOUT_TYPE_HEARTBEAT" for n, _, why, _ in attempts), "history: attempt 2, caused by a heartbeat timeout of attempt 1")
        check(len({who for _, who, _, _ in attempts}) >= 2, "attempts ran on two different worker pods")
        # --- no worker pod at all: the status must still be answered, from the server's record
        stub_delay(40)
        job2 = call(api, "POST", "/v1/jobs", {"type": "translation", "idempotency_key": key + "-b", "inputs": {"artifacts": [{**art, "artifact_id": "a2", "content": {"title": "Hi", "body": f"Again {key}"}}], "language": "fr"}})["job_id"]
        handle2 = (await Client.connect(f"127.0.0.1:{tport}")).get_workflow_handle(job2)
        for _ in range(60):
            if any(p.activity_type.name == "translate_artifact" and p.last_started_time.seconds for p in (await handle2.describe()).raw_description.pending_activities):
                break
            await asyncio.sleep(1)
        else:
            check(False, "second job's translate_artifact started")
        for deploy in ("aiplane-worker-bulk", "aiplane-worker-interactive"):
            kubectl("-n", NS, "scale", f"deploy/{deploy}", "--replicas=0")
        kubectl("-n", NS, "wait", "--for=delete", "pod", "-l", "app.kubernetes.io/component in (worker-bulk,worker-interactive)", "--timeout=120s")
        t0 = time.time()
        st2 = call(api, "GET", f"/v1/jobs/{job2}")
        answered = time.time() - t0
        print(f"GET /v1/jobs/<id> with no worker pod: {answered:.1f}s ->", json.dumps({k: st2.get(k) for k in ("state", "percent", "source")}))
        check(answered < NO_WORKER_STATUS_MAX_S and st2.get("source") == "describe" and st2["state"] == "running",
              f"status answered in {answered:.1f}s (limit {NO_WORKER_STATUS_MAX_S}s) from the server's record with no worker up")
        for deploy in ("aiplane-worker-bulk", "aiplane-worker-interactive"):
            kubectl("-n", NS, "scale", f"deploy/{deploy}", "--replicas=1")
        kubectl("-n", NS, "set", "env", "deploy/stubhost", "STUBHOST_GATEWAY_DELAY_S=0")
        for _ in range(120):
            if call(api, "GET", f"/v1/jobs/{job2}")["state"] == "completed":
                break
            await asyncio.sleep(3)
        else:
            check(False, "the second job completed once the workers were back")
        print("second job completed after the workers returned")
    with port_forward(NS, "svc/stubhost", 8080) as stub:
        seen = json.load(urllib.request.urlopen(f"http://127.0.0.1:{stub}/seen", timeout=10))
        mine = [a for a in seen["artifacts"] if a.get("language") == "fr"]
        print("artifact stored by the result sink:", json.dumps(mine[-1]["content"]) if mine else None)
        check(bool(mine) and "stub answer" in json.dumps(mine[-1]["content"]), "the result sink received the translated artifact")
    print("SMOKE B PASS")


asyncio.run(main())
