"""Shape B smoke (durable jobs): submit a translation job, SIGKILL the bulk worker pod while its model call is in flight,
watch the same job id finish on the replacement pod. Usage: smoke_b.py <namespace>. Needs the stub's gateway delay (shape-b.sh sets it)."""
import asyncio
import json
import sys
import time
import urllib.request

from temporalio.api.enums.v1 import EventType
from temporalio.client import Client

from _k8s import check, kubectl, port_forward

NS = sys.argv[1]
H = {"authorization": "Bearer dev-alice", "content-type": "application/json"}


def call(port: int, method: str, path: str, body: dict | None = None):
    req = urllib.request.Request(f"http://127.0.0.1:{port}{path}", method=method, headers=H, data=json.dumps(body).encode() if body else None)
    return json.load(urllib.request.urlopen(req, timeout=30))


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
        check(last == "completed", f"job {job_id} completed after the worker was killed (same job id, {round(time.time() - t_kill)}s after the kill)")
        check(bool(st["result_refs"]), f"result present: result_refs={st['result_refs']}")
        pend_after = [e for e in [ev async for ev in handle.fetch_history_events()]]
        kinds = [EventType.Name(e.event_type).removeprefix("EVENT_TYPE_") for e in pend_after]
        timed = [k for k in kinds if k in ("ACTIVITY_TASK_TIMED_OUT", "ACTIVITY_TASK_FAILED", "ACTIVITY_TASK_CANCELED")]
        print("Temporal history:", len(kinds), "events; activity-lost events:", timed or "none",
              "; workflow task timeouts:", kinds.count("WORKFLOW_TASK_TIMED_OUT"), "; WORKFLOW_EXECUTION_COMPLETED:", "WORKFLOW_EXECUTION_COMPLETED" in kinds)
        workers = []
        for e in pend_after:
            for attr in ("activity_task_started_event_attributes",):
                if e.HasField(attr) and getattr(e, attr).identity not in workers:
                    workers.append(getattr(e, attr).identity)
        print("activity-started identities in history (one per attempt that started):", workers)
        check(len(workers) >= 2 or bool(timed), "history shows the lost attempt and a later one on another worker")
    with port_forward(NS, "svc/stubhost", 8080) as stub:
        seen = json.load(urllib.request.urlopen(f"http://127.0.0.1:{stub}/seen", timeout=10))
        mine = [a for a in seen["artifacts"] if a.get("language") == "fr"]
        print("artifact stored by the result sink:", json.dumps(mine[-1]["content"]) if mine else None)
        check(bool(mine) and "stub answer" in json.dumps(mine[-1]["content"]), "the result sink received the translated artifact")
    print("SMOKE B PASS")


asyncio.run(main())
