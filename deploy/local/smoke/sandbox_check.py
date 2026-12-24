"""Portability 3: the parse pod's sandbox on this kernel, and a hostile document. Usage: sandbox_check.py <namespace>
1. what the pod reports (check_sandbox probe, /proc status of the worker process, kernel, Landlock in the LSM list);
2. a watcher in the pod catches the parse CHILD while a job parses the stub's `hostile` pptx and prints its Seccomp line;
3. the job item must fail with the sandbox's limit error, the pod must stay Ready with no restart, and a normal document still parses."""
import json
import subprocess
import sys
import time

from _jobs import run_job
from _k8s import CTX, check, kubectl, port_forward

NS = sys.argv[1]
POD = "deploy/aiplane-worker-parse"
WATCH = r"""
import os, time
seen = {}
end = time.time() + 150
while time.time() < end:
    for pid in filter(str.isdigit, os.listdir('/proc')):
        try:
            cmd = open(f'/proc/{pid}/cmdline', 'rb').read().replace(b'\0', b' ').decode()
            if 'aiplane.retrieval.isolated' in cmd and pid not in seen:
                st = open(f'/proc/{pid}/status').read().splitlines()
                seen[pid] = [l for l in st if l.split(':')[0] in ('Seccomp', 'NoNewPrivs', 'Seccomp_filters', 'VmPeak')]
                print('CHILD pid', pid, '|', ' | '.join(' '.join(l.split()) for l in seen[pid]), flush=True)
        except OSError:
            pass
    time.sleep(0.05)
"""


def pod_exec(code: str) -> str:
    return kubectl("-n", NS, "exec", POD, "--", "python", "-c", code)


print("-- what the worker-parse pod reports")
print(pod_exec("""
import asyncio, os, platform
from aiplane.retrieval.isolated import check_sandbox
print('kernel:', platform.release())
print('check_sandbox probe:', asyncio.run(check_sandbox()))
print('pid 1 (the worker):', [' '.join(l.split()) for l in open('/proc/1/status') if l.split(':')[0] in ('Seccomp', 'NoNewPrivs')])
try:
    print('LSMs:', open('/sys/kernel/security/lsm').read().strip())
except OSError as e:
    print('LSM list not readable:', type(e).__name__)
print('parse env:', {k: v for k, v in os.environ.items() if k in ('AIPLANE_PARSE_SLOTS', 'AIPLANE_PARSE_MEMORY_MIB', 'AIPLANE_PARSE_TIMEOUT_S')})
""").strip())
before = json.loads(kubectl("-n", NS, "get", "pods", "-l", "app.kubernetes.io/component=worker-parse", "-o", "json"))["items"][0]
restarts0 = before["status"]["containerStatuses"][0]["restartCount"]

watcher = subprocess.Popen(["kubectl", "--context", CTX, "-n", NS, "exec", POD, "--", "python", "-c", WATCH], stdout=subprocess.PIPE, text=True)
time.sleep(2)
with port_forward(NS, "svc/aiplane-job-api", 8080) as api:
    print("-- submitting the hostile pptx through pack_ingest")
    st = run_job(api, {"type": "pack_ingest", "inputs": {"doc_ids": ["hostile"]}}, timeout_s=400)
    item = st["items"][0]
    print("job state:", st["state"], "| item:", item["item_id"], item["state"], "| error:", item["error"])
    check(st["state"] == "failed" and item["state"] == "failed", "the hostile document's job item FAILED")
    check(bool(item["error"]), f"error class and message reported: {item['error']!r}")
    pod = json.loads(kubectl("-n", NS, "get", "pods", "-l", "app.kubernetes.io/component=worker-parse", "-o", "json"))["items"][0]
    cs = pod["status"]["containerStatuses"][0]
    ready = next(c["status"] for c in pod["status"]["conditions"] if c["type"] == "Ready")
    print(f"worker-parse pod: Ready={ready} restartCount={cs['restartCount']} lastState={cs.get('lastState')}")
    check(ready == "True" and cs["restartCount"] == restarts0 and not cs.get("lastState"), "the parse pod stayed Ready: no restart, not OOMKilled")
    print("-- next, a normal document (the roadmap pptx) through the same pod")
    st = run_job(api, {"type": "pack_ingest", "inputs": {"doc_ids": ["roadmap"]}}, timeout_s=300)
    check(st["state"] == "completed" and st["items"][0]["state"] == "done", "the next normal document still parses and indexes")
watcher.terminate()
out = watcher.stdout.read()
print("-- parse child seen by the watcher in the pod (Seccomp: 2 means a filter in force):")
print(out.strip() or "(the watcher caught no child)")
print("SANDBOX CHECK DONE")
