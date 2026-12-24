"""Parse memory: peaks, then the memory-limit kill. Usage: memory_check.py <namespace> measure <doc_id>...
                                                           memory_check.py <namespace> kill <big_doc_id> <normal_doc_id>
`measure`: pack_ingest each document alone while a watcher in the worker-parse pod samples the RSS+swap of the parse child's process group
(the number the parent compares with AIPLANE_PARSE_MEMORY_MIB) and prints the peak of each child.
`kill`: with the limit lowered (helm `config.parseMemoryMib`, a local values override), the big document's item must FAIL with the
repo's memory-limit error, the child must be gone, the pod must stay Ready with 0 restarts and no OOMKilled, and the next normal
document must still parse."""
import json
import subprocess
import sys
import time

from _jobs import run_job
from _k8s import CTX, check, kubectl, port_forward

NS, MODE = sys.argv[1], sys.argv[2]
POD = "deploy/aiplane-worker-parse"
WATCH = r"""
import os, time
peak, ended = {}, set()
def procs():
    out = {}
    for pid in filter(str.isdigit, os.listdir('/proc')):
        try:
            stat = open(f'/proc/{pid}/stat', 'rb').read().rpartition(b')')[2].split()
            kb = sum(int(l.split()[1]) for l in open(f'/proc/{pid}/status') if l.startswith(('VmRSS:', 'VmSwap:')))
            cmd = open(f'/proc/{pid}/cmdline', 'rb').read()
            out[int(pid)] = (int(stat[2]), kb, b'aiplane.retrieval.isolated' in cmd)
        except OSError:
            pass
    return out
end = time.time() + 1500
while time.time() < end:
    table = procs()
    groups = {pid for pid, (pg, kb, is_child) in table.items() if is_child and pg == pid}
    for g in groups:
        peak[g] = max(peak.get(g, 0), sum(kb for pg, kb, _ in table.values() if pg == g))
    for g in set(peak) - groups - ended:
        ended.add(g); print(f'CHILD pgid={g} PEAK_MIB={peak[g] // 1024}', flush=True)
    time.sleep(0.05)
"""


def pod_state() -> dict:
    pod = json.loads(kubectl("-n", NS, "get", "pods", "-l", "app.kubernetes.io/component=worker-parse", "-o", "json"))["items"][0]
    cs = pod["status"]["containerStatuses"][0]
    ready = next(c["status"] for c in pod["status"]["conditions"] if c["type"] == "Ready")
    return {"name": pod["metadata"]["name"], "ready": ready, "restarts": cs["restartCount"], "last": cs.get("lastState")}


def job(api: int, doc: str) -> dict:
    # the stored parse (keyed by the bytes) would answer a document parsed before, and then no child runs
    kubectl("-n", "aiplane-deps", "exec", "postgres-0", "--", "psql", "-U", "aiplane", "-q", "-d", NS.replace("aiplane-shape-", "aiplane_shape_"),
            "-c", "DELETE FROM ai_document_trees")
    return run_job(api, {"type": "pack_ingest", "inputs": {"doc_ids": [doc]}}, timeout_s=900)["items"][0]


watcher = subprocess.Popen(["kubectl", "--context", CTX, "-n", NS, "exec", POD, "--", "python", "-c", WATCH], stdout=subprocess.PIPE, text=True)
time.sleep(2)
before = pod_state()
print("worker-parse limit in the pod:", kubectl("-n", NS, "exec", POD, "--", "sh", "-c", "echo AIPLANE_PARSE_MEMORY_MIB=$AIPLANE_PARSE_MEMORY_MIB; cat /sys/fs/cgroup/memory.max").split())
with port_forward(NS, "svc/aiplane-job-api", 8080) as api:
    if MODE == "measure":
        for doc in sys.argv[3:]:
            item = job(api, doc)
            print(f"== {doc}: item {item['state']} error={item['error']!r}")
    else:
        big, normal = sys.argv[3], sys.argv[4]
        item = job(api, big)
        print(f"== {big}: item {item['state']} error={item['error']!r}")
        check(item["state"] == "failed" and "ParseLimitExceeded" in (item["error"] or "") and "bytes of memory" in (item["error"] or ""),
              "the big document's item FAILED with the memory-limit error (not the element cap)")
        after = pod_state()
        print("pod before:", before, "\npod after: ", after)
        check(after["ready"] == "True" and after["restarts"] == before["restarts"] and not after["last"], "worker-parse stayed Ready, 0 new restarts, no OOMKilled")
        item = job(api, normal)
        check(item["state"] == "done", f"the next normal document ({normal}) still parses: {item['state']}")
time.sleep(3)
watcher.terminate()
print("-- parse children seen in the pod, peak RSS+swap of the process group:")
print(watcher.stdout.read().strip() or "(none)")
print("MEMORY CHECK DONE")
