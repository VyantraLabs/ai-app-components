"""Landlock proof inside the worker-parse pod (T63). Usage: pod_checks.py <namespace>
Runs `kubectl exec` into the pod as the chart's uid and asserts:
1. check_sandbox, built from the pod's own AIPLANE_PARSE_* env as the worker builds it, gives seccomp, landlock and
   landlock_required all True; the Landlock ABI is >= 1; the worker (pid 1) and the exec'd process run as uid 10001;
2. after the parse child's own sandbox.install(landlock_required=True), reads inside an allowed root work and reads
   outside the roots (a temp file, /proc/1/environ, /etc/hostname, a mounted config file) raise PermissionError."""
import json
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "smoke"))
from _k8s import check, kubectl

NS = sys.argv[1]
POD = "deploy/aiplane-worker-parse"

REPORT = """
import asyncio, json, os, platform
from aiplane.retrieval import sandbox
from aiplane.retrieval.isolated import ParseLimits, check_sandbox
limits = ParseLimits(float(os.environ['AIPLANE_PARSE_TIMEOUT_S']), int(os.environ['AIPLANE_PARSE_MEMORY_MIB']) * 1024**2, int(os.environ['AIPLANE_PARSE_SLOTS']))
uid1 = next(l.split()[1] for l in open('/proc/1/status') if l.startswith('Uid:'))
print(json.dumps({'kernel': platform.release(), 'abi': sandbox._landlock_abi(), 'sandbox': asyncio.run(check_sandbox(limits)),
                  'uid': os.getuid(), 'uid_pid1': int(uid1), 'slots': limits.slots}))  # securityfs is not mounted in a pod
"""

DENY = """
import json, os, tempfile
from aiplane.retrieval import sandbox
outside = '/tmp/outside-the-roots.txt'
mounted = os.path.join('/etc/aiplane/files', sorted(os.listdir('/etc/aiplane/files'))[0])  # a file the chart mounts: it exists, outside the roots
open(outside, 'w').write('x')
scratch = tempfile.mkdtemp(prefix='parse-')
sandbox.install(scratch, landlock_required=True)   # what the parse child does before it reads a document
def attempt(path, write=False):
    try:
        with open(path, 'w' if write else 'r') as f:
            f.write('x') if write else f.read(1)
        return 'allowed'
    except OSError as exc:
        return type(exc).__name__
print(json.dumps({
    'read /etc/passwd': attempt('/etc/passwd'),
    'read /usr/lib/os-release': attempt('/usr/lib/os-release'),
    'write in the scratch dir': attempt(os.path.join(scratch, 'f'), write=True),
    'read /tmp/outside-the-roots.txt': attempt(outside),
    'read /proc/1/environ': attempt('/proc/1/environ'),
    'read /etc/hostname': attempt('/etc/hostname'),
    'read ' + mounted: attempt(mounted),
}))
"""


def last_json(out: str) -> dict:
    return json.loads(out.strip().splitlines()[-1])


rep = last_json(kubectl("-n", NS, "exec", POD, "--", "python", "-c", REPORT))
print("in-pod report:", json.dumps(rep))
check(rep["sandbox"] == {"seccomp": True, "landlock": True, "landlock_required": True}, f"check_sandbox in the pod: {rep['sandbox']}")
check(rep["abi"] >= 1 and rep["slots"] > 1, f"Landlock ABI {rep['abi']} >= 1, parse slots {rep['slots']} (why Landlock is required)")
check(rep["uid"] == 10001 and rep["uid_pid1"] == 10001, f"exec'd process uid {rep['uid']}, worker (pid 1) uid {rep['uid_pid1']}")
den = last_json(kubectl("-n", NS, "exec", POD, "--", "python", "-c", DENY))
for what, result in den.items():
    print(f"  {what}: {result}")
ALLOWED = ("read /etc/passwd", "read /usr/lib/os-release", "write in the scratch dir")
for what, result in den.items():
    check(result == ("allowed" if what in ALLOWED else "PermissionError"), f"{what}: {result}")
print("POD CHECKS PASS")
