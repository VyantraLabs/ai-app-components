"""Portability 4: NetworkPolicy egress. Usage: netpol_check.py <namespace>
TCP connects from inside pods (python, the images have no curl). A destination the pod's policy lists connects; one it does not list times
out. The stubhost pod carries no aiplane label, so no policy selects it: it is the control that shows the unlisted destinations are
reachable, i.e. the timeout is the policy and not a dead service."""
import sys

from _k8s import check, kubectl

NS = sys.argv[1]
PROBE = """
import socket, sys, time
host, port = sys.argv[1], int(sys.argv[2]); t = time.time()
try:
    socket.create_connection((host, port), timeout=5).close(); print('CONNECTED %.2fs' % (time.time() - t))
except Exception as e:
    print('%s after %.2fs' % (type(e).__name__, time.time() - t))
"""


def probe(deploy: str, host: str, port: int) -> str:
    return kubectl("-n", NS, "exec", f"deploy/{deploy}", "--", "python", "-c", PROBE, host, str(port), check=False).strip().splitlines()[-1]


rows = [  # (pod, destination, port, listed in that pod's policy?)
    ("aiplane-worker-bulk", "postgres.aiplane-deps.svc", 5432, True),
    ("aiplane-worker-bulk", "temporal.aiplane-deps.svc", 7233, True),
    ("aiplane-worker-bulk", "stubhost", 8080, True),
    ("aiplane-worker-bulk", "centrifugo.aiplane-deps.svc", 8000, False),
    ("aiplane-worker-bulk", "minio.aiplane-deps.svc", 9000, False),
    ("aiplane-worker-bulk", "1.1.1.1", 443, False),
    ("aiplane-retrieval-api", "postgres.aiplane-deps.svc", 5432, True),
    ("aiplane-retrieval-api", "redis.aiplane-deps.svc", 6379, False),
    ("stubhost", "centrifugo.aiplane-deps.svc", 8000, None),   # control: no policy selects this pod
    ("stubhost", "redis.aiplane-deps.svc", 6379, None),
]
print(f"{'from pod':<24}{'to':<38}{'listed?':<9}result")
for pod, host, port, listed in rows:
    out = probe(pod, host, port)
    print(f"{pod:<24}{host + ':' + str(port):<38}{'control' if listed is None else ('yes' if listed else 'NO'):<9}{out}")
    if listed is None:
        check(out.startswith("CONNECTED"), f"control: {host}:{port} is reachable from a pod no policy selects")
    else:
        check(out.startswith("CONNECTED") == listed, f"{pod} -> {host}:{port} {'connects (listed)' if listed else 'times out (not listed)'}")
print("NETPOL CHECK PASS")
