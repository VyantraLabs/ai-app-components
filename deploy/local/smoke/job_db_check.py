"""T69 on the cluster: what the job API serves with and without its PostgreSQL URL. Usage: job_db_check.py <namespace> off|on
`off`: no `components.job-api.database`, an aiplane-job-db Secret exists. The pod must be Ready and serve /v1/jobs; the transcript
route (it needs PostgreSQL) is not mounted. `on`: the URL and the egress are there and the transcript route answers for a session member."""
import sys
import time
import urllib.error
import urllib.request

from _jobs import call
from _k8s import check, port_forward

NS, PHASE = sys.argv[1], sys.argv[2]


def status(port: int, path: str, token: str = "dev-alice") -> int:
    req = urllib.request.Request(f"http://127.0.0.1:{port}{path}", headers={"authorization": f"Bearer {token}"})
    try:
        return urllib.request.urlopen(req, timeout=30).status
    except urllib.error.HTTPError as e:
        return e.code


with port_forward(NS, "svc/aiplane-job-api", 8080) as api:
    key = f"t69-{PHASE}-{int(time.time())}"
    art = {"artifact_id": "a1", "tenant_id": "acme", "type": "note", "language": "en", "content": {"title": "Hello", "body": key}}
    job = call(api, "POST", "/v1/jobs", {"type": "translation", "idempotency_key": key, "inputs": {"artifacts": [art], "language": "fr"}})
    st = call(api, "GET", f"/v1/jobs/{job['job_id']}")
    print(f"POST /v1/jobs -> {job['job_id']}; GET /v1/jobs/<id> -> state={st['state']}")
    check(bool(st["state"]), "the job API serves /v1/jobs (create and read)")
    code = status(api, "/v1/sessions/s-acme/transcript")
    print(f"GET /v1/sessions/s-acme/transcript as alice (member of s-acme) -> HTTP {code}")
    if PHASE == "off":
        check(code == 404, "without the database switch the transcript route is not mounted (404)")
    else:
        check(code == 200, "with components.job-api.database=true the transcript route answers 200")
        check(status(api, "/v1/sessions/s-acme/transcript", "dev-carol") == 403, "carol (not a member of s-acme) is refused with 403")
print(f"JOB DB CHECK {PHASE} PASS")
