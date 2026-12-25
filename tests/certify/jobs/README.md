# Jobs certification suite

Black-box checks of the job API (`POST /v1/jobs`, `GET /v1/jobs/{id}`, `POST /v1/jobs/{id}/cancel`, `POST /v1/jobs/{id}/retry-item`) and of the
durable-jobs deployment behind it (shape B: job-api, bulk and interactive workers, Temporal, PostgreSQL, cache). HTTP only: no aiplane
internals are imported, so an adopter runs the same suite against their own cluster.

```
python -m aiplane.certify --component jobs --url https://jobs.example.com --config my-config.yaml
```

Local kind cluster, shape B: `deploy/local/certify/jobs.sh` (config `deploy/local/certify/jobs.local.yaml`, slow-model hook
`deploy/local/certify/stub-delay.sh`). It holds the shared cluster lock (`CLUSTER_LOCK=<dir>`) while the shape is installed.

## What the deployment must offer

| need | config | without it |
| --- | --- | --- |
| three identities: authorised (tenant A), unauthorised (tenant A, other user), other tenant (B) | `tokens` | the checks that use them are not certified |
| sessions: `shared` (authorised and unauthorised are members), `closed` (nobody is) | `sessions` | the session checks are not certified |
| a way to make every model call slow | `model_delay`: argv with `{seconds}`, returns once in force; 0 restores | cancel, fairness, kill-a-worker, dependency restarts and the running-job upgrade check are not certified |
| a URL that answers `GET /seen` like `deploy/stubhost` (`chat_requests[].text`, `artifacts[].content`) | `urls.seen` | model calls and stored results are not counted: those checks are not certified |
| chaos targets `worker_bulk`, `job_api`, `host`, `temporal`, `postgres`, `cache` | `chaos` (kubectl) | resilience is not certified |
| upgrade commands | `upgrade.prepare_old`, `upgrade.upgrade` | upgrade is not certified |

The suite learns tenant ids through the API (the job id of any accepted job starts with it). Test jobs are `translation` jobs over artifacts whose
text is unique to the run, so no cache entry can answer them and each artifact is exactly one model call.

## What each check proves

| category | proves |
| --- | --- |
| functional | `/healthz`, `/readyz`; 202 answer fields, job id `{tenant}:{type}:{key}`, `events_job_id`; status shape and every state documented; same key is the same job before and after completion and with other inputs, ran once (counted); other key, other job; 422 for 15 bad bodies and non-JSON, creating nothing and not echoing input; session artifacts refused; tenant, user and roles in the body ignored; `X-Correlation-Id` valid and malformed; 401 on every route (no header, empty, `Bearer`, Basic, unknown token) without echoing the token; 405 and 404; unknown and malformed job ids 404 on every route; cancel of a running job (cooperative, `cancelled`), of a finished job and twice (never a 5xx); retry-item 409 for a non-map_reduce job, 422 bodies |
| isolation | another tenant and another user get 404 on get, cancel and retry-item, identical in status and body to a job that does not exist, with the owner as positive control; crafted ids; one key in two tenants is two jobs; another tenant's artifacts are not translated; a refused cancel does not stop the job; session jobs: members read and cancel, strangers and other tenants get 404, non-members cannot start (403 `not_a_session_member`, nothing created); no response carries the fairness key (hash of the tenant) or fairness fields; one tenant over its job cap queues its own jobs while another tenant's job runs |
| resilience | worker SIGKILLed mid-model-call: same job id completes, resume under 30 s, status answered from the server's record (`source: describe`) while no worker is up, the API answers 200 throughout, each artifact has one model call and one stored result; job-api SIGKILLed during submits: no client error, same job on resubmit, every job runs once; Temporal, PostgreSQL and the cache restarted mid-job: same job id completes, clean API answers meanwhile, at most one retry per artifact; host stand-in killed: 503 with numeric `Retry-After`, never 401 or 500, no internals, recovers |
| upgrade | finished jobs keep status, result ids and idempotency key across the hooks and are not run again; a job running during the upgrade finishes |
| individual | readiness depends on Temporal, cache and PostgreSQL only; the URL serves no other component; a job runs end to end on the shape |

## Not certifiable here

- `retry-item` success path: needs a `map_reduce` job type (a domain pack). The suite reports it not certified.
- Job events: shape B runs with events off.
- A real model gateway, real latency, several replicas, a node loss, rolling updates, TLS and ingress.
- Calls abandoned by a SIGKILLed worker and answered to nobody are not counted (the stand-in's record restarts when its delay changes).
