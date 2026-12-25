# Certification suites

Black-box checks that run against a DEPLOYED component through its public API only. Configured by URL and tokens, so an adopter runs
the same suite against their own cluster. Framework: `src/aiplane/certify/`. Suites: `tests/certify/<component>/`.

Implemented: `retrieval`, `jobs`, `agents` (chat), `sources` (sources and parsing, shape F). Not yet: real-time, connectors, speech.

## Run it

```
pip install -e ".[dev]"            # pytest comes with the dev extra; the suite itself needs httpx and pyyaml only
python -m aiplane.certify --component retrieval --url https://retrieval.example.com --config my-config.yaml
```

Reads flags, then environment, then the file (flags win). Tokens belong in the environment or the file, not in flags (process lists):
`AIPLANE_CERTIFY_URL`, `AIPLANE_CERTIFY_JOBS_URL`, `AIPLANE_CERTIFY_TOKEN` (tenant A, authorised), `AIPLANE_CERTIFY_UNAUTHORISED_TOKEN`
(tenant A, lacks the access group), `AIPLANE_CERTIFY_OTHER_TENANT_TOKEN` (tenant B). Other flags: `--shape`, `--out` (default
`certify-reports/`), `--tests-dir` (default: `tests/certify` of the repo the package was installed from, else the current directory).

Output: `<out>/<component>-<UTC date and time>.md` and `.json`: aiplane version of the suite, deployed version and shape as you state
them, URL, verdict, every check with category and outcome, and a list of everything not certified with its reason. Tokens are never written.
Exit code: 0 certified, 1 failed, 3 not certified, 2 usage.

Local kind cluster, shape A, with the stub host's tokens (dev-alice, dev-bob, dev-carol): `deploy/local/certify/retrieval.sh` (config:
`deploy/local/certify/retrieval.local.yaml`).

## Verdicts

A check is `passed`, `failed` or `not certified`.

- A check that cannot run (no chaos hook, no upgrade hook, a missing token or URL, a skip for any reason) is `not certified` with the reason.
  It is never counted as passed. `xfail` is refused (counted as failed).
- A failure is never turned into a skip. The only places that skip are: no config at all (plain `pytest tests`), a missing hook, a missing token or URL.
- `certified` needs every check to have passed. Any failure gives `failed`. Anything else, including a run where nothing ran, gives `not certified`.
- A suite run that does not start (collection error) is `failed`.

## Configuration file

```yaml
shape: "A retrieval-only"            # label for the report
deployed_version: "0.2.0"            # what you say you deployed; the API does not report it
urls: {retrieval: "https://...", jobs: "https://..."}   # jobs only for the seed command
tokens: {authorised: ..., unauthorised: ..., other_tenant: ...}
documents:                           # the seed contract (below); default is the stub host's
  - {doc_id: notes, tenant: a, phrase: "The team lunch is on Friday"}
  - {doc_id: salaries, tenant: a, phrase: "The salary bands are confidential", restricted: true}
  - {doc_id: notes, tenant: b, phrase: "Only globex sees this"}
chaos:                               # omit, or kind: none, and the resilience checks are "not certified"
  kind: kubectl
  context: kind-aiplane-local        # required; every kubectl call carries --context <this>; unknown context is refused
  targets: {retrieval: {namespace: ..., selector: "k=v,..."}, postgres: {namespace: ..., selector: ...}}
  ready_timeout_s: 180
recovery_s: 90                       # how long requests may fail after a kill or restart
upgrade:                             # argv lists. Omit and the upgrade checks are "not certified"
  prepare_old: ["./install-old.sh"]  # installs the previous version with the seed contract in place
  upgrade:     ["./upgrade.sh"]      # moves it to the version under test
```

## Seed contract (retrieval)

Retrieval has no public ingest route. The suite needs these indexed, with the access rules shown, before it runs:

| tenant | doc_id | access | phrase (occurs in this document only) |
| --- | --- | --- | --- |
| a | notes | everyone in tenant a | The team lunch is on Friday |
| a | salaries | a group the unauthorised user lacks | The salary bands are confidential |
| b | notes | everyone in tenant b | Only globex sees this |

These are the documents `deploy/stubhost` serves. Use your own by listing them under `documents:`; at least one tenant-a document must
be `restricted`. The authorised user holds the group, the unauthorised user is in the same tenant without it. Missing documents fail the
checks that need them (an empty index cannot be told from lost data); the message says to seed.

Seeding: `python -m aiplane.certify seed --component retrieval --jobs-url ... --config ...` posts a `pack_ingest` job per tenant (with that
tenant's token) and waits for it; your host's `document_source` must serve the documents. Without a jobs URL it prints
`not certified: no seed path` (exit 3) and you index the documents through your host. On the local shape A there is no job API: the seed is
`deploy/local/smoke/ingest.py` run as a Job.

## Retrieval checks: what each proves

| route | file | proves |
| --- | --- | --- |
| `GET /healthz` | functional | open, 200 `ok` |
| `GET /readyz` | functional, individual | 200, every check ok; no check for Temporal, NATS, cache, Centrifugo or MinIO (shape A needs PostgreSQL only) |
| `POST /v1/search` | functional | phrase found, passage fields, `k` 1 and 50 and default, `scope.doc_ids`, blank query gives `[]`, 422 for k 0/51/string/float, bad scope, bad query, missing query, non-JSON; 401 (no header, empty, `Bearer`, Basic, unknown token) without echoing the token; 405 and 404 elsewhere; no duplicate chunks |
| `GET /v1/documents/{id}/outline` | functional | sections with documented fields; 404 unknown; 401 |
| `X-Correlation-Id` | functional | valid id accepted, malformed id 422 |
| search, outline | isolation | tenant B finds none of tenant A's text and has a positive control; the unauthorised user misses exactly the restricted documents; `k=1` on a restricted phrase still returns one permitted passage (access applied inside the query, not after it); `scope` and outline of a restricted id look the same as an unknown id; tenant and user in the body are ignored; error bodies carry no document text |
| kill pod, restart PostgreSQL | resilience | requests keep coming; each is correct or fails cleanly (transport error, or 5xx whose body has no internals); none wrong or duplicated; stable again within `recovery_s`; data in place after PostgreSQL returns |
| upgrade | upgrade | data, outlines and access rules identical before and after the hooks |

Search is read-only: "no lost or duplicated work" is checked as no wrong or duplicated results. The gateway, reranker and the
host's token verifier are not exercised on their own.

## Sources and parsing checks (`--component sources`)

`--url` is the job API; the retrieval API goes in the config as `urls.retrieval` (parsing results are read through search). The suite
seeds itself through the job API (`pack_ingest` as the authorised user and the other tenant); your host's `document_source` must serve the
documents in the table at the top of `tests/certify/sources/sources_kit.py` (notes, salaries, board docx, roadmap pptx, memo text PDF,
scan image-only PDF, hostile pptx, and the other tenant's notes; `deploy/stubhost` serves them). Local recipe: `deploy/local/certify/sources.sh`
(config `sources.local.yaml`; chaos targets `worker-parse`, `worker-ingest`, `job-api`, `postgres`, `temporal`, `cache`).

| area | category | proves |
| --- | --- | --- |
| `POST /v1/jobs` pack_ingest, `GET /v1/jobs/{id}`, cancel, retry-item | functional | 202 fields, completed at 100 percent with every item done; same key is the same job; 422 for unknown type, bad key, missing or wrong `doc_ids`, non-JSON; 401 for every bad header without echoing the token; 404 unknown job on every job route; retry-item 409 on a pack_ingest job; cancel ends `cancelled`; correlation id validated |
| parsing, read through search | functional | markdown, docx, pptx, text PDF (page anchors 1 and 2, heading path), scanned PDF (OCR text found), outlines; re-ingest gives identical chunk ids, none duplicated |
| hostile and unknown documents | functional | the hostile pptx item fails with `ParseLimitExceeded`, the items next to it finish (`completed_with_gaps`), it has no outline, the next document parses; an unknown id fails alone; all items failing is `failed` |
| `/v1/sources*` | functional | only where the routes are mounted (connector manifests): upload, storage, verify_at_query, connector+mirror, http, unknown kind, bad options, extra fields, empty uri all 422; assigned needs a source admin; loopback, private, metadata and look-alike hosts refused; 401; unknown source 404 for three identities. Otherwise "not certified: routes not mounted" |
| access and tenants | isolation | each document's host ACL decides who finds it (alice all, bob not salaries or scan, positive control for every miss); `k=1` still returns a permitted passage; the other tenant finds none of tenant a (control: its own notes); same document id in two tenants stays two documents; ingesting as bob or as the other tenant cannot widen or move a document; jobs are visible to their creator only (same 404 as unknown); someone else's idempotency key is 409 or a separate job; tenant/user in the body ignored |
| kill worker-parse (during the first parse), worker-ingest, job-api; restart PostgreSQL, Temporal, cache | resilience | the job finishes `completed`, each of the six items present once and done, chunk ids identical to a clean ingest, same key still the same job, access rules unchanged |
| upgrade | upgrade | chunks and what the unauthorised user sees identical across the hooks; re-ingest on the new version changes nothing |
| readiness | individual | neither API depends on NATS, Centrifugo or a bridge |

Not certified, always: staging bytes lifecycle (the bucket is not a public API), the orphan sweep (no route, 7 day threshold), and a sync, freeze or
cross-tenant check of a registered source (needs a connector the deployment can open; the suite never writes source rows itself). Parse results are
cached by document content: only the first ingest of a fresh deployment really parses, so the kill-during-parse check is real only there (on a warm
deployment it reports "not certified: the job was over before it could be disturbed").

## Adding a component suite

1. `tests/certify/<component>/` with `conftest.py`, a helper module with a UNIQUE name (`<component>_kit.py`; suite directories have no `__init__.py`)
   and one file per category, each with `pytestmark = pytest.mark.certify("<category>")`. Categories: functional, isolation, resilience, upgrade, individual.
2. Fixtures `cfg`, `chaos`, `upgrade` come from `tests/certify/conftest.py`. Read your URL from `cfg.urls["<component>"]`; add other URLs under other keys.
3. Assert with `aiplane.certify.ensure(cond, "message without bodies or tokens")`, not bare `assert` (pytest prints the values of a failed assert).
4. Missing capability or config: `raise NotCertifiable("reason")` (hooks do this for you). Never skip or catch a failure. Give every "finds nothing" check a positive control.
5. Destructive checks call `chaos.wait_ready(target, 5)` first (not certified without a hook, failure if the target is not ready), then `chaos.kill_pod` / `chaos.restart_dependency`;
   add the target under `chaos.targets`. Upgrade checks call `upgrade.prepare_old()` and `upgrade.upgrade()`.
6. Put the data the suite needs behind a documented contract in `CertifyConfig` (see `documents`) and a `seed` path through a public API; say so here.
7. Add the component to the table above, and a local recipe under `deploy/local/certify/`.

`kubectl port-forward` is bound to one pod: when a check kills that pod the forward dies. Run it in a restart loop (see `retrieval.sh`) or use a Service address.

## Not certifiable locally

- Upgrade (no local recipe yet: the interface exists, the result is "not certified: no upgrade hook configured").
- The seed command through the job API (shape A has no job API; shape F has).
- Real embeddings, a real model gateway, a real host: the stub host stands in (hashed bag-of-words embeddings), so ranking quality is not certified.
- Several replicas, a rolling update, a node loss, a cloud load balancer, TLS and ingress: one pod on a kind node.

## Chat (`agents`) checks

Run: `python -m aiplane.certify --component agents --url https://chat.example.com --config chat.yaml`. Local kind, shape E: `deploy/local/certify/agents.sh`
(config `agents.local.yaml`). Extra configuration the chat suite reads (all optional; a check that needs a missing one is "not certified"):

```yaml
urls:
  gateway_seen: https://...   # GET answers {"chat_requests": [{"model": ..., "text": ...}]}: what the model gateway received (the stub host's /seen)
  realtime: wss://.../connection/websocket   # Centrifugo
tokens: {realtime_secret: ...}   # signs the connection and subscription tokens; treated as a secret (redacted)
chat: {tenant: acme, authorised_user: alice, unauthorised_user: bob, other_tenant: globex, other_user: carol,
       session: s-acme, other_tenant_session: s-globex, empty_session: s-empty, unknown_session: s-unknown, broken_session: s-broken,
       question: "..."}   # defaults are the stub host's; the question must retrieve the seed documents without containing their phrase
chaos.targets: chat, postgres, cache, centrifugo (resilience); host (a `workload:` to scale; host outage); retrieval, bridge (individual; `workload` or labelled deployments)
```

Seed contract: as for retrieval (same three documents; indexed through your host). Sessions: `session` has the authorised and unauthorised user as members,
`other_tenant_session` only the other tenant's user, `empty_session` exists with nobody in it, `unknown_session` is not known to the host,
`broken_session` makes the host's audience lookup fail with a 5xx.

| group | proves |
| --- | --- |
| functional | `/healthz`, `/readyz`; a member's turn (answer shape, with and without a session); the gateway request count equals `model_calls` and carries the built `Evidence:` block; earlier turns reach the next prompt; the answer arrives over the asker's real-time channel; 422 for 11 invalid bodies and non-JSON; 404 unknown persona; 401 (none, empty, `Bearer`, Basic, unknown token, never echoed); 405/404; correlation id. Not certified: budget/429 (no such response) |
| isolation | non-member 403 `not_a_session_member` (with member controls); tenant b both ways; empty and unknown session 403 and no gateway request; host audience error 503 with `Retry-After` and no gateway request; the other tenant's text never in a prompt (control: own text is); the unauthorised user never has restricted text in prompt or answer, by question, by words, by `scope.doc_ids`, with a claimed identity in the body; the answer is pushed to the asker's channel only; host outage (verifier, audience, principals stopped) is 503 with `Retry-After`, never 401, never an answer |
| resilience | kill the chat pod, restart PostgreSQL, the cache, Centrifugo during a stream of turns: clean failures only, recovery within `recovery_s`, and read back through the next prompt of each conversation: every answered turn is in its history exactly once, none twice, each answered turn made exactly the model calls it reports; a Centrifugo outage fails no turn and delivery resumes |
| upgrade | a conversation and the access rules survive the hooks |
| individual | readiness names no other component; a turn is answered with the retrieval API stopped and with the bridge stopped |

There is no idempotency key on `POST /v1/chat/turns`: a client retry is a new turn (new model calls, appended again). That is a stated limit, not a check.
