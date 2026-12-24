# Certification suites

Black-box checks that run against a DEPLOYED component through its public API only. Configured by URL and tokens, so an adopter runs
the same suite against their own cluster. Framework: `src/aiplane/certify/`. Suites: `tests/certify/<component>/`.

Implemented: `retrieval`, `realtime`. Not yet: jobs, connectors, agents, sources and parsing, speech.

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

## Real-time checks (shape C: bridge, Centrifugo, NATS, cache)

Shape C has no public token endpoint, no event endpoint and no seed path: the bridge consumes NATS and talks to Centrifugo. The suite
therefore plays the host, from `docs/REALTIME.md`: it signs connection and subscription JWTs with your Centrifugo HMAC secret, writes the
job API's "who asked" record to the cache, publishes job events on `ai.{tenant}.job.{job}.{kind}`, and reads the WebSocket. Pre-minted tokens
cannot work (channels, ids and expiry vary per check). Needs `websockets`, `nats-py`, `redis`, `pyjwt` (extras `dev`, `bus`, `limiter`, `realtime`).

```yaml
urls: {realtime: "wss://realtime.example.com/connection/websocket"}   # or --url
options:
  nats_url: "nats://..."          # the NATS the bridge subscribes to
  cache_url: "redis://..."        # the cache the bridge reads job watchers from (and Centrifugo's engine, usually)
  token_secret: "..."             # Centrifugo client.token.hmac_secret_key (a key containing "secret" is redacted from reasons)
chaos: {kind: kubectl, context: ..., targets: {bridge: ..., centrifugo: ..., nats: ..., cache: ...}}
```

Each check uses run-unique tenant, user and job ids, so a re-run on a live deployment never meets the last run's history. An end-to-end
delivery runs first (session fixture): a deployment that does not deliver at all fails every check, so no "finds nothing" check passes vacuously.
Local: `deploy/local/certify/realtime.sh`.

| file | proves |
| --- | --- |
| functional | connect needs a valid connection token (none, garbage, wrong key, expired refused); subscribe needs a token, a durable user channel is recoverable; `job.progress`, `job.completed`, `job.failed` envelope `{channel, type, payload, ts}` and payload `{job_id, kind, percent, detail}`; 100 events in order exactly once; 3 watchers x 5 connections each get every event once, a bystander none; ignored inputs (no watcher, tenant in body differs from subject, non-JSON, a list, no kind, unknown kind, session and audit subjects) reach nobody; dropped connection recovers exactly the missed messages; a client cannot publish, and a non-subscriber cannot read history or presence; a connection token expires; ids with `. : * > # space / $ ~ é` and 77 to 200 characters deliver once on the documented channel; 1,000 connections each get 3 of 3 events once |
| isolation | a token opens its own channel only (same user id in another tenant, another user, a session channel for the user channel); forged tokens (other key, alg none, connection token as subscription token, expired) refused; same job id and user id in two tenants stay apart; a same-tenant user who did not ask gets nothing; ids that look like names (`u.v`, `t.user.u`, ...) never collide. Each ends with a good event the same client does get |
| resilience | reconnect storm (200 clients) after killing Centrifugo: every client has exactly the events published while healthy, once, in order; reconnects report recovered; events published while Centrifugo is DOWN (strict); bridge pod kill mid-stream (20 events/s): no duplicate, none lost before the kill or after it resumed; events published while the bridge is DOWN (strict); NATS restart: resumes, once; cache restart: a missed message is recovered or reported `recovered: false` (never silently lost), a job started before the restart still notifies its user (strict), delivery resumes once |
| upgrade | history recovered exactly once and a running job's watch record still works after the hooks |
| individual | one event reaches a client with only the four dependencies configured (the local recipe also scales PostgreSQL, Temporal and MinIO to 0) |

"Strict" checks measure what the documents do not promise: NATS core and the bridge keep nothing for a hop that is down, and a cache without
persistence loses Centrifugo's history and the watch records. They fail on such a deployment; that is a finding, not a flake.
Not certified here: the session channels under a role policy and member removal (they need the host's session port), browser SDKs, 5,000 connections.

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
