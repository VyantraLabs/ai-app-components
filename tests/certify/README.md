# Certification suites

Black-box checks that run against a DEPLOYED component through its public API only. Configured by URL and tokens, so an adopter runs
the same suite against their own cluster. Framework: `src/aiplane/certify/`. Suites: `tests/certify/<component>/`.

Implemented: `retrieval`, `jobs`, `agents` (chat), `sources` (sources and parsing, shape F), `connectors`, `speech` (library mode plus the transcript route), `realtime` (shape C).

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

Upgrade checks on the local cluster: `deploy/local/certify/upgrade.sh <retrieval|jobs|agents|sources|all>` installs the v0.2.0 chart and images
(`aiplane-<name>:v0.2.0`, built from `git archive`) of the component's shape, runs only the suite's upgrade checks (`-k upgrade`) and lets the
`upgrade:` hook of `<component>.local.yaml` do `prepare_old` (old install and seed) and `upgrade` (`helm upgrade` to the working tree's chart
and the `:local` images). Not offered for connectors and speech: v0.2.0 has neither the `connectors` shape nor `job-api` `database`.

Speech: `deploy/local/certify/speech.sh` (shape B with `components.job-api.database=true`; config `speech.local.yaml`).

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
documents in the table at the top of `tests/certify/sources/sources_kit.py` (notes, salaries, report docx, roadmap pptx, memo text PDF,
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

## Connectors suite

Two modes in one suite (`--component connectors`). **Deployed mode** certifies the connector routes of the job API
(`POST /v1/connector-authorizations`, `/v1/sources` with `kind: connector`) through HTTP, with `--url` the job API. **Library mode**
(`--connector-module pkg.mod`, no URL needed) drives the connector harness in process against your connector and a fake upstream;
its checks are the ones named `test_library_*`. Shape for the deployed mode: `shapes/connectors.yaml` (job-api and the migrate Job;
the routes exist only when you set `files.connectorManifests`). Local recipe: `deploy/local/certify/connectors.sh`.

Config (`options:` in the file; tokens as above: authorised = tenant A source administrator, unauthorised = tenant A member, other_tenant):

| option | meaning |
| --- | --- |
| `connection_id`, `other_connection_id` | a tenant A connection (roles include the members' role) and a tenant B connection, both approved and configured |
| `link` | optional: a SharePoint or Google Drive link; sources are then registered as mirrored links (any member; the connector is chosen by the link's host: `m365`, `google_workspace`). Needed to exercise tenant B, which has no source administrator. Without it, connector items (`connector://...`, administrators only) are used |
| `operation`, `args` | a read operation of that connector that returns file content (`connector://<connection>/<operation>?<args>` is the item the suite registers) |
| `secrets` | strings (upstream credentials) that must never appear in a response or a pod log. Without them those two checks are not certified |
| `audit_rows` | argv of a command that prints the audit table, one row per line: `tenant\|user\|connection\|operation\|outcome\|detail`. There is no public audit API; without it the audit, positive-control and no-duplicates checks are not certified |
| `call_rows` | argv of a command that prints the call ledger `ai_connector_calls`, one row per line: `tenant\|call_id\|phase\|ts\|connection\|operation\|outcome\|detail` (`phase` is `intent` or `outcome`). Without it the ledger checks of the resilience suite are not certified |
| `call_sweep_s` | the deployment's `AIPLANE_CONNECTOR_AUDIT_SWEEP_INTERVAL_S` (default 60): an outcome that could not be written waits at most this long, plus a 30 s margin, before the suite calls it missing |
| chaos targets | `connectors` (the job API pods), `postgres`, optionally `vault` (no `vault` target: the secret-store restart is not certified) |

| area | file | proves |
| --- | --- | --- |
| both authorisation and source routes | functional | 401 (none, empty, `Bearer`, Basic, unknown token, not echoed) on every route; authorisation: 405 for non-POST, 400 with the one fixed body for 13 bad requests (non-JSON, array, missing/extra/empty/non-string fields, state or code too long, body over the cap, unknown or forged-shaped state) and the code never echoed; sources: 422 for upload, storage, `verify_at_query`, mirrored connector items, unknown kinds, assigned access by a member, invalid bodies and malformed `connector://` URIs; 404 for an unknown id on GET, sync and freeze |
| `POST /v1/sources` | functional | the answer is one of the documented ones (201 view, the fixed 403, 429/502/503 texts); when the upstream is reachable and it registers: same item twice gives one source, GET, sync 202, freeze, a frozen source answers 409 |
| isolation | isolation | tenant B's request for tenant A's connection is answered exactly like an unknown id, and audited as `connection_not_found` under tenant B (control: the owner's request is audited as admitted); tenant B's own connection works; a member is refused assigned access before any connector call (control: the administrator's call leaves an audit row); other users get the unknown-id 404 on someone's source (control: the owner reads it); a forged or foreign state is refused like garbage; no response header or body carries a token or a credential; no pod log line carries a token, a credential or an authorisation code |
| kill the job API pod, restart PostgreSQL (and the secret store) | resilience | requests keep coming; each is a documented answer or a clean failure; none wrong; stable within `recovery_s`; audit rows that existed stay; audit rows added are at most the requests sent (the audit sink is best effort, so no lower bound); the call ledger is exact: every answered call has its intent, a request refused 503 "audit unavailable" leaves no intent, an outcome never lacks an intent, no row vanishes, and every intent has its outcome within the sweep interval plus margin (after a pod kill, at most one open intent per caller thread: the calls in flight); never two sources for one item |
| upgrade | upgrade | audit rows kept, every probe answered identically and audited identically after the hooks |
| individual | individual | `/readyz` needs nothing outside PostgreSQL, Temporal and the cache |
| library | functional, isolation | your connector passes the conformance kit; one call gives one audit record (who, what, hash, outcome); 401/403/404/429/500/503, timeout and network error map to `UpstreamError(status)`, `ConnectorTimeout`, one audit record each, upstream body never in the exception or audit; denied calls (unknown connection, role, operation, arguments) make no upstream request and are audited once with a reason; the manifest's rate limit; the circuit breaker (opens, refuses without traffic, closes after a good probe); two tenants and two users each send only their own credential, in the `Authorization` header only; a foreign connection looks like an unknown one; credentials, user tokens and upstream bodies are absent from results, exceptions, tracebacks, audit and logs |

Your module for library mode exposes `MANIFEST`, `SAMPLE_CALLS` (arguments per operation) and `fake_transport()` (an
`httpx.AsyncBaseTransport` answering the sample calls like your upstream, no network); `CONNECTION_SETTINGS` optional. Reference:
`deploy/stubconnector/wiki_connector.py`. The suite replaces your OAuth with its own credential broker: your OAuth flows are not exercised.

Deployment settings the suite needs: `files.connectorManifests`, approvals (`python -m aiplane.services.approve`), the connections in
PostgreSQL, the credentials in the secret store, and `config.sourceAdminRoles` naming the authorised user's role (assigned access is refused
without it). Local values: `deploy/local/certify/connectors.values.yaml`, seed Job `connectors_seed.py`.

Resolved finding: a connector call used to be answered although its audit record could not be written. The harness now writes an intent
row before the call and fails closed (503 `audit unavailable, try again`, no call), and an outcome row after it, spooled and replayed if
PostgreSQL is down (docs/CONNECTORS.md). The ledger checks above certify that; the pod-kill check certifies the spool only as far as the
volume goes: with the chart default (an emptyDir) an outcome spooled and not yet replayed is lost with the pod. Not observable here: that a
refused 503 made no upstream request (the fake hosts never answer); the suite proves it by the absence of an intent.

Not certifiable locally (always reported, never passed): a registration that succeeds, sync, freeze on a registered source and a 204
authorisation need a connector upstream the job API can reach. The egress guard accepts only https, port 443 and public addresses,
so an in-cluster fake cannot stand in; the local manifest's hosts end in `.test` and the suite sees the refusal path (HTTP 403, audit
`egress_or_policy`). Those checks run if you point the config at an upstream that works. `auth_code` flows need a writable secret store
(a vault), which no local shape has. The secret-store restart needs a vault target.

## Speech checks: library mode and deployed mode

Speech has no service of its own: it is a library (`aiplane.speech`) inside the host, with engines behind ports. The suite therefore has two modes,
told apart by the file name (the report shows it in every check id):

- `test_certify_speech_library_*`: LIBRARY mode. Needs no URL. Drives `LiveTranscriber`, `CorrectedPass` and the stores with the bundled FAKE engines
  (`FakeSpeechEngine`, `FakeBatchEngine`), an in-memory store and a recording publisher. No LiveKit, WhisperX or cloud service is contacted.
  Proves the event contract (finals vs interims, order, deterministic ids, the hold, exclusion, retraction, history clear), tenant isolation of events and
  storage, restart and publisher-outage replay without lost or duplicated rows, engine failure and timeout handling, and the corrected pass.
  Your own engine: `--speech-engine-module my.module`, which must expose `make_engine()` returning a `SpeechEngine` that, once started, yields results for a short
  audio sample it brings itself; the check runs it through `LiveTranscriber` and requires unique, ordered, timestamped finals. Without it: not certified.
  `speech.pg_url` plus the chaos target `postgres` adds a check that restarts PostgreSQL under a writing transcriber (scratch tenant, removed afterwards).
- `test_certify_speech_deployed_*`: DEPLOYED mode, HTTP only, `--url` is the job API (with the PostgreSQL URL set, so `/v1/sessions/{id}/transcript` exists).
  Needs the three stub-host identities and the seed contract below. Chaos target `speech` is the job-api pod.

Seed contract (the `speech:` section of the config; defaults are the stub host's sessions): tenant acme session `s-acme` (alice and bob are in its audience) holds
live finals "Welcome everyone to the opening session" and "The budget was approved by the committee", a final later taken back by an exclusion span, and a corrected-pass
row; tenant globex holds a decoy under the same id `s-acme` and one final in `s-globex` (carol). `s-empty` has no audience. The chart has no segment writer role: the
seed is the host's transcriber writing to the store (`deploy/local/certify/speech_seed.py`, run as a Job with the owner role, a FAKE engine).

| route / port | file | proves |
| --- | --- | --- |
| `GET /v1/sessions/{id}/transcript` | deployed functional | exactly the live primary finals in start order, documented fields only, deterministic ids, no excluded/corrected/retracted row; 401 matrix without echo; 403 `not_a_session_member`; unknown session looks like a forbidden one; 405/404; no text in error bodies; 403 `no_transcript_channel` only with `speech.no_channel_token` |
| same | deployed isolation | other tenant 403 on a session, reads only its own (positive controls), decoy of the same session id invisible, tenant/user hints ignored, non-member of a same-tenant session refused |
| same | deployed resilience | kill the job-api pod and restart PostgreSQL under load: every answer is exactly the seeded transcript (ids and texts) or a clean failure; same ids before and after |
| same | deployed upgrade | transcripts and refusals identical across the hooks |
| `/readyz` | deployed individual | no Centrifugo, NATS or MinIO check; the route works with no engine and no realtime service |
| `LiveTranscriber`, `CorrectedPass`, stores | library functional | see above |
| tenant, session | library isolation | same session id under two tenants: events, bus subjects, rows, offsets, names, exclusions and history clears stay in their tenant |
| restart, outage | library resilience | die in the hold then replay: one row, published once; replay of acknowledged offsets: nothing changes; publisher outage: nothing lost or acknowledged, delivered once after; PostgreSQL restart (optional) |

Not covered: a real LiveKit room (token never logged: reported not certified), any real STT or WhisperX engine, the real Centrifugo publish path and `history_remove`,
a session with members and no segments (the stub host has none), a user whose role lacks the transcript channel (the stub host has none), same-tenant non-member
with a member of the same tenant's other session (the stub's only populated acme session holds both users).

## Real-time checks (shape C: bridge, Centrifugo, NATS, cache)

Shape C has no public token endpoint, no event endpoint and no seed path: the bridge consumes NATS and talks to Centrifugo. The suite
therefore plays the host, from `docs/REALTIME.md`: it signs connection and subscription JWTs with your Centrifugo HMAC secret, writes the
job API's "who asked" record to the cache, publishes job events on `ai.{tenant}.job.{job}.{kind}`, and reads the WebSocket. Pre-minted tokens
cannot work (channels, ids and expiry vary per check). Needs `websockets`, `nats-py`, `redis`, `pyjwt` (extras `dev`, `bus`, `limiter`, `realtime`).

```yaml
urls: {realtime: "wss://realtime.example.com/connection/websocket"}   # or --url
options:
  nats_url: "nats://..."          # the NATS the bridge subscribes to
  pg_url: "postgresql://..."      # optional: the job API's ai_job_watch table (role aiplane_job); with it the suite writes the "who asked" record there too, as the job API does with components.bridge.database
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

## Observability suite (`--component observability`)

`--url` is the chat API. Options, checks and what is not certified without them: `docs/OBSERVABILITY.md`, section Certification. Needs `nats-py`
(the `bus` extra) for the audit checks and `opentelemetry-proto` (installed with the `otel` extra) for the receiver. The suite listens on
`options.otlp_listen`; point the deployment's `OTEL_EXPORTER_OTLP_ENDPOINT` at it and open egress to that port. Local recipe (not run yet):
`deploy/local/certify/observability.sh`.
