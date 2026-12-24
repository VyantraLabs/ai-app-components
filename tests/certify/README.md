# Certification suites

Black-box checks that run against a DEPLOYED component through its public API only. Configured by URL and tokens, so an adopter runs
the same suite against their own cluster. Framework: `src/aiplane/certify/`. Suites: `tests/certify/<component>/`.

Implemented: `retrieval`, `speech` (library mode plus the transcript route). Not yet: jobs, real-time, connectors, agents, sources and parsing.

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
live finals "Welcome everyone to the board meeting" and "The budget was approved by the committee", a final later taken back by an exclusion span, and a corrected-pass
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
