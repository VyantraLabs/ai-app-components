# Shape smoke tests (kind-aiplane-local)

One script per shape: `shape-a.sh` (retrieval-only), `shape-b.sh` (durable-jobs, kills the worker mid-run), `shape-c.sh` (realtime),
`shape-d.sh` (connectors-library), `shape-e.sh` (chat), `shape-f.sh` (document pipeline), `shape-g.sh` (everything, see below). Each is re-runnable and runs alone (install one shape at a time, 8 GB of RAM): it removes what a
failed run left, creates the namespace `aiplane-shape-<x>` and, for A and B, the database `aiplane_shape_<x>`, installs with
`--wait`, prints `TIME_TO_READY_S`, the env names and egress ports the shape really has, runs the smoke, uninstalls, deletes the
namespace and the database and prints what is left. Dependencies the shape must not need are scaled to 0 in `aiplane-deps` for the
whole run and restored on exit (also on failure).

Needs `deploy/local/build-images.sh slim` and `... stubhost` first. The five service roles (`aiplane_owner`, `_retrieval`, `_job`,
`_worker`, `_chat`, `_parse`) are cluster-wide in PostgreSQL: `lib.sh ensure_roles` creates them once, idempotently, with the
runbook's attributes (`LOGIN NOSUPERUSER NOBYPASSRLS`), password `<role>-dev`. The migrate Job does not create roles.

| script | what it proves |
| --- | --- |
| `smoke_a.py`, `ingest.py` | chunks indexed through `RetrievalService` from the stub host's documents; alice sees `salaries`, bob does not, a globex user sees nothing of acme |
| `smoke_b.py` | translation job through the job API, the bulk worker pod is SIGKILLed while its model call runs, the same job id finishes on the new pod; Temporal history shows both attempts |
| `smoke_c.py` | tokens from `RealtimeTokenIssuer`, WebSocket subscribe, NATS event -> bridge -> Centrifugo, drop, publish, recover the missed messages |
| `connector_demo.py` | `examples/connector-harness/app.py` in the worker image (Job, ConfigMap-mounted): one call, one audit record |

Limits: the stub gateway answers with a fixed string and hashed bag-of-words embeddings; the parse sandbox (Landlock) is not
available on this kernel, so `ingest.py` parses markdown in-process; markdown only was indexed, no docx/pptx parse in a pod.

## Shapes E, F, G and the portability checks

| script | what it proves |
| --- | --- |
| `shape-e.sh`, `smoke_e.py` | chat: alice and bob ask through `/v1/chat/turns`; the answer returns over HTTP and over a Centrifugo WebSocket on the asker's user channel; the stub gateway's `/seen` `chat_requests` show the built prompt: alice's holds the `salaries` evidence, bob's none. carol is refused in `s-acme` (403), a bad token 401. Needs `hostports-session.yaml` (below) |
| `shape-f.sh`, `smoke_f.py` | `pack_ingest` of notes, salaries, report (docx), roadmap (pptx): fetched from the stub host, parsed by the worker-parse pod (seccomp child; Landlock is not available and not required with `parseSlots` 1), indexed, searched with access rules. No `aiplane-job-db` Secret: without `files.connectorManifests` the job API has no PostgreSQL egress |
| `shape-g.sh up` | everything, staged as docs/dev/STAGING-RUNBOOK.md orders it: stage 1 migrate hook + worker-parse, 2 the other workers, 3 the APIs, 4 the bridge (`helm upgrade --install --wait` each, one release) |
| `shape-g.sh smoke` | F, E, B, C against that one install (`SMOKE_STEPS="b c"` to re-run a subset) |
| `shape-g.sh redis` / `valkey` | swaps the cache of every pod and Centrifugo's broker (`deploy/local/deps.sh`), scales the other cache to 0 and runs the smoke; `valkey` swaps back (`NO_SMOKE=1` skips the smoke) |
| `shape-g.sh connectors`, `staging`, `staging_check.py` | adds the m365 manifest (never approved or called; it makes the sync workflows register on the ingest pool) and runs the REAL `SourceSyncWorkflow` on `upload` sources written straight into PostgreSQL: bytes in MinIO while in flight, gone after commit, after a rejection and after a failed run |
| `shape-g.sh sandbox`, `sandbox_check.py` | the parse pod's sandbox report, the hostile pptx through `pack_ingest` (item fails with `ParseLimitExceeded`), pod stays Ready, next document parses |
| `shape-g.sh netpol`, `netpol_check.py` | listed destinations connect, unlisted time out, a pod no policy selects reaches both (control) |

`hostports-session.yaml`: the `session_context` port uses the `http` adapter against the stub's
`/sessions/{tenant}/{session}/audience` (alice, bob in `s-acme`); `StaticSessionContext` stays as the commented alternative.
Not yet re-run on a cluster after this change.
The job API cannot register an `upload` source (422) and link/connector sources need https and public IPs (`connectors/egress.py`), so
a source sync against the in-cluster stub cannot be started through the API: `staging_check.py` registers the source rows itself.
Local-only resource lowering lives in `shapes/local.yaml` (worker-parse request 500m/1Gi, the three slim workers 100m/256Mi; limits unchanged).
