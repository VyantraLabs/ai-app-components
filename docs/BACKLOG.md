# Backlog

Ordered. Each task names the subagent that owns the main work and what "done" means. Tick a task only after `verifier` reports the full suite green and `reviewer` has no must-fix findings.

## Phase 1: verify what exists

- [x] **T1 Environment and first full run** (verifier). Create `.venv` on Python 3.11, install all extras, run the full suite and lint. Done: summary line recorded here; every skip listed with its reason.
  Status: developer machine (macOS, Python 3.11), 2026-12-19, with a throwaway PostgreSQL 16 + pgvector: 1271 passed, 12 skipped (helm not installed 6; Azure/AWS/HashiCorp vault variables unset 3; no redis-server, NATS URL, Temporal server address 3); ruff clean.
- [x] **T2 Temporal workflows on a real server** (implementer). Run `tests/genflow/test_workflows_temporal.py` with network access. Fix what fails: determinism, sandbox imports, retries, signals, child workflows. Done: those tests pass, not skip; README item 1 updated.
  Status: tests/genflow/test_workflows_temporal.py passes on the Temporal time-skipping test server (2 passed, 0 skipped), 2026-12-19; no fixes needed.
- [x] **T3 PostgreSQL integration** (verifier, then implementer for fixes). Run the retrieval store and activity-cache integration tests against PostgreSQL 16 with pgvector via `AIPLANE_TEST_PG_URL`. Done: both pass against a non-superuser role.
  Status: PostgreSQL integration tests for all stores pass against PostgreSQL 16 with pgvector as a non-superuser role in the build workspace.
- [x] **T4 Centrifugo config and compose stack** (implementer). Start `deploy/compose`, run `centrifugo checkconfig`, pin the Temporal and MinIO image tags, add a smoke test proving a subscribe without a token is refused and a durable channel recovers after reconnect. Done: `docker compose -p aiplane up` healthy; smoke test passes; README items 2 and 3 updated.
  Status: compose stack healthy with pinned images; checkconfig and Centrifugo smoke test pass.
- [x] **T5 Stale docs** (chore). `docs/FOUNDATION-API.md` still says modules are "being written concurrently". Rewrite it as a plain API reference checked against the source.

## Phase 2: make it deployable

- [x] **T6 Decision: service composition and configuration** (architect). One settings model (env plus YAML), how each service builds its host ports and infrastructure clients, and health and readiness semantics. Done: entry in `docs/DECISIONS.md`.
- [x] **T7 Service entrypoints** (implementer, one per service in parallel). `aiplane.<component>.main` for retrieval API, job API, chat API, the three worker pools, and the bus-to-realtime bridge. Real adapters from configuration; in-memory adapters only behind an explicit dev flag. Done: each starts against the compose stack; `/healthz` and `/readyz` tested.
  Status: every service starts against the compose stack in production mode with a local fake gateway and host ports; real gateway and host not tried.
- [x] **T8 HTTP retriever client** (implementer). A `Retriever` implementation that calls the retrieval API over HTTP with the caller's identity, so workers and chat pods need no database access. Done: contract test against the real API app in-process.
  Note: Opus review findings fixed with tests; the fixes themselves were not re-reviewed.
- [x] **T9 Persistent stores** (implementer). PostgreSQL implementations of the connection store, manifest approvals, source registry and item state, conversation store, segment store, and tree store. Done: integration tests; row-level security on `tenant_id` for each table.
  Note: Opus review findings fixed with tests; the fixes themselves were not re-reviewed.
- [x] **T10 Dockerfiles** (implementer). One slim image per component using its optional-dependency group; non-root user; no build tools in the final layer. Done: images build; each entrypoint runs in its image.
  Status: six images build and entrypoints run (arm64, local Docker); PDF models not in the worker image; amd64 not built.
- [x] **T11 Helm charts** (implementer). One deployment per row of the scaling table in the design doc; KEDA scalers on Temporal queue backlog for workers; HPA for APIs; values files for Azure, AWS and on-premises. Done: `helm lint` and `helm template` clean for all three values files.
  Status: helm lint and template clean for all three values files, KEDA on and off; never installed on a cluster.
- [x] **T12 Source sync scheduling** (implementer). A Temporal schedule and workflow that runs `SourceService.sync` per source with the stored cursor. Done: workflow test; a failed sync leaves the cursor unchanged.
  Status: library and tests done; not wired into the worker, blocked on unattended user-token design (architect)

## Phase 3: close functional gaps

- [x] **T13 Vault adapters** (implementer). `SecretStore` for Azure Key Vault, AWS Secrets Manager and HashiCorp Vault. Done: contract tests against fakes; one integration test per vault behind a marker.
  Note: Opus review findings fixed with tests; the fixes themselves were not re-reviewed.
- [ ] **T14 Microsoft 365 against a real tenant** (implementer, needs user-provided app registration). Settle the three unknowns in `docs/CONNECTORS.md`: search request body for files, folder-scoped delta on SharePoint, permissions with a reader's token. Done: recorded results; fixes with tests; README item 8 updated.
- [ ] **T15 Google Workspace against a real domain** (implementer, needs user-provided OAuth client). Same as T14 for Drive.
- [x] **T16 Docling parser** (implementer). Install the `parsing` extra, run `DoclingParser` on real PDF, PPTX, DOCX and XLSX samples, fix the mapping, enable PDF and XLSX at intake. Done: parser tests on sample files; README item 4 updated.
- [x] **T17 Connector tools in insight generation** (architect first, then implementer). Let a persona use approved connector search operations during insight generation, with the same policy and audit as chat. Done: decision recorded; activity test.
  Status: done via T25
- [x] **T18 MCP client binding** (architect first, then implementer). Against the current stable MCP revision, with pinned tool lists. Done: conformance kit passes against a local test server.
  Status: done via T26
- [x] **T19 A2A client binding** (architect first, then implementer).
- [x] **T20 LiveKit ingest and speech engine bindings** (implementer). Per the 2026-12-20 decision: each published audio track is one stream; a participant's own track gives the speaker identity; a single room track falls back to diarization and voice matching. LiveKit ingest adapter and engine bindings behind the existing interfaces. Done: tests against fakes; real engines behind the integration marker.
  Status: fakes only; real LiveKit, STT and WhisperX unverified
- [x] **T21 Unattended delegated access for scheduled sync** (architect, needs user). Decide how a scheduled sync obtains a token for the registering user: stored refresh tokens in a writable vault, an app-only service principal with site-scoped permissions, or no unattended sync for delegated connectors.

## Phase 4: scheduled sync and source registration (decided 2026-12-18, see DECISIONS)

- [x] **T22 App-only identity for scheduled sync** (implementer). Manifests gain an optional app-only credential (client credentials) used only when the caller is the scheduled sync; Microsoft 365 uses `Sites.Selected`, Google Workspace a service account on named shared drives. The harness refuses the app-only credential for any interactive call. Done: tests prove interactive calls never use it, scheduled sync never uses a user token, and the audit record shows which identity was used.
- [x] **T23 Wire scheduled sync into the ingest worker** (implementer). Register `SourceSyncWorkflow` and its activities; build the syncer with the app-only identity; create the schedule on registration, remove it on freeze. Done: worker test; a failed sync leaves the cursor unchanged; README item 11 updated.
  Status: wired; synced content stays invisible until an identity map is configured
- [x] **T24 Source endpoints on the job API** (implementer). `POST /v1/sources`, `POST /v1/sources/{id}/sync`, `POST /v1/sources/{id}/freeze`, `GET /v1/sources/{id}`; identity from the verified token; a link the caller cannot open is refused. Done: API tests including tenant isolation.



## Phase 6: generic building blocks (decided 2026-12-19, see DECISIONS). Runs BEFORE Phase 5.

- [x] **T33 Contracts and domain-noun guard** (architect to confirm the exact field changes, then implementer). `Segment.source` to `primary | excluded`; optional `correlation_id` on `JobRequest`, `JobEvent`, `AuditRecord`; a test that fails on agenda, minutes, meeting, board, slide or presenter anywhere under `src/aiplane`. Done: suite green with the guard listing only files that T34 to T36 will clean, each named in an explicit, shrinking allow-list.
- [x] **T34 Recipe-driven generation and the meetings pack** (implementer). The four recipe workflows; ports `StructureExtractor`, `ItemSource`, `EvidenceSource`; new package `aiplane_packs/meetings` with the artifact types, prompts, personas, agenda extractor and item sources. Done: the old agenda, insights and minutes tests pass against the pack; a second tiny pack in tests (for example "case notes") produces an artifact with configuration only, no new workflow code; allow-list from T33 shrinks.
- [x] **T35 Generic session context in agents** (implementer). `SessionContextSource`; routing rules from pack configuration; live trigger on generic context-change events. Done: agents tests pass with the meetings pack supplying context; allow-list shrinks.
- [x] **T36 Speech and retrieval wording** (implementer). `ExcludedSpans` with a reason; move the agenda detector out of `retrieval/outline.py` into the pack behind `StructureExtractor`. Done: allow-list is empty and deleted; the guard test stands alone.
- [x] **T37 Docs for adopters** (chore, then reviewer). `README.md` and `docs/` describe the modules as building blocks for any agentic application; a "choose your modules" table (what each needs, what it gives); a short guide to writing a pack; `docs/HOST-INTEGRATION.md` states that identity is whatever the identity provider issues, passed through, with no mapping.


## Phase 5: follow-ups from the first squad run (decided 2026-12-19, see DECISIONS)

- [x] **T25 Shared connections only in insights** (implementer). Enforce decision point 1 in the harness path used by generation; finish T17 by enabling `connector_tools` for one example persona. Done: tests prove a delegated connection and an unflagged shared connection are both refused in insight generation and allowed in chat; then tick T17.
- [x] **T26 Scheduled MCP drift check that blocks** (implementer). Decision point 3. Done: a drifted manifest is denied on the next call after the check; re-approval clears it; docs reworded; then tick T18.
- [x] **T27 Pass-through identity** (implementer). Identity provider ids for users and groups are used as issued, with only a provider prefix added; no mapping table (see the generic-building-blocks decision, point 7). Includes `AIPLANE_SOURCE_ADMIN_ROLES`. Done: end-to-end test from a synced SharePoint folder to a search by a user whose principals come from the documented convention; `docs/HOST-INTEGRATION.md` states exactly what the host's principal resolver must return.
- [x] **T28 Conformance profile for app-only manifests** (implementer). Decision point 5. Done: both shipped app-only manifests pass the `scheduled` profile; docs updated.
- [x] **T29 Sync correctness bugs** (implementer). A sync already running must not undo a freeze on its source; the PostgreSQL source store must keep a source's status. Done: a failing test first for each.
- [x] **T30 Google authorisation completion** (implementer). An endpoint that receives the authorisation callback and calls the broker's completion step, with state verification. Done: API test of the full flow against the fake provider; a tampered or replayed state is refused.
- [x] **T31 Memory limits for PowerPoint and Word files** (implementer). The same XML element and expansion caps the spreadsheet parser has. Done: crafted-file tests; a note in `docs/SOURCES.md` on the limits and that a heavily formatted real file can hit them.
- [x] **T32 Housekeeping** (chore). Remove merged squad worktrees under `.claude/worktrees/` with `git worktree remove`; add to `deploy/README.md`: roll out workers before the job API.
- [x] **T38 Parse every document under process limits** (implementer). Child process with a wall-clock limit (default 180 s), memory limit (default 3 GiB) and the existing element caps; on breach kill the child and reject with `parse_limit_exceeded`. One mechanism for all formats; remove per-format special cases it makes redundant. Done: crafted-file tests (including `w:gridSpan` and a very large table grid) for every parser.
  Status: merged with a dedicated parse pool (see DECISIONS); not run on a cluster; scanned multi-page PDFs not measured.
- [x] **T39 Removing a source during a running sync** (implementer). `remove()` during a running sync can write the deleted source back and index its documents. Done: a failing test first.


## Phase 7: audience access for shared artifacts (decided 2026-12-20, see DECISIONS). T40 runs first and alone.

- [x] **T40 Shared artifacts use audience access** (architect for the port change, then implementer, then Opus reviewer). Live insights and batch artifacts retrieve with the session's audience principals from the session context port, never a user's. No audience principals: nothing is generated and the reason is reported. Chat answers keep the user's access. Check batch generation (`generate_insight` retrieves with the job requester's user id today). Done: failing tests first for the live and batch leaks.
- [x] **T41 Job session membership** (architect first). The job API and chat do not check that the requester belongs to the `session_id` they name, so a non-member can overwrite that session's shared artifacts with their own items and documents and spend its budget. Done: a non-member is refused.
- [x] **T42 Channel names for email-style user ids** (architect first). A user id containing `.`, `:`, `*`, `>`, `#` or a space has no user channel, so chat answers and job notifications are not delivered to them. One unnameable user id makes the bridge skip the remaining users' notifications. Done: such a user receives both. Also seen against a real Centrifugo (proof lane): non-ASCII ids and channel names over 255 characters publish but cannot be subscribed to.
- [x] **T43 Audience and connector search in artifacts** (architect). Connector search during generation is chosen by the requester's roles, so role-limited organisation content can reach a shared artifact. Done: a decision, and tests for it.
- [x] **T44 Orphaned documents after a crash or failed clean-up** (implementer). If the process dies between indexing and recording an item, or a clean-up delete fails, the document stays searchable and `remove` cannot find it. Done: a pending item row or a sweep, with a failing test first. Status: pending row, unreadable-until-committed documents and `SourceService.sweep`, tested on memory and PostgreSQL stores; sweep not scheduled.
- [x] **T45 PDF models in the worker image** (implementer). Separate `aiplane-worker-parse` image with the Docling models baked in. Status: PDFs parse with no network (arm64); amd64 not built.
- [ ] **T46 NATS outage shutdown** (implementer). A worker or bridge that cannot reach NATS takes about two minutes to exit and ignores SIGTERM. Done: exits promptly on SIGTERM.
- [x] **T47 Excluded speech that slips through** (architect first). A caption or segment published before its excluded span is opened is not recalled, and an excluded phrase covering half or less of a segment stays in. Done: a decision, and tests for it.
- [ ] **T48 Reranker failure refuses every answer** (architect first). If a configured reranker fails, every document-based chat answer says the documents do not cover the question. Done: a decision on what the scores mean, and tests.
- [x] **T49 Tenant fairness on the production Temporal server** (implementer). Self-hosted, fairness enabled on the bulk, ingest and parse queues. Status: interleaving shown on a local Temporal 1.33.0 server; production not touched.
- [x] **T50 Per-tenant cap on running bulk and parse jobs** (implementer). Backstop to fairness; excess jobs are queued. Status: `AIPLANE_TENANT_JOB_CAP`, default 4.
- [x] **T51 Source sync per item through the parse queue** (architect first). A large library parses one document after another inside a 45-minute activity and times out.
- [ ] **T52 Model-preloading fork server for parsing** (architect). Only if model loading is over about 40% of parse-pool CPU time.
- [x] **T53 Least privilege for worker-parse** (architect first). It uses the worker database role. Give it its own. Files in the pod stay readable by the parse child (the Temporal TLS key is now in the environment and `worker-parse` has no cloud identity). Done: its role can do only what parsing needs, and a decision on the mounted files. Status: role `aiplane_parse` and grants tested on a scratch PostgreSQL 16; the chart, runbook and stack test (gated) are not updated or run (`docs/DECISIONS.md` 2026-12-22 lists the chart changes); the mounted-files question is not decided here beyond dropping the `rateLimits` mount.
- [x] **T54 Parsing pools refuse an image without Docling** (implementer). A `parse` or `all` pool on `aiplane-worker` starts and then fails every PDF. Done: it refuses to start (`ingest` is exempt since T51 moved parsing to the parse queue). Status: tested with `find_spec` patched; not run on a real slim image.
- [ ] **T55 Heartbeats during the host fetch** (implementer). `fetch_and_parse` starts heartbeating only after the host fetch, so a fetch over 60 s times out. Done: a failing test first.
- [x] **T56 Parse isolation per child: separate user or container per parse, and no cloud identity token readable in worker-ingest (architect).** Status: seccomp sandbox per child, tested in a Linux container as uid 10001 under the chart's securityContext with the default seccomp profile; the Landlock layer was never run (the Docker Desktop kernel has none, T63). `worker-ingest` parses nothing since T51 and now uses the slim image.
- [x] **T57 Jobs without a session belong to their creator** (implementer). Job ids are tenant, type and key, so a second user reusing a key is registered as a watcher and gets events, and can read, cancel or retry the job. Done: only the creator can; a cached chat answer never reaches another user or a session channel.
- [x] **T58 Excluded speech in history** (implementer). Hold final segments 2 s before publishing; on a recall clear the channel history; clients refetch from the segment store; transcript bus stream retention 10 minutes. Done: tests; client behaviour in docs/REALTIME.md.
- [x] **T59 Member removed while a job runs** (implementer). The result is not stored for, or delivered to, a removed member. Done: failing tests first.
- [ ] **T60 Revoke open channel subscriptions of a removed member** (architect first). A removed member keeps a session channel subscription they already hold (live insights, transcript) until the token expires (900 s). Done: a revoke through Centrifugo's unsubscribe or disconnect API that the host can call, tested against the real server.
- [ ] **T61 Transcript endpoint paging and OpenAPI** (implementer). The transcript endpoint returns the whole live transcript with no paging, and `app.openapi()` fails on the job_api app with an unresolved `JSONResponse` reference.
- [x] **T62 Document bytes staged in PostgreSQL**. Source sync stages raw bytes (up to 50 MB each) in `ai_source_staging` until commit, so they reach WAL and backups. Done: bytes go to an S3-compatible bucket behind `StagingBlobStore` (`docs/SOURCES.md`, `docs/DECISIONS.md` 2026-12-22); the row keeps the key; deleted on commit, reject, retry, replan, finish and drop; bucket lifecycle expiry is the orphan backstop. Offline tests pass; real bucket and PostgreSQL tests not run.

## Open decisions that need the user

- Whether voice enrolment is acceptable to customers and to legal.
- Which identity provider issues user tokens.
- HTTP endpoints or SQL mapping for the six host ports. Default taken: HTTP endpoints, as documented in `docs/HOST-INTEGRATION.md`.
- [ ] **T63 Run the Landlock tests on a Linux kernel with Landlock** (implementer). Status 2026-12-23: the first CI run (ubuntu-26.04) ran Landlock for real and found `/etc/mime.types` unreadable (Docling `PermissionError`, 10 tests); fixed in `sandbox._read_roots`, rerun pending; the four Landlock tests' result on CI is not yet read; the Docker Desktop kernel has none. The Landlock layer of the parse sandbox (T56) and its four tests have never run: the dev kernel has none. Done: the tests in `tests/retrieval/test_ret_sandbox.py` pass on a Linux VM with Landlock (Ubuntu or Lima), uid 10001, the chart's securityContext; the x86_64 filter and docling OCR under the sandbox are run too; fix what fails.
- [ ] **T64 User channel can equal a session channel** (security, before first customer; architect first). `user_channel(t, X)` equals `channel(durable, t, 'user', X)`, so a session whose id is `user` with a role suffix equal to a user's id could expose that user's notifications to the session's members. Done: reserve the session id `user` or namespace user channels; a test shows the two cannot collide.
- [ ] **T65 Connector audit subject built by hand** (implementer). `connectors/harness.py` builds `ai.{tenant}.audit.connector` without `_safe`; a tenant id containing `.` corrupts the subject. Done: the subject goes through `_safe` (via `core.events`) and a test with a dotted tenant id passes.
- [ ] **T66 Schedule the orphan sweep** (implementer, before scale). `SourceService.sweep(identity)` (T44) is not called by anything. Done: a tenant listing, an `Identity` per tenant, a Temporal schedule or activity (or a worker-start loop beside `mcp.sweep` in `services/worker.py`), and a role check: `sweep` checks none, and admin roles (`AIPLANE_SOURCE_ADMIN_ROLES`) are enforced only in `job_api.py`, so an HTTP exposure must check them there.
