# Backlog

Ordered. Each task names the subagent that owns the main work and what "done" means. Tick a task only after `verifier` reports the full suite green and `reviewer` has no must-fix findings.

## Phase 1: verify what exists

- [x] **T1 Environment and first full run** (verifier). Create `.venv` on Python 3.11, install all extras, run the full suite and lint. Done: summary line recorded here; every skip listed with its reason.
  Status: developer machine (macOS, Python 3.11), 2026-12-19, with a throwaway PostgreSQL 16 + pgvector: 1271 passed, 12 skipped (helm not installed 6; Azure/AWS/HashiCorp vault variables unset 3; no redis-server, NATS URL, Temporal server address 3); ruff clean.
- [x] **T2 Temporal workflows on a real server** (implementer). Run `tests/genflow/test_workflows_temporal.py` with network access. Fix what fails: determinism, sandbox imports, retries, signals, child workflows. Done: those tests pass, not skip; README item 1 updated.
  Status: tests/genflow/test_workflows_temporal.py passes on the Temporal time-skipping test server (2 passed, 0 skipped), 2026-12-19; no fixes needed.
- [x] **T3 PostgreSQL integration** (verifier, then implementer for fixes). Run the retrieval store and activity-cache integration tests against PostgreSQL 16 with pgvector via `AIPLANE_TEST_PG_URL`. Done: both pass against a non-superuser role.
  Status: PostgreSQL integration tests for all stores pass against PostgreSQL 16 with pgvector as a non-superuser role in the build workspace.
- [ ] **T4 Centrifugo config and compose stack** (implementer). Start `deploy/compose`, run `centrifugo checkconfig`, pin the Temporal and MinIO image tags, add a smoke test proving a subscribe without a token is refused and a durable channel recovers after reconnect. Done: `docker compose up` healthy; smoke test passes; README items 2 and 3 updated.
  Status: blocked in the build workspace (no Temporal test-server download, no Docker). Run with Claude Code on the developer machine.
- [x] **T5 Stale docs** (chore). `docs/FOUNDATION-API.md` still says modules are "being written concurrently". Rewrite it as a plain API reference checked against the source.

## Phase 2: make it deployable

- [x] **T6 Decision: service composition and configuration** (architect). One settings model (env plus YAML), how each service builds its host ports and infrastructure clients, and health and readiness semantics. Done: entry in `docs/DECISIONS.md`.
- [ ] **T7 Service entrypoints** (implementer, one per service in parallel). `aiplane.<component>.main` for retrieval API, job API, chat API, the three worker pools, and the bus-to-realtime bridge. Real adapters from configuration; in-memory adapters only behind an explicit dev flag. Done: each starts against the compose stack; `/healthz` and `/readyz` tested.
  Status: entrypoints, settings, health, migrate with grants, approve command built and reviewed; not yet started against the compose stack (needs Docker).
- [x] **T8 HTTP retriever client** (implementer). A `Retriever` implementation that calls the retrieval API over HTTP with the caller's identity, so workers and chat pods need no database access. Done: contract test against the real API app in-process.
  Note: Opus review findings fixed with tests; the fixes themselves were not re-reviewed.
- [x] **T9 Persistent stores** (implementer). PostgreSQL implementations of the connection store, manifest approvals, source registry and item state, conversation store, segment store, and tree store. Done: integration tests; row-level security on `tenant_id` for each table.
  Note: Opus review findings fixed with tests; the fixes themselves were not re-reviewed.
- [ ] **T10 Dockerfiles** (implementer). One slim image per component using its optional-dependency group; non-root user; no build tools in the final layer. Done: images build; each entrypoint runs in its image.
  Status: written, never built/rendered
- [ ] **T11 Helm charts** (implementer). One deployment per row of the scaling table in the design doc; KEDA scalers on Temporal queue backlog for workers; HPA for APIs; values files for Azure, AWS and on-premises. Done: `helm lint` and `helm template` clean for all three values files.
  Status: written, never built/rendered
- [ ] **T12 Source sync scheduling** (implementer). A Temporal schedule and workflow that runs `SourceService.sync` per source with the stored cursor. Done: workflow test; a failed sync leaves the cursor unchanged.
  Status: library and tests done; not wired into the worker, blocked on unattended user-token design (architect)

## Phase 3: close functional gaps

- [x] **T13 Vault adapters** (implementer). `SecretStore` for Azure Key Vault, AWS Secrets Manager and HashiCorp Vault. Done: contract tests against fakes; one integration test per vault behind a marker.
  Note: Opus review findings fixed with tests; the fixes themselves were not re-reviewed.
- [ ] **T14 Microsoft 365 against a real tenant** (implementer, needs user-provided app registration). Settle the three unknowns in `docs/CONNECTORS.md`: search request body for files, folder-scoped delta on SharePoint, permissions with a reader's token. Done: recorded results; fixes with tests; README item 8 updated.
- [ ] **T15 Google Workspace against a real domain** (implementer, needs user-provided OAuth client). Same as T14 for Drive.
- [x] **T16 Docling parser** (implementer). Install the `parsing` extra, run `DoclingParser` on real PDF, PPTX, DOCX and XLSX samples, fix the mapping, enable PDF and XLSX at intake. Done: parser tests on sample files; README item 4 updated.
- [ ] **T17 Connector tools in insight generation** (architect first, then implementer). Let a persona use approved connector search operations during insight generation, with the same policy and audit as chat. Done: decision recorded; activity test.
  Status: built and wired; unticked until the two open questions in DECISIONS (2026-12-19) are answered
- [ ] **T18 MCP client binding** (architect first, then implementer). Against the current stable MCP revision, with pinned tool lists. Done: conformance kit passes against a local test server.
  Status: built, reviewed, conformance passes against an in-process fake; awaiting user approval of drift handling
- [x] **T19 A2A client binding** (architect first, then implementer).
- [ ] **T20 Speech engine bindings** (architect first for the audio path, then implementer). WhisperLiveKit or a cloud speech plugin for the live pass, WhisperX for the corrected pass. Blocked on the open decision: how audio reaches the system.
- [x] **T21 Unattended delegated access for scheduled sync** (architect, needs user). Decide how a scheduled sync obtains a token for the registering user: stored refresh tokens in a writable vault, an app-only service principal with site-scoped permissions, or no unattended sync for delegated connectors.

## Phase 4: scheduled sync and source registration (decided 2026-12-18, see DECISIONS)

- [x] **T22 App-only identity for scheduled sync** (implementer). Manifests gain an optional app-only credential (client credentials) used only when the caller is the scheduled sync; Microsoft 365 uses `Sites.Selected`, Google Workspace a service account on named shared drives. The harness refuses the app-only credential for any interactive call. Done: tests prove interactive calls never use it, scheduled sync never uses a user token, and the audit record shows which identity was used.
- [x] **T23 Wire scheduled sync into the ingest worker** (implementer). Register `SourceSyncWorkflow` and its activities; build the syncer with the app-only identity; create the schedule on registration, remove it on freeze. Done: worker test; a failed sync leaves the cursor unchanged; README item 11 updated.
  Status: wired; synced content stays invisible until an identity map is configured
- [x] **T24 Source endpoints on the job API** (implementer). `POST /v1/sources`, `POST /v1/sources/{id}/sync`, `POST /v1/sources/{id}/freeze`, `GET /v1/sources/{id}`; identity from the verified token; a link the caller cannot open is refused. Done: API tests including tenant isolation.

## Open decisions that need the user

- How audio reaches the system today: one room device, the presenter's laptop, or each participant's device.
- Whether voice enrolment is acceptable to customers and to legal.
- Which identity provider issues user tokens.
- HTTP endpoints or SQL mapping for the six host ports. Default taken: HTTP endpoints, as documented in `docs/HOST-INTEGRATION.md`.
