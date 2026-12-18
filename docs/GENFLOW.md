# genflow: durable generation workflows

Every long AI task is a Temporal workflow whose steps are recorded activities. A crash resumes at the failed step, a finished model call is never repeated, one failed item never fails the job, progress is published as events, and the caller gets a job id at once.

## Workflows

| Job type | Workflow | Queue | What it does |
|---|---|---|---|
| `pack_ingest` | `PackIngestWorkflow` | `aiplane-ingest` | per document, in parallel: `fetch_and_parse` then `index_document` (heartbeats) |
| `agenda` | `AgendaWorkflow` | `aiplane-interactive` | parse; `detect_agenda` then `agenda_from_candidate` (no model call), else summarise sections (bounded) then `generate_agenda`; returns `source: extracted or generated` |
| `insights` | `InsightsWorkflow` | `aiplane-bulk` | parse, summarise sections (bounded, `max_parallel` 8), persona x agenda item fan-out (bounded, each item isolated), `merge_insights` per persona, store, one child `TranslateWorkflow` per language |
| `translation` | `TranslateWorkflow` | `aiplane-bulk` | translate and store each artifact |
| `minutes` | `MinutesWorkflow` | `aiplane-bulk` | per agenda item in parallel (retries with backoff until `corrected_wait_s` for the corrected transcript), assemble, store as `draft` |

All workflows expose the query `status() -> JobStatus` and the signal `cancel()` (cooperative: no new items start; running activities finish). `InsightsWorkflow` also takes `retry_item(item_id)` (item ids are `{persona_id}:{agenda_item id or index}`) and stays open for `retry_window_s` (default 900) while failed items exist. Final state is `completed`, `completed_with_gaps` (something stored, something failed) or `failed` (nothing produced); workflows return a result rather than raising.

Defaults live in `policies.py`: model activities 5 min start-to-close, 6 attempts, backoff 2.0; non-retryable types listed there. Queue routing is `JOB_ROUTES`.

## Idempotency rule

Every model-calling activity goes through `modelcall.structured_call`, which builds the prompt first, then checks `ActivityCache` with

    key = content_hash(tenant_id, artifact_type.name, prompt_version, model_name, persona_id, language, hash(prompt messages))

A hit returns the stored result with no model call. Because the hash covers the exact prompt text, changing one section, the persona prompt, the prompt version or the model changes only the affected keys. Artifact ids are deterministic, so `ResultSink.store` must upsert by `artifact_id` (it is at-least-once). `fetch_and_parse` is cached on the document bytes, so unchanged documents are not re-parsed.

Other rules: one repair attempt on schema failure, then a non-retryable error; `RateLimited` becomes a retryable error carrying `retry_after`; citations are verified against the passages the model actually saw, invalid ids are dropped, and agenda or insight items left with no valid citation are discarded and counted in `uncited_dropped`. Minutes drop `source == "assistant"` segments first, use only `pass_ == "corrected"`, cite transcript segments (`Citation.external_source = "transcript"`, `block_id` = segment id), and are always `draft`.

Large data stays out of Temporal payloads: trees go to `TreeStore`, section summaries to `ActivityCache`; workflows pass ids and cache keys.

## Events

`fetch_and_parse` publishes `pack.outlined` on `ai.{tenant}.job.{job}.outlined`; `publish_progress` publishes `progress`, `completed`, `failed` on `job_subject(...)` and calls `NotificationSink.notify` for the last two. Workflow ids contain `:`, which subjects forbid, so `{job}` is `policies.event_job_id(workflow_id)`; the API returns it as `events_job_id`.

## Job API

`create_app(client, token_verifier, on_job_created=None)`: `POST /v1/jobs` (202; workflow id `{tenant}:{type}:{idempotency_key}`, so a repeated key returns the same job), `GET /v1/jobs/{id}`, `POST /v1/jobs/{id}/cancel`, `POST /v1/jobs/{id}/retry-item`. Tenant and user come from the verified identity. `on_job_created(identity, workflow_id)` runs after every accepted start, repeats included; the service layer uses it to record who asked, because events carry no user. Isolation: the id must start with the caller's tenant prefix and the workflow's own status must name the same tenant, else 404.

## Running a worker

Workers are started by the service layer, which builds the real adapters from the environment (see `docs/DECISIONS.md`, "Service composition and configuration"):

    python -m aiplane.services.worker interactive   # or bulk, ingest, all

`aiplane.genflow.worker` offers `build_workers(client, deps, queues, max_concurrent_activities=None, graceful_shutdown_timeout=timedelta(0))` and `run_worker(...)` for a host that composes its own deps. Temporal's own default for the graceful shutdown timeout is zero, which cancels running activities the moment the worker is told to stop; the service layer therefore passes a per-pool value (`AIPLANE_WORKER_GRACEFUL_SHUTDOWN_INTERACTIVE_S` 100, `..._BULK_S` 570, `..._INGEST_S` 570; the `all` pool takes the longest), chosen just under the chart's 120 s and 600 s termination grace periods. A host composing its own workers must set it too. The client must use `temporalio.contrib.pydantic.pydantic_data_converter`. Run separate processes per queue to scale them independently. The job API is served by `python -m aiplane.services.job_api`.

Ports to implement for a host: `Ingestor` (the retrieval engine's parser and indexer), `ActivityCache` (`PostgresActivityCache` provided; table `ai_activity_cache`), `TreeStore`, `TranscriptSource`, plus the `aiplane.core` ports. Fakes for all are in `fakes.py`.

## Scheduled source sync

**Not running in the shipped worker.** `python -m aiplane.services.worker` registers `GenflowActivities(deps).all()` and `ALL_WORKFLOWS` only. It does not register `SourceSyncWorkflow` or `source_sync_activities`, and nothing creates schedules, so no source is synced unattended. Reason: an unattended sync must run as the user who registered the source, and nothing in the platform can supply that user's token. The m365 connector uses the on-behalf-of flow, which exchanges the token of a signed-in user, and that incoming token expires in about an hour; a schedule may fire days later. Until a decision provides a durable per-user credential (for example a stored refresh token per user, which needs a writable secret store and a consent flow), this module is a library: a host can start a sync from a request that carries a fresh user token, but the worker will not do it on a timer.

`source_sync.py`: one Temporal Schedule per source starts `SourceSyncWorkflow` (queue `aiplane-ingest`), which calls the `SourceSyncer` port once through the `sync_source` activity (heartbeats, 45 min, 3 attempts, `SyncRefused` is never retried) and publishes `completed` or `failed` through `publish_progress`. The result carries a `SyncOutcome` (counts by item status, `cursor_stored`, `frozen`, `failed`, `warnings`). The cursor rule lives in `SourceService`: a sync with any failed item leaves the stored cursor unchanged.

- Identity: the port takes no user. `wiring.SourceServiceSyncer` runs the sync as the source's `registered_by` with a token from the host's `user_token_lookup(tenant_id, user_id)`. No token, denied access, a source id that belongs to another tenant, or a source deleted while the sync was starting raise `SyncRefused` (`no_user_token`, `not_authorised`, `source_not_found`) (the run fails with that reason and is not retried); there is no service-account fallback. Failures of single items inside a sync are reported in the outcome, not refused.
- Overlap: `ensure_schedule(client, tenant_id, source_id, interval_s)` creates the schedule `source-sync:<sha256 of the tenant and source ids>` (hashed, because ids are opaque and may contain any separator) with overlap policy `SKIP`, or updates the interval of an existing one. The server appends the tick time to the action's workflow id, so overlap is prevented by the schedule policy, not by the id: run a manual sync with `ScheduleHandle.trigger()`, never a bare `start_workflow`.
- Frozen sources: `remove_schedule(...)` deletes the schedule (freezing is permanent, so a paused schedule would only linger). A tick that fires before removal completes as a no-op with `outcome.frozen`.
- Worker setup (a host that has solved the token problem): register `SourceSyncWorkflow` and `source_sync_activities(syncer)` on the ingest queue next to `GenflowActivities(deps).all()`. The type is not in `JOB_ROUTES` because it is started by a schedule, not by the job API.
- Not verified: determinism, the Schedule calls and the server-side id suffix on a real Temporal server (one integration test skips without one).

## Not verified

- No Temporal server could be started here (the test-server download is blocked), so `test_workflows_temporal.py` is skipped. Workflow orchestration is tested in-process through a shim (`tests/genflow/shim.py`) that runs real workflow code with real activities. Determinism, history replay, real retry timing, child workflow IDs and signal handling on a real server are untested. Workflow imports are verified inside the Temporal sandbox.
- `PostgresActivityCache` is tested for SQL text and parameters only; the real-database test needs `AIPLANE_TEST_PG_DSN`.
- `main()` and the API against a real Temporal client are untested; the API tests use a fake client.
- Retrieval and ingestion are fakes; the adapter to the retrieval engine's `Ingestor` and `Retriever` is not written.
