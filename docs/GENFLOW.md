# genflow: durable generation workflows

Every long AI task is a Temporal workflow whose steps are recorded activities. A crash resumes at the failed step, a finished model call is never repeated, one failed item never fails the job, progress is published as events, and the caller gets a job id at once.

## Workflows

There are four recipes plus pack ingest. A job type is an artifact type name that has an entry in `recipe_config`; the artifact type's `recipe` picks the workflow and the entry (`genflow/recipes.py`, `RecipeSpec`) says what it runs. A new output needs configuration only.

| Recipe | Workflow | What it does |
|---|---|---|
| (job type `pack_ingest`) | `PackIngestWorkflow` (ingest queue) | per document, in parallel: `fetch_and_parse` (parse queue) then `index_document` (heartbeats) |
| `extract_or_generate` | `ExtractOrGenerateWorkflow` | parse; if `extractor` finds a structure, `artifact_from_structure` (no model call), else optionally summarise sections then `generate_artifact`; `source` is `extracted` or `generated` |
| `map_reduce` | `MapReduceWorkflow` | parse, optionally summarise, persona x item fan-out (bounded, each item isolated; with no `persona_ids` it runs once without a persona, one pass per item), `merge_items` per persona, store, one child `TranslateWorkflow` per language |
| `per_item` | `PerItemWorkflow` | per item in parallel with `retrieval` or `transcript` evidence (retried until `wait_s`), assemble, store as `draft` |
| `translate` | `TranslateWorkflow` | translate and store each artifact |

`RecipeSpec` fields: `queue` (`interactive`, `bulk`, `ingest`), `task` (`{title}` and `{description}` are the item's), `extractor`, `summarise`, `items` (an item source; `request` takes the job's `items`), `evidence`, `items_key`, `text_fields`, `reduce` (`dedupe` by title, or `concat`), `wait_s`. The job API copies the spec into the workflow input, so a body cannot change it.

All workflows expose the query `status() -> JobStatus` and the signal `cancel()` (cooperative: no new items start; running activities finish). `MapReduceWorkflow` also takes `retry_item(item_id)` (item ids are `{persona_id}:{item id or index}`) and stays open for `retry_window_s` (default 900) while failed items exist. Final state is `completed`, `completed_with_gaps` or `failed`; workflows return a result rather than raising. `store_artifact` re-reads the session audience: if the requester (`user_id`) has left it, the result is not stored and the item fails with `requester_not_in_audience` (the job ends `failed`, event `failed` only); another member leaving changes nothing, and an unreadable audience stores nothing. The check starts at the `t59-requester-at-store` patch.

Defaults live in `policies.py`: model activities 5 min start-to-close, 6 attempts, backoff 2.0; non-retryable types listed there.

## Parse queue and tenant fairness

`fetch_and_parse` always runs on `aiplane-parse` (`policies.parse_opts`), whatever queue the job is on. The queue is in `ALL_QUEUES` but not in `QUEUES`, so no recipe can choose it, and a parse waits for a `parse` or `all` worker without a time limit, so that a backlog never fails documents for good; the chart refuses to render other workers without `worker-parse`, and operators must alert on `aiplane-parse` having no pollers or a growing backlog. The `parse` pool runs at most `AIPLANE_PARSE_SLOTS` activities at once and lets one finish for `AIPLANE_PARSE_TIMEOUT_S + 20` seconds after SIGTERM.

Jobs and source-sync schedules start with `policies.tenant_priority(tenant_id, queue)`: `fairness_key=sha256(tenant_id)[:32]` and `priority_key` 2 for the interactive queue, 3 otherwise (lower runs first). Activities and child workflows inherit both, so the `TranslateWorkflow` children of an interactive `map_reduce` job keep priority 2 on the bulk queue. **A host that starts these workflows itself must pass `priority=tenant_priority(tenant_id, task_queue)`**, or its work gets no tenant key. Fairness takes effect only where the server enables `matching.enableFairness` (see `deploy/README.md`, "Temporal server"); it is soft, not a per-tenant cap (the cap is below). Changing the queue changes workflow histories, so recreate the dev Temporal namespace.

## Tenant job cap

One tenant runs at most `AIPLANE_TENANT_JOB_CAP` (default 4) top-level bulk and ingest jobs at once: bulk recipes, `pack_ingest` and source sync. The rest are not rejected: `status().state` is `queued` until a slot is free, then `running`, in order of arrival. Interactive-queue jobs and child workflows are never counted.

A slot is held for as long as the job's workflow shows as running: also while it is paused, while its workflow task keeps failing (a code bug), and while it waits up to `wait_s` for evidence. Bulk and ingest share the one cap, so minutes jobs waiting for a transcript also delay that tenant's `pack_ingest` and source sync.

A job takes a slot with `acquire_job_slot` before any other activity (table `ai_job_slots`) and releases it when it ends, fails or is cancelled. While the tenant is full the activity is retried every 30 s without limit, which adds nothing to the history. A holder that was terminated or timed out is found when the job at the head of the queue describes the holders; a waiter not seen for 120 s (also: no worker was free to run its retry) loses its place in the queue. `map_reduce` releases while it waits for `retry_item` and queues again to retry. A `per_item` job on the bulk queue keeps its slot while it waits for its evidence (up to `wait_s`).

The cap is read by the worker that runs the activity, so give every worker the same value. A host that builds `GenflowDeps` itself must pass `slots` (a `JobSlotStore`: `PostgresJobSlotStore` in production) and may set `tenant_job_cap`. A host that starts these workflows itself is capped by their task queue too, and passes `priority=tenant_priority(tenant_id: str, queue: str) -> temporalio.common.Priority` as above.

## Correlation id

The HTTP APIs take an optional `X-Correlation-Id` header (`^[A-Za-z0-9._:-]{1,128}$`, else 422; never generated or rewritten). It goes into the workflow input, every `JobEvent`, activity logs and connector `AuditRecord`s (by `genflow/correlation.py`), and a chat turn's `JobRequest`. A job with a session builds for its audience: `resolve_audience` runs first, `readable_doc_ids` filters the requested documents before they are parsed, and `store_artifact` checks the audience again. Its artifact ids carry the audience key; a job without a session reads as the requester and its merged or assembled ids carry the user id.

## Domain packs

`AIPLANE_PACKS` lists modules that every service imports. A pack exposes `CONFIG_PATH` (artifact types, `recipe_config`, prompts, personas; merged, duplicate names stop start-up) and optionally `STRUCTURE_EXTRACTORS` and `ITEM_SOURCES` by name (ports in `genflow/ports.py`). Workers refuse to start on a recipe naming an unknown one. Evidence sources are a closed set. The reference pack is `aiplane_packs/meetings`; `aiplane` never imports a pack.

## Idempotency rule

Every model-calling activity goes through `modelcall.structured_call`, which builds the prompt first, then checks `ActivityCache` with

    key = content_hash(tenant_id, artifact_type.name, prompt_version, model_name, persona_id, language, hash(prompt messages))

A hit returns the stored result with no model call. Because the hash covers the exact prompt text, changing one section, the persona prompt, the prompt version or the model changes only the affected keys. Artifact ids are deterministic, so `ResultSink.store` must upsert by `artifact_id` (it is at-least-once). `fetch_and_parse` is cached on the document bytes, so unchanged documents are not re-parsed.

Other rules: one repair attempt on schema failure, then a non-retryable error; `RateLimited` becomes a retryable error carrying `retry_after`; citations are verified against the passages the model actually saw, invalid ids are dropped, and listed items left with no valid citation are discarded and counted in `uncited_dropped`. Transcript evidence drops `source == "excluded"` segments first, uses only `pass_ == "corrected"` and cites transcript segments (`Citation.external_source = "transcript"`, `block_id` = segment id); `per_item` artifacts are always `draft`.

Large data stays out of Temporal payloads: trees go to `TreeStore`, section summaries to `ActivityCache`; workflows pass ids and cache keys.

## Events

`fetch_and_parse` publishes `pack.outlined` on `ai.{tenant}.job.{job}.outlined`; `publish_progress` publishes `progress`, `completed`, `failed` on `job_subject(...)` and calls `NotificationSink.notify` for the last two. Workflow ids contain `:`, which subjects forbid, so `{job}` is `policies.event_job_id(workflow_id)`; the API returns it as `events_job_id`.

## Job API

`create_app(client, token_verifier, config, sessions, on_job_created=None)`: `POST /v1/jobs` (202; workflow id `{tenant}:{type}:{idempotency_key}`, so a repeated key returns the same job), `GET /v1/jobs/{id}`, `POST /v1/jobs/{id}/cancel`, `POST /v1/jobs/{id}/retry-item`. Tenant and user come from the verified identity. `on_job_created(identity, workflow_id, start)` runs after every accepted start, repeats included; the service layer uses it to record who asked, because events carry no user, and `start` (the run's token from the workflow memo, `str` or `None`) drops watchers left by an earlier job of the same id when it changes; `None` drops nothing. Events emitted between workflow start and the hook can still reach the old set on a reused id. A job without a session needs a non-empty user id. Isolation: the id must start with the caller's tenant prefix and the workflow's own status must name the same tenant, else 404. A job with a session records it in the workflow memo; only members of that session (`sessions`, a `SessionAudience`) may start, read, cancel or retry it.

## Running a worker

Workers are started by the service layer, which builds the real adapters from the environment (see `docs/DECISIONS.md`, "Service composition and configuration"):

    python -m aiplane.services.worker interactive   # or bulk, ingest, parse, all

`aiplane.genflow.worker` offers `build_workers(client, deps, queues, max_concurrent_activities=None, graceful_shutdown_timeout=timedelta(0))` and `run_worker(...)` for a host that composes its own deps. Temporal's own default for the graceful shutdown timeout is zero, which cancels running activities the moment the worker is told to stop; the service layer therefore passes a per-pool value (`AIPLANE_WORKER_GRACEFUL_SHUTDOWN_INTERACTIVE_S` 100, `..._BULK_S` 570, `..._INGEST_S` 570; `parse` uses `AIPLANE_PARSE_TIMEOUT_S + 20`; the `all` pool takes the longest), chosen just under the chart's 120 s and 600 s termination grace periods. A host composing its own workers must set it too. The client must use `temporalio.contrib.pydantic.pydantic_data_converter`. Run separate processes per queue to scale them independently. A profile's `connector_tools` applies to personal jobs only (session artifacts run no tool search) and searches only shared organisation connections (`docs/CONNECTORS.md`, "Connectors in artifact generation"); a host that composes its own deps must build `GenflowDeps.tools` on `harness.generation_view()`. Host tools (the `tool_provider` host port) are used in chat only, never in generation. The job API is served by `python -m aiplane.services.job_api`.

Ports to implement for a host: `Ingestor` (the retrieval engine's parser and indexer), `ActivityCache` (`PostgresActivityCache` provided; table `ai_activity_cache`), `TreeStore`, `TranscriptSource`, plus the `aiplane.core` ports. Fakes for all are in `fakes.py`.

## Scheduled source sync

**Runs in the shipped worker, not verified end to end.** `python -m aiplane.services.worker ingest` (or `all`) registers `SourceSyncWorkflow` and `source_sync_activities` on the ingest queue when connectors are configured. The sync runs as the tenant's paired app-only connection through `harness.scheduled_view()`, never with a user token. The job API creates the schedule when a source is registered, triggers it for a manual sync and removes it on freeze. The worker maps a source's grants with `NamespacedIdentityMap` (see `docs/HOST-INTEGRATION.md`, Identity).

`source_sync.py`: one Temporal Schedule per source starts `SourceSyncWorkflow` (queue `aiplane-ingest`), which plans the run (`plan_sync`), then for each item stages it (`stage_sync_item`, ingest queue), parses it (`parse_sync_item`, `aiplane-parse` queue) and commits it (`commit_sync_item`), up to `AIPLANE_SOURCE_SYNC_CONCURRENCY` at a time, then finishes (`finish_sync`); it continues as new every 200 items and keeps its job slot. Runs started before T51 replay through the single `sync_source` activity (heartbeats, 45 min, `SyncRefused` is never retried). The run publishes `completed` or `failed` through `publish_progress`. The result carries a `SyncOutcome` (counts by item status, `cursor_stored`, `frozen`, `failed`, `warnings`). The cursor rule lives in `SourceService`: a sync with any failed item leaves the stored cursor unchanged.

- Identity: the sync uses the paired app-only connection, never a user token; a source with assigned access is refused unless a source administrator registered it (`AIPLANE_SOURCE_ADMIN_ROLES`), and it keeps the assigned access. Failures of single items inside a sync are reported in the outcome, not refused.
- Overlap: `ensure_schedule(client, tenant_id, source_id, interval_s)` creates the schedule `source-sync:<sha256 of the tenant and source ids>` (hashed, because ids are opaque and may contain any separator) with overlap policy `SKIP`, or updates the interval of an existing one. The server appends the tick time to the action's workflow id, so overlap is prevented by the schedule policy, not by the id: run a manual sync with `ScheduleHandle.trigger()`, never a bare `start_workflow`.
- Frozen sources: `remove_schedule(...)` deletes the schedule (freezing is permanent, so a paused schedule would only linger). A tick that fires before removal completes as a no-op with `outcome.frozen`.
- Worker setup: done by `services/worker.py` for the ingest pool. The type is not a job route because a schedule starts it, not `POST /v1/jobs`.
- Not verified: determinism, the Schedule calls and the server-side id suffix on a real Temporal server (one integration test skips without one).

## Not verified

- `tests/packs/meetings/test_workflows_temporal.py` passes on the Temporal time-skipping test server (skips without one); nothing has run on a full cluster. Other orchestration is tested in-process through a shim (`tests/genflow/shim.py`). History replay and real retry timing are untested.
- `PostgresActivityCache` is tested for SQL text and parameters only; the real-database test needs `AIPLANE_TEST_PG_DSN`.
- `main()` and the API against a real Temporal client are untested; the API tests use a fake client.
- Retrieval and ingestion are fakes; the adapter to the retrieval engine's `Ingestor` and `Retriever` is not written.
