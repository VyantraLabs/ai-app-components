# Agents: chat turns, personas, live insights

Plain pipeline over `aiplane.core` ports. No agent framework. Depends on `LLMClient`, `Retriever`,
`PrincipalResolver`, `ToolProvider` and two small ports defined here (`ConversationStore`, `SessionContextSource`).

`SessionContextSource.current(tenant_id, session_id)` returns `SessionContext(facts: dict[str, str], recent_text)`.
The host supplies it through the optional `session_context` plugin entry of the host-ports spec (a pack provides the
adapter). `PlatformConfig.agents` holds everything application-specific: `context_patterns`, `regenerate`
(word pattern -> job type), `fact_answers` and `live_insight` (`job_type`, `items_key`, `title_fact`,
`trigger_facts`). It is validated at load; without it no such rule exists.

## Call budget of a turn

Common case: at most 2 model calls. One small-tier routing call (skipped when rules decide), one answer call.
Extra: one summary call, only when the unsummarised conversation exceeds `recent_token_threshold`.

## Routing (`Router`)

1. Regex rules (zero calls): a regenerate verb followed by a word in `agents.regenerate` -> `long_task`;
   a match of `agents.context_patterns` -> `session_context`.
2. UI-supplied `scope` -> `documents`. A `persona_id` -> `documents`, unless that persona lists `allowed_tools`
   (then the model chooses between documents and external).
3. Otherwise one small-tier call with schema `{route, reason}`. An unusable answer falls back to `documents`.

## Routes

- documents: retrieval with the caller's tenant and user, evidence (priority 2), session context (3, `truncate_head`),
  conversation (4). Answer cites `[E#]`; ids are verified, invalid ones are dropped from `citations` and the text.
  No passages or best score below `min_evidence_score` -> fixed "The documents do not cover this.", no model call,
  `grounded=False`. Only grounded answers are cached.
  The services set the threshold to 0 when no `reranker_url` is configured, so an off-topic question costs a model call.
- external: tools from `ToolProvider.tools(identity)`, filtered by persona `allowed_tools` (no persona: all tools the
  provider returns), run in parallel, each under `asyncio.wait_for(tool.timeout_s)`. Failures are listed in
  `tool_errors`; results become evidence with `external_source` set.
- session_context: `agents.fact_answers` templates over the current facts, zero calls.
- long_task: `ChatAnswer.job_request` for the host to submit; idempotency key is derived from tenant, session,
  artifact, conversation and turn count (and the user, without a session), so a retried turn does not submit twice.

## Cache

Key = hash(tenant, user, session, conversation, persona, normalised question, scope, sorted principals). An answer is
only served again to the same user in the same conversation and session: its prompt held that history and those facts,
and equal principals do not mean equal access (`verify_at_query`).
TTL default 120s, so answers built on a changing live transcript go stale quickly by design.

## Budget and live insights

`SessionBudget(session_token_limit)`: `degradation()` returns `normal`, `pause_insights` (80%) or
`pause_interim_translation` (90%). Chat and transcription are never paused here.
`LiveInsightTrigger.on_context_change(tenant, session, facts)` fires (`context_change`) when a trigger fact changes,
or on a `topic_shift` (cosine between consecutive
non-overlapping windows of N final segments below a threshold), gated by debounce, one-in-flight (call
`finished()`, which `LiveInsightGenerator.run` does) and budget; excluded segments are ignored. A context change that
is only debounced is kept pending and fires on the next feed. One embedding per window, at most one per batch.
`LiveInsightGenerator`: one retrieval for the current topic, one small-tier call, cache by
(tenant, session, facts, topic hash). Web search only when `LiveContext.web_search` is true.

## Publishing and API

`AgentDeps.publish(suffix, type, payload)` is called with the final message, suffix `user`; `payload` carries
`tenant_id`, `session_id` and the asker's `user_id`. `realtime_publish(RealtimePublisher)` sends `user` messages to
that user's own channel and other suffixes to `publish_durable`. A `LiveInsightGenerator` needs `sessions` (the
`SessionContextSource`): it retrieves for the session's whole audience and skips without one
(`docs/HOST-INTEGRATION.md`). The port has no streaming, so
`on_token` is called once with the full text. `POST /v1/chat/turns` returns the answer JSON in the response; in
production return 202 and deliver the answer over the asker's user channel, never a session channel.

## Not done

- Token-level streaming (needs a streaming method on `LLMClient`).
- Persistent `SessionContextSource` implementations: host adapters.
