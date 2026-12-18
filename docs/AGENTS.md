# Agents: chat turns, personas, live insights

Plain pipeline over `aiplane.core` ports. No agent framework. Depends on `LLMClient`, `Retriever`,
`PrincipalResolver`, `ToolProvider` and two small ports defined here (`ConversationStore`, `MeetingStateSource`).

## Call budget of a turn

Common case: at most 2 model calls. One small-tier routing call (skipped when rules decide), one answer call.
Extra: one summary call, only when the unsummarised conversation exceeds `recent_token_threshold`.

## Routing (`Router`)

1. Regex rules (zero calls): "regenerate/rebuild/refresh ... insights/minutes/agenda/summary" -> `long_task`;
   "what slide", "which agenda item", "who is presenting" -> `meeting_state`.
2. UI-supplied `scope` -> `documents`. A `persona_id` -> `documents`, unless that persona lists `allowed_tools`
   (then the model chooses between documents and external).
3. Otherwise one small-tier call with schema `{route, reason}`. An unusable answer falls back to `documents`.

## Routes

- documents: retrieval with the caller's tenant and user, evidence (priority 2), meeting state (3, `truncate_head`),
  conversation (4). Answer cites `[E#]`; ids are verified, invalid ones are dropped from `citations` and the text.
  No passages or best score below `min_evidence_score` -> fixed "The documents do not cover this.", no model call,
  `grounded=False`. Only grounded answers are cached.
- external: tools from `ToolProvider.tools(identity)`, filtered by persona `allowed_tools` (no persona: all tools the
  provider returns), run in parallel, each under `asyncio.wait_for(tool.timeout_s)`. Failures are listed in
  `tool_errors`; results become evidence with `external_source` set.
- meeting_state: template answer from `MeetingStateSource`, zero calls.
- long_task: `ChatAnswer.job_request` for the host to submit; idempotency key is derived from tenant, session,
  artifact, conversation and turn count, so a retried turn does not submit twice.

## Cache

Key = hash(tenant, persona, normalised question, scope, sorted principals). Different access never shares an answer.
TTL default 120s, so answers built on a changing live transcript go stale quickly by design.

## Budget and live insights

`SessionBudget(session_token_limit)`: `degradation()` returns `normal`, `pause_insights` (80%) or
`pause_interim_translation` (90%). Chat and transcription are never paused here.
`LiveInsightTrigger` fires on a slide or agenda-item change, or a topic shift (cosine between consecutive
non-overlapping windows of N final segments below a threshold), gated by debounce, one-in-flight (call
`finished()`, which `LiveInsightGenerator.run` does) and budget; assistant segments are ignored. An item change that
is only debounced is kept pending and fires on the next feed. One embedding per window, at most one per batch.
`LiveInsightGenerator`: one retrieval scoped to the agenda item, one small-tier call, cache by
(tenant, session, agenda item, topic hash). Web search only when `LiveContext.web_search` is true.

## Publishing and API

`AgentDeps.publish(suffix, type, payload)` is called with the final message; `payload` carries `tenant_id` and
`session_id`. `realtime_publish(RealtimePublisher)` adapts it to `publish_durable`. The port has no streaming, so
`on_token` is called once with the full text. `POST /v1/chat/turns` returns the answer JSON in the response; in
production return 202 and deliver the answer over the realtime channel `chat` (and tokens over an ephemeral channel).

## Not done

- Token-level streaming (needs a streaming method on `LLMClient`).
- Persistent `ConversationStore` and `MeetingStateSource` implementations: host adapters.
