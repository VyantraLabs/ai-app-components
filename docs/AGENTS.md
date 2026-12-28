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
  No passages -> fixed "The documents do not cover this.", no model call,
  `grounded=False`. Only grounded answers are cached.
  The score threshold lives only in retrieval (`AIPLANE_MIN_RERANK_SCORE`, reranker scores only; a failing reranker is not thresholded).
  When the evidence came from a reranker fallback the answer has `degraded=true` (default false; also in the streamed
  `chat.message` answer), `aiplane.agents.degraded_answers` is counted, and the answer is not cached. Over HTTP the flag rides the `X-Aiplane-Degraded: true` response header of
  `POST /v1/search` (body unchanged); `HttpRetriever` reads it, so remote retrievers report it too.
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
(tenant, session, audience key, hash of facts and topic).

## Publishing and API

`AgentDeps.publish(suffix, type, payload)` is called with the final message, suffix `user`; `payload` carries
`tenant_id`, `session_id` and the asker's `user_id`. `realtime_publish(RealtimePublisher)` sends `user` messages to
that user's own channel and other suffixes to `publish_durable`. A `LiveInsightGenerator` needs `sessions` (the
`SessionContextSource`): it retrieves for the session's whole audience and skips without one
(`docs/HOST-INTEGRATION.md`). `on_token` is called once with the full text.
`POST /v1/chat/turns` returns the whole answer JSON when the turn ends (unchanged by streaming); in
production return 202 and deliver the answer over the asker's user channel, never a session channel.

### Streaming the answer

A host's own `Publish` must send the suffix `user_ephemeral` to the asker alone (`realtime_publish` does: a `chat.{user_id}` channel of the session). Sending it to the session or to a shared channel would show one user's answer text to others.

Accounting: when the gateway sends no usage chunk, `guarded_chat_stream` charges the built prompt's tokens plus 1 token per 4 characters of output. A failure or cancellation after text was handed on refunds only the output reservation not yet used by that text; before any text, all of it. The stream is closed with `aclosing`. `PartialSender.finish` waits at most 2 s for the publisher. The HTTP handler does not cancel a turn when the client disconnects (Starlette cancels only streaming responses), so the turn finishes, publishes its answer and records the conversation.

The `LLMClient` port (a fixed contract) has no streaming method. `GatewayLLMClient.chat_stream(messages, model, *,
max_tokens, headers)` is an async generator beside it: it asks the gateway for `stream: true` (OpenAI SSE, with
`stream_options.include_usage`), yields text deltas, and yields one `Usage` last (the gateway's usage chunk, or an
estimate of 1 token per 4 characters when it sends none). `FakeLLM.chat_stream` does the same for tests. Failures:
429, 4xx and transport errors before the first byte map as in `chat`; a gateway `error` event, a malformed event,
a dropped connection after text, or an end without `[DONE]` raise `NonRetryable` (the text so far is not returned and
the error text holds no body or credential).

`ModelCaller.call(..., on_delta=...)` is the only entry: it builds the prompt with `ContextBuilder`, then calls
`limiter.guarded_chat_stream`, which reserves, refunds and settles exactly as `guarded_chat` does (a failure refunds the
output reservation; the streamed usage settles the rest and goes to `SessionBudget`). A client without `chat_stream`,
or a call with `response_schema`, takes the whole-answer path (`on_delta` gets the whole text once). Genflow jobs and
every other caller are unchanged.

The chat answer call passes `on_delta`, and when `AgentDeps.publish` is set and the turn has a `session_id` and a user,
the runtime publishes `chat.partial` messages (ephemeral, no history) to the asker only: channel
`ephemeral:{tenant}.session.{session}.{suffix}` with suffix `chat.{user_id}` (hashed by `core.events`, as any id
with a dot; `RealtimeTokenIssuer` offers it to that session member alone). Payload: `tenant_id`, `session_id`,
`conversation_id`, `user_id`, `turn_id`, `seq` (from 0, one per message, gap free), `text` (a delta), `done`. The last
message has `done: true` and empty `text`; `failed: true` too when the model call failed, and the client must drop
that turn's text. The final `chat.message` (durable user channel) carries the same `turn_id` and is the answer of
record. A cache hit, a non-model route and a turn without a session send no partials. Clients order by `seq`
and drop repeats.

`AgentDeps.partial_interval_s` (setting `AIPLANE_CHAT_PARTIAL_INTERVAL_S`, default 0.05; 0 sends every delta) batches
deltas to at most one publish per interval; the first delta always goes at once. One task per turn publishes in order,
so a slow Centrifugo never slows the model stream. After the first failed publish the rest of the turn's partials are
dropped and the turn goes on (the log line has the exception class only). Membership is rechecked before the first
partial and every 2 s: a member removed mid-turn stops receiving text within that time (the final answer is still
refused as before).

## Not done

- An opt-in streaming HTTP mode of `POST /v1/chat/turns` (partials go over the real-time channel only).
- Persistent `SessionContextSource` implementations: host adapters.
