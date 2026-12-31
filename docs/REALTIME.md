# Realtime: Centrifugo plus `aiplane.realtime`

We adopt Centrifugo (Redis engine; it works with Redis or Valkey) instead of writing a WebSocket gateway. Clients connect to
Centrifugo. Our services publish through its server HTTP API. Clients never publish.

## Channels and delivery classes

Names come from `aiplane.core.events`: `{namespace}:{tenant}.session.{session}[.{suffix}]` for sessions and `durable:{tenant}.user.{user}` for users. A fixed type segment (`session`, `user`) follows the tenant, so a user channel and a session channel never collide. Bus subjects carry the same kind of segment: `ai.{tenant}.job|session|audit.…`.

| class | namespace | history / recovery | used for |
|---|---|---|---|
| durable | `durable` | history 2000 messages, 12h, recovery and positioning forced | session updates named by the pack's role suffixes (the meetings pack uses transcript, slides, insights), per-user chat answers and job notifications (`durable:{tenant}.user.{user}`) |
| ephemeral | `ephemeral` | none | interim captions, presence, chat tokens (`chat.partial`, below) |

Neither namespace allows client publish, and neither allows subscribing without a token
(`allow_subscribe_for_client` is false). The only way into a channel is a subscription JWT from
`RealtimeTokenIssuer.subscription_token`, which checks the channel against the identity's tenant and
the `ChannelPolicy` (role -> suffixes). There is no built-in map, so a role gets no session channel until one is
configured: build the policy as `ChannelPolicy(role_suffixes=config.realtime.role_suffixes)` from the platform
configuration (a domain pack supplies `realtime.role_suffixes`).

Two types take back excluded speech (see `docs/SPEECH.md`), and clients must honour both:

- `segment.retracted` (durable, transcript suffix): remove the segment with this `segment_id`; `text` is empty.
- `caption.retracted` (ephemeral, `captions`): `{start_ms, end_ms}`; remove interim captions overlapping the range.
  `end_ms` null means everything after `start_ms`.
- A `segment` can arrive after its `segment.retracted`: once retracted, keep that `segment_id` removed.
  Ephemeral messages are not recovered, so also drop stale interim captions on reconnect.

## Chat partials

While the model streams a chat answer, chat-api publishes `chat.partial` messages to the asker's own ephemeral channel,
`channel("ephemeral", tenant, session, "chat.<user_id>")` (the suffix has a dot, so it is hashed like any such id). It is
in `allowed_channels` for that session's members only; another member or tenant cannot subscribe. Payload:
`{tenant_id, session_id, conversation_id, user_id, turn_id, seq, text, done}` (+ `failed: true` on a failed turn).
`seq` counts from 0 per turn with no gaps; `text` is a delta (several tokens when batched, `AIPLANE_CHAT_PARTIAL_INTERVAL_S`,
default 50 ms); the last message has `done: true`. Client rules: join the deltas of one `turn_id` in `seq` order and drop a
repeated `seq`; on `failed` discard the turn's text; the durable `chat.message` (same `turn_id`) is the answer of record and
replaces what was shown. `done` is sent when the model stream ends, before the end-of-turn membership check and the durable publish: a `done` that is not followed by a `chat.message` means the answer was withheld (a member removed mid-turn) or the turn failed afterwards, so treat the shown text as unconfirmed. Ephemeral messages are not recovered: after a reconnect wait for `chat.message`. See `docs/AGENTS.md`.

## Library

- `RealtimeTokenIssuer(secret, ttl_s=900, clock, policy, sessions=...)`: `connection_token(identity)` (HS256, `sub`, `iat`, `exp`),
  `await allowed_channels(identity, session_id)`, `await subscription_token(identity, channel, session_id=None)`
  (claims `sub`, `channel`, `iat`, `exp`; `PermissionError` outside tenant, policy or session membership). The host's login or
  host's session-join endpoint calls these and returns tokens plus the channel list. Every id in a channel name or bus subject goes through `core.events`: an id of 1 to 78 printable ASCII characters without `. : * > #` that does not start with `~` is kept; any other becomes `~` plus 32 base32 characters of its SHA-256 (one-way; an empty id raises `ValueError`). `sub` stays the raw user id; the `channel` claim equals `user_channel`/`channel`. Hosts and clients never build names by hand.
- `RealtimePublisher(api_url, api_key, transport=None)`: `publish`, `publish_durable`, `publish_ephemeral`,
  `notify_user`. Each publish wraps the payload in an `Envelope`, sends `POST {api_url}/api/publish` with the
  `X-API-Key` header and a per-call `idempotency_key` reused on retries. Retries (3 attempts, 0.2s then 0.4s backoff,
  injectable `sleep`) on HTTP 5xx, transport errors and Centrifugo "temporary" errors. Centrifugo answers API errors
  with HTTP 200 and an `error` object, which the client checks. Other failures raise `PublishError`.
  Note: Centrifugo's idempotency window is 5 minutes and is ignored by its NATS broker (we use Redis or Valkey).
- `BusToRealtimeBridge(bus_subscribe, publisher, user_lookup)`: subscribes to bus subjects, turns `JobEvent`s on
  `ai.{tenant}.job.{id}.{kind}` into `job.{kind}` messages on each user's channel. genflow only publishes to the bus.
- `InMemoryPublisher`: records `Envelope`s in `.messages` for tests.

## Removing a member: how long they keep a channel

The host owns membership. When it removes a member it calls `await issuer.revoke_member(publisher, tenant_id, session_id, user_id)`:
Centrifugo's server `unsubscribe` is sent for that user on every session channel any role in the policy can grant, plus the
user's `chat.<user_id>` channel (their own `durable:{tenant}.user.{user}` channel stays). Each call retries like a publish; every
channel is tried, then the first failure is raised, so the host must retry the revoke (it is idempotent) and not treat a raise as
done. Audit event `realtime.member_revoked` (its `user_id` is the removed member, not the caller; outcome `error` when any channel failed). An empty `user_id` raises `ValueError`.

- Before: a removed member kept receiving events until their subscription token expired (`ttl_s`, 900 s) or the connection dropped.
- After: a stock client is unsubscribed at once (the API sends code 2000, which the Centrifugo SDKs do not resubscribe from). A client
  that resubscribes by hand with the token it already holds can do so until that token expires: **bound `ttl_s` (900 s default)**;
  lower `ttl_s` to shrink it. Token refresh re-checks membership and fails closed (`PermissionError` when not a member; an audience
  outage raises and no token is signed), so no new token is issued after removal. Two gaps, both bounded by `ttl_s`: a suffix removed from the policy since the grant is never unsubscribed (refresh refuses it), and a subscribe already in flight with a pre-held token when the unsubscribe lands can still succeed. If `revoke_member` fails and is never retried, the
  bound is the same `ttl_s` as before. Revoking an in-flight token needs Centrifugo PRO (`invalidate_user_tokens`); not used.

## Client rules

1. Connect with the connection JWT; refresh before `exp` (the SDK's `getToken` callback). Subscribe with a subscription
   token per channel (`getToken` on the subscription).
2. Reconnect with exponential backoff and jitter (the Centrifugo SDKs do this by default; keep it on).
3. Recovery by stream offset is automatic in Centrifugo SDKs for `durable` channels. When a subscribed event reports
   `recovered: false` (history expired or too many missed messages), the client MUST refetch state from the host API
   (the session state the host serves) and then continue from live messages. Ephemeral channels are never recovered.
4. De-duplicate by `segment_id` / message id: the same item can arrive from recovery and from the refetch.
5. Never publish from the client. Client commands: client -> host API (authorised, validated) -> host publishes
   to `durable:{tenant}.session.{session}.{suffix}` -> all clients, including the sender, update from the published event.

## Transcript

`GET /v1/sessions/{session_id}/transcript` on the job API returns `{"segments": [...]}`: the live, primary
segments no saved span covers, as `Segment` JSON (`pass` by alias), unpaged. It needs a bearer token; the tenant
comes from the token. Answers: 401 no or bad token; 403 `not_a_session_member`, or 403 when the caller's roles give
no `transcript` channel under the role policy; 503 the membership check failed (try again). It is mounted only
when PostgreSQL is configured.

Client steps:

1. Subscribe to the transcript channel first, then fetch the transcript.
2. Apply live messages on top of the fetched list, de-duplicating by `segment_id`.
3. Once a `segment_id` is retracted, keep it removed, even if a `segment` for it arrives later.
4. On `segment.retracted`, remove the segment locally; do not refetch.
5. After a recall the host clears the channel history, so a reconnecting client usually gets `recovered: false`:
   refetch the transcript.
6. Final segments arrive about 2 s after they are spoken (the hold). Interim captions are not held.
7. A refetch inside that 2 s hold can show a segment that is retracted a moment later (see step 3).
8. The endpoint returns the whole live transcript, unpaged.

Server side: `RealtimePublisher.history_remove(channel)` calls Centrifugo's `history_remove` (one field,
`channel`; the stream position is kept, so offsets do not restart) and `clear_history(tenant_id, session_id, suffix)`
does it for a session's durable channel. Any JetStream stream a deployment adds over `ai.*.session.*.transcript` must
have `max_age` 600 s or less, so a retracted segment does not outlive the recall; aiplane creates none, and the bridge
refuses to start when one is longer (see Delivery guarantees).

## Delivery guarantees (`events.durability`)

- `jetstream` (default): the final job events (`completed`, `failed`) are kept in the JetStream stream `AIPLANE_DURABLE_EVENTS` (1 h, 512 MiB, file storage) and delivered by a durable consumer, so they are **at-least-once within 1 hour**: a bridge that is down for less than that loses none. The bridge acks after Centrifugo accepted every watcher's publish; a redelivery carries the same idempotency key (SHA-256 of `event_id|user_id`), and the client body carries `event_id`: **clients drop a repeat by `event_id`**.
- **Order: clients apply latest-wins by `seq`.** Every job event carries `seq` (integer >= 1, optional on the wire: an event from an older worker has none): a counter per job, kept in the job's workflow state and increased with each event the workflow publishes (`progress`, then `completed` or `failed`), so it is strictly increasing across kinds, independent per job and tenant, needs no cache (a cache restart cannot reset it), and an activity retry that republishes an event carries the same `seq`. Delivery order is **not** guaranteed: progress travels on core NATS, final events through the stream, and replicas share one queue group, so events of one job can reach the user out of order (seen on the local cluster: 2, 1, 3). Nothing is lost or duplicated by that. The client keeps, per `job_id`, the highest `seq` applied and **drops an event whose `seq` is lower** (and a repeat by `event_id`); an event without `seq` is applied as it arrives. The final state of a job is the event with the highest `seq`. A job id reused after Temporal's retention starts again at 1 (a new run): clear the job's applied `seq` when a new run is submitted. Snippet: `if (ev.seq != null && ev.seq <= applied[ev.job_id]) return; applied[ev.job_id] = ev.seq ?? applied[ev.job_id];`.
- The history of the user's durable channel lives in Centrifugo's engine (Redis or Valkey: it must persist; if it is lost the client is told `recovered: false` and refetches). The "who asked" record (`aiplane:jobwatch:...`, 7 days) is written to the cache **and**, when `AIPLANE_PG_URL` is set on the job API and the bridge, to the table `ai_job_watch` (`tenant_id` on every row, row-level security, created by `migrate`, role `aiplane_bridge` reads it). The bridge reads the cache first and falls back to the table, in the event's own tenant, when the cache has no record. PostgreSQL is needed for this on both sides: `components.job-api.database=true` (the job API writes the table) and `components.bridge.database=true` (the bridge reads it and reports `pg` in `/readyz`; Secret `aiplane-bridge-db`, role `aiplane_bridge`). Both default to off in the chart, so shape C works without PostgreSQL. Without PostgreSQL the record lives in the cache only, and a cache restart that loses it drops the job's events (the user is no longer known).
- Session subjects, audit events and job progress stay **at-most-once** (core NATS). No stream is created over them, and the bridge refuses to start when another stream keeps `ai.*.session.>` longer than 600 s (excluded speech must not outlive a recall).
- `core`: everything is core NATS, an event published while the bridge is down is lost. Choose it when that loss is accepted.
- NATS must run with JetStream (`-js`) and its store (`-sd <dir>`, or `store_dir`) on a persistent volume for the stream to outlive a NATS restart. Without one a replaced NATS pod starts empty: the final events not yet delivered are lost (the bridge recreates the stream and consumer, so delivery resumes, but only for new events). The Helm chart does not ship NATS (`deploy/README.md`, "Dependencies are not installed by the chart"), so the volume is part of your NATS install: a StatefulSet with a `volumeClaimTemplate` mounted at the store directory, or the NATS Helm chart with `config.jetstream.fileStore.pvc`. The local kind NATS (`deploy/local/deps/nats.yaml`) and the compose NATS do this (1 GiB claim, named volume `natsdata`). The stream is file storage with a single replica: a lost volume still loses the undelivered events.
- The bridge logs the mode at start and `/readyz` reports `events_durability`; certification declares it (`options.events_durability`) and states it in the report.

## Envoy route notes

- Allow the WebSocket upgrade on the Centrifugo route (`upgrade_configs: [{upgrade_type: websocket}]`).
- Raise or disable the route and stream idle timeout for that route (long-lived connections); Centrifugo pings
  clients, so idle connections stay alive.
- Cluster policy `LEAST_REQUEST`. No sticky sessions: with the Redis engine any Centrifugo node can serve any client,
  and recovery works across nodes.
- Keep the server API (`/api`) and admin off the public listener; only the host services reach it.

## Configuration and secrets

`deploy/compose/centrifugo/config.json` holds no secrets. Set by environment (Centrifugo reads
`CENTRIFUGO_<OPTION_PATH>`): `CENTRIFUGO_CLIENT_TOKEN_HMAC_SECRET_KEY` (must equal the issuer's `secret`, so also at least 32 bytes: the issuer refuses a shorter one; Centrifugo itself accepts any length),
`CENTRIFUGO_HTTP_API_KEY` (must equal the publisher's `api_key`), `CENTRIFUGO_ENGINE_REDIS_ADDRESS`.
History size (2000) and TTL (12h) are starting points: size them from your messages per second and the longest
outage you want recovery to cover.

## Sources used (read 2026-12-16/17, v6 documentation)

- https://centrifugal.dev/docs/server/configuration (JSON config, `client.token.hmac_secret_key`, `http_api.key`, env naming, `channel.namespaces`)
- https://centrifugal.dev/docs/server/channels (`history_size`, `history_ttl`, `force_recovery`, `force_positioning`, `allow_*` options)
- https://centrifugal.dev/docs/server/engines (`engine.type`, `engine.redis.address`)
- https://centrifugal.dev/docs/server/server_api (`POST /api/publish`, `X-API-Key`, `idempotency_key`, errors with HTTP 200)
- https://centrifugal.dev/docs/server/server_api (`history_remove`: one field, `channel`; stream position is kept)
- https://centrifugal.dev/docs/server/authentication (connection JWT claims)
- https://centrifugal.dev/docs/server/channel_token_auth (subscription JWT claims `sub`, `channel`, `exp`)
- https://centrifugal.dev/docs/server/channel_permissions (subscription authorisation order)
- https://centrifugal.dev/docs/getting-started/installation (`centrifugo/centrifugo:v6` image)
- https://hub.docker.com/r/temporalio/temporal (`server start-dev`)

## Unverified

- Centrifugo's `checkconfig` passes, and `tests/deploy/test_compose_stack.py` runs against the compose stack's
  Centrifugo (v6.10.6). The file skips when nothing answers on `localhost:8000`, so a run without it proves nothing.
- Observed, not inferred: a subscribe without a token is refused (code 103), and so is a connect without a connection
  token. A subscribe with a token for another channel closes the connection (code 3500), not just the subscribe.
  A durable channel recovers what was published while a client was disconnected.
- Only the Centrifugo server was exercised. Browser and other client SDKs were not run.
- `force_positioning` is set with history on; confirm it suits your clients.
- Compose: Redis, Valkey, Temporal, Centrifugo and NATS are pinned by tag, MinIO by Chainguard digest, PostgreSQL stays on
  `pgvector/pgvector:pg16`. The NATS `-js`/`-m` flags come from general knowledge, not a doc page read here; the
  stack run exercises them.
- `history_remove`: the HTTP path `/api/history_remove` was inferred from the API pattern of `/api/publish`, not
  read from a doc page. `test_history_remove_empties_a_durable_channels_history` in `tests/deploy/test_compose_stack.py`
  confirms it and skips without Centrifugo; it has not run.
- The transcript route against a real PostgreSQL through `build_app` and the job API's `aiplane_job` role was not
  run end to end; the route tests use the in-memory store, and the grant test only checks the role's privileges.
- The JetStream `max_age` rule is checked by the bridge at start-up (fake and a real NATS 2.15.4 in `tests/core/test_durable_integration.py`).
- Workers publish final events with core `publish` plus `Nats-Msg-Id`; they do not wait for a JetStream ack.
