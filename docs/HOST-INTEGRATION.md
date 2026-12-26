# Host integration

aiplane never touches host code or host tables directly. A host application is reached through six ports
(`aiplane.core.ports`): `TokenVerifier`, `PrincipalResolver`, `DocumentSource`, `ResultSink`,
`NotificationSink`, `ToolProvider`. Pick one adapter per port in a spec dict and call
`aiplane.core.adapters.registry.build_ports(spec)`.

| adapter  | use when |
|----------|----------|
| `memory` | tests, demos, single process |
| `http`   | the host exposes REST endpoints (contract below) |
| `sqlmap` | the host schema can be read as-is; read-only, column mapping in config |
| `plugin` | anything else: `{"adapter": "plugin", "class": "pkg.mod:Class", "options": {...}}` |

## HTTP contract (all JSON, ids URL-quoted, optional static `auth_header=(name, value)`)

| port | request | response |
|------|---------|----------|
| TokenVerifier | `POST {base}/verify` `{"token": "..."}` | `Identity` JSON with a non-empty `tenant_id` and `user_id`; 401 or 403 means invalid. Any other outcome (5xx, 404, a redirect, a timeout, a body that is not an identity, empty or blank ids) makes the APIs answer 503 with `Retry-After`, never 401: send 401 or 403, not `{"valid": false}` or empty ids, for a token you reject |
| PrincipalResolver | `GET {base}/principals/{tenant_id}/{user_id}` | `{"principals": ["..."]}` |
| DocumentSource | `GET {base}/documents/{tenant_id}/{doc_id}` | `{"filename", "media_type", "collection_id", "acl_principals", "metadata", "download_url"}`; bytes are then fetched with `GET download_url` (absolute, or relative to base); 404 means not found |
| ResultSink | `POST {base}/artifacts` | `Artifact` JSON, any 2xx |
| NotificationSink | `POST {base}/notifications` | `JobEvent` JSON, any 2xx |
| SessionAudience (`session_context`) | `GET {base}/sessions/{tenant_id}/{session_id}/audience` | `{"tenant_id", "session_id", "audience": ["user id", ...]}`, the two ids echoing the request; 404 means unknown session |

The `session_context` adapter `http` fails closed: 404, an empty list, an empty id, a response whose echoed ids differ from the request or whose list holds anything but non-empty strings all give no audience (or an error), so the session is refused (403) or the API answers 503; membership is read on every check, never cached. It has no live state: `current()` returns nothing. A host that needs one writes a `plugin`.

## sqlmap mappings

```python
{"adapter": "sqlmap", "connect": "myhost.db:connect",
 "mapping": {"table": "user_roles", "tenant_column": "org_id",
             "user_column": "uid", "principal_column": "role"}}
```

Document mapping keys: `table`, `tenant_column`, `doc_column`, `filename_column`, `media_type_column`,
`storage_key_column` (required); `schema`, `collection_column`, `acl_column`, `metadata_columns` (optional).
`storage` is an async callable `key -> bytes`. Identifiers are quoted with `psycopg.sql.Identifier`; only
`SELECT` is generated. Grant the database role read-only access to those tables.

## Identity

Identity is whatever the identity provider issues. The host passes the provider's ids through; there is no mapping table from users or groups of the source to the host's. `TokenVerifier` returns the `Identity`. `PrincipalResolver.principals(tenant_id, user_id)` returns the strings the search filters on. Access mirrored from a source is stored under the same strings (`NamespacedIdentityMap`, the default in the job API and the ingest worker), so content is findable only if the resolver returns them.

For a user who signs in with Microsoft Entra:

| string | one for | value |
|---|---|---|
| `entra:user:<object id>` | the user | the token's `oid` claim (not `sub`, not the email) |
| `entra:group:<object id>` | each group the user belongs to | the group object ids of the `groups` claim; when the token omits the claim (too many groups), the host reads them from Microsoft Graph |
| `entra:domain:<value>` | only a member whose token `tid` is the connection's directory, not a guest (for example by the `acct` claim) | the connection's `settings.domain`, else its `settings.entra_tenant` (`settings.domain` is ignored when `entra_tenant` is `common`, `organizations` or `consumers`); the values `organization`, `common`, `organizations` and `consumers` name no single directory and match nobody |

For a user who signs in with Google:

| string | one for | value |
|---|---|---|
| `google:user:<email>` | the user | the account's email address |
| `google:group:<email>` | each group the user belongs to | the group's email address, read by the host from the Google directory |
| `google:domain:<domain>` | the account's Workspace domain | for example `example.com`; none for a consumer account |

Rules:

- Matching is exact and case-sensitive. Use each id as the provider issues it.
- Email matching is case-sensitive too: a `google:` email that differs only in capitals from the one the source reports matches nothing.
- `entra:domain:` is what a Microsoft "people in your organisation" link grants; `google:domain:` is what a Drive domain permission grants.
- "Anyone with the link" grants never widen access to the whole tenant on their own.
- A grant that names something the provider's token cannot (a SharePoint site group or site user id, a Microsoft user known only by email) matches nobody. So does a grant reported by a connector other than `m365`, `m365_app`, `google_workspace` or `google_workspace_app`.
- A user with both providers gets the strings of both.
- A host whose principals do not follow this convention builds its own `SourceService` with `StaticIdentityMap` or its own `IdentityMap`. The shipped job API and worker always use `NamespacedIdentityMap`.

## Sources with assigned access

A source with `access_mode: assigned` is readable by the `assigned_principals` given at registration, whatever the source system says. A scheduled sync runs as the application, which may see files the registering user cannot open, so the job API accepts `assigned` only from a user whose verified token carries a role listed in `AIPLANE_SOURCE_ADMIN_ROLES` (comma-separated, empty by default: nobody). That decision is stored on the source. Removing the role or the setting later does not undo it; freeze the source to stop its sync. Without the role, a host can still sync such a source itself, calling `SourceService.sync` when the user asks, with that user's token.

## Connector authorisation callback

For connectors using the authorisation-code flow (`google_workspace`), the connection's `redirect_uri` is a page the host serves:

- It requires the host's sign-in. After signing the user in, it posts `{"state": ..., "code": ...}` from the query string to `POST /v1/connector-authorizations` on the job API with that user's bearer token. 204 means connected; on 400 start again from a new authorize URL.
- It never logs `state` or `code` (check access logs, analytics and error reporting too) and sends `Referrer-Policy: no-referrer`.
- A redirect carrying `error=` (the user refused, or the provider failed) sends nothing to aiplane.

## Correlation id

The chat, job and retrieval APIs accept an `X-Correlation-Id` header. It must match `^[A-Za-z0-9._:-]{1,128}$`, otherwise the request gets 422. aiplane never generates or rewrites it, and sends none if the host sends none. The id is carried into job events, connector audit records and log lines, so a host can follow one request across modules.

## Renamed keys

- Job input: the list of items is `items` (was `agenda_items`).
- Artifact content: each generated item carries `item_title` and `item_id` (were `agenda_item` and `agenda_item_id`).
- `Segment.source` is `primary` or `excluded` (was `meeting` or `assistant`).

## Realtime channel policy

A host that issues realtime tokens must build the policy from the configuration:

    RealtimeTokenIssuer(secret, policy=ChannelPolicy(role_suffixes=config.realtime.role_suffixes), sessions=ports.session_context)

`ChannelPolicy()` with no mapping gives every role no session channel, so a host that skips this line issues tokens for no channels.

## Session context and audience

A `session_context` entry (`adapter: http`, contract above, or `adapter: plugin`) gives aiplane the session's current state and its audience. See `docs/PACKS.md`. The class needs both `current` and `audience`. It is optional only for hosts that never use a `session_id`: without it, every job or chat turn that names a session is refused, no session channel is issued and live insights are skipped.

`audience(tenant_id, session_id) -> list[str]` (`aiplane.core.ports.SessionAudience`) returns user ids as the `PrincipalResolver` knows them. Your obligations:

- List **everyone who can ever see the session's shared artifacts**, now and later, not only who is connected. An empty list means nothing shared is generated.
- For people added after an artifact was delivered, hide it or regenerate it. aiplane does not recall it.
- Gate the artifacts themselves: serve a session artifact only to members of that list.
- A member removed while a job runs gets nothing new: the requester's removal fails the job before storing, and the bridge sends job events only to watchers still in the list (none if the port fails). Your `NotificationSink` and artifact reads must also apply the current membership: aiplane does not recall what was already stored or streamed, and the bridge process now needs the `session_context` port in the host ports file. Jobs recorded before this upgrade stop notifying, and open session-channel subscriptions (live insights, transcript) of a removed member continue until their token expires, so the host must revoke them.
- **Acting in a session requires being in that list.** Only a member may start, read, cancel or retry its jobs (`403 not_a_session_member` on start, `404` otherwise), send a chat turn in it (`403`) or get its channel tokens. Include every identity that acts for the session, such as organisers and service identities that start jobs. If the port fails, the APIs answer `503`. A workflow started without the job API also fails (`requester_not_in_audience`) unless its `user_id` is in the list.

Anything delivered to the whole session (live insights, and batch artifacts of a job with a `session_id`) is built only from documents that **every** member may read: a document is used when its access list is empty or shares a principal held by all of them. A document shared with members one by one is left out, `verify_at_query` sources are left out, and requested documents that fail this are reported as `access:<doc_id>` `not_readable_by_audience`. The audience is checked again before storing or publishing; if someone new can see the session, the result is dropped (`audience_changed`). Live insights report skips as `insight.skipped` with `reason` `no_audience`, `audience_changed` or `retriever_refuses_audience`. They need the in-process retriever: the retrieval API takes no audience from a caller, so `HttpRetriever` refuses these requests. The job API refuses to translate session artifacts (422): the job that made them translates them.

A job without a `session_id` is personal and reads what the requester may read.

A pack's `ItemSource` must return only data of the session it is asked for (items the whole audience may see). Its items go into prompts and artifacts without a further access check. The same holds for `current()`'s facts and recent text. `LiveContext.title` and `recent_text` must likewise be readable by the whole session: live insights use them without an access check and publish the result to the session.

Session artifacts and live insights run no connector or web search. Connector search runs in personal jobs only, on connections an administrator marked `shared_in_artifacts` (`docs/CONNECTORS.md`).

## Chat answers

A chat answer is built with the asker's access, so it is published to the asker's own channel `durable:{tenant}.user.{user}` (every identity may subscribe to its own), never to a session channel. Clients that listened on the session `chat` channel must move. A user id containing `. : * > #` or a space names no channel: the answer is returned and kept, but not published.

## Audit sinks

Optional `audit:` list in the host-ports YAML (`log`, `bus`, `plugin`), see `docs/OBSERVABILITY.md`. Production needs at least one entry when the key is present; absent means the log sink.
