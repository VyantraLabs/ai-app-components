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
| TokenVerifier | `POST {base}/verify` `{"token": "..."}` | `Identity` JSON; 401 or 403 means invalid |
| PrincipalResolver | `GET {base}/principals/{tenant_id}/{user_id}` | `{"principals": ["..."]}` |
| DocumentSource | `GET {base}/documents/{tenant_id}/{doc_id}` | `{"filename", "media_type", "collection_id", "acl_principals", "metadata", "download_url"}`; bytes are then fetched with `GET download_url` (absolute, or relative to base); 404 means not found |
| ResultSink | `POST {base}/artifacts` | `Artifact` JSON, any 2xx |
| NotificationSink | `POST {base}/notifications` | `JobEvent` JSON, any 2xx |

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

Identity is whatever the identity provider issues. The host passes the provider's ids through: the user's id and the group ids the provider says the user belongs to. There is no mapping table from the host's users or groups to aiplane's.

What the code does today:

- `TokenVerifier` returns the `Identity`; `PrincipalResolver` returns the principal strings that the search filters on.
- Access mirrored from a source is mapped by `StaticIdentityMap`. The job API and the worker create it with no entries, so mirrored access reaches nobody (the worker logs this at start-up).
- `NamespacedIdentityMap` does not exist yet. Until T27 builds it, nothing in the platform matches a source's grant to a user.

Target (T27, not yet in code): a source's grant carries its provider prefix, and the host's `PrincipalResolver` returns the same strings for the signed-in user:

| source grant | principal string |
|---|---|
| Entra user | `entra:user:<object id>` |
| Entra group | `entra:group:<object id>` |
| Google user | `google:user:<email>` |
| Google group | `google:group:<email>` |
| Google domain | `google:domain:<domain>` |

"Anyone with the link" grants never widen access to the whole tenant on their own.

## Correlation id

The chat, job and retrieval APIs accept an `X-Correlation-Id` header. It must match `^[A-Za-z0-9._:-]{1,128}$`, otherwise the request gets 422. aiplane never generates or rewrites it, and sends none if the host sends none. The id is carried into job events, connector audit records and log lines, so a host can follow one request across modules.

## Renamed keys

- Job input: the list of items is `items` (was `agenda_items`).
- Artifact content: each generated item carries `item_title` and `item_id` (were `agenda_item` and `agenda_item_id`).
- `Segment.source` is `primary` or `excluded` (was `meeting` or `assistant`).

## Realtime channel policy

A host that issues realtime tokens must build the policy from the configuration:

    RealtimeTokenIssuer(secret, policy=ChannelPolicy(role_suffixes=config.realtime.role_suffixes))

`ChannelPolicy()` with no mapping gives every role no session channel, so a host that skips this line issues tokens for no channels.

## Session context

Optional: a `session_context` entry (`adapter: plugin`) gives the agents the session's current state. See `docs/PACKS.md`.
