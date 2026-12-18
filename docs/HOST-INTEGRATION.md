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
