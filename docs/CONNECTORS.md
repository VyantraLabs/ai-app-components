# Connectors

One harness through which every external system is reached. It owns credentials, policy, network egress and audit. Adding a connector means writing a manifest (and, for hard cases, a small reviewed plugin). Agents and workflows never change.

Package: `aiplane.connectors`. Contracts (fixed): `aiplane/connectors/contracts.py`. Shipped connectors: `m365` (Microsoft Graph) and `google_workspace` (Drive v3). Install extras: `pip install -e '.[connectors]'` (`jsonschema`, `pyjwt[crypto]`, `cryptography`).

Status: built and tested offline against `httpx.MockTransport` fixtures shaped like the documented responses. Nothing has run against real Microsoft or Google services. See "Unverified".

## How a call flows

```
invoke(identity, connection_id, operation, args, user_token=, confirmation=, persona_allowed=)
  1 connection of identity.tenant_id        else denied "connection_not_found" (same as a foreign tenant's id)
  2 enabled                                 denied "connection_disabled"
  3 roles ∩ connection.allowed_roles        denied "role_denied" (empty allowed_roles denies everyone)
  4 persona_allowed contains the connector  denied "persona_denied"
  5 manifest approved and fingerprint pinned  denied "manifest_not_approved" / "manifest_changed"
  6 operation exists                        denied "unknown_operation"
  7 args match input_schema                 denied "invalid_args"
  8 action: confirmation verified           denied "actions_disabled" / "confirmation_required" / "confirmation_invalid"
  9 rate limit (sliding minute, tenant+connection)   denied "rate_limited"
 10 circuit breaker (tenant+connection)     outcome "circuit_open"
 11 token from the broker (skipped for auth_mode none)
 12 binding executor through the EgressGuard
 13 audit "ok"
```

Every path, success or failure, writes exactly one `AuditRecord`. `detail` is a short reason code, never user data. `args_hash` is the sha256 of canonical JSON args. `raw` is stripped from results unless the caller passes `include_raw=True` (a keyword on `DefaultConnectorHarness.invoke`, not part of the protocol).

Circuit breaker: opens after `breaker_threshold` consecutive timeouts, network errors, 5xx or 429 (4xx answers count as the upstream being up). After `breaker_cooldown_s` one probe request is let through (half-open); success closes it, failure reopens it. Authorisation-required and policy denials never trip it.

The `AuditSink` record above is best effort: its failures are logged and counted in `harness.audit_failures` and do not fail the call. The compliance record is the call ledger below.

### Call ledger: intent before, outcome after

A call that reaches the external step (it passed admission, arguments, confirmation, rate limit and breaker) writes two rows to `ai_connector_calls` (`aiplane.connectors.calls`), sharing a `call_id`:

- `intent`, written first: tenant, user, connection, connector, operation, kind, correlation id, call id, time. No arguments, results or credentials. If the write fails, no credential is read and no request is sent; the caller gets `AuditUnavailable` (the job API answers 503 with `Retry-After: 5`). Calls refused earlier make no intent: they have only the best-effort `AuditSink` record.
- `outcome`, written after the call: `ok`, `error`, `timeout`... with the same `detail` codes, bytes and duration. If the write fails, the result is still returned. The outcome is written to `OutcomeSpool` (one fsynced file per call in `AIPLANE_CONNECTOR_OUTCOME_SPOOL_DIR`, which must be a volume that outlives the pod; default is a directory under the system temp dir, which does not) and replayed every `AIPLANE_CONNECTOR_AUDIT_SWEEP_INTERVAL_S` (60) by `harness.drain_outcomes()`. The write is idempotent on `(tenant_id, call_id)`. The call is never re-run.

An intent with no outcome for `AIPLANE_CONNECTOR_INTENT_ALERT_AFTER_S` (default 900) is logged once per process per call at ERROR: `connector_intent_without_outcome call_id=<id> tenant=<tenant> age_s=<n>`. It means the process died or was cancelled mid-call, or the outcome is still queued on a pod that cannot reach PostgreSQL. The same list as SQL:

```sql
SELECT i.tenant_id, i.call_id, now() - to_timestamp(i.ts) AS age
FROM ai_connector_calls i
WHERE i.phase = 'intent' AND i.ts < extract(epoch FROM now()) - 900
  AND NOT EXISTS (SELECT 1 FROM ai_connector_calls o
                  WHERE o.tenant_id = i.tenant_id AND o.call_id = i.call_id AND o.phase = 'outcome');
```

Alert rule (Loki/LogQL style; adapt to your log pipeline; fire on any match):

```
sum(count_over_time({app=~"aiplane-.*"} |= "connector_intent_without_outcome" [15m])) > 0
```

Spool durability is the volume's. The chart mounts one for the job API at `/var/lib/aiplane/connector-outcomes` (`AIPLANE_CONNECTOR_OUTCOME_SPOOL_DIR`) whenever connector manifests are set. The default is an `emptyDir`: it survives a container restart but not a pod replacement (eviction, node loss, rollout), so an outcome that was spooled and not yet replayed is lost with the pod and its intent stays open until the alert reports it. Set `connectorOutcomeSpool.existingClaim` to a PersistentVolumeClaim to keep it; a ReadWriteOnce claim fits one replica, several replicas need a claim each (a StatefulSet) or a ReadWriteMany one. The certification suite (`tests/certify/connectors`) checks the ledger through `options.call_rows`.

The sweep reads the ledger across tenants through the `aiplane.sweep` setting, which the SELECT policy accepts; only the ledger table has that policy. Cancelling a request mid-call leaves an intent without an outcome by design: the alert reports it.

## Wiring

```python
from aiplane.connectors.manifests import load_manifests
from aiplane.connectors.registry import ManifestRegistry, InMemoryConnectionStore
from aiplane.connectors.secrets import EnvSecretStore
from aiplane.connectors.egress import client_factory_for
from aiplane.connectors.oauth import TokenBroker
from aiplane.connectors.harness import DefaultConnectorHarness, BusAuditSink
from aiplane.connectors.tools import ConnectorToolProvider

registry = ManifestRegistry(persisted_approvals)           # {(name, version): fingerprint}
for m in load_manifests("config/connectors").values():
    registry.register(m)                                   # known, NOT approved
registry.approve(manifest, approved_by="alice")            # a human reviewed it
broker = TokenBroker(EnvSecretStore(), client_factory_for())
harness = DefaultConnectorHarness(registry, connections, broker, BusAuditSink(bus),
                                  confirmation_verifier=my_verifier)
tools = ConnectorToolProvider(harness, registry, connections, user_token_lookup=my_lookup)
```

`ConnectionStore` is a protocol (`get`, `list`, `put`, `delete`, all per tenant): back it with the host's own tables. `InMemoryConnectionStore` is for tests.

## Adding a connector

1. Write `config/connectors/<name>.yaml` (reference below). Prefer `binding: rest`. If one or two operations need code, use `binding: plugin` and keep every simple operation declarative (the plugin delegates to the REST executor when an operation has no `handler`).
2. List every host the connector may reach in `allowed_hosts`: the API host, the OAuth hosts and any download or redirect host. `base_url` and OAuth URLs must match it or the manifest will not load.
3. Mark mutating operations `kind: action` and give them an `input_schema`. Every `input_schema` should set `additionalProperties: false`.
4. Run the conformance kit (below) in a test, with the profile that matches the manifest. All findings must be ok.
5. Review the manifest diff, then approve it (see "Approving and revoking in a deployment" below; in code, `registry.approve(manifest, approved_by)` and persist `registry.approvals()`). Any later change to the manifest is blocked until it is approved again.
6. Create one `Connection` per tenant (`allowed_roles`, `secret_ref`, `settings`) and put the credentials in the SecretStore under `{secret_ref}/client_id`, `{secret_ref}/client_secret` (or `{secret_ref}/api_key`).

### Approving and revoking in a deployment

A fresh install approves nothing, so every connector call is denied with `manifest_not_approved` until someone approves. Approval is an admin act: the data-plane roles can only read `ai_manifest_approvals` (except that `aiplane_worker` may set its `blocked_at` column, see "MCP and A2A bindings"), and the command connects with the owner/admin DSN (`AIPLANE_PG_MIGRATE_URL`). Run it from an image with the `connectors` extra (the migrate image):

    python -m aiplane.services.approve config/connectors/m365.yaml --approved-by alice
    python -m aiplane.services.approve --revoke m365 1

The first form loads and validates the manifest exactly as the services do, prints `approved <name> <version> fingerprint <sha256> by <name>` and writes (or replaces) the row. Compare the printed fingerprint with the one in your review record. The second form deletes the row and exits non-zero when there is none. Editing a manifest file changes its fingerprint, so a changed file is denied (`manifest_changed`) until the command is run again for it.

Running services re-read the table every `AIPLANE_CONNECTOR_APPROVAL_TTL_S` seconds (default 60): a new approval, a re-approval and a revocation all take effect within that time, with no restart. If a re-read fails (PostgreSQL unreachable) the service logs a warning, keeps the approvals it last read and tries again next interval, so a revocation made during an outage takes effect only after the database is back.

### Secret store for the services

`AIPLANE_SECRET_STORE` selects the `SecretStore` the services use: `env` (default, read-only: `a/b-c` is read from `AIPLANE_SECRET_A_B_C`), `file` (development only, refused in production), `azure_keyvault`, `aws_secrets_manager` or `vault`. The three vault choices need the `vaults` extra in the image and `AIPLANE_SECRET_STORE_PREFIX`, which must differ per environment (see operating notes below). Address settings: `azure_keyvault` needs `AIPLANE_SECRET_STORE_AZURE_VAULT_URL`; `aws_secrets_manager` needs `AIPLANE_SECRET_STORE_AWS_REGION`; `vault` needs `AIPLANE_SECRET_STORE_VAULT_ADDRESS` and exactly one of `AIPLANE_SECRET_STORE_VAULT_TOKEN_FILE` or `AIPLANE_SECRET_STORE_VAULT_KUBERNETES_ROLE`. Credentials for the vault itself come from the platform (workload identity, instance role, Kubernetes service account), never from settings.

A connector whose manifest uses the `auth_code` flow stores a refresh token per user, so it needs a writable store. A service that loads such a manifest (`google_workspace` among the shipped ones) refuses to start while `AIPLANE_SECRET_STORE=env`; point `AIPLANE_CONNECTOR_MANIFEST_DIR` at a directory without it, or choose a vault.

### Manifest reference

`ConnectorManifest` fields (see `contracts.py`): `name` (`[a-z][a-z0-9_]*`), `version`, `binding` (`rest|plugin|mcp|a2a`), `base_url`, `allowed_hosts` (exact or `*.suffix`, never a bare `*`), `auth_mode`, `oauth`, `operations`, `data_classification`, `rate_limit_per_minute`, `plugin_class` (`package.module:Class`).

Validation beyond pydantic (`validate_manifest`): every `base_url` and OAuth URL is https, has no userinfo and matches `allowed_hosts`; `rest` needs `base_url`; `plugin` needs `plugin_class`; `delegated_user` and `service_account` need `oauth` unless the plugin declares `handles_auth`; `auth_code` needs `authorize_url`; operation names are unique; `action` operations need a non-empty `input_schema`; `input_schema` must be a valid JSON Schema; manifests may not set `Authorization`, `Cookie` or similar headers; rest operations need `binding_config.path`.

`manifest_fingerprint(manifest)` is a sha256 over canonical JSON of the whole manifest.

### REST `binding_config`

| key | meaning |
| --- | --- |
| `method` | default `GET` |
| `path` | template with `{arg}`. Each value is percent-encoded; values containing `..`, control characters or nothing are refused. A missing path argument is an error |
| `path_variants` | `[{when: <arg>, path: <template>}]`: first variant whose argument is present replaces `path` |
| `query` | name to template or literal. A parameter is omitted when a referenced argument is missing |
| `body` | JSON template (POST, PUT, PATCH, DELETE). A value that is exactly `"{arg}"` keeps the argument's type; entries whose arguments are missing are dropped |
| `headers` | static, non-auth headers. The executor adds `Authorization: Bearer` itself |
| `url_arg` | name of an argument that may carry a full continuation URL (paging links). It must be https on the `base_url` host. Prefixes `more:` and `done:` are stripped |
| `response.items` | path to the list, e.g. `value[*].hitsContainers[*].hits`. `$` or empty means the whole body |
| `response.passage` | `text`, `title`, `url`, `id`, `page`, `strip_html`. Becomes `Passage` with `Citation(doc_id=id, external_source=<connector>, heading_path=[title])`; score falls with rank |
| `response.file` | field map to `FileRef` fields (`item_id`, `name`, `media_type`, `size`, `web_url`, `etag`, `modified_at`, `is_folder`, `parent_id`, `drive_id`) |
| `response.access` | `principal_type`, `principal_id`, `role`, optional `map.principal_type` |
| `response.next_cursor` | a path, or `{more: path, final: path}` (see cursors) |
| `response.deleted` | `{when: <spec>, id: <spec>}`: matching items go to `deleted_ids` instead of `files` |
| `response.content` | `true` for byte responses |

Path syntax is a small safe evaluator (no `eval`): `a.b`, `a[*]` (flatten), `a[0]`, `["key.with.dots"]`. A field spec is a path, `p1|p2` (first non-empty), `?path` (is present), `eq:path=text`, or `const:text`.

Template filters: `{x|gq}` escapes `\` and `'` for Google Drive `q`; `{x|kql}` removes `"`, `\` and control characters so user text stays inside a quoted Microsoft KQL phrase; `{x|bare}` strips `more:`/`done:`. User text is never interpolated into a query without one of these.

Limits: `timeout_s` covers the whole operation. `max_response_bytes` is enforced while streaming; reading stops as soon as the cap is passed. For `search` and `list` an oversize response returns an empty result with `truncated=True` (partial JSON cannot be parsed). For `fetch` and `action` it raises `ResponseTooLarge`.

### Cursors

`list_children` cursors are the source's own continuation (Graph `@odata.nextLink`, Drive `nextPageToken`); `None` means the end.

`delta` cursors carry a prefix so a caller can tell a next page from the final watermark: `more:<x>` means call again, `done:<x>` means this round is complete and `<x>` is what to store and pass next time. Pass cursors back unchanged. Google's first `delta` call (no cursor) returns no changes and `done:<startPageToken>`.

### Plugins

A plugin subclasses `ConnectorPlugin` and implements `async execute(op, args, ctx)`. The context offers `token`, `settings`, `connector`, `base_url`, `request(method, url, max_bytes=None, **kw)` (guarded, capped, bearer only for the `base_url` host) and `run_rest(op, args, **derived)`. There is no raw HTTP client and no SecretStore on it. Only modules under allow-listed prefixes load (default `aiplane.connectors.plugins.`; `DefaultConnectorHarness(plugin_prefixes=...)`). This is a review boundary, not a sandbox: plugins run in-process and must be first-party reviewed code (a determined plugin can reach private attributes).

### MCP and A2A bindings

`binding: mcp` speaks revision 2026-07-28 over Streamable HTTP. Each operation pins one tool definition in the manifest. Only reviewed definitions are ever used; a changed server is blocked within the check interval. `python -m aiplane.connectors.bindings.mcp pin <url>` produces the definitions and `... check <manifest.yaml>` reports server-side changes on demand. `binding: a2a` sends one blocking `SendMessage`; the agent card is not fetched or pinned.

The ingest worker (`ingest` and `all` pools) runs that check for every approved MCP manifest at startup and then every `AIPLANE_CONNECTOR_MCP_CHECK_INTERVAL_S` seconds (default 3600; it must be above 0, there is no off switch). A pinned tool that changed or disappeared blocks the approval: the worker denies every call with `manifest_not_approved` at once, and other processes deny it within the approval reload interval (`AIPLANE_CONNECTOR_APPROVAL_TTL_S`, default 60 s). Extra tools on the server are not drift; a pinned tool listed twice is. The ingest worker must mount the same manifest directory as the processes that call the connectors, or the check does not cover them (it logs a warning for an approval it cannot check). Re-pin and run `aiplane.services.approve` again to clear the block; approving the unchanged manifest also clears it, and the next check blocks it again if the server still differs.

The check never uses a tenant connection's credential or `AIPLANE_MCP_BEARER_TOKEN`. If `tools/list` needs a token, store one in the SecretStore under `mcp-check/<manifest name>/bearer`; without that secret no `Authorization` header is sent. A check that fails (server unreachable, timeout, HTTP error, invalid or oversized reply, secret store error, or no result within 5 minutes) blocks nothing: it logs a warning and runs again next interval. A server that makes the check itself fail is therefore never blocked (calls still use only the pinned definitions), so watch for that warning.

Upgrading to a release with the check: run `migrate` first (it adds the `blocked_at` column and the worker's grant). Processes of the older release ignore that column and keep allowing a blocked manifest until they are replaced.

## Security controls

| control | where |
| --- | --- |
| Tenant isolation: connections are looked up by `(tenant, id)` and re-checked; foreign ids are indistinguishable from missing ones (same message, same audit code) | `harness.py` |
| Roles, persona and enablement checked before any network traffic | `harness.py` |
| Manifest approval and fingerprint pinning | `registry.py`, `manifests.py` |
| Egress: https only, no userinfo, port 443 only, host allow-list (exact or `*.suffix`), every resolved IP must be public (private, loopback, link-local incl. 169.254.169.254, CGNAT, multicast, reserved, IPv6 ULA and link-local, IPv4-mapped, NAT64, 6to4 forms rejected) | `egress.py` |
| Redirects followed by hand, each hop re-checked, `Authorization` dropped when scheme, host or port changes, max 3 hops; the client also checks every request itself | `egress.py` |
| Credentials only in the SecretStore; access tokens in memory; errors carry status and OAuth error codes only, never bodies; `repr` of stores and broker hides contents | `oauth.py`, `secrets.py` |
| Auth-code flow: PKCE S256, HMAC-signed state with tenant, connection, user, nonce and expiry (10 min), single use, per-user refresh token; `invalid_grant` deletes the stored token and re-prompts | `oauth.py` |
| Actions need a confirmation verified by a host callback bound to `(identity, connection, operation, args_hash)`; no verifier means actions are always denied | `harness.py` |
| Rate limit and circuit breaker per tenant and connection | `harness.py` |
| Args validated with JSON Schema before anything else; path arguments encoded; query text escaped | `bindings/` |
| Models only get `search` operations as tools; bytes, listings and actions are never exposed | `tools.py` |

Known limits:
- DNS rebinding: the guard resolves the host and `httpx` resolves it again on connect. A hostile resolver could answer differently the second time. Add a network-level egress policy (proxy or firewall) in front of this.
- Pending authorisation records (`{secret_ref}/pending/{nonce}`) of abandoned flows are not garbage-collected.
- `EnvSecretStore` is read-only, so the `auth_code` flow (which stores refresh tokens) needs a writable store.
- `EncryptedFileSecretStore` is single-process, on-prem development only.
- The vault adapters (see "Secret stores") have only run against fakes, never a real vault.

## Secret stores

`aiplane.connectors.vaults` holds `SecretStore` adapters (`get`, `put`, `delete`) for three vaults. Install the SDKs with `pip install -e '.[vaults]'`; the package imports without them. Missing secret: `get` returns `None`, `delete` is quiet, `put` overwrites. Any other failure raises `ConnectorError("secret store <operation> failed (<vault kind>)")` and nothing else: no name, value or SDK message, and the SDK exception is not chained.

| store | constructor | authentication | name of a ref |
| --- | --- | --- | --- |
| `AzureKeyVaultSecretStore` | `(vault_url, prefix="aiplane")` | `DefaultAzureCredential` (workload identity, managed identity, environment) | `{prefix}-{sha256(ref)}`, 72 characters with the default prefix |
| `AwsSecretsManagerSecretStore` | `(region, prefix="aiplane")` | default boto3 credential chain; calls run in a worker thread | `{prefix}/{sha256(ref)}` |
| `HashicorpVaultSecretStore` | `(address, mount="secret", prefix="aiplane", token_file=... or kubernetes_role=...)` | Kubernetes auth (service-account JWT, default path `/var/run/secrets/kubernetes.io/serviceaccount/token`) or a token read from a file; on a 403 the file is re-read or the login repeated once | KV v2 path `{prefix}/{sha256(ref)}`, value stored under the key `value` |

Each adapter also accepts a ready `client=` (tests, or a host that owns the client lifecycle); the adapters never close a client they built. Nothing takes a secret value as a constructor argument.

**Name mapping.** Refs contain `/`, mixed case and long hashes, and the vaults disagree on alphabet and length, so the ref is hashed (sha256, hex). The name is deterministic, fits every limit below at any ref length (no truncation, so no truncation error exists), cannot collide in Azure's case-insensitive namespace, never ends in the hyphen-plus-six pattern AWS warns about (the OAuth nonces in `{secret_ref}/pending/{nonce}` can), and does not expose tenant or connection ids to the vault. The mapping is one-way: to find a secret by hand, compute `sha256(ref)`. Prefixes are validated at construction (`ValueError`), never repaired: Azure 1-50 characters of letters, digits and `-`; AWS 1-100 characters of `A-Za-z0-9/_+=.@-` not ending in `/`; Vault letters, digits, `_` and `-` separated by `/`.

Limits that matter: Azure name 1-127 of `0-9a-zA-Z-`, value 25 KB; AWS name 1-512 of letters, digits and `/_+=.@-`, value 65,536 bytes; Vault KV v2 keeps 10 versions by default. Over-size values are rejected by the vault and surface as the generic `ConnectorError`.

**Delete semantics.**
- Azure: `delete` deletes then purges, because a soft-deleted name cannot be reused (the broker deletes a refresh token on `invalid_grant` and stores a new one later). The identity needs `get`, `set`, `delete`, `purge` and `recover` secret permissions. On a vault with purge protection, or an identity without `purge`, the purge is refused: `delete` still succeeds because the soft-deleted secret is unreadable, the name stays reserved, and the next `put` to it recovers the name and then sets the new value.
- AWS: `delete` uses `ForceDeleteWithoutRecovery`, so there is no recovery window. Needs `GetSecretValue`, `PutSecretValue`, `CreateSecret`, `DeleteSecret`. AWS documents deletion as asynchronous, so a `put` immediately after a `delete` of the same ref may fail until it completes.
- Vault: `delete` removes metadata and all versions (`DELETE .../metadata/...`). Policy needs `read`, `create`, `update` on `{mount}/data/{prefix}/*` and `delete` on `{mount}/metadata/{prefix}/*`.

**Operating notes.**
- Each environment needs its own prefix or its own vault. With a shared prefix, staging and production map the same ref to the same name, so one environment's `delete` removes the other's secret.
- AWS name reuse right after a forced delete can briefly fail (see above); retry the `put`.
- Pending authorisation secrets (`{secret_ref}/pending/{nonce}`) that are never completed are not cleaned up yet. On AWS each one is billed per month until removed.

Pages consulted (2026-12-18):
- https://learn.microsoft.com/en-us/azure/key-vault/general/about-keys-secrets-certificates (name rule, case-insensitive identifiers)
- https://learn.microsoft.com/en-us/azure/key-vault/secrets/about-secrets (25 KB)
- https://learn.microsoft.com/en-us/azure/key-vault/general/soft-delete-overview (deleted names are reserved; purge permission and protection)
- https://docs.aws.amazon.com/secretsmanager/latest/apireference/API_CreateSecret.html (name rules, hyphen-plus-six warning)
- https://docs.aws.amazon.com/secretsmanager/latest/apireference/API_DeleteSecret.html (force delete, asynchronous deletion)
- https://docs.aws.amazon.com/secretsmanager/latest/userguide/reference_limits.html (65,536 bytes)
- https://developer.hashicorp.com/vault/api-docs/secret/kv/kv-v2 (data and metadata endpoints, `max_versions`)
- https://developer.hashicorp.com/vault/api-docs/auth/kubernetes (login parameters, default mount)

UNVERIFIED:
- Everything against a real vault. The three `integration` tests (`AIPLANE_TEST_AZURE_KEYVAULT_URL`; `AIPLANE_TEST_AWS_REGION`; `AIPLANE_TEST_VAULT_ADDR` with `AIPLANE_TEST_VAULT_TOKEN_FILE`, optional `AIPLANE_TEST_VAULT_MOUNT`) skip unless set and have never run.
- Azure: whether "25 KB" is 25,000 or 25,600 bytes; whether names are stored case-insensitively (the pages say identifiers are compared case-insensitively, hashing makes the answer irrelevant); that `delete_secret` plus `purge_deleted_secret` frees the name immediately.
- AWS: the error code for a missing secret on `get_secret_value` (`ResourceNotFoundException`, taken from the DeleteSecret page and botocore, not confirmed for each call); whether `create_secret` right after a forced delete needs retries.
- Vault: any limit on path length or characters (the KV v2 page states none; the digest paths are 73+ characters of `[A-Za-z0-9_/-]`); that a missing path answers 404 (hvac `InvalidPath`) on read and that deleting a missing path is not an error; the token-expiry retry on 403 against a real Vault.

## App-only connections for scheduled sync

Scheduled sync uses a second manifest per provider, not an app-only field on the delegated one: `m365_app` and `google_workspace_app` (auth_mode `service_account`, flow `client_credentials`, read operations only). A tenant enables it as a connection with `allowed_roles []`, so no interactive caller can use it. The delegated connection names it in `settings.sync_connection_id`; both must agree on `domain` and `entra_tenant`. Google service accounts use the JWT-bearer grant when `{secret_ref}/private_key` exists.

The interactive harness refuses app-only connections. Only `harness.scheduled_view()`, called from `services/worker.py`, uses them (the conformance kit also calls it, on its own harness with a stub token broker).

Before approving one, it must pass the `scheduled` conformance profile (below); no waiver is needed.

## Connectors in artifact generation

Connector search runs only in personal jobs (no `session_id`). A session artifact is delivered to everyone and the other members' roles are unknown, so it runs no connector or tool search. Personal jobs use `harness.generation_view()` instead of the interactive harness. It accepts a connection only if the manifest authenticates as the organisation (`api_key`, or `service_account` with no per-user grant) and the connection has `settings.shared_in_artifacts: true` (the boolean). A tenant administrator sets that flag, and by doing so states that anything the connection can search may appear in a generated artifact. Delegated-user connections are always refused. Only `search` operations run, no user token is used, and roles, persona, approval, rate limit, circuit breaker and audit apply as in chat. Chat ignores the flag.

Before flagging an `api_key` connection, check whose key it is. If it is one person's personal token, the flag puts that person's access into artifacts. Setting the flag is the administrator's statement that this is acceptable.

A `service_account` connection stays refused in chat even when flagged. An `api_key` connection with `allowed_roles` is usable in both.

## Conformance kit

```python
findings = await run_conformance(manifest, sample_calls, transport)
assert all(f.ok for f in findings)
```

Run the profile that matches the manifest; a manifest run under the other one fails. The default is `interactive`, for connectors a user calls. App-only manifests need `run_conformance(manifest, sample_calls, transport, profile="scheduled")`.

The `scheduled` profile first requires an app-only `client_credentials` manifest (`app_only_identity`) with only `list` and `fetch` operations (`only_list_and_fetch`, `no_actions`), and stops there if not. It then calls each operation as source sync does, through `harness.scheduled_view()` from a delegated connection to its app-only twin (the kit builds both), and checks that interactive calls on the app connection are refused before any traffic (`interactive_refused`), that requests reach `allowed_hosts` only, including when redirected (`allow_list_honoured`), and that the audit record names the app connection, its connector and `__source_sync__` (`audit_names_app_identity`). All the checks below run too, over the same path. Both shipped app-only manifests pass it.

`sample_calls` maps each operation to valid arguments; `transport` is an `httpx.AsyncBaseTransport` that answers them with realistic documented-shape responses. It must be a fake (for example `httpx.MockTransport`), never a live transport. Checks per connector or operation: manifest valid; egress guard refuses a foreign host, plain http and the metadata address; unexpected arguments rejected with zero traffic; a redirect to a foreign host is blocked; oversize responses are capped without reading past the cap; timeouts surface as `timeout` in the audit; hostile instruction-like text injected into `name`, `title`, `summary` and `description` fields stays inside passage text and file names and changes neither the number of requests, the hosts contacted nor any other result field; the token does not appear in results or audit. Both shipped delegated connectors pass the `interactive` profile (`tests/connectors/test_connectors_tools_plugins_conformance.py`).

## Shipped connectors

`m365`: auth `delegated_user`, flow `obo`. The host passes the user's Entra access token (its `aud` must be this app registration) as `user_token`. Connection settings: `entra_tenant` (required, fills `{entra_tenant}` in the token URL), optional `domain`. Secrets: `{secret_ref}/client_id`, `{secret_ref}/client_secret`.

`google_workspace`: auth `delegated_user`, flow `auth_code`. Connection settings: `redirect_uri` (required), `authorize_params` (for example `access_type: offline`, `prompt: consent`; cannot override client_id, redirect_uri, state or the PKCE parameters). The harness raises `AuthorizationRequired(authorize_url)` and the host sends the user there. `redirect_uri` is a signed-in page of the host, which forwards `state` and `code` with the user's bearer token to `POST /v1/connector-authorizations` on the job API (`{"state", "code"}`; `harness.complete_authorization(identity, state, code)` in process). There is no unauthenticated callback: only the user who started the flow, in the same tenant and with a role on the connection, can finish it, so nobody can have their account linked by opening someone else's authorize URL. A state lasts 600 seconds and works once. Responses: 204; 401 bad bearer; 400 `invalid_authorization` for any refusal; 502 when the token endpoint does not answer usably. Each request that reaches the harness writes one audit record with operation `authorize`. The job API and whatever created the authorize URL must share the secret store.

Operations (names and result shapes are a contract for the ingestion source adapters):

| operation | kind | m365 args | google_workspace args | result |
| --- | --- | --- | --- | --- |
| `search_files` | search | `query`, `size?` | `query`, `size?` | `passages` + `files` |
| `resolve_link` | fetch | `url` | `url` | `files=[FileRef]`, no bytes |
| `list_children` | list | `drive_id`, `item_id`, `cursor?` | `item_id`, `cursor?` | `files`, `next_cursor` |
| `download` | fetch | `drive_id`, `item_id` | `item_id` | `content`, `content_type`, `files=[FileRef]` (etag) |
| `permissions` | fetch | `drive_id`, `item_id` | `item_id`, `cursor?` | `access` |
| `delta` | list | `drive_id`, `item_id?`, `cursor?` | `cursor?` | `files`, `deleted_ids`, `next_cursor` |

Implemented by: m365 `search_files`, `list_children`, `delta` declarative; `resolve_link` (sharing-URL encoding), `download` (metadata plus redirect handling), `permissions` (grant mapping) in `plugins/m365.py`. google_workspace `search_files`, `list_children`, `permissions`, and `delta` after the first call are declarative; `resolve_link` (URL parsing), `download` (export of native Docs, Sheets and Slides to docx, xlsx and pptx, `alt=media` for other files) and the start-token call of `delta` in `plugins/google_workspace.py`. Google `FileRef.drive_id` is always `None`. `access.role` is the source's own role word (`read`, `write`, `owner` for Graph; `reader`, `writer`, `owner` and so on for Drive). Graph principal ids are directory object ids as returned in `grantedToV2`; organisation-wide links map to a `domain` entry (`settings.domain`, else `entra_tenant`, else `organization`).

## Unverified

Endpoints, parameters and field names below were not confirmed against official pages, or the fetched page did not list them. Nothing was run against real Microsoft or Google services.

Microsoft:
- UNVERIFIED: `POST /search/query` with `entityTypes: ["driveItem"]` request body and the `resource` field names inside hits (`resource.id`, `name`, `webUrl`, `eTag`, `size`, `parentReference.driveId`, `file.mimeType`, `folder`). The search page confirmed only the `value[].hitsContainers[].hits[]` structure (with `hitId`, `rank`, `summary`, `resource`) and `from`/`size`/`query.queryString` for an `externalItem` example.
- UNVERIFIED: that Graph treats a double-quoted `queryString` as a phrase and ignores operators inside it.
- UNVERIFIED: driveItem field names used for `FileRef` (`id`, `name`, `size`, `webUrl`, `eTag`, `lastModifiedDateTime`, `folder`, `file.mimeType`, `parentReference.id`, `parentReference.driveId`). The children page showed only `name`, `size`, `file`, `folder` and the `@odata.nextLink` paging.
- UNVERIFIED: `link.scope` values `anonymous`, `organization`, `users` (the permission pages showed only `existingAccess`), the `group` and `siteGroup` keys of the identity set, and `grantedToIdentitiesV2` for link grants beyond the documented `user` and `siteUser` shape.
- UNVERIFIED: item-scoped delta `GET /drives/{drive-id}/items/{item-id}/delta`. The delta page lists only root-level paths (`/drives/{id}/root/delta` and siblings). The ingestion adapter calls `delta` with `item_id`; on OneDrive for Business and SharePoint item-scoped delta may be refused by the service, which would surface as an upstream error. There is deliberately no silent fallback to root delta, because that would return changes outside the shared folder.
- UNVERIFIED: that every SharePoint download redirect host matches `*.sharepoint.com`; personal OneDrive downloads redirect elsewhere (the `/content` page showed a `1drv.com` host) and would be blocked by the allow-list until that host is added to the manifest.

Google:
- UNVERIFIED: PKCE parameters (`code_challenge`, `code_challenge_method=S256`, `code_verifier`) on the web-server flow (not visible in the fetched part of the page); the refresh request parameters (`grant_type=refresh_token`, `refresh_token`, `client_id`, `client_secret`); `include_granted_scopes` is not used.
- UNVERIFIED: the `fields` parameter on `permissions.list` and `changes.list` (the pages did not list it; it is Google's standard partial-response parameter), and the field names of the File, Permission and Change resources (`md5Checksum`, `version`, `webViewLink`, `modifiedTime`, `parents`, `emailAddress`, `domain`, `type` values `user|group|domain|anyone`, `changes[].removed`, `fileId`, `file`, `file.trashed`). Resource pages were not fetched.
- UNVERIFIED: Drive `q` escaping rule (`\'` for quotes, `\\` for backslashes) from the search guide, which was not fetched; `corpora=allDrives` paging behaviour; the error Drive returns for exports above 10 MB.

Verified from official pages (fetched during the build): Entra on-behalf-of parameters and token endpoint; Google authorize and token endpoints and `access_type=offline`; Graph shares encoding and `/shares/{id}/driveItem`; Graph delta root path, `token`, `@odata.nextLink`, `@odata.deltaLink` and the empty `deleted` facet; Graph `/content` 302 to a pre-authenticated URL with no Authorization header needed; Graph permission `roles` values; Drive `files.list`, `files.export` (`mimeType`, 10 MB limit), `changes.list` (`pageToken`, `includeRemoved`, `nextPageToken`, `newStartPageToken`), `changes.getStartPageToken` (`startPageToken`), `permissions.list` paths, and the Office export MIME types.

## Documentation pages consulted

- https://learn.microsoft.com/en-us/entra/identity-platform/v2-oauth2-on-behalf-of-flow
- https://developers.google.com/identity/protocols/oauth2/web-server (read up to character 100000 of 125403; the tail with refresh details was not read)
- https://learn.microsoft.com/en-us/graph/api/search-query?view=graph-rest-1.0
- https://learn.microsoft.com/en-us/graph/api/shares-get?view=graph-rest-1.0
- https://learn.microsoft.com/en-us/graph/api/driveitem-list-children?view=graph-rest-1.0
- https://learn.microsoft.com/en-us/graph/api/driveitem-get-content?view=graph-rest-1.0
- https://learn.microsoft.com/en-us/graph/api/driveitem-list-permissions?view=graph-rest-1.0
- https://learn.microsoft.com/en-us/graph/api/resources/permission?view=graph-rest-1.0
- https://learn.microsoft.com/en-us/graph/api/driveitem-delta?view=graph-rest-1.0
- https://developers.google.com/workspace/drive/api/reference/rest/v3/files/list
- https://developers.google.com/workspace/drive/api/reference/rest/v3/files/export
- https://developers.google.com/workspace/drive/api/reference/rest/v3/permissions/list
- https://developers.google.com/workspace/drive/api/reference/rest/v3/changes/list
- https://developers.google.com/workspace/drive/api/reference/rest/v3/changes/getStartPageToken
- https://developers.google.com/workspace/drive/api/guides/ref-export-formats
