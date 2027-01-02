# Decisions

Append one entry per decision: date, context, decision, consequences. Written by the `architect` subagent, approved by the user when it changes a fixed contract or a security rule.

## 2026-12-17 Portable core on Kubernetes

Context: Azure first, must also run on AWS and on-premises; one code base.
Decision: Temporal, PostgreSQL with pgvector, Redis or Valkey, NATS JetStream, S3-compatible storage; adopt Centrifugo, Docling, LiveKit, WhisperLiveKit and WhisperX instead of building equivalents.
Consequences: the team operates Temporal and Centrifugo; no cloud-specific service is required.

## 2026-12-18 First connectors and bindings

Context: connector harness needed, starting small.
Decision: Microsoft 365 and Google Workspace first; declarative REST and plugin bindings built; MCP and A2A bindings designed, not built.
Consequences: the harness refuses `mcp` and `a2a` manifests until T18 and T19.

## 2026-12-18 Service composition and configuration

Context: T6. Components exist as libraries; the only runnable path (`genflow/worker.py:main`) wires in-memory fakes. Deployment targets are Kubernetes on Azure first, then AWS and on-premises, from one code base. T7 to T11 build on this entry. Constraints: no plugin framework, no dependency-injection library, plain functions and dataclasses; components never import each other; credentials never in YAML, logs, exceptions or readiness output.

Decision: one flat `Settings` model read only from environment variables (infrastructure addresses and secrets), plus YAML files for data that a deployment edits (platform config, host-port spec, rate limits, connector manifests). Each value has exactly one source; nothing in YAML overrides the environment or the reverse. A new package `aiplane.services` is the composition root and holds every entrypoint; `aiplane.wiring` keeps its adapters and is used from there. Production is the default mode; in-memory stand-ins exist only under `AIPLANE_MODE=dev` and are announced at startup and on every health response.

Options rejected:
- pydantic-settings or a layered config (YAML with env overrides): new dependency, and two sources per value make "where did this come from" a support question. A plain `load_settings(environ)` over an explicit field table is 60 lines.
- Entrypoints as `aiplane.<component>.main` (as T7 was first worded): an entrypoint composes several components, so placing it inside one component makes that component import the others. Entrypoints live in `aiplane.services` instead.
- Platform code reading Azure Key Vault, AWS Secrets Manager or Vault for infrastructure secrets: the cluster already projects secrets into pods (External Secrets Operator or the Secrets Store CSI driver on Azure and AWS; Vault Agent or ESO on-premises). The code reads environment variables only and stays cloud-neutral. Vault adapters (T13) are still needed for one thing: writable connector secrets (refresh tokens in the `auth_code` flow).

### 1. Settings

Module `src/aiplane/services/settings.py`.

```python
Mode = Literal["production", "dev"]

class Settings(BaseModel):            # model_config = ConfigDict(frozen=True)
    ...fields below...
    def require(self, *fields: str) -> None: ...   # raises SettingsError naming every missing ENV VAR at once

class SettingsError(ValueError): ...  # message lists env var names only, never values

def load_settings(environ: Mapping[str, str] = os.environ) -> Settings: ...
```

`load_settings` reads the table below by explicit name (no prefix scanning), converts types, and fails on a malformed value (for example a non-integer port) with the env var name. Secret fields are `pydantic.SecretStr | None`, so `repr(settings)` and validation errors never show them. Unknown `AIPLANE_*` variables are ignored.

| Field | Env var | Type | Default | Read by |
| --- | --- | --- | --- | --- |
| mode | `AIPLANE_MODE` | `production` or `dev` | `production` | all |
| log_level | `AIPLANE_LOG_LEVEL` | str | `INFO` | all |
| http_port | `AIPLANE_HTTP_PORT` | int | 8080 | the three APIs |
| health_port | `AIPLANE_HEALTH_PORT` | int | 8081 | workers, bridge |
| config_path | `AIPLANE_CONFIG_PATH` | path | none; dev: `config/default.yaml` | retrieval, chat, workers |
| host_ports_path | `AIPLANE_HOST_PORTS_PATH` | path | none; dev: every port `memory` | retrieval, job, chat, workers |
| rate_limits_path | `AIPLANE_RATE_LIMITS_PATH` | path | none = `RateConfig()` defaults | chat, workers |
| connector_manifest_dir | `AIPLANE_CONNECTOR_MANIFEST_DIR` | path | none = connectors off | chat, workers |
| secret_store | `AIPLANE_SECRET_STORE` | `env`, `file` (dev only), `azure_keyvault`, `aws_secrets_manager`, `vault` | `env` | anything resolving a `secret_ref` |
| secret_file_path | `AIPLANE_SECRET_FILE_PATH` | path | none | `file` store (dev only; key stays in `AIPLANE_SECRET_KEY`) |
| pg_url | `AIPLANE_PG_URL` | secret | none | retrieval, chat, workers |
| pg_pool_max | `AIPLANE_PG_POOL_MAX` | int | 10 | same |
| pg_migrate_url | `AIPLANE_PG_MIGRATE_URL` | secret | none | migrate only |
| embedding_dim | `AIPLANE_EMBEDDING_DIM` | int | none | migrate only |
| redis_url | `AIPLANE_REDIS_URL` | secret | none | job, chat, workers, bridge |
| temporal_address | `AIPLANE_TEMPORAL_ADDRESS` | str | none (required in dev too) | job, workers |
| temporal_namespace | `AIPLANE_TEMPORAL_NAMESPACE` | str | `default` | job, workers |
| temporal_tls_cert_path | `AIPLANE_TEMPORAL_TLS_CERT_PATH` | path | none | job, workers (both TLS paths or neither) |
| temporal_tls_key_path | `AIPLANE_TEMPORAL_TLS_KEY_PATH` | path | none | job, workers |
| temporal_tls_cert | `AIPLANE_TEMPORAL_TLS_CERT` | secret (PEM) | none | job, workers (cert and key together; not with the paths) |
| temporal_tls_key | `AIPLANE_TEMPORAL_TLS_KEY` | secret (PEM) | none | job, workers |
| temporal_tls_ca | `AIPLANE_TEMPORAL_TLS_CA` | secret (PEM) | none = public roots | job, workers (server CA) |
| nats_url | `AIPLANE_NATS_URL` | secret | none | workers, bridge |
| gateway_url | `AIPLANE_GATEWAY_URL` | str | none | retrieval, chat, workers |
| gateway_api_key | `AIPLANE_GATEWAY_API_KEY` | secret | none (optional: the gateway may authenticate the workload instead) | same |
| gateway_timeout_s | `AIPLANE_GATEWAY_TIMEOUT_S` | float | 60 | same |
| reranker_url | `AIPLANE_RERANKER_URL` | str | none = `NoopReranker` | retrieval, chat, workers |
| chat_partial_interval_s | `AIPLANE_CHAT_PARTIAL_INTERVAL_S` | float (seconds) | 0.05 (0 = every delta) | chat |
| centrifugo_api_url | `AIPLANE_CENTRIFUGO_API_URL` | str | none | bridge (required), chat (optional: publish answers) |
| centrifugo_api_key | `AIPLANE_CENTRIFUGO_API_KEY` | secret | none | same |
| worker_max_concurrent_activities | `AIPLANE_WORKER_MAX_CONCURRENT_ACTIVITIES` | int | none = Temporal default | workers |
| worker_graceful_shutdown_interactive_s | `AIPLANE_WORKER_GRACEFUL_SHUTDOWN_INTERACTIVE_S` | int (seconds) | 100 | worker interactive (must stay below its termination grace period) |
| worker_graceful_shutdown_bulk_s | `AIPLANE_WORKER_GRACEFUL_SHUTDOWN_BULK_S` | int (seconds) | 570 | worker bulk (must stay below its termination grace period) |
| worker_graceful_shutdown_ingest_s | `AIPLANE_WORKER_GRACEFUL_SHUTDOWN_INGEST_S` | int (seconds) | 570 | worker ingest (must stay below its termination grace period) |
| connector_approval_ttl_s | `AIPLANE_CONNECTOR_APPROVAL_TTL_S` | float (seconds) | 60 | chat, workers (connectors on): how often approvals are re-read |
| secret_store_prefix | `AIPLANE_SECRET_STORE_PREFIX` | str | none; required for a vault store | anything resolving a `secret_ref` with a vault store (one prefix per environment) |
| secret_store_azure_vault_url | `AIPLANE_SECRET_STORE_AZURE_VAULT_URL` | str | none; required for `azure_keyvault` | anything resolving a `secret_ref` |
| secret_store_aws_region | `AIPLANE_SECRET_STORE_AWS_REGION` | str | none; required for `aws_secrets_manager` | anything resolving a `secret_ref` |
| secret_store_vault_address | `AIPLANE_SECRET_STORE_VAULT_ADDRESS` | str | none; required for `vault` | anything resolving a `secret_ref` |
| secret_store_vault_token_file | `AIPLANE_SECRET_STORE_VAULT_TOKEN_FILE` | path | none; for `vault`, set this or the Kubernetes role, not both | anything resolving a `secret_ref` |
| secret_store_vault_kubernetes_role | `AIPLANE_SECRET_STORE_VAULT_KUBERNETES_ROLE` | str | none; for `vault`, set this or the token file, not both | anything resolving a `secret_ref` |

The existing env names `CONFIG_PATH`, `GATEWAY_URL`, `GATEWAY_API_KEY`, `TEMPORAL_ADDRESS`, `NAMESPACE` in `genflow/worker.py` go away with that function (see section 3).

Naming: `AIPLANE_<THING>_<ATTRIBUTE>`, upper case, URLs end in `_URL`, file paths in `_PATH` or `_DIR`, durations carry the unit (`_S`).

Secrets, two mechanisms, nothing else:
1. Infrastructure secrets are the secret-typed fields above. In Kubernetes each comes from a `secretKeyRef`; the Secret itself is synced from Key Vault, Secrets Manager or Vault by the cluster. Never in a ConfigMap, never in a values file.
2. A secret needed inside a YAML file (host-port HTTP auth header, sqlmap DSN, connector client secrets) is written as `{secret_ref: "<ref>"}`. At startup the composition replaces every such mapping, anywhere in the host-port spec, with `await secret_store.get(ref)`; a missing ref is a startup error naming the ref. With `AIPLANE_SECRET_STORE=env` the ref `host-api/token` reads `AIPLANE_SECRET_HOST_API_TOKEN` (existing `EnvSecretStore` rule). Connector secrets keep their existing `{secret_ref}/client_id` layout in the same store.

Guards: in production a plain string where the host-port spec expects a secret (the value half of `auth_header`, `dsn`/`password`/`token`/`api_key` keys) is a startup error; `AIPLANE_SECRET_STORE=file` is refused (single-process, development only per `docs/CONNECTORS.md`).

YAML files (all mounted read-only from ConfigMaps under `/etc/aiplane/` in Kubernetes; none holds a secret):

| File | Env var | Content | Loader |
| --- | --- | --- | --- |
| platform config | `AIPLANE_CONFIG_PATH` | models, tiers, artifact types, personas, prompts | existing `core.config.load_config` |
| host-port spec | `AIPLANE_HOST_PORTS_PATH` | one key per port, same shape as `build_ports` spec, plus `secret_ref` mappings | `services.compose.load_host_port_spec` then `build_ports` |
| rate limits | `AIPLANE_RATE_LIMITS_PATH` | `RateConfig` fields | `RateConfig.model_validate(yaml)` |
| connector manifests | `AIPLANE_CONNECTOR_MANIFEST_DIR` | one manifest per file | existing `connectors.manifests.load_manifests` |

Host-port spec example:

```yaml
token_verifier:     {adapter: http, base_url: "http://host-api.host.svc:8080/ai/auth",
                     auth_header: ["Authorization", {secret_ref: host-api/token}]}
principal_resolver: {adapter: http, base_url: "http://host-api.host.svc:8080/ai"}
document_source:    {adapter: http, base_url: "http://host-api.host.svc:8080/ai"}
result_sink:        {adapter: http, base_url: "http://host-api.host.svc:8080/ai"}
notification_sink:  {adapter: http, base_url: "http://host-api.host.svc:8080/ai"}
```

YAML lists become tuples where `build_ports` expects a tuple (`auth_header`); `load_host_port_spec` does that conversion. In production `adapter: memory` is a startup error for every port, `tool_provider` included.

### 2. Composition root

Package `src/aiplane/services/` (the only place besides `aiplane.wiring` allowed to import more than one component):

```
services/settings.py      Settings, load_settings, SettingsError
services/compose.py       Resources and every builder below
services/health.py        add_health_routes, serve_health, Check
services/jobwatch.py      requester bookkeeping for the bridge
services/retrieval_api.py, job_api.py, chat_api.py, worker.py, bridge.py, migrate.py   entrypoints
```

Import rule: `compose.py` imports only the standard library, `aiplane.core` and `aiplane.services.settings` at module level. Each builder imports the component and third-party package it needs inside the function, so a slim image (T10) that lacks, say, `temporalio` can still import `compose.py`.

```python
Check = Callable[[], Awaitable[None]]          # raises on failure

@dataclass
class Resources:
    """What one process opened: readiness checks, close order, and the dev stand-ins it fell back to."""
    settings: Settings
    checks: dict[str, Check] = field(default_factory=dict)
    in_memory: list[str] = field(default_factory=list)
    _closers: list[Callable[[], Awaitable[None]]] = field(default_factory=list)
    def on_close(self, fn: Callable[[], Awaitable[None]]) -> None: ...
    def stand_in(self, name: str) -> None: ...      # dev only: records name, logs the warning; raises SettingsError in production
    async def aclose(self) -> None: ...             # reverse order; logs and continues past a failing closer

# infrastructure clients: each registers its readiness check and closer on `res`
async def open_pg_pool(res: Resources) -> AsyncConnectionPool | None      # pool opened with wait=False; None only in dev
def open_redis(res: Resources) -> Redis | None                            # redis.asyncio.from_url; None only in dev
async def connect_temporal(res: Resources) -> temporalio.client.Client    # lazy=True, pydantic_data_converter, TLS if paths set
async def connect_bus(res: Resources) -> EventBus                         # NatsBus, or InMemoryBus (dev)
def build_llm(res: Resources) -> LLMClient                                # GatewayLLMClient, or FakeLLM (dev)
def build_limiter(res: Resources, redis: Redis | None) -> TokenLimiter    # RedisTokenLimiter with RateConfig from YAML, or InMemoryTokenLimiter (dev)
def build_publisher(res: Resources) -> Publisher                          # RealtimePublisher, or InMemoryPublisher (dev)
def build_secret_store(res: Resources) -> SecretStore                     # EnvSecretStore; EncryptedFileSecretStore only in dev

# data loaded from YAML
def load_platform_config(res: Resources) -> PlatformConfig
async def load_host_port_spec(res: Resources, secrets: SecretStore) -> dict[str, dict[str, Any]]
async def build_host_ports(res: Resources, secrets: SecretStore) -> HostPorts   # build_ports(load_host_port_spec(...)); every port memory in dev when no file

# component assemblies
def build_retrieval(res: Resources, config: PlatformConfig, llm: LLMClient,
                    pool: AsyncConnectionPool | None, ports: HostPorts) -> RetrievalService
    # PostgresChunkStore(connection_factory=pool.connection) or InMemoryChunkStore (dev);
    # CachedEmbedder(llm, config.embed_model); HttpReranker if reranker_url else None
def build_connectors(res: Resources, secrets: SecretStore, pool: AsyncConnectionPool | None) -> Connectors | None
    # None when no manifest dir. Otherwise DefaultConnectorHarness(ManifestRegistry, ConnectionStore,
    # TokenBroker(secrets, client_factory_for()), AuditSink). Persistent ConnectionStore, approvals
    # and audit sink come from T9; until then production raises NotImplementedError("... T9"), dev uses in-memory.
async def build_genflow_deps(res: Resources) -> GenflowDeps
def build_agent_runtime(res: Resources, config: PlatformConfig, llm: LLMClient, limiter: TokenLimiter,
                        retrieval: RetrievalService, ports: HostPorts,
                        connectors: Connectors | None, publisher: Publisher | None,
                        pool: AsyncConnectionPool | None) -> AgentRuntime

@dataclass
class Connectors:
    harness: DefaultConnectorHarness
    manifests: ManifestRegistry
    connections: ConnectionStore
    tools: ConnectorToolProvider
```

Each entrypoint module exposes a build function (tested) and `main()` (not tested beyond import):

```python
# retrieval_api.py
REQUIRED = ("config_path", "host_ports_path", "pg_url", "gateway_url")
async def build_app(settings: Settings) -> tuple[FastAPI, Resources]
# job_api.py
REQUIRED = ("host_ports_path", "temporal_address", "redis_url")
async def build_app(settings: Settings, *, temporal: Client | None = None) -> tuple[FastAPI, Resources]
# chat_api.py
REQUIRED = ("config_path", "host_ports_path", "pg_url", "redis_url", "gateway_url")
async def build_app(settings: Settings) -> tuple[FastAPI, Resources]
# worker.py
POOLS = {"interactive": (INTERACTIVE_QUEUE,), "bulk": (BULK_QUEUE,), "ingest": (INGEST_QUEUE,), "all": ALL_QUEUES}
REQUIRED = ("config_path", "host_ports_path", "pg_url", "redis_url", "temporal_address", "nats_url", "gateway_url")
async def build(settings: Settings, pool: str, *, temporal: Client | None = None) -> tuple[list[Worker], Resources]
# bridge.py
REQUIRED = ("nats_url", "redis_url", "centrifugo_api_url", "centrifugo_api_key")
async def build(settings: Settings) -> tuple[BusToRealtimeBridge, Resources]
# migrate.py
REQUIRED = ("pg_migrate_url", "embedding_dim")
async def run(settings: Settings) -> None
```

`main()` in each: `settings = load_settings()`; in production `settings.require(*REQUIRED)` first, so a misconfigured pod fails before opening anything; configure logging; build; serve; on SIGTERM stop serving, then `await resources.aclose()`. The `temporal=` keyword is the one test seam, because Temporal has no in-memory stand-in.

What each service composes:

| Service | Composition |
| --- | --- |
| retrieval API | `retrieval.api.create_app(build_retrieval(...), ports.token_verifier)` + health routes |
| job API | `genflow.api.create_app(temporal, ports.token_verifier, on_job_created=jobwatch.remember(redis))` + health routes |
| chat API | `agents.api.create_app(build_agent_runtime(...), ports.token_verifier)` + health routes. Retriever = the in-process `RetrievalService`. Tools = `connectors.tools` when connectors are on, else `ports.tool_provider`; both configured is a startup error. `publish = realtime_publish(publisher)` only when Centrifugo is configured. Conversations: PostgreSQL store from T9 (production raises `NotImplementedError` naming T9 until then; dev in-memory). |
| workers | `GenflowDeps(llm, limiter, config, bus, ports.document_source, ports.result_sink, ports.notification_sink, ingestor=RetrievalIngestor(retrieval), retriever=retrieval, cache=PostgresActivityCache(pool), transcripts=..., trees=...)`. Trees: PostgreSQL store from T9 (same rule as conversations). Transcripts: until the segment store (T9) and speech bindings (T20) exist, production uses a source that raises `NonRetryable("no transcript store configured")` so minutes jobs fail fast and other jobs run; dev uses `FakeTranscriptSource`. Same deps for every pool; the pool only selects queues. |
| bridge | `BusToRealtimeBridge(bus.subscribe, publisher, jobwatch.lookup(redis, ports.session_context))`, NATS queue group `aiplane-bridge` so replicas share the stream instead of duplicating messages |

Cross-component wiring stays in `aiplane.wiring` (adapters such as `RetrievalIngestor`) and `aiplane.services.jobwatch`; components keep their current imports.

Small library changes T7 makes (none touches a fixed contract):
- `genflow.api.create_app(client, token_verifier, on_job_created: Callable[[Identity, str], Awaitable[None]] | None = None)`: called with the identity and workflow id after a start, including the duplicate-key case.
- `services.jobwatch`: `remember(redis) -> Callable[[Identity, str], Awaitable[None]]` does `SADD aiplane:jobwatch:{tenant_id}:{job_id} {user_id}` with a 7-day `EXPIRE`; `lookup(redis) -> Callable[[str, str], Awaitable[list[str]]]` returns the members. Reason: `JobEvent` carries no user, and adding one would change a fixed contract; the job API is the one place that knows who asked.
- `core.bus.NatsBus.subscribe(prefix: str, handler: Handler, queue: str = "") -> None` (async): prefix `ai.` maps to the NATS subject `ai.>`. `BusToRealtimeBridge.start` becomes `async` and awaits the subscribe result when it is awaitable, so `InMemoryBus.subscribe` still works.
- Bridge: ignore payloads on job subjects that have no `kind` without a warning. Today `fetch_and_parse` publishes `pack.outlined` on `ai.{t}.job.{id}.outlined`, which would log a "malformed" warning per document.
- `genflow.worker.build_workers` and `run_worker` gain `max_concurrent_activities: int | None = None`. Delete `_fake_deps_from_env`, `_main` and `main` from `genflow/worker.py`; update `docs/GENFLOW.md` accordingly.
- Remove the `/healthz` routes from `retrieval/api.py` and `agents/api.py`; health is added by the service layer.
- `pyproject.toml`: add `psycopg-pool>=3.2` to the `retrieval` and `genflow` extras (`psycopg_pool` is not installed today); `nats-py` stays in `bus`.

Retrieval stays in-process in the chat API and the workers. They need PostgreSQL anyway (conversations, activity cache, trees, chunk writes during ingest), so an HTTP hop would add a service-to-service trust path and save no database access. T8 is therefore deferred, not needed for T7 (see "Reverse if"). Database privileges are separated by role instead, one DSN per deployment: `aiplane_retrieval` (read chunks), `aiplane_chat` (read chunks, read/write conversations), `aiplane_worker` (read/write chunks, cache, trees, sources), `aiplane_owner` (migrations only). Row-level security applies to all but the owner.

### 3. Entrypoints

| Process | Module | Command | Extras for its image | Port | Scales on |
| --- | --- | --- | --- | --- | --- |
| retrieval API | `aiplane.services.retrieval_api` | `python -m aiplane.services.retrieval_api` | retrieval, otel, bus | 8080 | HPA, CPU |
| job API | `aiplane.services.job_api` | `python -m aiplane.services.job_api` | genflow, limiter, connectors, staging, otel | 8080 | HPA, CPU |
| chat API | `aiplane.services.chat_api` | `python -m aiplane.services.chat_api` | agents, retrieval, ctxbuild, limiter, realtime, connectors, otel, bus | 8080 | HPA, CPU |
| interactive worker | `aiplane.services.worker` | `python -m aiplane.services.worker interactive` | genflow, retrieval, ctxbuild, limiter, bus, connectors, parsing, otel | 8081 health | KEDA, `aiplane-interactive` backlog |
| bulk worker | same | `python -m aiplane.services.worker bulk` | same | 8081 | KEDA, `aiplane-bulk` backlog |
| ingest worker | same | `python -m aiplane.services.worker ingest` | same | 8081 | KEDA, `aiplane-ingest` backlog |
| parse worker | same | `python -m aiplane.services.worker parse` | same | 8081 | KEDA, `aiplane-parse` backlog |
| bus-to-realtime bridge | `aiplane.services.bridge` | `python -m aiplane.services.bridge` | realtime, bus, limiter, otel, pg | 8081 | fixed 2 replicas |
| schema migration | `aiplane.services.migrate` | `python -m aiplane.services.migrate` | retrieval, genflow, speech, connectors, agents, otel | none | Helm pre-install/pre-upgrade Job |

2026-12-19: job API gains connector access for source routes; database role aiplane_job; Secret aiplane-job-db.

2026-12-26: every image gains the `otel` extra (approved with telemetry); the retrieval and chat API images also gain `bus` (the audit bus sink needs nats-py). The first cluster run of the observability certification found the build had omitted them.

2026-12-27: the bridge image also gains the `pg` extra (psycopg and psycopg-pool, for the durable job-watch store; used only when `components.bridge.database` is on).

2026-12-24: job API image gains the `staging` extra (boto3): with connectors and `config.stagingS3Bucket` the job API opens the staging bucket at start-up and crash-looped on the first local-cluster run without it.

`python -m aiplane.services.worker all` runs every queue in one process for small installs. APIs run one uvicorn process per pod (`uvicorn.Server` started from `main()`, no `--workers`); scale by replicas. `migrate` runs `PostgresChunkStore.create_schema(embedding_dim)`, `PostgresActivityCache.ensure_schema()` and, after T9, the store schemas, as the owner role; services never create schema.

Libraries, not processes:
- Connector harness: inside the chat API (tool calls) and the ingest worker (source adapters). Its calls are request-scoped and its policy needs the caller's identity in the same process. The OAuth `auth_code` callback endpoint, when built, goes on the chat API.
- Sources (`retrieval.sources`): inside the ingest worker; T12's sync workflow runs on the ingest queue. No registration HTTP API exists or is decided here.
- ctxbuild and limiter: per-call libraries in every model-calling process. The Redis limiter is shared state already.
- Realtime token issuer: called by the host's login or join endpoint (`docs/REALTIME.md`), not by aiplane.
- Speech and live insights: no process until T20. The live pass will be its own process because it holds audio streams.

### 4. Health and readiness

`services/health.py`:

```python
def add_health_routes(app: FastAPI, res: Resources) -> None
async def serve_health(res: Resources, alive: Callable[[], bool], port: int, stop: asyncio.Event) -> None   # workers and bridge
```

- `/healthz` (liveness) checks nothing external: 200 `{"status": "ok", "mode": ..., "in_memory": [...]}` while the process can answer. For workers and the bridge, `alive()` must also be true: every Temporal `Worker.run` task is still running (a crashed worker task means 503 and a restart), or the bridge's NATS connection is not closed. An outage of PostgreSQL or the gateway never restarts pods.
- `/readyz` runs every check in `res.checks` concurrently, 2 s timeout each. 200 if all pass, else 503. Body `{"status": "ready"|"not_ready", "checks": {"pg": "ok"|"failed"|"timeout"}, "mode", "in_memory"}`. Exception type and message are logged at WARNING, never returned (a DSN can appear in a psycopg error).
- Checks registered by the builders: `pg` (`SELECT 1` on a pooled connection), `redis` (`PING`), `temporal` (`client.service_client.check_health()` must return true), `nats` (`flush` with a 1 s timeout). Dev stand-ins register no check.
- Per service: retrieval API `pg`; job API `temporal`, `redis`; chat API `pg`, `redis`; workers `pg`, `redis`, `temporal`, `nats`; bridge `nats`, `redis`.
- Not readiness checks: the gateway, the host's HTTP ports, Centrifugo and the reranker. They fail per request with their own retries and breakers, and taking every pod out of service for them helps nobody.
- Startup: configuration errors (missing env, invalid YAML, unknown adapter, unresolved `secret_ref`) exit non-zero before anything listens. Network clients connect without blocking where the library allows (pool `open(wait=False)`, Temporal `lazy=True`, redis-py is lazy), so start order in the cluster does not matter and readiness reports the gap. If nats-py cannot retry its first connection (check the installed version before relying on it), the process exits and Kubernetes restarts it.

### 5. Dev mode

- Only `AIPLANE_MODE=dev` enables it. The default is production, and the Helm charts (T11) set `AIPLANE_MODE=production` in the template without exposing it as a value.
- Production: a missing required setting, `adapter: memory` in the host-port spec, the file secret store, or a store that only exists in memory is a startup error. No silent fallback anywhere.
- Dev: every infrastructure setting that is absent gets an in-memory stand-in through `Resources.stand_in(name)`. Each logs one WARNING at startup, `AIPLANE DEV MODE: <name> is in memory; nothing is persisted or shared between processes`, and is listed in `in_memory` on `/healthz` and `/readyz`. A setting that is present is always used for real, so `deploy/compose` plus `AIPLANE_MODE=dev` gives real PostgreSQL, Redis, Temporal, NATS and Centrifugo with only the missing pieces (gateway, T9 stores) in memory.
- Temporal has no stand-in; job API and workers need `AIPLANE_TEMPORAL_ADDRESS` even in dev (compose runs the dev server).
- Dev identities come from the host-port spec (`token_verifier: {adapter: memory, tokens: {...}}`), accepted only in dev.

### 6. Tests that prove wiring without external services

New `tests/services/`, offline, using existing fakes and `tests/genflow/fake_temporal.py`:
1. Settings: env names map to fields; defaults; one `SettingsError` lists every missing env var for a service's `REQUIRED`; `repr(settings)` and error text never contain a secret value.
2. For each API (`retrieval_api`, `job_api`, `chat_api`): `build_app` in dev mode with no infrastructure env, driven through `httpx.ASGITransport`. `/healthz` is 200 with `mode: dev` and the expected `in_memory` names; `/readyz` is 200; one real route works with a dev token and is 401 without. The job API test uses the fake Temporal client via `temporal=`.
3. Production refusals, with no network attempted: `main`-equivalent path with an empty environment fails on `require`; `adapter: memory` in the host-port spec, a plain-string `auth_header` value, `AIPLANE_SECRET_STORE=file` and an unresolved `secret_ref` each raise at build time.
4. Secret resolution: a spec with `{secret_ref: host-api/token}` and `AIPLANE_SECRET_HOST_API_TOKEN` set produces an HTTP adapter carrying that header (asserted with a mock transport); the value does not appear in any log record (caplog).
5. Readiness: a `Resources` with a failing check and a hanging check returns 503 within the timeout bound, names both checks, and contains no exception message.
6. Workers: `POOLS` maps each pool to the right queues; `build_genflow_deps` in dev returns deps satisfying every genflow port. Constructing real `Worker`s is an integration test.
7. Bridge end to end in process: job API creates a job (fake Temporal, fakeredis) so jobwatch records the user; a `JobEvent` published on an `InMemoryBus` reaches `InMemoryPublisher` on that user's channel; a `pack.outlined` payload produces no message and no warning.
8. Import boundaries: an AST scan asserts no module under `aiplane/<component>/` imports another component or `aiplane.services`, and a subprocess test asserts `import aiplane.services.compose` does not load `temporalio`, `psycopg`, `redis` or `nats`.
9. Integration (marked, skip when absent): each entrypoint started against `deploy/compose` in dev mode reaches `/readyz` 200 with real PostgreSQL, Redis, Temporal and NATS.

Consequences:
- T7 builds `aiplane.services` as above. The T7 backlog wording `aiplane.<component>.main` is superseded.
- T7 can be accepted in dev mode against compose. Production mode for the chat API and workers depends on T9 (conversation and tree stores; connection store, approvals and audit sink when connectors are on). Schedule T9 before production rollout.
- T8 is deferred.
- T10 builds one image per process row using the listed extras. T11 builds one Deployment per row, a pre-upgrade Job for `migrate`, ConfigMaps for the four YAML inputs, Secrets for the secret fields, and per-cloud values that differ only in addresses, secret sync and storage classes.
- Job progress to browsers is best-effort: core NATS, at-most-once. Clients already refetch `GET /v1/jobs/{id}` on reconnect, and completed and failed jobs also go through `NotificationSink`.

Risks, and what would reverse this:
- If chat or worker connection counts overload PostgreSQL, or the chunk store moves out of PostgreSQL, build T8 (HTTP retriever). It then needs an internal service credential with on-behalf-of tenant and user, which is a security decision for the user.
- If lost progress events become a product complaint, move the bridge subscription to a JetStream durable consumer. Only `NatsBus.subscribe` and the bridge change.
- If a customer forbids secrets as environment variables (some on-premises policies), add file-mounted secrets: a `_FILE` suffix convention read by `load_settings`. That is additive.

## 2026-12-18 Four open points settled with the recommended option

Context: four questions were left open after the first build waves. The product owner asked for the recommended approach to be taken on each.

1. **Scheduled sync of SharePoint and Google Drive uses an app-only identity, not a stored user token.** Microsoft 365: an Entra application with `Sites.Selected`, granted read on the specific sites that hold the shared libraries. Google Workspace: a service account added as a reader to the specific shared drives. The app identity is used only by the scheduled sync on the ingest worker. Interactive actions (registering a link, searching, fetching in chat) keep using the signed-in user's delegated access, so a user can only register a link they can open themselves. Source permissions are still mirrored onto the indexed content, so what each user can find is unchanged. Rejected: stored per-user refresh tokens (sync breaks when that person leaves or their sign-in is revoked, and it puts long-lived user tokens in the vault); no unattended sync (stale packs and late revocations).
2. **Job progress notifications stay best-effort.** Clients refetch job status on reconnect; the job API is the source of truth. A durable consumer is added only if lost progress updates become a real complaint.
3. **Sources are registered through an HTTP endpoint, not by the host importing the library.** The components run as separate services, so the host cannot call the library. The endpoints live on the job API service (`POST /v1/sources`, `POST /v1/sources/{id}/sync`, `POST /v1/sources/{id}/freeze`, `GET /v1/sources/{id}`), with identity taken from the verified token as everywhere else. Registration validates the link with the caller's own access, then creates the sync schedule.
4. **Search stays in-process in the chat and worker pods**, each under its own restricted database role with row-level security. The HTTP search client stays in the repository, unused, for hosts that want pods with no database access later.

Consequences: connector manifests gain an optional app-only credential used for scheduled sync only; the worker registers the sync workflow; the job API gains the source endpoints; T21 is closed and replaced by T22 to T24 in the backlog.

## 2026-12-19 Connector search in insight generation (T17) — accepted with the restriction in "Five open points settled" below

Context: personas should use approved connector search operations during insight generation, with the same policy and audit as chat. Generation runs in the genflow worker, which receives no roles; the harness needs them. Fixed contracts must not change.
Decision: `generate_insight` pre-fetches like chat. It runs tools only after document passages are found, when the retrieval profile has `connector_tools: true`, `GenflowDeps.tools` is set, roles and user id are present, and the tool is in `persona.allowed_tools` (empty means none). Roles come from the verified token via `InsightsInput.roles`. Each tool runs in parallel under its own timeout (listing tools: 5 s); failures are recorded in `content["tool_errors"]` as name and exception type only and never fail the item. The worker uses the same harness as chat, so policy and audit are identical. No user token is carried, so on-behalf-of connectors are denied. Tool results are never cached. This amends the 2026-12-18 composition entry: the harness also runs in genflow workers, with identity captured at job creation.
Rejected:
- Resolving roles in the worker: needs a new port.
- A service identity with configured roles: privilege escalation.
- Caching tool results: skips policy and audit.
- Enabling tools whenever `allowed_tools` is set: silently changes existing personas.
Consequences: roles are fixed for the life of a job; retries repeat audited calls; changed tool results give a new artifact id on rerun.
Open (needs user):
1. Who may see artifacts built from one user's connector content. No persona enables `connector_tools` until decided.
2. Confirm running the connector harness in generation workers.

## 2026-12-19 MCP client binding (T18) — accepted with the scheduled drift check in "Five open points settled" below

Context: `binding: mcp` raises NotImplementedError. Only `src/aiplane/connectors/bindings/` and its tests may change; contracts, harness, manifests and conformance are fixed. No MCP SDK is installed. Current MCP revision is 2026-07-28 (stateless Streamable HTTP, no initialize, no sessions).

Decision:
- Client for revision 2026-07-28 only, hand-written JSON-RPC over the harness's guarded httpx client. 2025-11-25 and older servers (initialize, Mcp-Session-Id) are not supported.
- Manifest: `base_url` is the MCP endpoint URL. One operation per MCP tool: `name` is local (`[a-z][a-z0-9_]*`), `description` is what the model sees, `input_schema` is the author's schema (root `additionalProperties: false` required), `binding_config: {tool: <MCP tool name>, definition: <the server's Tool object from tools/list, verbatim>}`. No other binding_config keys, no custom headers.
- Pinning is the existing whole-manifest fingerprint over `definition`. The call path never reads tools/list: arguments are checked against the pinned `input_schema`, and the model sees only the manifest's description. A server-side change does not reach the model or what is sent. `python -m aiplane.connectors.bindings.mcp check <manifest.yaml>` compares each pinned `definition` with the live tool (canonical JSON equality, missing tool = drift), prints the drifted tool names and exits 1. The operator then revokes (`aiplane.services.approve --revoke`) or re-pins and re-approves.
- Authoring: `python -m aiplane.connectors.bindings.mcp pin <endpoint-url>` pages tools/list (`cursor`; empty string is a valid cursor; a missing `nextCursor` ends it; at most 50 pages, each capped at 5 MB) through `EgressGuard([host])` + `guarded_client`, and prints YAML operations: snake-cased name, `kind: action` for every tool (the reviewer downgrades deliberately; annotations are untrusted hints), `description` copied for review, `input_schema` = inputSchema with root `additionalProperties: false` added, `binding_config` as above. An optional bearer token is read from env `AIPLANE_MCP_BEARER_TOKEN` and never printed.
- Config check `check_manifest(manifest)` in `bindings/mcp.py`, run at the start of `execute` before any traffic, raises `BindingConfigError(ConnectorError)` (new, in `bindings/base.py`): needs `base_url`; per operation, `tool` is a non-empty string, `definition.name == tool`, `definition.inputSchema` has root type `object` and no property carrying `x-mcp-header` (refused until the Mcp-Param rule is confirmed against the spec), `input_schema` has root `additionalProperties: false`.
- Request: one POST to `base_url`, redirects refused (`request_following(..., max_redirects=0)`), `asyncio.timeout(op.timeout_s)`. Headers: `Accept: application/json, text/event-stream`, `Content-Type: application/json`, `MCP-Protocol-Version: 2026-07-28`, `Mcp-Method: tools/call`, `Mcp-Name: <tool>` (plain if it matches `[A-Za-z0-9_.-]+`, else `=?base64?<standard base64 of UTF-8>?=`), `Accept-Encoding: identity` (added by `jsonrpc.call`, so A2A too), `Authorization: Bearer <token>` when a token is given. Body `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":tool,"arguments":args,"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientCapabilities":{},"io.modelcontextprotocol/clientInfo":{"name":"aiplane","version":<package version>}}}}`. tools/list uses the same headers minus Mcp-Name, Mcp-Method tools/list, params {_meta, cursor?}; result {resultType, tools[], nextCursor?}.
- Shared `bindings/jsonrpc.py` (also used by A2A): reads `application/json` with `read_capped`; reads `text/event-stream` incrementally from `aiter_bytes` with the same byte cap, ignores `:` lines and non-`data` fields, joins `data` lines, skips notifications and server requests, stops at the message whose `id` matches and that has `result` or `error`, then closes. Over the cap: `search`/`list` return an empty result with `truncated=True`, `fetch`/`action` raise `ResponseTooLarge`. HTTP >= 400 or a JSON-RPC `error` raises `UpstreamError(http_status, "jsonrpc error <code>")`: the code only, never the server's message or data. A missing or mismatched envelope raises `UpstreamError(status, "invalid jsonrpc response")`. Timeouts raise `ConnectorTimeout`; network errors raise `UpstreamError(None, "network error")`.
- Result: `resultType` missing or `"complete"` is mapped; `"input_required"` raises `UpstreamError(status, "mcp input_required not supported")`; any other value is invalid. `isError: true` raises `UpstreamError(status, "mcp tool error")` with no text. `content[]`: `text` items and embedded `resource` items with `text` become Passages (`chunk_id "{connector}:{op}:{i}"`, score `1/(1+i)`, `Citation(doc_id="{op}:{i}", external_source=connector)`); `resource_link` becomes `FileRef(item_id=uri, name, media_type=mimeType, size, web_url=uri only if https)`; images, audio and blobs are dropped. `raw` = the result object (structuredContent stays there and is stripped unless `include_raw`). All remote text is data only.
- Tests (`tests/connectors/test_bindings_mcp.py`, fake server as an httpx transport in `tests/connectors/protocol_fakes.py`): `run_conformance` all ok for a search and an action tool, answering JSON and, separately, SSE with a notification and a `:` comment before the response; exact headers and `_meta`; base64 `Mcp-Name`; one request per call; -32022 at HTTP 400 gives the code only and no token in the exception or caplog; isError, input_required, an unknown resultType and a mismatched id each fail; each config-check failure raises before any request; `pin` paging and output; `check` reports a changed description and a removed tool.

Consequences: `executor_for("mcp")` returns `McpExecutor()`. The CONNECTORS.md promise "re-approved before any tool is callable" becomes "only pinned definitions are ever used; drift is reported by `check` and acted on by revocation" (needs the user's approval). Requested from other owners, not blocking: `validate_manifest` requires `base_url` for mcp/a2a and calls `bindings.check_manifest` via a lazy import; the CONNECTORS.md text is updated. Reverse if a required server only speaks 2025-11-25 or older, or if the user wants enforcement on every call (then conformance.py must stop injecting into tools/list for mcp first).

## 2026-12-19 A2A client binding (T19)

Context: `binding: a2a` raises NotImplementedError. A2A 1.0.0 (protocol version "1.0"), JSON-RPC binding. Same constraints as T18.

Decision:
- One method only: blocking `SendMessage` (`returnImmediately: false`). `GetTask`, `CancelTask` and streaming are not built. The agent card is not fetched or pinned: the author reads `/.well-known/agent-card.json` and sets `base_url` to the `supportedInterfaces[]` url whose `protocolBinding` is `JSONRPC` and `protocolVersion` is `1.0`. The model only sees the manifest's description.
- Manifest operation: `binding_config: {tenant?: <interface tenant>}`, no other keys. `input_schema` properties must be a subset of `query` (string, required), `context_id`, `task_id` (strings), with `additionalProperties: false`; `query` is the field the agent runtime sends to every search tool (`agents/runtime.py`, `connectors/tools.py`). Default to `kind: action`; mark `search` only for read-only agents. `check_manifest` in `bindings/a2a.py` enforces all this and needs `base_url`, raising `BindingConfigError` before any traffic.
- Request through `bindings/jsonrpc.py` (JSON only): POST `base_url`, redirects refused, headers `Content-Type: application/json`, `Accept: application/json`, `A2A-Version: 1.0`, `Authorization: Bearer <token>` when a token is given. Body `{"jsonrpc":"2.0","id":1,"method":"SendMessage","params":{"message":{"messageId":uuid4 hex,"role":"ROLE_USER","parts":[{"text":query}],"taskId"?,"contextId"?},"configuration":{"acceptedOutputModes":["text/plain","application/json"],"returnImmediately":false},"tenant"?}}`.
- Result must hold exactly one of `task` or `message`, else `UpstreamError(status, "invalid a2a result")`. `message`: its text parts become Passages. `task` by `status.state`: `TASK_STATE_COMPLETED` -> text parts of `artifacts[].parts` (falling back to `status.message.parts`) become Passages; `TASK_STATE_INPUT_REQUIRED` / `TASK_STATE_AUTH_REQUIRED` -> for `kind: search`, `UpstreamError(status, "a2a task <state>")` with no remote text (a model tool cannot continue a task, and the remote agent's question must not read as an answer); for other kinds, text parts of `status.message` become Passages and `next_cursor = task.id` (the caller continues by sending `task_id`); `FAILED`/`CANCELED`/`REJECTED` -> `UpstreamError(status, "a2a task <state>")`; `SUBMITTED`/`WORKING`/unknown -> `UpstreamError(status, "a2a task not finished")`. A remote task id or messageId over 256 characters is an invalid result. Passages: `chunk_id "{connector}:{task or message id}:{i}"`, score `1/(1+i)`, `Citation(doc_id=<task or message id>, external_source=connector)`. Data parts are only in `raw` (= the result object). JSON-RPC errors (-32001 to -32009 and standard codes) give the code only.
- Tests (`tests/connectors/test_bindings_a2a.py`, fake agent in `protocol_fakes.py`): `run_conformance` all ok; exact headers and body (ROLE_USER, returnImmediately false, unique messageId, taskId/contextId/tenant only when set); a message result; completed with artifacts; input_required on an action gives passages and next_cursor, and on a search raises with no remote text; a search tool from `ConnectorToolProvider` called with `{"query": ...}` passes validation; failed and working raise without remote text; both task and message raise; -32009 gives the code only with no token in the error or caplog; config-check failures raise before any request.

Consequences: `executor_for("a2a")` returns `A2aExecutor()`. A timed-out call leaves the remote task running (no task id is known, so it is not cancelled). Reverse (add `returnImmediately` plus `GetTask` polling from a workflow, and `CancelTask` on timeout) when agents run longer than an operation timeout. The card can be pinned later the same way as MCP definitions if card drift starts to matter.

## 2026-12-19 App-only identity for scheduled sync, without a contract change

Context: T22 to T24. The 2026-12-18 decision moved scheduled sync to an app-only identity. Its line "manifests gain an optional app-only credential" is not approval to edit connectors/contracts.py, and one OAuthConfig holds only one flow and scope list.
Decision: each provider gets a second manifest (m365_app, google_workspace_app), auth_mode service_account, flow client_credentials, read operations only. A tenant enables it as a connection with allowed_roles []; the delegated connection names it in settings.sync_connection_id, and both must agree on domain and entra_tenant. The interactive harness refuses app-only connections. Only harness.scheduled_view(), called solely from services/worker.py, uses them: no user token, no actions, no role check, audited as __source_sync__. Google service accounts use the JWT-bearer grant when {ref}/private_key exists. Assigned link and connector sources are refused on a schedule. The job API never ingests or syncs in-process.
Options rejected: an app-only field on ConnectorManifest (fixed-contract change); a "scheduled" flag or reserved role (any caller could set it).
Consequences: no contract change. Admins create and pair app connections and approve the new manifests.
Reverse if: pairings must be enforced by type, or a feature needs app-only access interactively (both need the user).

## 2026-12-19 Five open points settled with the recommended option

Context: the first squad run ended with five questions. The product owner's standing instruction is to take the recommended approach.

1. **Insights may use shared connections only.** An insight is a session artifact that every reader of the session can see, so it must never contain content fetched with one person's access. In insight generation the harness accepts a connection only when it authenticates as the organisation (service account, app-only or API key) AND a tenant administrator has set `settings.shared_in_artifacts: true` on that connection. Delegated-user connections are always refused there, whatever the persona allows. No fixed contract changes: the flag lives in `Connection.settings`. Rejected: leaving it to the host to restrict artifacts (moves a security rule out of the component that can enforce it); private per-user artifacts (changes a fixed contract and breaks the shared-session model).
2. **The connector harness may run in the generation workers**, limited to the shared connections of point 1. Workers never hold or receive a user token. This amends the 2026-12-18 composition decision, which limited the harness to the chat API and the ingest worker.
3. **MCP: pinned definitions on every call, plus a scheduled drift check that blocks.** The call path keeps using only the pinned tool definitions, so a changed description or schema on the server never reaches a model. In addition the ingest worker runs the existing `check` for every approved MCP manifest on a schedule (default hourly); a drifted manifest is marked blocked in the approval store and every call is denied until it is re-pinned and re-approved. `docs/CONNECTORS.md` is reworded to: "only reviewed definitions are ever used; a changed server is blocked within the check interval". Rejected: fetching the tool list on every call (doubles latency and load for no extra protection of what the model sees).
4. **Identity mapping is a naming convention, not a table.** Source grants map to namespaced principals: `entra:user:<object id>`, `entra:group:<object id>`, `google:user:<email>`, `google:group:<email>`, `google:domain:<domain>`. The host's `PrincipalResolver` returns the same strings for a user (from the Entra token's `oid` and group claims, or the Google account email and groups), so synced content is findable with no per-tenant map to maintain. `NamespacedIdentityMap` becomes the default in the job API and ingest worker; `StaticIdentityMap` stays for hosts that need explicit mapping. "Anyone with the link" grants still never widen access automatically. Sources with manually assigned access are synced on a schedule only when the person who registered them holds a role listed in `AIPLANE_SOURCE_ADMIN_ROLES`; otherwise they sync only when a user triggers it.
5. **App-only manifests pass their own conformance profile.** The conformance kit gains a `scheduled` profile that checks what matters for an unattended identity: every interactive call is refused, only `list` and `fetch` operations exist, no `action` operations, the allow-list is honoured, and the audit record names the app identity. The docs require a pass of the profile that matches the manifest, so no waiver is needed.

Consequences: tasks T25 to T31 in the backlog.

## 2026-12-19 Generic building blocks: no domain logic in the modules

Context: the product owner clarified the purpose. These modules are building blocks for any agentic AI application (retrieval, durable jobs, agents, real-time, speech, connectors), not a product for one application. Applications pick the modules they need. Modules stay loosely coupled, carry no business logic, and relate things through opaque ids. This instruction is the approval to change the fixed contracts as listed below.

Decision:
1. **No domain nouns in `aiplane`.** Agenda, minutes, meeting, slide and presenter are concepts of one application. They leave the module code, the contracts, the default config and the docs of the modules. A test scans `src/aiplane` for them and fails the build.
2. **Domain packs hold what is application-specific.** A new top-level package in this repository, `aiplane_packs/meetings`, holds the meeting application's artifact types, prompts, personas, its structure extractor (today's agenda detector), its item sources and its session-context adapter. It is the reference pack and the proof that a pack needs only configuration plus small plug-ins. `aiplane` never imports a pack.
3. **Generation is recipe-driven.** The four recipes already in the contracts become the only workflows: `ExtractOrGenerateWorkflow`, `MapReduceWorkflow`, `PerItemWorkflow`, `TranslateWorkflow`. A job type is an artifact type name from configuration. Three plug-in ports let a pack supply what is specific: `StructureExtractor` (find a structure that already exists in a document tree), `ItemSource` (the items a recipe iterates over: outline entries, transcript windows, rows), and `EvidenceSource` (retrieval by default). `AgendaWorkflow`, `InsightsWorkflow` and `MinutesWorkflow` are removed; the meetings pack declares the same three outputs as artifact types on the recipes.
4. **Agents use a generic session context.** `MeetingStateSource` becomes `SessionContextSource`: named facts and an optional rolling text window for a session id. Routing rules that mention application concepts move to pack configuration. The live trigger reacts to generic context-change events and text-window drift.
5. **Speech is transcription, not meetings.** `AssistantSpans` becomes `ExcludedSpans` with a reason label. `Segment.source` changes from `meeting | assistant` to `primary | excluded` (contract change).
6. **Correlation by opaque ids only.** `tenant_id`, `user_id`, `session_id` and `doc_id` stay opaque strings owned by the host; `session_id` means any unit of work the host chooses (a meeting, a case, a ticket, a chat). An optional `correlation_id` is added to `JobRequest`, `JobEvent`, `AuditRecord` and log records and is passed through unchanged, so a host can follow one request across modules (contract addition, backward compatible).
7. **Identity comes from the identity provider, with no mapping table.** The user signs in through single sign-on; the host passes the provider's ids for that user and for the groups the provider says they belong to. Content from a source in the same provider is tagged with the same ids, so access matches without mapping source users or groups to application users. This replaces the "identity map" wording of the earlier decision: `NamespacedIdentityMap` is a pass-through that only adds the provider prefix.
8. **Each module installs and deploys alone.** A module depends on `aiplane.core` and on nothing else at import time except the documented `limiter` and `ctxbuild` libraries. The import-boundary test stays; the pack depends on modules, never the reverse.

Rejected: keeping meeting concepts built into speech, agents and generation (the earlier position); it made every other application carry one product's vocabulary and workflows.

Consequences: tasks T33 to T37 run before any further feature work, because T25 to T31 would otherwise be built on code that is about to change shape. Existing tests for agenda, insights and minutes move to the meetings pack and must keep passing there.

## 2026-12-19 Generic building blocks: exact contract, port and pack changes (T33 to T36)

Context: the "Generic building blocks" entry approved removing domain nouns and adding correlation ids; T33 asked for the exact shape. Confirmed by the architect.

Decision:
- Contracts. `Segment.source: Literal["primary","excluded"] = "primary"`; `JobRequest.correlation_id` and `JobEvent.correlation_id: str | None = None`; `AuditRecord.correlation_id: str | None = None` (last field) plus a nullable `ai_connector_audit.correlation_id` column (`ADD COLUMN IF NOT EXISTS`). `core/ports.py` is unchanged. `BlockKind` keeps `"slide"`: it names a file-format block, and removing it was not in the approved list (the guard exempts it).
- Correlation. Accepted only from the `X-Correlation-Id` header matching `^[A-Za-z0-9._:-]{1,128}$` (else 422), never rewritten or generated. A ContextVar and logging filter in `core/correlation.py`; HTTP middleware in services; a Temporal interceptor in genflow carries it from the workflow input to activities; the harness puts it on `AuditRecord`; workflows put it on every `JobEvent`.
- Ports stay inside their module. genflow: `StructureExtractor.extract(tree) -> list[StructureItem] | None`, `ItemSource.items(tenant_id, session_id, request_items) -> list[WorkItem]`, `EvidenceSource.evidence(EvidenceRequest) -> list[Passage]`. agents: `SessionContextSource.current(tenant_id, session_id) -> SessionContext | None` with `facts: dict[str, str]` and `recent_text`. Evidence sources are a closed set (`retrieval`, `transcript`); packs add extractors and item sources only.
- Recipes. `PlatformConfig.recipe_config[artifact_type]` is validated into genflow's `RecipeSpec` (queue, task, extractor, summarise, items, evidence, items_key, text_fields, reduce, wait_s). The job API copies the spec into `RecipeInput`, with tenant, user, roles and correlation id from the verified identity and header, never from the body. Routes come from configuration; retry-item works for map_reduce. Access filtering inside the retrieval query, tool opt-in, `ContextBuilder` plus `guarded_chat` and tenant checks are unchanged. Content keys `agenda_item` / `agenda_item_id` become `item_title` / `item_id`; request `agenda_items` becomes `items`.
- `ExcludedSpans.add/open(..., reason)`, `close`, `excluded(start, end) -> str | None`. The reason is not stored.
- Packs. `AIPLANE_PACKS` lists module names that services load with importlib. A pack exposes `CONFIG_PATH` (merged; a duplicate name is a startup error) and optionally `STRUCTURE_EXTRACTORS` and `ITEM_SOURCES`. `SessionContextSource` comes from an optional `session_context` plugin entry in the host-ports spec. The pack lives in `src/aiplane_packs/meetings`, in the same wheel; a boundary test forbids `aiplane` from importing it.
- Guard. `tests/test_domain_nouns.py` scans `src/aiplane` and `config/` by identifier word; `minutes=` (the timedelta keyword) is ignored. Permanent exemptions: slide(s) in `retrieval/parsing.py` and `core/models.py` (file format), Slides in `connectors/plugins/google_workspace.py` and the Google manifests (product name). The allow-list must shrink: a clean file still on it fails the test. The agenda detector moves in T34; realtime `ChannelPolicy` defaults (deny-all, map from pack config) are added to T36.

Rejected: a recipe field on `ArtifactType` (unapproved contract change; reading config in workflows breaks replay); per-pack workflows; ports in core; entry-point discovery of packs; a correlation parameter on `ConnectorHarness.invoke`; evidence sources supplied by packs (access filtering cannot be checked afterwards).

Consequences: no table or column is renamed. Stored `ai_segments.source` values and Temporal workflow types change without a migration, because the docs show nothing is deployed; dev databases and the dev Temporal namespace are recreated. Host callers and readers must use the new input and content keys.

Reverse if: a pack needs its own evidence source (security review), or an output cannot be expressed through `RecipeSpec` (extend the spec, not the workflows).

## 2026-12-19 Shared connections in generation (T25)

Organisation identity means manifest `auth_mode` `api_key`, or `service_account` with the `client_credentials` flow. Generation runs `search` operations only, through `harness.generation_view()`. Host-supplied tool providers are used in chat only. No shipped manifest has an organisation-identity search operation; a deployment adds one (the example persona names `knowledge_base.search`).

## 2026-12-19 Scheduled MCP drift check that blocks (T26)

Context: point 3 of "Five open points settled".

Decision: `ai_manifest_approvals.blocked_at` (nullable). `ApprovalStore.block` matches the checked fingerprint, `load()` hides blocked rows, `save()` clears the block; no harness or contract change. The ingest worker (pools `ingest`, `all`) sweeps at startup, then every interval, with no off switch. It authenticates only with the optional secret `mcp-check/<manifest>/bearer`, never the env token or a tenant connection's token. A failed check (network, HTTP, invalid response, 300 s timeout) logs and does not block. A missing, changed or twice-listed pinned tool is drift. `aiplane_worker` gets `UPDATE (blocked_at)` only.

Rejected: a separate deny code; reading the store on every MCP call; a Temporal schedule; one shared env token; blocking when the check fails.

Consequences: other processes deny within the approval reload interval; every ingest replica sweeps; the worker role could also clear a block; the TokenBroker must never add a `bearer` secret suffix.

## 2026-12-19 Pass-through identity: details (T27)

A Microsoft organisation-wide link on a multi-organisation connection (`common`, `organizations`, `consumers`) or with no known tenant grants nobody, and `settings.domain` is ignored there. Hosts return `entra:domain:<value>` only for non-guest members of that directory. SharePoint site-group and site-user grants match nobody. Assigned sources, including uploads and storage, sync on a schedule only when registered by a source administrator; this replaces "assigned link and connector sources are refused on a schedule".

## 2026-12-19 Scheduled view in the conformance kit (T28)

Amends the app-only identity entry: `harness.scheduled_view()` is called from `services/worker.py` and `connectors/conformance.py` only. The kit uses its own in-memory harness with a stub token, and no `src/` module may import it.

## 2026-12-19 Google authorisation completion (T30)

Context: nothing called `complete_authorization`; an unauthenticated callback would let an attacker's authorize link store a victim's refresh token under the attacker.
Decision: `redirect_uri` is a signed-in host page that forwards `state` and `code` with the user's bearer token to `POST /v1/connector-authorizations`. The state's user must be the caller, in the caller's tenant, checked before the pending record is used up. App-only and non-authorisation-code connections are refused. 204 on success; 401 bad bearer; 400 fixed body for refusals, malformed or over-8 KB bodies and token endpoint 400; 502 for other source failures. One audit record per request that reaches the harness.
Rejected: an unauthenticated GET callback, with or without a cookie.
Known gap: two simultaneous completions on different replicas can both reach the token endpoint; only the provider's single-use code stops the second.
Reverse if: a host cannot serve a signed-in callback page.

## 2026-12-20 Shared artifacts use audience access (user decision, T40)

Context: a live insight is retrieved with one user's access and published to the whole session.

Decision: anything delivered to everyone in a session (live insights, and batch artifacts such as insights and summaries) is built only from content the session's whole audience may read. The host supplies the session's audience principals through the session context port. Retrieval for a shared artifact uses those principals, never the requesting user's. A session with no audience principals gets no shared artifact (fail closed) and the reason is reported. Answers in a user's own chat keep using that user's access.

Rejected: building a shared artifact with one person's access.

Consequences: hosts must supply audience principals or get no shared artifacts. The contract change this needs is approved by the user.

## 2026-12-20 Parsing limits (user decision, T38)

Every document is parsed in a child process with a wall-clock limit (default 60 s), a memory limit (default 1 GB) and the existing element caps. On breach the child is killed and the file is rejected with reason `parse_limit_exceeded`. One mechanism for all formats; per-format special cases it makes redundant are removed.

## 2026-12-20 Audio transport is LiveKit (user decision, T20)

Each published audio track is one stream. A participant publishing their own track gives the speaker identity directly; a single room track falls back to diarization and voice matching. Build the LiveKit ingest adapter and the engine bindings behind the existing interfaces, tested against fakes; real engines sit behind the integration marker.

## 2026-12-20 Audience access: exact shape (T40)

Context: the user decision "Shared artifacts use audience access". Live insights searched with one user's principals and published to the session; batch jobs searched with the requester's; chat answers went to the session-wide chat channel; recipe jobs read the requested documents with no access check. A search filter over one principal list is OR, so a union of members' principals would return content only one member may read.

Decision:
- Port: `core.ports.SessionAudience.audience(tenant_id, session_id) -> list[str]`, opaque user ids of everyone who can see the session's shared artifacts, now and later; empty means no audience. `agents.SessionContextSource` extends it (one host plug-in, both methods required).
- Contract: `SearchRequest.audience: list[str] | None` (min length 1). When set, retrieval resolves each member with the PrincipalResolver and filters with the principals every member holds (`core.access.common_principals`, `__nobody__` removed), through the unchanged in-query ACL clause. Content shared with members one by one is excluded. The HTTP retriever refuses audience requests; the verifying retriever drops verify_at_query documents for them.
- Live insights resolve the audience per trigger, cache and id by audience key (`content_hash(sorted ids)[:16]`), re-check before publishing, and publish `insight.skipped` with reason `no_audience` or `audience_changed`.
- Batch: when a job has a session, the activity `resolve_audience` runs first; its recorded result is passed to every retrieving, id-making and storing activity. No audience: the job fails with reason `no_audience`, no model call, nothing stored. `readable_doc_ids` drops requested documents the audience (or, without a session, the requester) may not read, reported as `not_readable_by_audience`. `store_artifact` re-resolves and refuses (`audience_changed`) if the current audience is empty or has anyone outside the snapshot. Shared artifact ids carry the audience key instead of the user id. Translation adds no evidence, but `store_artifact` refuses a session artifact that comes with no audience snapshot, so a standalone translation job (content supplied by the caller) cannot store a session artifact; a translation into the artifact's own language stores nothing. Translations made by a parent job carry its snapshot.
- Exception: connector search in generation uses organisation connections marked `shared_in_artifacts`, chosen by the requester's roles, and is not audience-filtered.
- Chat answers go to the asking user's channel only.
- Model-call cache keys are unchanged: they hash the exact prompt.

Rejected: a flat host principal list matched with OR; one ACL condition per member in SQL (kept as the fallback if missing content becomes a complaint); resolving the audience in the job API.

Consequences: hosts implement `audience`, or sessions get no shared artifacts. Workflow histories and artifact ids change; dev result stores and the dev Temporal namespace are recreated. Jobs without a session stay personal. Hiding or regenerating artifacts for people added after delivery is the host's job.

Reverse if: missing content becomes a complaint, or very large audiences make per-member resolution too slow.

## 2026-12-20 Source removal status (T39)

Source status `removing` is permanent and is set before documents are deleted. `SourceStore.put_item` writes only for an existing source that is not being removed. Upgrade all workers and the job API before relying on this: old workers can still write a removed source back.

## 2026-12-20 Compose MinIO image (T4)

Context: `minio/minio` could no longer be pulled (the registry denies `minio/minio:latest`).
Decision: `deploy/compose` uses Chainguard's MinIO build, pinned by digest in `docker-compose.yml`.
Consequences: a new MinIO release needs a new digest, chosen by hand.

## 2026-12-20 Parse worker pool, parse limits from settings, tenant fairness (T38)

Context: at the 1 GB default every PDF is rejected (model loading alone takes 1069 MiB; a 20-page scan peaks at 2358 MiB in 66 s, Linux arm64, CPU), and any worker pool could parse two children at a time in 2Gi pods. The user delegated the choice: most scalable for a multi-tenant SaaS.

Decision:
- `fetch_and_parse` runs only on the `aiplane-parse` queue. It is in `ALL_QUEUES` but not in the queues a recipe may choose. Worker pool `parse` polls it with `max_concurrent_activities = parse_slots`; pool `all` includes it. Graceful shutdown is `parse_timeout_s + 20`.
- `AIPLANE_PARSE_TIMEOUT_S` (180), `AIPLANE_PARSE_MEMORY_MIB` (3072), `AIPLANE_PARSE_SLOTS` (1), in code and Helm `config`. These replace the 60 s / 1 GB defaults. `memory x slots + 1 GiB` must fit the parse and ingest pod limits.
- Helm `worker-parse`: KEDA on `aiplane-parse` (1 to 20, target 2), egress postgres, redis, temporal, nats and host API only, no gateway key, no connectors.
- Job and source-sync workflows start with `Priority(fairness_key=sha256(tenant_id)[:32])`. Server support: see the T49 entries below.
- Source sync still parses in the ingest pool under the same limits until T51; since T51 it parses on the parse queue.
- T45: a separate parse worker image with the models baked in; interactive and bulk images drop the parsing extra.

Rejected: larger pods for every pool; parsing on the ingest queue; a warm child reused across documents (breaks isolation between tenants).

Consequences: workflow histories change, so the dev Temporal namespace is recreated. PDFs over about 60 text pages (2 CPUs, 2 threads) exceed 180 s and are rejected; at 1 CPU and 4 threads the limit is about 13 pages. Scanned PDFs were not measured. These are review measurements; page content matters a lot (plain synthetic text pages ran several times faster, see `deploy/README.md`).

Reverse if: parse pods are still killed for memory (move to a cgroup per child), or source sync moves all parsing to the parse queue (the ingest pod shrinks).

## 2026-12-20 Temporal fairness and priority in production (user decision, T49)

Context: whether one tenant's bulk work can delay others depends on the production Temporal server.

Decision: production runs self-hosted Temporal on a current release with task queue fairness enabled (dynamic config `matching.enableFairness = true` on the bulk, ingest and parse task queues). Every workflow and activity carries the tenant's fairness key; interactive work also gets a higher priority than bulk. Fairness is soft, so T50 is built as a backstop: a per-tenant cap on concurrently running bulk and parse jobs, with excess jobs queued, not rejected.

Note: the fairness key is the one already decided for T38, a hash of the tenant id (keys are limited to 64 bytes and tenant ids are opaque). It is one key per tenant.

## 2026-12-20 No connector or tool search in shared output (T43)

Context: connector search in generation picks connections by the requester's roles, but the result goes to the whole session. The host gives members only as opaque user ids; PrincipalResolver gives document principals, not roles. Every usable connection is role-limited.

Decision: generation runs connector tools only for jobs without a session_id. A session artifact never lists or calls a tool, whatever the persona, retrieval profile or shared_in_artifacts flag. Personal jobs are unchanged. Live insights use no tools: the host web_search ran with the requester's identity and its results went to the whole session, so LiveInsightGenerator(tools=...) and LiveContext.web_search are removed. This replaces the connector search exception of "Audience access: exact shape (T40)" and amends points 1 and 2 of "Five open points settled".

Rejected: checking every member's roles (needs a contract change); reading shared_in_artifacts as "everyone may read"; a "readable by any audience" connection setting (can be added later); web search with a requester-free identity.

Consequences: connector_tools personas search only in personal jobs.

Reverse if: the user approves a "readable by any audience" setting or a contract change giving members' roles.

## 2026-12-20 Parse isolation and backlog fixes (review of T38)

Context: a parse child was dumpable, shared `/tmp` and `HOME` with other parses, and could read the mounted Temporal TLS key. The 6 hour schedule-to-start timeout on `fetch_and_parse` failed tenants' documents for good when the parse queue was backed up by others.

Decision:
- The child makes itself undumpable before it asks for the document, and gets its own `TMPDIR` and `HOME`, deleted after the parse.
- The chart passes the Temporal TLS certificate, key and optional CA as environment variables from `temporalTlsSecret`; no pod mounts it. The path variables remain for hosts that do not use the chart.
- `worker-parse` has its own ServiceAccount with no annotations, no Azure identity label and `AIPLANE_SECRET_STORE=env`: it needs no cloud identity, and a parse child could read the token. `worker-ingest` still has one (T56).
- `fetch_and_parse` has no schedule-to-start timeout (replaces the 6 hours added with T38). The chart refuses workers without `worker-parse`; operators alert on `aiplane-parse` having no pollers or a growing backlog.

Limit: all parse children run as one user, so a hostile process that outlives its parse can still reach files of later ones. A user or container per child would close that.

## 2026-12-20 Excluded speech that slips through (T47)

Context: an excluded span opened after its speech was transcribed did not recall what was already published or stored, and a segment was excluded only when more than half of it lay inside spans. Spans lived only in memory. Privacy rule: over-exclude rather than leak.

Decision:
- Any overlap excludes the whole segment (`min_overlap` removed; touching an edge is not overlap). Word-level trimming rejected: engines may not supply word times.
- Spans are saved in the speech store (`ai_excluded_spans`: tenant, session, start, end or NULL while open; no reason; row-level security). An open span has no end.
- `LiveTranscriber.exclude/open_exclusion/close_exclusion` are the only supported way to set spans for a live session. They save the span, exclude overlapping stored segments, publish `segment.retracted` and `caption.retracted`, and return the segments so the host can retract derived output.
- A transcriber serves one tenant and session under one lock, reads saved spans for every result, and rechecks after publishing.
- The corrected pass applies saved spans before and after writing, and deletes its rows if that fails.
- No fixed contract changes.

Consequences: more speech is lost around excluded spans, and a span never closed blanks the rest of the session. Clients must honour both retraction types. The host regenerates artifacts and pads spans for clock differences. Remaining exposure: text already displayed, channel and bus history, text already sent to models, a process dying mid-publish, a failed recall until the host retries.

## 2026-12-20 Session membership for jobs, chat and channels (T41)

Context: the job API, job status/cancel/retry, chat and realtime session channels accepted any session_id from a signed-in user.

Decision:
- A user may name a session only if `SessionAudience.audience(tenant_id, session_id)` lists their user id. `core.access.require_member` raises `NotSessionMember`; no port, an empty audience and an unknown session are refused alike. Port errors are 503.
- Job API: `create_app(client, token_verifier, config, sessions, on_job_created=None)`. A non-member gets 403 before anything starts. The session is stored in the workflow memo; a reused key with a different session gets 409. Status, cancel and retry by a non-member return 404. Translation requests whose artifacts carry a session_id get 422.
- Translations of content with no audience snapshot get an id derived from tenant, user and input id.
- Workflows fail with `requester_not_in_audience` before any model call, behind `workflow.patched("t41-requester-in-audience")`.
- Chat checks first, before the answer cache. `RealtimeTokenIssuer` takes `sessions` and is async; non-members get only their user channel.
- Unchanged: live insights and speech (the trusted host chooses the session); chat without a session.

Rejected: a separate membership port; checking only in the worker.

Consequences: hosts list everyone who acts in a session in its audience, including service identities and organisers; a host without session_context cannot use session chat, jobs or channels.

Reverse if: hosts need people who may act without widening the audience; then add a membership port.

## 2026-12-20 Job ownership and chat answer cache (T57)

Context: job ids are tenant, type and client-chosen key, so a second user reusing a key on a job without a session could read, cancel or retry it. The chat answer cache key had no user, session or conversation.

Decision:
- A job without a session belongs to its creator (memo `user_id`): others get 409 on start and 404 on status, cancel and retry. An empty user id cannot start one. No admin override.
- The memo records a `start` token per run; `on_job_created(identity, workflow_id, start)`; job-watch drops an earlier run's watchers atomically.
- The chat answer cache is keyed by user, session and conversation too. No conversation history is read, stored or summarised for an empty user id.
- Job-watch keys are `aiplane:jobwatch:{digest}:{tenant_id}:{job_id}` and `...:start`; the shared hash tag keeps them in one Redis Cluster slot.

Rejected: the user id in the job id; dropping watchers only on the creating request.

Consequences: jobs without a session started before the upgrade are unreachable; watcher sets under the old key name are not read. Cached answers are not shared between users. Events emitted between workflow start and the hook can still reach an earlier run's watchers.

## 2026-12-20 Fairness keys, priority and per-tenant job cap (T49, T50)

Context: the user decision "Temporal fairness and priority in production". Fairness is soft, so a per-tenant cap is the backstop.

Decision:
- `policies.tenant_priority(tenant_id, queue)`: hashed fairness key, `priority_key` 2 for the interactive queue, 3 otherwise (lower runs first). Activities and children inherit it. A host starting workflows directly passes the same helper.
- `matching.enableFairness` on aiplane-bulk, aiplane-ingest and aiplane-parse. Server 1.29 or later; tested on 1.33.0.
- Top-level workflows on the bulk and ingest queues hold a slot in `ai_job_slots` (tenant_id, workflow_id), with row-level security. Children and interactive jobs never do. Cap `AIPLANE_TENANT_JOB_CAP`, default 4, in arrival order.
- Acquiring retries every 30 s; waiters not seen for 120 s are dropped; the head waiter removes holders that are neither running nor paused. Release runs on success, failure and cancel. Behind `workflow.patched("t50-job-slot")`.

Rejected: a Redis lease; a semaphore workflow per tenant; gating in the job API; keying by run id.

Consequences: a terminated holder blocks its tenant until the head waiter's next attempt. A job waiting on `wait_s` keeps its slot. Source sync shares the cap with user jobs. A host building `GenflowDeps` must pass `slots`.

Reverse if: jobs wait mainly behind the tenant's own syncs or minutes jobs, waiter polling loads the database, or bulk parsing starves behind interactive work.

## 2026-12-21 Excluded speech in history, and members removed mid-job (user decision, T58, T59)

Decision:
- Final transcript segments are held 2 s before publishing. On a recall the channel history is cleared; clients refetch the transcript from the segment store. The transcript bus stream keeps 10 minutes. The client behaviour is documented in docs/REALTIME.md.
- A member removed from a session while a job is running must not have the result stored or delivered to them.

## 2026-12-21 Members removed while a job runs (T59)

Context: the user decision "a member removed from a session while a job is running must not have the result stored or delivered to them". store_artifact refused only a grown audience; the bridge sent every job event to everyone who had watched the job; chat delivered after the model call without checking again.

Decision:
- Requester removed: `store_artifact(artifact, audience, requester)` refuses with `requester_not_in_audience` (non-retryable); the job fails and stores nothing more. Workflows pass the requester behind `workflow.patched("t59-requester-at-store")`. `store_artifact` accepts a dict artifact so in-flight two-argument tasks survive the deploy.
- Another member removed: the artifact is still stored (built from what the larger audience could all read); the removed member gets no further events.
- Job-watch records the job's session; `jobwatch.lookup(redis, sessions)` returns only watchers still in the current audience. A missing record, no port or a port error returns nobody. The bridge needs the host ports (chart: hostPorts mount, hostApi egress, host API token).
- Chat checks membership again after the model call; a removed member gets no token callback, publish, saved conversation, cache write or answer. Live insights skip with `audience_changed` when the triggering user has left.
- No fixed contract changes.

Rejected: membership inside BusToRealtimeBridge through the workflow memo; refusing to store on any removal.

Consequences: watchers recorded before the upgrade get no more events. One audience call per job event in the bridge. Hosts apply current membership in NotificationSink and when serving stored artifacts. Not closed: session channel subscriptions already open (up to 900 s; T60), other bus subscribers, anything already delivered or sent to a model.

Reverse if: audience calls overload the host port (cache them briefly), or jobs should keep running after their requester is removed.

## 2026-12-21 Excluded speech in history: hold, history clear, transcript read (T58)

Context: the user decision of 2026-12-21. LiveTranscriber published final segments at once; a recall could not remove them from Centrifugo history; clients had no transcript read path; there is no JetStream stream (NatsBus is core NATS).

Decision:
- Final segments are stored at once and published 2 s later (`hold_s`) by one release task per transcriber, in order. Under the lock it checks the saved spans again; a segment recalled during the hold is never published or put on the bus. `flush()` waits for the hold. A final's offset is acknowledged when released; a failed release is sticky and raised by the next `handle_result` or `flush`, so a restart republishes. Interim captions are not held.
- `SegmentPublisher.clear_history`; `RealtimePublisher.history_remove` calls `POST /api/history_remove` with the publish retries. A recall that takes segments clears the transcript channel history first, then publishes `caption.retracted` and `segment.retracted`. If the clear fails, the retractions still go out and the call raises, so the host repeats it.
- `GET /v1/sessions/{session_id}/transcript` on job_api: bearer token, tenant from the token, session membership, role must include the `transcript` channel. Returns live-pass rows that are primary and not covered by a saved span. Mounted only with PostgreSQL. `aiplane_job` gets SELECT on `ai_segments` and `ai_excluded_spans`.
- The bus keeps transcript text at most 10 minutes. Core NATS keeps none, so aiplane creates no stream; a JetStream stream a deployment adds over the transcript subjects must set `max_age` 600 s or less.
- No fixed contract changes.

Rejected: holding before storing; one task per segment; hiding held rows from the read path; creating a JetStream stream in `connect_bus`.

Consequences: final captions arrive about 2 s late. Each recall forces recovering clients to refetch. A refetch during a hold can show a segment until its retraction arrives. A failed clear leaves recalled text in history until the host repeats the call. The transcript is not paged.

Reverse if: a consumer needs bus replay (create the stream in `migrate` with max_age 600 s and purge on recall), or refetch load after recalls is too high.

## 2026-12-21 Source sync per item through the parse queue (T51)

Context: a large library synced one document after another inside one 45-minute `sync_source` activity and timed out, and parsed in the ingest pool.

Decision:
- `SourceSyncWorkflow` plans, then per item stages, parses and commits, then finishes. The plan and staged bytes live in one tenant-scoped PostgreSQL table, `ai_source_staging` (row-level security; bytes, ACL, tree and status per item). The workflow and its activities carry only tenant id, source id and item keys. The app-only identity is unchanged.
- Activities: `plan_sync`, `next_sync_items`, `stage_sync_item`, `commit_sync_item`, `finish_sync` on the ingest queue; `parse_sync_item` on `aiplane-parse`. Up to `AIPLANE_SOURCE_SYNC_CONCURRENCY` (default 4) items at a time, continuing as new every 200 items and keeping its job slot. Behind `workflow.patched("t51-source-sync-items")`; `sync_source` stays registered for runs in flight.
- The cursor advances in `finish` only if no item failed and the run did not stop; rejected items (intake, parse limit) do not block it.
- Writes after planning are gated on `ai_sources.sync_owner` (the running workflow id) and on the source not being removed, so a newer run takes over and an older run's later writes do nothing. `ai_sources` also gained `sync_done`. A repeated `finish` for the same owner returns done.
- A commit for a removed source deletes its document; a superseded commit deletes nothing. The staging sweep removes the rows of whole runs after 7 days.

Rejected: object storage (not configured anywhere); a `DocumentSource` wrapper for source ids; storing trees in `ai_document_trees`.

Consequences: after old runs drain, ingest pods parse nothing for source sync (sizing and image: T56). Raw document bytes (up to 50 MB each) sit in PostgreSQL, its WAL and backups until an item commits. Deploy the parse pool before the ingest pool.

Reverse if: raw bytes must not reach database backups (move staging to object storage behind the same port), or parse backlog makes source freshness unacceptable.

## 2026-12-21 Parse sandbox per child; no cloud token readable by parse children (T56) and parse pools refuse a missing Docling (T54)

Context: all parse children run as uid 10001. A hostile document could start a process that outlives its parse (`setsid` escapes the group kill), ptrace or read later parses, signal the worker, plant or read files, and where a pod has a cloud identity read the projected token. The pod runs non-root with no_new_privs, all capabilities dropped and seccomp RuntimeDefault, so there is no setuid helper and no user, pid or mount namespace. A `parse` or `all` pool on an image without Docling started and then failed every PDF.

Decision:
- Before it answers `R`, each parse child makes itself undumpable, sets no_new_privs (first, Landlock needs it), works in its own scratch directory, and installs a seccomp filter (libseccomp through ctypes, TSYNC, default allow). Denied: clone without CLONE_THREAD, fork, vfork (clone3 ENOSYS); setsid, setpgid; ptrace, process_vm_readv/writev, pidfd_open/getfd/send_signal, tkill; kill, tgkill, rt_sigqueueinfo, rt_tgsigqueueinfo aimed at any pid but its own; fcntl F_SETOWN/F_SETSIG/F_SETOWN_EX and ioctl FIOSETOWN/SIOCSPGRP (they signal another process); prlimit64 and sched_set* on another pid, setpriority, ioprio_set; socket, socketpair; io_uring_* (ENOSYS); keyctl, add_key, request_key, shmget, msgget, semget, mq_open; unshare, setns. The child is one process with no network. A syscall name libseccomp does not know refuses the sandbox; one the architecture lacks is skipped.
- Where the kernel has Landlock, the child also restricts itself: read /usr, /lib*, /opt, a short list of /etc entries (ld.so.cache, localtime, ssl, passwd, group, nsswitch.conf), the Hugging Face hub cache, its own /proc entry; read and write only its scratch directory and /dev/null. Never /tmp, /run, /var/run, /dev/shm or /proc as a whole.
- Landlock is required when `AZURE_FEDERATED_TOKEN_FILE`, `AWS_WEB_IDENTITY_TOKEN_FILE`, `AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE`, `AIPLANE_SECRET_STORE_VAULT_TOKEN_FILE`, `GOOGLE_APPLICATION_CREDENTIALS` or `AWS_SHARED_CREDENTIALS_FILE` is set, when `/var/run/secrets` exists, or when `parse_slots` > 1.
- Fail closed: if a required layer cannot be installed the child answers `S` before reading the document and the parse raises `ParseSandboxUnavailable` (retryable; a reserved name a child cannot forge). At start-up a production pool that polls the parse queue (`parse`, `all`) runs a probe child and refuses to start when seccomp is missing, when Landlock is required and missing, or on a non-Linux platform.
- Development opt-out: `AIPLANE_PARSE_SANDBOX_UNSAFE_NON_LINUX=1` lets a production parse pool start on a non-Linux platform with a start-up warning (local stack tests on macOS). It is ignored on Linux, never set in the chart, and not for real documents.
- After each parse the worker kills the group and rescans until no member is left (skipped when `parse_slots` > 1, where pids could be reused and seccomp already stops the group growing), then removes the scratch directory. It does not sweep /tmp or /dev/shm: that could delete files of the worker's own activities, so a hostile child can leave files there unless Landlock is active. A failure to clear the group never replaces an exception already in flight.
- T54: `worker.build` refuses a pool that polls the parse queue (`parse`, `all`) when `docling` is not importable.
- worker-ingest: since T51 it parses nothing for source sync. The chart gives it the slim `aiplane-worker` image and 500m CPU request, 1 CPU limit, 1536Mi memory; `parseSlots`, `parseThreads`, parse memory and the Landlock requirement apply to `worker-parse` only. The ingest pool therefore skips the Docling check and the probe. A `sync_source` activity from before T51 landing on a pod without Docling fails with non-retryable `SyncRefused` ("restart the sync") instead of parsing unsandboxed or failing per document.

Rejected: a uid per child (CAP_SETUID gives a non-root container no effective capability; needs a root launcher); a token-free parse sidecar (solves the token problem only, moot after T51, children still share a uid); a Job per parse (needs Kubernetes API rights, adds pod start and model load to every document); a seccomp allow-list (long and brittle across docling, torch and onnxruntime).

Consequences: the parse image must contain `libseccomp.so.2`. A parse pod with a token file, `/var/run/secrets` or `parseSlots` above 1 needs a kernel 5.13 or later with Landlock enabled and a RuntimeDefault profile that allows `landlock_*`, or it refuses to start. Without Landlock a hostile parse can still read pod files readable by uid 10001 (config without secrets) and modify existing files of 10001 in /tmp. Kernel exploits and side channels are not covered. The Landlock layer, the x86_64 filter and Docling OCR under the filter are unverified (T63).

Reverse if: Docling needs fork, exec or sockets at runtime (then allow process creation but keep `setsid`/`setpgid` denied and rely on the group kill); target nodes lack Landlock while `parse_slots` > 1 or an identity is needed on a parsing pod (then a parse sidecar, or a uid per child when Kubernetes supports ambient capabilities); kernel exploits become a realistic threat (gVisor or Kata through `runtimeClassName` on `worker-parse`).

## 2026-12-22 Staged document bytes move to object storage behind a new `StagingBlobStore` (T62)

Context: per-item source sync (T51) staged raw bytes (up to 50 MB each) in `ai_source_staging.data`, so they reached WAL and backups. The brief was to use the existing storage port, but `ObjectStore` (`retrieval/sources/storage.py`) is read-only (`list`, `get`, `head`) and is the host's view of a source's files, not a place to write.

Decision: a new Protocol `StagingBlobStore` (`put`, `get`, `delete`, `delete_prefix`) in `retrieval/sources/staging.py`. It is not one of the fixed contracts (`core/models.py`, `ports.py`, `events.py`, `connectors/contracts.py` are untouched, `ObjectStore` is unchanged). `BlobStagingStore` wraps any `SyncStagingStore`: bytes go to `staging/{tenant}/{source}/{owner}/{sha256(item key)}`, the row keeps only `data_key`. `S3StagingBlobs` uses a boto3 client (S3 or MinIO) and refuses keys outside `staging/`. Compose and the job API wrap the PostgreSQL staging store when `AIPLANE_STAGING_S3_BUCKET` is set. The object is deleted when a row is written without its key (commit, reject, hold), and on `begin`, `clear` and `drop`. The owner is in the key so a superseded run deletes only its own object. A read of a row whose key is outside its source's prefix is refused.
- Migration: `data_key text NOT NULL DEFAULT ''` is added; `data` stays. Old rows with inline bytes are read as before. Once every deployment sets the bucket and a release has passed, drop `data` and the fallback.
- Orphans (crash or cancelled run that never reaches `finish`, stale runs of other sources swept by a plan): no sweeper; a bucket lifecycle rule expires `staging/` after 8 days (longer than `STALE_AFTER`, 7 days, so a live run never loses its objects).
- boto3 was already an extra (`vaults`); it is added to `retrieval` too, so the pods that run source sync have it.

Rejected: adding `put`/`delete` to `ObjectStore` (a contract every host store would have to meet, for a different purpose); a sweeper job (the lifecycle rule does the same with no code); keeping the bytes in PostgreSQL (the T62 problem).

Consequences: a deployment without the bucket behaves as before, with bytes in PostgreSQL. Staged bytes need an S3-compatible bucket and credentials on the ingest and parse pods. The real-bucket test (`AIPLANE_TEST_S3_ENDPOINT`, `AIPLANE_TEST_S3_BUCKET`) and the PostgreSQL staging test have not run.

Reverse if: the host wants one storage port for reads and writes (then extend `ObjectStore` with an `architect` decision), or backups of staging bytes are acceptable after all.

## 2026-12-22 Documents without a committed item are unreadable, and a sweep removes them (T44)

Context: a process that died between `index_tree` and `put_item`, or a clean-up delete that failed after a run's staging rows were dropped, left a document that was searchable (real ACL), named by no item row, and unknown to `remove`.

Decision (no fixed contract touched; `ChunkStore` and `SourceStore` are not among them):
- `ChunkStore.set_document_acl(tenant_id, doc_id, acl)` (memory and PostgreSQL) changes who can read a stored document without reindexing. The access rule stays inside the search query: a document written with `["__nobody__"]` matches no principal.
- `ItemState.pending_at`: a row with it set means "a document with this id may exist" and is invisible to `get_item`, `list_items` and `find_by_doc`. `find_by_doc` does return pending rows, so the live access check fails closed. `commit` writes the row, hides any existing document of the item (`__nobody__`), indexes with `__nobody__`, commits the row without its etag (`commit_item`, only while the row still carries that `pending_at`), sets the real ACL, then records the etag with `put_item`. Visibility never precedes a committed row; a hidden committed row has no etag, so the next sync indexes it again.
- `SourceService.sweep(identity)`: finishes `removing` sources, and for each pending row older than `STALE_AFTER` restamps it (`claim_pending`, compare and set on `pending_at`), deletes the row only while that stamp is on it (`delete_item(..., pending_at=)`, compare and set), then the document only if the row went; if the document delete fails the row is put back. A run that restamped the row in between keeps both. A slow run past the lease fails `commit_item` and, when no row of any run names its document, deletes it itself. Idempotent; tenant-scoped.
- `remove` hides every document (committed, pending, staged) before deleting any, so a failure partway leaves none searchable; `_reject` hides the document, then demotes the item to pending, then deletes it.

Rejected: a `visible` column read by the chunk search (retrieval would depend on the source tables); indexing twice (hidden, then real: doubles the write for what `set_document_acl` does in one UPDATE); writing the committed row last with the real ACL (readable orphan on a crash).

Consequences: one extra item write and one extra ACL update per indexed item. Readable-without-etag lasts one call. Nothing schedules `sweep`; until then pending documents are unreadable but still take space. The schema gains `ai_source_items.pending_at` (idempotent `ADD COLUMN IF NOT EXISTS`).

Reverse if: the chunk store and the item rows move into one database (then one transaction replaces the ordering), or the extra writes show up in sync throughput.

## Redis or Valkey (Task 8)

Decision: the dependency is "Redis or Valkey". Nothing in aiplane is Redis-specific beyond the RESP protocol, `EVAL` with `redis.call`, sets, `EXPIRE` and `TIME`. The chart defaults are Valkey for the onprem and aws values and Redis for azure (Azure Cache for Redis / Azure Managed Redis is Redis).

- Verified (ran): `tests/services/test_svc_integration.py` against Redis 7.4.12 and Valkey 8.1.13 (`AIPLANE_TEST_REDIS_URL` is the only switch; `test_the_server_flavour_is_reported...` logs `redis` or `valkey` and the version). Job-watch `EVAL` with its three hash-tagged keys ran on single cluster-mode nodes of both, and a two-slot control got "Keys in request don't hash to the same slot". Centrifugo v6.10.6 with `CENTRIFUGO_ENGINE_REDIS_ADDRESS=redis://valkey:6379` passed `tests/deploy/test_compose_stack.py` and logged `server: valkey 8.1.13`.
- Centrifugo's own docs (https://centrifugal.dev/docs/server/engines) list Valkey as tested by Centrifugal Labs.
- Not verified: multi-node cluster, failover, replication, TLS, managed services.
- Compose: `valkey` service (`valkey/valkey:8.1.13-alpine`, host port 6380) beside `redis` (6379). CI runs the Redis-dependent tests against both.

The chart agent must change (this task did not touch `deploy/helm/**`):
1. `deploy/helm/aiplane/values-onprem.yaml` and `values-aws.yaml`: Redis address/egress/comments say Valkey and the example `AIPLANE_REDIS_URL` secret points at a Valkey service; `values-azure.yaml` keeps Redis.
2. `values.yaml`: describe the `redis` network target as "Redis or Valkey"; keep the key name `redis` (tests and templates use it) and the `AIPLANE_REDIS_URL` variable name.
3. Chart NOTES/README text and the example Centrifugo values (`CENTRIFUGO_ENGINE_REDIS_ADDRESS` in `deploy/README.md`) show a Valkey address for onprem and aws.
4. `tests/deploy/test_deploy.py` assertions that name the redis target stay valid; add none that require the word Redis.

## 2026-12-22 Ids in channel names and bus subjects (T42) - fixed contract change (approved by the user's brief)

Context: `core/events._safe` rejected ids containing `. : * > #` or a space, so a user with an email-style id had no user channel (chat answers and job notifications were lost, and one such user made the bridge skip the rest). Against a real Centrifugo, non-ASCII ids and channel names over 255 characters also publish but cannot be subscribed to.

Decision: every id part of a channel name or NATS subject (tenant, session, job, user, kind, stream, suffix) goes through `_safe`. A part of 1 to 80 printable ASCII characters (`!` to `~`) with none of `. : * > #` that does not start with `~` is unchanged. Any other part becomes `~` plus the first 32 characters of the lowercase, unpadded base32 of the SHA-256 of its UTF-8 bytes. An empty part raises `ValueError` with no id in the message. Names are one-way (no decoder). `tenant_id` stays its own segment. Token `sub` stays the raw user id; the `channel` claim is the string `user_channel`/`channel` returns. Centrifugo also reserves `$` (as a channel prefix), `/` (channel patterns in PRO), `*` and `&`, and requires ASCII; the kept set is safe because names always start with `durable:` or `ephemeral:` and the compose pins OSS v6.10.6. Only the `_safe` body and docstring changed; no signature. `BusToRealtimeBridge.handle` catches `Exception` per user, counts `failed_notifications`, logs the job id and exception type only, and continues; a failing `user_lookup` still propagates.

Rejected: percent-encoding (leaves `%2E` ambiguous against a literal id, grows names past 255, and is reversible so ids leak into logs); hashing every id (breaks every existing channel name and makes names unreadable for the common case).

Consequences: ids that move: ASCII ids longer than 80 characters and ids starting with `~`. Deploy the token issuer and the bridge in the same release, or a client holds a channel the publisher no longer uses. Names are one-way, so support finds a channel by hashing the id. NOT addressed here: the hand-built subject in `connectors/harness.py` (T65) and the overlap of `user_channel(t, X)` with `channel(durable, t, 'user', X)` for a session id `user` (T64).

Reverse if: a deployment needs to read an id back from a name (then add a lookup table, not a decoder), or the 80-character limit moves ids that hosts already use.

Superseded in part on 2026-12-23: kept length is now 78 and channel()/public names changed; see the entries "Typed segments in channel and subject names" and "Length bound on id parts: 78 characters" below.

## 2026-12-22 worker-parse gets its own database role, aiplane_parse (T53)

Context: `worker-parse` ran as `aiplane_worker`, which can read and write every chunk, connection, audit row, job slot and the activity cache, while it feeds untrusted documents to Docling. Its only database work is the parse step: read a staged row, store a tree, store the outline for the parse step's idempotency check. That check used `ai_activity_cache`, which has no tenant column policy of its own (`tenant_id` is a plain column and the table has no row-level security), so a role that can reach it reaches every tenant's cached model output.

Decision: a new role `aiplane_parse` (LOGIN NOSUPERUSER NOBYPASSRLS), Secret `aiplane-parse-db` key `url`, used only by `worker-parse` as `AIPLANE_PG_URL`. Grants in `services/grants.py`, column lists where possible:
- `ai_source_staging`: SELECT; UPDATE (tree, reject_reason, status, updated_at). No INSERT or DELETE.
- `ai_sources`: SELECT (tenant_id, source_id, sync_owner, status). No lock, no update, no `ref`.
- `ai_document_trees`: SELECT (tenant_id, doc_id, parse_key, parsed_ref); INSERT (tenant_id, doc_id, tree, parse_key, parsed_ref); UPDATE (tree, updated_at, parse_key, parsed_ref). It cannot read a tree back.
- A restrictive policy, created by `apply_grants` only when the role exists: `parse_sets_tree ON ai_source_staging AS RESTRICTIVE FOR UPDATE TO aiplane_parse USING (status IN ('staged','parsed')) WITH CHECK (status = 'parsed')`. The role can only turn a staged or parsed row into a parsed one.
- `tenant_isolation` row-level security applies as to every role.
- `fetch_and_parse` stops using `ActivityCache`. `ai_document_trees` gains `parse_key text NOT NULL DEFAULT ''` and `parsed_ref jsonb` (`ADD COLUMN IF NOT EXISTS`). `TreeStore.put(tenant_id, doc_id, tree, parse_key="", parsed_ref=None)` and `TreeStore.parsed_ref(tenant_id, doc_id, parse_key) -> dict | None` (`genflow/ports.py`, not a fixed contract). The activity's signature and return are unchanged, so no `workflow.patched`.
- `PostgresStagingStore.set_tree` uses the owner check without `FOR SHARE` (a row lock needs more than column SELECT on `ai_sources`); the check still excludes a source in `removing`.
- Settled by a grant test: `INSERT ... ON CONFLICT DO UPDATE SET tree = EXCLUDED.tree` needs SELECT on `tree` (permission denied without it). `PostgresTreeStore.put` therefore passes the values again as parameters in the UPDATE branch, and SELECT (tree) is not granted.

Rejected:
- Copying the worker grants: that includes the cross-tenant, policy-less activity cache.
- Row-level security on the cache: the cache is shared by every worker pool and keys are content hashes, not per-tenant rows; it would be a larger migration for one pool's needs.
- Returning results through Temporal: parsed trees are large and were kept out of payloads on purpose.
- Parsed output in object storage: a second credential on the pod that parses untrusted input.

Consequences:
- The DBA creates the role and the Secret `aiplane-parse-db` before the upgrade; `apply_grants` skips a missing role with a warning, so the pod would otherwise fail on its first query.
- Each document is parsed once more after the switch, because the old outline lives in the cache and the new records are empty.
- Row-level security binds the role against code bugs, not against a process that holds the DSN: it can set any tenant id. Per-tenant credentials or a broker between the parser and the database would be a new decision that needs the user.
- Not run: the stack test with `worker-parse` as `aiplane_parse` (gated; it also starts that pod without `AIPLANE_CONNECTOR_MANIFEST_DIR`, because the role cannot read approvals).

Chart and runbook changes needed (owned by the chart agent, not made here):
- `deploy/helm/aiplane/values.yaml`, `worker-parse`: `AIPLANE_PG_URL: {name: aiplane-parse-db, key: url}`, not optional; remove `rateLimits` from `mounts`.
- `tests/deploy/test_deploy.py` assertions: only `worker-parse` references `aiplane-parse-db`; `worker-parse` never references `aiplane-worker-db`; `worker-parse` has no `rateLimits` mount.
- `docs/dev/STAGING-RUNBOOK.md`: the role SQL (`CREATE ROLE aiplane_parse LOGIN NOSUPERUSER NOBYPASSRLS PASSWORD ...`), a row for `aiplane-parse-db` in the Secret table, `mk_secret` for it, privilege checks (the role cannot `SELECT tree FROM ai_document_trees` or read `ai_activity_cache`), and remove the note that `worker-parse` uses `aiplane_worker`. `deploy/README.md` lists the Secrets: add `aiplane-parse-db`.

Rollback: point `worker-parse` back at `aiplane-worker-db`. The new columns are additive and unused by older code.

Reverse if: parsing needs another table (then add that one grant, not the worker's), or per-tenant credentials are wanted (a new decision for the user).

## 2026-12-23 Typed segments in channel and subject names (T64, T65) - fixed contract change (approved by the user's brief)

Context: `user_channel(t, X)` equalled `channel(durable, t, 'user', X)`, so a session whose id was `user` could share a name with a user's channel (T64). `connectors/harness.py` built `ai.{tenant}.audit.connector` by hand, so a dotted tenant id corrupted the subject (T65).

Decision: every name carries a fixed type segment after the tenant.
- Session channels: `{ns}:{tenant}.session.{sid}[.{suffix}]`. User channels: `durable:{tenant}.user.{uid}`. Subjects: `ai.{t}.job|session|audit.…`.
- `core/events.py` gains `audit_subject(tenant, kind)`, `subject_parts` and `encode_id`. Ids go through `_safe`.
- Source scan test `tests/core/test_no_handbuilt_names.py`: an AST walk over all string constants in `src`, including `aiplane_packs`. Only `core/events.py` is exempt, plus one bare `"ai."` subscribe default.
- The bridge ignores subjects whose type segment is not `job`, and drops events whose payload tenant differs from the subject tenant.

Consequences:
- Every session channel name changes. Durable history under the old names becomes unreachable. Ship the token issuer, the publisher and the clients together.
- A dotted tenant in an audit subject is now hashed instead of raising `ValueError`.

Reverse if: a host needs the old session shape.

## 2026-12-23 Length bound on id parts: 78 characters (T42 follow-up) - fixed contract change (approved by the user's brief)

Context: the Opus review of the T64 change found that the 80-character id limit plus the `.session.` segment gave a name of 260 characters. The earlier length test used only hashed input.

Decision: an id part is kept if it is 1 to 78 characters (was 80). `channel()` accepts only `durable` and `ephemeral` and refuses an empty suffix. Worst cases: ephemeral channel with suffix 20 + 3*78 = 254, durable 252, user channel 170, session subject 247, job subject 243, audit subject 166. All are at most 255 (Centrifugo publishes to longer names but cannot subscribe to them).

Rejected: capping only the suffix; hashing whole names over 255; a limit below 78.

Consequences: ids of 79 or 80 characters are now hashed.

Reverse if: a host already uses ids of 79 or 80 characters (then cap only the suffix).

## 2026-12-23 Hourly orphan sweep as a Temporal Schedule (T66)

Context: `SourceService.sweep(identity)` (T44) was called by nothing.

Decision:
- One Temporal Schedule `source-sweep` per namespace, hourly, overlap SKIP, catch-up window 5 minutes. It starts `SourceSweepWorkflow` on the ingest queue. No payload.
- One activity, `sweep_sources`, calls `SourceService.sweep` per tenant as the app-only sync identity.
- Ingest workers create or update the schedule at start.
- New `SourceStore.list_tenants()`. On PostgreSQL it reads table `ai_source_tenants` (tenant ids only, no row-level security, filled by `put_source` and `update_source`), because forced row-level security blocks a cross-tenant read of `ai_sources`.
- Grants: `aiplane_job` INSERT only, `aiplane_worker` SELECT and INSERT. A first version had no grants and would have failed under per-service roles (found in review).

Rejected: a schedule per source; a BYPASSRLS role.

Consequences:
- Tenants that existed before are backfilled by the migrate step (T67): `schema.sql` lifts forced row-level security on `ai_sources` for one INSERT and restores it in the same transaction.
- Rows are never deleted.
- `sweep` checks no role, so any HTTP exposure must check `AIPLANE_SOURCE_ADMIN_ROLES`.

## 2026-12-23 T53 consequence: worker-parse keeps the hostPorts mount

`fetch_and_parse` runs on the parse queue and fetches through the host `document_source` port (`genflow/activities.py:318`). The worker builds host ports at start-up (`services/compose.py:603`; `services/worker.py` `REQUIRED`). So `worker-parse` keeps the `hostPorts` mount. The `platformConfig` mount is kept (confirmed by the user). The `rateLimits` mount is dropped.

## 2026-12-23 Landlock required in CI

Observed on a GitHub `ubuntu-latest` runner on 2026-12-23: kernel 7.0.0-1024-azure, `landlock` listed in `/sys/kernel/security/lsm`, `sandbox._landlock_abi()` = 8 (probe run 51244731821). The `test` job sets `AIPLANE_REQUIRE_LANDLOCK=1`, so the Landlock tests cannot skip.

Consequence: a future runner image without Landlock turns CI red on purpose.

## 2026-12-24 Job events can be switched off: AIPLANE_EVENTS=on|off

Decision: `AIPLANE_EVENTS=off` sends job events to a `NullBus` (`services/compose.py`); it logs `job events disabled: no bus configured` once, at WARNING. No fixed contract is touched.

- The worker drops `nats_url` from its required settings when events are off. A missing NATS URL with events on is still refused in production.
- The bridge refuses `AIPLANE_EVENTS=off`.
- Chart: `config.events` (default on) renders `off` only while the bridge is disabled. Job-only shapes (`durable-jobs`, `document-pipeline`) set it off, so they need no NATS Secret and no NATS egress.

Consequence: an install where the host consumes job events from NATS itself must keep `config.events` on. Reverse this if a consumer other than the bridge becomes part of the chart.

## 2026-12-24 Deployment shapes

Decision:
- Each component is enabled individually in the chart. Shape files under `deploy/helm/aiplane/shapes/` merge as a union (`-f a -f b`); `shapes/local.yaml` turns everything off first.
- `allowWorkersWithoutParse` (default false) lets a shape without `worker-parse` install workers; `durable-jobs` sets it.
- `migrate` does not create service roles: the DBA role SQL runs first (`docs/dev/STAGING-RUNBOOK.md`).

See `docs/SHAPES.md`.

## 2026-12-24 aiplane.agents exports load lazily

Decision: the package exports load on first access (PEP 562 module `__getattr__`), so slim images such as the bridge, which has no fastapi, can load `session_context` from the shared host ports without importing the chat service. This addresses the open item "Bridge image cannot load the shipped `session_context` plugin" in `docs/releases/RELEASE-0.1.md` section 3; whether the bridge loads such a plugin in a pod was not separately checked.

## 2026-12-24 job-api image gets the staging extra

Decision: the job-api image installs the `staging` extra (boto3; optional group `staging` in `pyproject.toml`, `deploy/docker/build.sh`, and the entrypoints table row in this file). With connectors and a staging bucket configured, job-api opens the staging bucket at start-up and crash-looped on the missing import.

## 2026-12-24 T70 Model calls heartbeat; job status falls back to Temporal describe

Decision:
- Model-call activities heartbeat every 5 s and carry a 15 s heartbeat timeout (`genflow/policies.py`), so Temporal notices a killed worker after about 15 s instead of the 300 s activity timeout. Measured on kind: kill to completion 18, 19, 21, 23 s (the replacement attempt starts 16.7 to 17.1 s after the kill; history shows attempt 2 with a heartbeat-timeout failure of attempt 1).
- `GET /v1/jobs/{id}` queries the workflow with a 2 s timeout; if no worker answers it returns the server's own record (`describe`: state, and for a finished run the result refs) with `source: "describe"` and no items or progress. Measured with no worker pod up: 2.1 to 2.4 s.
- No job-status table in PostgreSQL. Storing the full status there is a later item (T75).

## 2026-12-24 T69 One switch for the job-api database

Decision: `components.job-api.database` gives job-api its PostgreSQL URL (`AIPLANE_PG_URL` from Secret `aiplane-job-db`) and its PostgreSQL egress rule together; connector manifests imply it. The chart cannot see an optional Secret, so the Secret alone changes nothing, and a URL without egress (pod running, never Ready) can no longer be rendered. Checked on kind for shapes B and F: Secret present and no switch gives a Ready pod serving `/v1/jobs` and no transcript route (404); with the switch the transcript route answers 200 to a member and 403 to a non-member.

## 2026-12-24 T71 HttpSessionContext fails closed

Decision: the `http` adapter of the `session_context` port (`GET {base}/sessions/{tenant}/{session}/audience`) fails closed.
- 404, an empty audience or a missing or empty id give no audience: the API answers 403 `not_a_session_member`.
- A 5xx, a timeout, a malformed body or an answer for another tenant or session gives 503 and no model call.
- No caching: every check asks the host.
- A `base_url` with userinfo is refused at construction; ids `.` and `..` are refused.
- Every API that verifies a bearer token (chat, retrieval, jobs, and the routes behind `bearer_caller`) answers 503 with `Retry-After: 5`, not 401, when the host cannot verify the token: the verifier raising anything but `PermissionError`, a 5xx, timeout, 404, redirect, a body that is not an identity, a verifier returning nothing, or a blank `tenant_id` or `user_id` (whitespace included). Only a rejected token (`PermissionError`; the HTTP adapter maps 401 and 403) is 401. One implementation, `core/auth.verified_identity`; it logs the exception class name only. Retrieval used to answer 401 for every failure; it now answers 503 for an outage. The 503s of the membership checks carry `Retry-After: 5` too. Chat authenticates in a dependency, so 401/503 come before a 422 for a malformed body.
- `PermissionError` is an `OSError`: a verifier must raise it only for a rejected token, never for an unreadable key file.
Checked on kind (shape E): an empty session and an unknown session give 403, a session whose lookup answers 500 gives 503, the stub scaled to 0 gives 503 (status only: with the host down the gateway is down too, so the stub's `/seen` proves nothing for that case; for the other refused cases it shows no gateway chat request).

## 2026-12-25 certify workflow (T63)

`.github/workflows/certify.yml` runs on `workflow_dispatch` and on tags `v*` (no weekly schedule: free-plan minutes), never on every push (it takes about 25 minutes and builds a 2.5 GB image). It installs kind v0.33.0 and helm v4.3.3 from pinned URLs with sha256 checks, creates the kind cluster with Calico, builds the amd64 images and runs `deploy/local/certify/parse_checks.sh`: shape F with `config.parseSlots=2` (the repo rule makes Landlock required for more than one slot; no token env or /var/run/secrets exists in the pod), then asserts inside the pod that `check_sandbox` reports seccomp, Landlock and required, that Landlock denies reads outside the roots (`PermissionError`) while allowed reads work, PDF and OCR parsing, the hostile pptx and the memory kill at 2300 MiB (between the measured amd64 scan and bigscan peaks). The runner is 2 vCPU and 8 GB, so the CI run lowers some CPU requests and sets the pod limit to 6Gi. It also runs the Landlock tests on the runner with `AIPLANE_REQUIRE_LANDLOCK=1`. First green run: certify run 51775042633 (https://github.com/VyantraLabs/ai-app-components/actions/runs/51775042633, main, 2026-12-25, ubuntu-latest amd64, kernel 7.0.0-1024-azure, Landlock ABI 8). Consequence: a runner image without Landlock turns it red on purpose.

## 2026-12-25 Certification

Certification: tests/certify/<component> are black-box suites run by python -m aiplane.certify; a check that cannot run is not certified, never passed. Connector audit failures were decided on 2026-12-25 (see "Connector audit: fail closed" below); the connectors suite checks the ledger.

## 2026-12-25 Connector audit: fail closed on intent, durable retry of outcome

Status: accepted.

Decision (the user's words): 'Audit decision: fail closed on the intent record (written before the external call; if it fails, no call is made and the caller gets an error). The outcome record is written after; if it fails, return the result and retry the outcome write durably, never re-run the call. An intent with no outcome after 15 minutes raises an alert.'

Implementation:
- `connectors/contracts.py` is untouched. `AuditRecord` has no call id and no phase, so the pair lives in a new module, `connectors/calls.py` (`CallIntent`, `CallOutcome`, `CallLedger`, `OutcomeSpool`), a new table `ai_connector_calls` and `PostgresCallLedger`. The existing `AuditSink` keeps its best-effort single record per request; the ledger is the compliance record for calls that reach the external step.
- Intent is written after admission, rate limit and breaker, before the credential is read. Failure raises `AuditUnavailable` (a `ConnectorError`), outcome `error`/`audit_unavailable` in the `AuditSink`, the breaker is released, the job API answers 503 with `Retry-After: 5`.
- Outcome failure is spooled to a file (fsynced temp file, rename, directory fsync) and replayed by a sweep every 60 s; the table's primary key `(tenant_id, call_id, phase)` with `ON CONFLICT DO NOTHING` makes a replay a no-op. Why a file spool and not a pending table in PostgreSQL: the failure to survive is a PostgreSQL outage, and a queue in the same database fails with it. Why not an existing mechanism: nothing else in the codebase persists outside PostgreSQL and Temporal, and putting a Temporal workflow behind every connector call is far more than this needs. The spool is only as durable as its volume: production mounts one (`AIPLANE_CONNECTOR_OUTCOME_SPOOL_DIR`); the default under the temp dir survives a container restart only if the temp dir does.
- Alert: `harness.alert_stale_intents()` runs in the same sweep, logs `connector_intent_without_outcome` at ERROR (call id, tenant, age, no secrets) once per process per call; threshold `AIPLANE_CONNECTOR_INTENT_ALERT_AFTER_S`, default 900. The SQL equivalent and an alert rule are in `docs/CONNECTORS.md`. No metrics library exists in the codebase, so the alert is a log line.
- The stale query runs across tenants. The ledger's SELECT policy also accepts `aiplane.sweep = 'on'`, set only by that query, instead of a second database role.
- Not covered: `complete_authorization` (the token-endpoint call of the authorisation-code flow) still writes only the `AuditSink` record.

## 2026-12-26 Streaming model client and chat token forwarding (T79)

Status: accepted.

Requirement (the user's words): 'The model client must stream. Fix it test-first so chat-api forwards tokens to Centrifugo as they arrive, then measure first-token latency end to end, not only at the gateway.'

Decision:
- `core/ports.py` is untouched: the streaming call is `GatewayLLMClient.chat_stream` (and `FakeLLM.chat_stream`), found by `hasattr` in `ModelCaller`. Every call still goes `ContextBuilder` -> `guarded_chat_stream` (same module as `guarded_chat`, same reserve/refund/settle). Callers without `on_delta`, with `response_schema`, or with a client lacking `chat_stream` (genflow, speech, routing, summaries) use the whole-answer path.
- `core/events.py` is untouched: partials use an ephemeral session channel with the suffix `chat.<user_id>` built by `channel()`. This is the asker's own channel in practice (only that user's subscription token allows it), and not the shared `chat_tokens` suffix. `RealtimeTokenIssuer.allowed_channels` adds it for session members (the one change in authorisation code; tests for member, other member, non-member).
- `chat.partial` events with `turn_id`, gap-free `seq`, delta `text`, `done` (and `failed`); final answer still on the durable user channel, with `turn_id`. HTTP response of `POST /v1/chat/turns` unchanged; no streaming HTTP mode.
- Batching: setting `AIPLANE_CHAT_PARTIAL_INTERVAL_S`, default 0.05 s, first delta immediate; one publishing task per turn keeps the order and keeps a slow Centrifugo off the model stream. Partials are best effort: the first failed publish stops them, the turn goes on, the log has the class name.
- Accepted risk: partials leave before the end-of-turn membership check. Membership is rechecked before the first partial and every 2 s, so a removed member gets at most about 2 s more text of an answer built from their own evidence.
- Stub: `STUBHOST_ANSWER_TOKENS` sets the default answer length (the header still wins).

## 2026-12-26 Scoped JetStream for final job events

Status: accepted.

Decision (the user's words): 'Approve JetStream, scoped: only subjects that feed durable channels (job completion, final outputs, notifications) get a stream and a durable consumer for the bridge; live partials (job.progress, session partials, ephemeral channel events) stay on core NATS. Publish with a message id; the bridge acks only after Centrifugo accepts, and delivery to Centrifugo is idempotent, so a redelivery never shows twice. Transcript subjects: max_age 600 s or less, enforced in code, to keep the excluded-speech rule; a stream with a longer age fails start-up. Setting events.durability: jetstream | core, default jetstream. Shape C must still run on core for deployments that accept the loss, and certification reports which mode ran. Add the certification check: kill the bridge, publish, restart, zero lost, zero duplicated.'

Design (architect, narrowed by the scope above):
- Which events: `JobEvent.kind` is progress, completed or failed (`core/models.py`, fixed). Final = `completed` and `failed`; there is no cancelled kind and notifications reach hosts through `NotificationSink`, not the bus, so nothing else is durable today. The subject scheme already separates them (`ai.{t}.job.{id}.{kind}`), so no fixed contract changed. `core/durable.py` derives the stream filters from `job_subject` (`ai.*.job.*.completed`, `ai.*.job.*.failed`) and the session filter from `session_subject`; `tests/core/test_no_handbuilt_names.py` stays green.
- Stream `AIPLANE_DURABLE_EVENTS`: limits retention, file storage, `max_age` 1 h, `max_bytes` 512 MiB, discard old, `duplicate_window` 5 min, 1 replica, subjects only the two filters. The bridge creates it when missing and uses an existing one whose subjects cover the filters; otherwise it refuses to start.
- Consumer: durable pull `aiplane-bridge`, explicit ack, `ack_wait` 30 s, `max_deliver` 20, nak with a 2 s delay. A handler that returns acks; a raise naks. The bridge acks only after every watcher's Centrifugo publish was accepted; when one user's publish fails it still publishes to the rest, then raises. On a fetch error (a NATS that lost its store) the consumer creates stream and consumer again.
- Duplicates: `publish_progress` adds `event_id = {workflow_run_id}/{activity_id}` to the payload, the same on every retry of the activity. `NatsBus.publish` sets header `Nats-Msg-Id` to it, so the stream drops a repeat inside 5 min. Each Centrifugo publish carries `idempotency_key = SHA-256(event_id|user_id)` and the client body carries `event_id`, so a redelivery after a lost ack is dropped by Centrifugo (5 min window) or by the client.
- Core stays: the bridge's `ai.` queue-group subscription handles progress and everything else; in jetstream mode it skips `completed` and `failed`, which the consumer delivers.
- Transcript rule: at start-up the bridge lists every JetStream stream; one whose subjects overlap `ai.*.session.>` with `max_age` above 600 s (or unlimited) stops it with `StartupError`. Our own stream captures no session subject.
- Setting: `AIPLANE_EVENTS_DURABILITY` / chart `config.eventsDurability`, `jetstream` (default) or `core`. Core is the earlier behaviour: no JetStream call at all. The mode is logged by the bridge and shown as `events_durability` in `/readyz`. Certification declares it in `options.events_durability` and reports it.
- Not done: the worker publishes with core `publish` (the stream captures it) and does not wait for a JetStream ack, so an event published while no stream exists yet, or lost between the server's receipt and its write, is not detected.

## 2026-12-26 Audit events, metrics, tracing and logs for every component

Status: accepted.

Approved by the user: `opentelemetry-api` as a base dependency; an `otel` extra (`opentelemetry-sdk`, `opentelemetry-exporter-otlp-proto-http`) in every image; `AIPLANE_LOG_FORMAT=json` by default in production; `log` as the default audit sink and an empty audit list refused in production; best-effort audit for every action except connector calls (connector intents stay fail-closed in the existing ledger); `traceparent` sent to the host API and the model gateway, never to third-party connector egress; `AuditEventSink` lives in `core/telemetry.py`, not in `core/ports.py`.

Design (full reference in `docs/OBSERVABILITY.md`):
- Fixed contracts (`core/events.py`, `ports.py`, `models.py`, `connectors/contracts.py`) are unchanged.
- `AuditEvent` is a frozen model whose validators make free text impossible: ids under `*_id` keys (at most 256 characters), a closed `ACTIONS` tuple of `subject.verb` names, `reason` and string attributes as short codes (`[A-Za-z0-9._:-]{0,64}`, a deny code or an exception class name), `tenant_id` required.
- `AuditEmitter.emit` is synchronous and never blocks: a bounded queue (10 000), newest dropped when full and counted, one drain task fanning out to every sink, a failing sink counted and logged by class name only. `audit()` is a no-op when no emitter is installed and never raises into the request path.
- Sinks: `log` (default), `bus` (through `audit_subject`, with `event_id` so NATS sets `Nats-Msg-Id`), `plugin` (`module:Class`, `secret_ref` options resolved like the other host ports). A tenant's rejected token is a metric only (`aiplane.auth.rejected`), never an audit event: it has no trusted tenant.
- Tracing uses the OTel API only (the SDK is optional). Verified against the installed packages: without the SDK, extract and inject of W3C `traceparent` work and the ids reach audit events and log lines. Only `traceparent` is propagated (no baggage). It rides NATS headers and the httpx request hook of the gateway client and the host adapters.
- Metric attributes come from closed sets only, never a tenant, user or other id.

## 2026-12-27 Per-job sequence on job events (approved contract change); sharded bridge deferred

Status: accepted by the user 2026-12-27 (fixed contract change approved, option 2). Built offline (T110: JobEvent.seq, counted in workflow state; certify check seq-based); cluster run pending.

Context: the certification check for a NATS restart (T82) saw per-job progress out of order, because 2 bridge replicas share one queue group: arrivals `[2, 1, 3, 101, 100, 102, 200, 201]`. Nothing was lost or duplicated.

Decision: keep the bridge Deployment with its queue group. Add an additive, OPTIONAL, monotonically increasing per-job sequence field `seq` (int >= 1, assigned per job id by the publisher of the job event) to the job event payload (`core/events.py` / `core/models.py`, both fixed contracts). Old consumers ignore it. Clients apply latest-wins by `seq`: an event with a lower `seq` than one already applied for that job is dropped. `docs/REALTIME.md` will document the field and replace the text 'order across replicas not guaranteed' (lines on queue-group replicas) when the change is built.

Rejected or deferred:
- Sharded StatefulSet bridge (shard = hash of tenant and job id modulo replicas): at-most-once progress is lost while a replica is down, about N times the bus fan-out, no HPA. Deferred to `docs/dev/BACKLOG.md` T105.
- Progress through JetStream: rejected (progress stays on core NATS, see 2026-12-26).
- Best-effort documentation only: rejected.

## 2026-12-27 Job-watch record durable in PostgreSQL (opt-in)

Context: the job-watch record (who asked for a job, so its notifications reach that user) lived only in Redis. A cache restart lost it, and a job started before the restart stopped notifying its user (T82, T109).

Decision: the record is also written to table `ai_job_watch`, with row-level security on `tenant_id`. Roles: `aiplane_job` reads and writes, `aiplane_bridge` reads only; a migration step creates the table and grants. The chart switch `components.bridge.database` (default off) gives the bridge its PostgreSQL URL and egress; certify shape C turns it on. The bridge reads the cache first and uses the store when the cache has no record; a cache that raises is not replaced by the store.

Consequences: when the switch is on, PostgreSQL is required and the bridge image carries the `pg` extra. With the switch off, behaviour is unchanged. Cluster run pending; not yet run against a pgvector database (`apply_grants` and `migrate`).

## 2026-12-27 Reranker failure fails open; the score threshold lives only in retrieval (T48)

Context: a failing reranker returns fused RRF scores (about 0.03). The agents runtime compared the best score to `min_evidence_score` (0.2), so every document answer was refused as not covered.

Decision: `RetrievalService` applies `min_rerank_score` (`AIPLANE_MIN_RERANK_SCORE`, default 0.2) only to reranker scores: if the best reranked score is below it, the search returns nothing. If the reranker raises, the fused top-k is returned with no threshold and the counter `aiplane.retrieval.rerank_fallback` is incremented (no attributes). The runtime no longer compares scores (`AgentDeps.min_evidence_score` removed); it refuses only on an empty result. With no reranker configured nothing is thresholded.

Why: score scales differ by source, so only the component that knows the scorer can judge them. Access rules are applied inside the search query, so failing open exposes nothing the caller could not already see; the cost is that an off-topic question can reach the model while the reranker is down, with the evidence still cited and verified.

Rejected: fail-closed (an outage of an optional ranker would refuse every answer).

Addendum (T48, degraded flag): the fail-open path is now visible to the caller. `RetrievalService.search` returns `Passages`, a `list` subclass with `degraded` (True only when the reranker raised); the `Retriever` port signature is unchanged and no fixed contract was touched. The agents runtime reads it with `getattr(result, "degraded", False)` (no cross-component import), sets `ChatAnswer.degraded` (additive, default false), increments `aiplane.agents.degraded_answers` (no attributes) and does not cache a degraded answer. The streamed final answer (`chat.message` payload `answer`) carries the field because it is `ChatAnswer.model_dump`; the `JobEvent`/core event shapes are not touched. Both counters export through the default meter provider; only `http.server.request.duration` has a view. Wire format (v0.5): `POST /v1/search` still returns a bare JSON list of passages, so the flag travels in the response header `X-Aiplane-Degraded: true`, sent only on a reranker fallback (no tenant data in it). `HttpRetriever` returns `Passages` with `.degraded` set from that header; a response without it (an old server) reads as false, and an old client ignores the header, so both mixes keep working. No fixed contract changed.

