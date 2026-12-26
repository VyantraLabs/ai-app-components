# Foundation API

Reference for the foundation modules under `src/aiplane/`. Signatures are copied from the source.

## aiplane.core.llm
- `call_headers(tenant_id: str, feature: str, session_id: str | None = None) -> dict[str, str]`: gateway accounting and routing headers.
- `GatewayLLMClient(base_url: str, api_key: str | None = None, default_headers: dict[str, str] | None = None, timeout_s: float = 60.0, transport: httpx.AsyncBaseTransport | None = None)`: `LLMClient` for an OpenAI-compatible gateway. Methods: `chat(messages, model, *, max_tokens=1024, response_schema=None, headers=None)`, `chat_stream(messages, model, *, max_tokens=1024, headers=None)` (async generator: text deltas, then one `Usage`; not on the port, see `docs/AGENTS.md`), `embed(texts, model, *, headers=None)`, `aclose()`. HTTP 429 raises `RateLimited`; 400, 401, 403, 404 and 422 raise `NonRetryable`; other error statuses propagate as `httpx.HTTPStatusError`.
- `FakeLLM(responder: Callable[[list[Message], str, dict | None], str | dict] | None = None, embed_dim: int = 64)`: deterministic `LLMClient` for tests. Records each call in `calls`. `embed` returns hashed, normalised bag-of-words vectors.

## aiplane.core.bus
- `Handler = Callable[[str, dict], Awaitable[None]]`: subscriber signature, `(subject, payload)`.
- `InMemoryBus()`: `EventBus` for tests and single-process use. Keeps `published: list[tuple[str, dict]]`. Methods: `subscribe(prefix: str, handler: Handler) -> None`, `publish(subject: str, payload: dict[str, Any]) -> None`.
- `NatsBus(client: Any)`: `EventBus` over NATS core. `connect(url: str)` is an async classmethod that needs the `bus` extra (`nats-py`). Methods: `publish(subject, payload)`, `close()`.

## aiplane.core.config
- `load_config(path: str | Path, *fragments: str | Path) -> PlatformConfig`: loads YAML, merges each pack fragment in order (a name defined twice raises `DuplicateName`), and checks that every tier maps to a known model and every artifact type's prompt exists. Callers pass `config/default.yaml` by convention.
- `PlatformConfig`: fields `models: dict[str, ModelSpec]`, `tiers: dict[str, str]`, `embed_model: str`, `artifact_types: dict[str, ArtifactType]`, `personas: list[Persona]`, `prompts: dict[str, str]`, `recipe_config: dict[str, dict]`, `agents: AgentsConfig`, `realtime: RealtimeConfig`. Methods:
  - `model_for(tier: str) -> ModelSpec`
  - `artifact_type(name: str) -> ArtifactType`
  - `persona(persona_id: str, tenant_id: str | None = None, *, include_drafts: bool = False) -> Persona`: a tenant-specific persona wins over the built-in one.
  - `prompt(ref: str) -> str`
- Default artifact types in `config/default.yaml`: `section_summary` (`per_item`) and `translation` (`translate`, output `{text}`). Application outputs such as the meetings pack's agenda, insights and minutes are defined by their pack (see `docs/PACKS.md`); the default config has no personas.

## aiplane.core.adapters
- `memory` (in-memory, for tests and single-process use):
  - `InMemoryTokenVerifier(tokens: dict[str, Identity])`: `verify(token)` raises `PermissionError` for an unknown token.
  - `InMemoryPrincipalResolver(mapping: dict[tuple[str, str], set[str]])`: `principals(tenant_id, user_id)`.
  - `InMemoryDocumentSource()`: `add(blob: DocumentBlob)`, `fetch(tenant_id, doc_id)` raises `KeyError` when missing.
  - `InMemoryResultSink()`: `store(artifact)`, collected in `artifacts`.
  - `InMemoryNotificationSink()`: `notify(event)`, collected in `events`.
  - `InMemoryToolProvider(tools: list[Tool] | None = None)`: `tools(identity)`.
- `http` (REST calls to the host application):
  - `HttpTokenVerifier`, `HttpPrincipalResolver`, `HttpDocumentSource`, `HttpResultSink`, `HttpNotificationSink` all inherit `__init__(base_url: str, auth_header: tuple[str, str] | None = None, timeout_s: float = 15.0, transport: httpx.AsyncBaseTransport | None = None)`.
  - Each implements its port method: `verify`, `principals`, `fetch`, `store`, `notify`. `HttpTokenVerifier` maps 401 and 403 to `PermissionError`; `HttpDocumentSource` maps 404 to `KeyError`.
- `sqlmap` (read-only `SELECT` over host tables, driven by a column mapping):
  - `SqlMappedPrincipalResolver(connect: Callable[[], Any], mapping: dict[str, Any])`
  - `SqlMappedDocumentSource(connect: Callable[[], Any], mapping: dict[str, Any], storage: Callable[[str], Awaitable[bytes]])`: `storage` loads document bytes by storage key.
- `registry`:
  - `HostPorts`: dataclass with fields `token_verifier`, `principal_resolver`, `document_source`, `result_sink`, `notification_sink`, `tool_provider`.
  - `build_ports(spec: dict[str, dict[str, Any]]) -> HostPorts`: builds each port from a spec with `adapter` set to `memory`, `http`, `sqlmap` or `plugin`. `tool_provider` is optional and defaults to an empty in-memory provider.

## aiplane.ctxbuild
- `TokenCounter(model: ModelSpec)`: `count(text: str) -> int`. Uses tiktoken when `model.tokenizer` is set, otherwise estimates 3 characters per token. `exact` reports which one is in use.
- `Trim = Literal["none", "drop_last", "truncate_tail", "truncate_head"]`
- `Slot(name: str, priority: int, content: str | list[str], trim: Trim = "drop_last", max_tokens: int | None = None, fallback: str | list[str] | None = None, header: str | None = None)`: a block of prompt content. Lower `priority` numbers are kept first.
- `ContextBuilder(model: ModelSpec, safety_margin: float = 0.05, counter: TokenCounter | None = None)`: `build(system: str, task: str, slots: list[Slot], *, max_output_tokens: int | None = None) -> BuiltPrompt`. Fills slots by priority, trims them, and re-measures until the prompt fits.
- `BuiltPrompt`: dataclass with fields `messages: list[Message]`, `prompt_tokens: int`, `budget: int`, `slot_tokens: dict[str, int]`, `dropped: dict[str, int]`, `kept_items: dict[str, list[int]]`, `max_output_tokens: int`.
- `ContextOverflow(Exception)`: raised when the system and task text alone do not fit, or trimming does not converge.
- `evidence_slot(passages: list[Passage], *, priority: int = 2, max_tokens: int | None = None, use_parent: bool = False) -> tuple[Slot, dict[str, Citation]]`: labels passages `[E1]`, `[E2]` and so on, best first, and returns the slot with an id-to-citation map.
- `extract_citation_ids(text: str) -> list[str]`: `E`-ids found in the model's text, in order of first appearance.
- `verify_citations(ids: list[str], id_map: dict[str, Citation], kept: list[int] | None = None) -> tuple[list[Citation], list[str]]`: returns valid citations and invalid ids. An id whose passage was trimmed out is invalid.

## aiplane.limiter
- `RateConfig(default_tpm: int = 200_000, per_tenant: dict[str, int] = {}, per_model: dict[str, int] = {})`: `tpm(tenant_id, model) -> int`. Lookup order: `"tenant:model"` or `"tenant"` in `per_tenant`, then `model` in `per_model`, then `default_tpm`.
- `TokenLimiter` (protocol):
  - `reserve(tenant_id, model, tokens) -> float`: seconds to wait, 0 when granted.
  - `acquire(tenant_id, model, tokens, timeout_s: float | None = None) -> None`: waits for budget. Raises `TimeoutError` if the wait would exceed `timeout_s`.
  - `refund(tenant_id, model, tokens) -> None`
- `InMemoryTokenLimiter(config: RateConfig | None = None, clock: Callable[[], float] = time.monotonic, sleep: Callable[[float], Awaitable[None]] = asyncio.sleep)`: token bucket per tenant and model. Single process only.
- `RedisTokenLimiter(redis: Any, config: RateConfig | None = None, sleep: Callable[[float], Awaitable[None]] = asyncio.sleep, clock: Callable[[], float] = time.monotonic)`: the same bucket shared across a fleet, updated by one Lua script.
- `guarded_chat(llm: LLMClient, limiter: TokenLimiter, *, tenant_id: str, model: ModelSpec, built: BuiltPrompt, feature: str, session_id: str | None = None, response_schema: dict[str, Any] | None = None) -> LLMResponse`: acquires budget, calls the model, and refunds the reservation when the call fails or uses fewer tokens than reserved.

## Rule for every model call
Build the prompt with `ContextBuilder`, send it with `guarded_chat`. Never call `llm.chat` directly outside tests.
