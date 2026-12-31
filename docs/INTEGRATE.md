# Integrating aiplane into your application

For an adopter who has not seen this repository. Four sections: (a) use components as a Python library, (b) deploy a service from the published chart, (c) the ports your application implements, (d) a first integration path, retrieval first.

Start with (d) if you want one working thing in ten minutes. Everything marked "ran" below was run offline, with in-memory adapters and a stub model (`FakeLLM`): no network, no real model, no real identity provider. The code is in `examples/integrate/` and is pasted here unchanged.

## Before v0.5.1 exists

The release workflow publishes on a `v*.*.*` tag. Until `v0.5.1` is tagged, none of the `@v0.5.1` commands, the `ghcr.io` images or the `oci://` chart below exist, and they have never been run. Use one of these instead; every other command in this file works with them:

| You have | Install form |
| --- | --- |
| a checkout | `pip install -e ".[retrieval]"` from the repository root (this is what the examples were run with) |
| a path, no checkout of your own | `pip install "aiplane[retrieval] @ file:///absolute/path/to/checkout"` |
| the main branch on GitHub | `pip install "aiplane[retrieval] @ git+https://github.com/VyantraLabs/ai-app-components@main"` (not run: needs network and access to the repository) |
| v0.5.1 (after release) | `pip install "aiplane[retrieval] @ git+https://github.com/VyantraLabs/ai-app-components@v0.5.1"` or the wheel on the GitHub Release (not run) |

There is no PyPI package. For images and the chart, build locally (`deploy/local/build-images.sh`, `deploy/helm/aiplane`) until the tag exists; see (b).

## (a) Library use

One extra per component. Each extra below was installed alone into an empty Python 3.11 venv from a checkout (`aiplane[<extra>] @ file://...`), and the matching example ran there.

| Component | Extra | Example | Needs a service to do real work |
| --- | --- | --- | --- |
| Host ports, core | none | `host_ports.py` (its demo host uses FastAPI, so run it with `retrieval`) | your host application |
| Retrieval | `retrieval` | `retrieval_first.py` | PostgreSQL with pgvector (the in-memory store needs nothing) |
| Sources | `retrieval` | `sources_upload.py` | the system a source reads |
| Context builder, limiter | `ctxbuild` | `examples/context-and-limiter/app.py` | Redis or Valkey only for a limit shared across processes (extra `limiter`) |
| Generation (genflow) | `genflow` | `genflow_activities.py` | a Temporal server to run workflows |
| Agents (chat) | `agents` | `agents_chat.py` | a model gateway, PostgreSQL for stored conversations |
| Real-time | `realtime` | `realtime_tokens.py` | Centrifugo to deliver anything |
| Speech | `speech` | `speech_spans.py` | a speech engine, which is adopted, not bundled |
| Connectors | `connectors` | `examples/connector-harness/app.py` | the external service a connector calls |

Optional extras not covered by an example: `parsing` (Docling for PDF; large, downloads models), `bus` (NATS), `vaults` (Azure, AWS or Vault secret stores), `otel`. Parsing runs in a child process; on macOS it prints "parsing runs without a sandbox" (the sandbox is Linux only).

All snippets assume the model comes from your gateway in production. `GatewayLLMClient(base_url, api_key)` in `aiplane.core.llm` is the OpenAI-compatible client; `FakeLLM` is the deterministic stand-in used here. Model names, windows and tiers come from a config file: the genflow and agents examples load `config/default.yaml` from a checkout; copy it and edit the model names to match your gateway (a wheel does not carry it).

### Retrieval

Full path in section (d). Short form:

```python
service = RetrievalService(InMemoryChunkStore(), CachedEmbedder(llm, "embed-model"), principal_resolver)
await service.ingest(blob)
passages = await service.search(SearchRequest(tenant_id="acme", user_id="alice", query="office", k=8))
```

For PostgreSQL swap `InMemoryChunkStore()` for `PostgresChunkStore(conninfo)` and call `await store.create_schema(embedding_dim)` once (`docs/RETRIEVAL.md`). Not run for this document.

### Context building and the limiter

Every model call goes through `ContextBuilder` and `guarded_chat`. Ran (`examples/context-and-limiter/app.py`):

```python
"""Build a budgeted prompt with ContextBuilder and send it through guarded_chat and an in-memory limiter."""
import asyncio

from aiplane.core.llm import FakeLLM
from aiplane.core.models import ModelSpec
from aiplane.ctxbuild import ContextBuilder, Slot
from aiplane.limiter import InMemoryTokenLimiter, RateConfig, guarded_chat

MODEL = ModelSpec(name="demo-model", context_window=400, max_output_tokens=64)  # no tokenizer: estimated, offline
FACTS = [f"Fact {i}: the office closes at {i} pm." for i in range(1, 40)]


async def answer(question: str, llm: FakeLLM, limiter: InMemoryTokenLimiter, tenant_id: str = "acme"):
    built = ContextBuilder(MODEL).build(
        system="Answer from the facts only.",
        task=question,
        slots=[Slot(name="facts", priority=1, content=FACTS, trim="drop_last")],
    )
    response = await guarded_chat(llm, limiter, tenant_id=tenant_id, model=MODEL, built=built, feature="demo")
    return response.text, built


if __name__ == "__main__":
    text, built = asyncio.run(answer("When does the office close?", FakeLLM(), InMemoryTokenLimiter(RateConfig(default_tpm=10_000))))
    print(text, f"prompt_tokens={built.prompt_tokens}/{built.budget}", f"facts dropped={built.dropped.get('facts', 0)}")
```

Output:

```
ok prompt_tokens=289/316 facts dropped=18
```

### Generation (genflow, jobs)

Workflows need Temporal. The activity logic does not; this runs the parse and summarise activities in process with the fakes from `aiplane.genflow.fakes`. Ran:

```python
"""Genflow activity logic without a Temporal server: parse a document, then summarise one section."""
import asyncio
from pathlib import Path

from temporalio.testing import ActivityEnvironment

from aiplane.core.config import load_config
from aiplane.core.llm import FakeLLM
from aiplane.genflow.activities import GenflowActivities
from aiplane.genflow.fakes import blob_for, make_fake_stack

# config/default.yaml is in the repository (a wheel does not carry it): copy it or point at your own file
config = load_config(Path(__file__).resolve().parents[2] / "config" / "default.yaml")
stub_model = lambda messages, model, schema: {"long": "A long summary.", "short": "Short."}


async def main():
    stack = make_fake_stack(config, FakeLLM(responder=stub_model))
    stack.documents.add(blob_for("acme", "doc1", "# Plan\n## Budget\nThe budget grows by twelve percent.\n"))
    acts, env = GenflowActivities(stack.deps), ActivityEnvironment()
    ref = await env.run(acts.fetch_and_parse, "acme", "doc1")
    summary = await env.run(acts.summarise_section, "acme", "doc1", ref.section_ids[0])
    print(ref.title, ref.section_ids, summary.key[:12], "model calls:", len(stack.llm.calls))


asyncio.run(main())
```

```
Plan ['s1', 's2'] ea21adaab26d model calls: 1
```

Running the four recipes as jobs is the service path: job API, workers and a Temporal server (section (b)). Not run here against a real Temporal server; see `docs/GENFLOW.md` and the verification list in `README.md`.

### Agents (chat)

Ran, with a stub model and a fake retriever. In a service the retriever is `RetrievalService` or `HttpRetriever` in `aiplane.retrieval.client`:

```python
"""One chat turn through AgentRuntime with a stub model and a fake retriever. No server."""
import asyncio
from pathlib import Path

from aiplane.agents import AgentDeps, AgentRuntime, ChatTurn
from aiplane.core.adapters.memory import InMemoryPrincipalResolver
from aiplane.core.config import load_config
from aiplane.core.llm import FakeLLM
from aiplane.core.models import Citation, Identity, Passage
from aiplane.limiter import InMemoryTokenLimiter


class OnePassage:  # a Retriever: swap for RetrievalService, or HttpRetriever in a service deployment
    async def search(self, request):
        return [Passage(chunk_id="c1", text="The office opens at nine.", score=0.9, citation=Citation(doc_id="handbook", page=1, block_id="b1"))]


def stub_model(messages, model, schema):  # first the router asks for a route, then the answer
    return {"route": "documents", "reason": "test"} if schema and "route" in schema.get("properties", {}) else "It opens at nine [E1]."


async def main():
    config = load_config(Path(__file__).resolve().parents[2] / "config" / "default.yaml")
    runtime = AgentRuntime(AgentDeps(llm=FakeLLM(stub_model), limiter=InMemoryTokenLimiter(), config=config,
                                     retriever=OnePassage(), principals=InMemoryPrincipalResolver({})))
    answer = await runtime.handle_turn(ChatTurn(conversation_id="c1", message="When does the office open?"),
                                       Identity(tenant_id="acme", user_id="alice"))
    print(answer.route, answer.grounded, answer.text, [c.doc_id for c in answer.citations])


asyncio.run(main())
```

```
documents True It opens at nine [E1]. ['handbook']
```

### Real-time

Token issuing needs no Centrifugo; delivery does. A user outside the session audience gets only their own channel. The HS256 secret must be at least 32 bytes (UTF-8) and any RSA signing key at least 2048 bits: `RealtimeTokenIssuer` raises `ValueError` at construction, and the connector OAuth client assertion refuses to sign, otherwise. Ran:

```python
"""Issue a Centrifugo connection token and the channels a member may subscribe to. Needs no Centrifugo."""
import asyncio

import jwt

from aiplane.agents import StaticSessionContext
from aiplane.core.models import Identity
from aiplane.realtime import ChannelPolicy, RealtimeTokenIssuer

SECRET = "demo-secret-not-a-real-one-0123456789"


async def main():
    issuer = RealtimeTokenIssuer(
        SECRET, policy=ChannelPolicy(role_suffixes={"member": ["transcript", "insights"]}),
        sessions=StaticSessionContext(None, audience=["alice"]),  # the host's SessionAudience port
    )
    alice = Identity(tenant_id="acme", user_id="alice", roles=["member"])
    print(jwt.decode(issuer.connection_token(alice), SECRET, algorithms=["HS256"])["sub"])
    print(await issuer.allowed_channels(alice, "s1"))
    print(await issuer.allowed_channels(Identity(tenant_id="acme", user_id="mallory", roles=["member"]), "s1"))  # not in the audience


asyncio.run(main())
```

```
alice
['durable:acme.session.s1.transcript', 'durable:acme.session.s1.insights', 'ephemeral:acme.session.s1.~peotixcxy2qdsp27327qjbvehokqtdpr', 'durable:acme.user.alice']
['durable:acme.user.mallory']
```

### Speech

A fake engine and an excluded time span: excluded speech is stored but never published. Ran:

```python
"""Excluded speech never becomes a published segment: a fake engine, an excluded span, in-memory stores."""
import asyncio

from aiplane.core.bus import InMemoryBus
from aiplane.speech import (
    EngineResult,
    ExcludedSpans,
    FakeSpeechEngine,
    InMemorySegmentStore,
    LiveTranscriber,
    VoiceRegistry,
)


class PrintPublisher:  # a SegmentPublisher: in a deployment, aiplane.realtime.RealtimePublisher
    def __init__(self):
        self.durable = []

    async def publish_durable(self, tenant_id, session_id, suffix, type, payload):
        self.durable.append(payload.get("text"))

    async def publish_ephemeral(self, tenant_id, session_id, suffix, type, payload):
        pass

    async def clear_history(self, tenant_id, session_id, suffix):
        pass


async def main():
    spans = ExcludedSpans()
    spans.add(2000, 4000, "reply")  # for example the assistant speaking
    script = [EngineResult(text="hello team", start_ms=0, end_ms=1500), EngineResult(text="assistant answer", start_ms=2000, end_ms=3800)]
    store, publisher = InMemorySegmentStore(), PrintPublisher()
    live = LiveTranscriber(FakeSpeechEngine(script), spans, VoiceRegistry(), store, publisher, InMemoryBus(), hold_s=0)
    handle = await live.start("s1", "en")
    await live.run("acme", "s1", handle)
    print("stored:", [(s.text, s.source) for s in await store.list("acme", "s1")])
    print("published:", publisher.durable)


asyncio.run(main())
```

```
stored: [('hello team', 'primary'), ('assistant answer', 'excluded')]
published: ['hello team']
```

LiveKit and WhisperX bindings exist and were tested against fakes only (`docs/SPEECH.md`).

### Connectors

One call through the harness (manifest, approval, egress guard, audit) against an in-process fake service. Ran:

```python
"""One call through the connector harness to an in-process fake service, with the audit record it writes."""
import asyncio

import httpx

from aiplane.connectors.contracts import Connection, ConnectorManifest, OperationSpec
from aiplane.connectors.harness import DefaultConnectorHarness, InMemoryAuditSink
from aiplane.connectors.registry import InMemoryConnectionStore, ManifestRegistry
from aiplane.core.models import Identity

MANIFEST = ConnectorManifest(
    name="wiki", version="1", binding="rest", base_url="https://wiki.example.com/api",
    allowed_hosts=["wiki.example.com"], auth_mode="api_key",
    operations=[OperationSpec(
        name="search", kind="search", timeout_s=2.0, max_response_bytes=10_000,
        input_schema={"type": "object", "required": ["q"], "additionalProperties": False, "properties": {"q": {"type": "string"}}},
        binding_config={"method": "GET", "path": "/search", "query": {"q": "{q}"},
                        "response": {"items": "hits", "passage": {"text": "text", "title": "title", "id": "id"}}},
    )],
)


class FakeWiki:  # stands in for the external service; no network
    def __call__(self, request: httpx.Request) -> httpx.Response:
        assert request.url.host == "wiki.example.com" and request.headers["authorization"] == "Bearer demo-key"
        return httpx.Response(200, json={"hits": [{"id": "p1", "title": "Onboarding", "text": f"result for {request.url.params['q']}"}]})


class DemoBroker:  # the credential lives here, never in the call arguments, audit or result
    async def access_token(self, manifest, connection, identity, *, user_token=None) -> str:
        return "demo-key"


async def public(_host: str) -> list[str]:  # egress guard: resolve every host to a public address
    return ["93.184.216.34"]


async def search(query: str):
    registry = ManifestRegistry()
    registry.approve(MANIFEST, "example-admin")
    connection = Connection(connection_id="c1", tenant_id="acme", connector="wiki", version="1", allowed_roles=["member"])
    audit = InMemoryAuditSink()
    harness = DefaultConnectorHarness(registry, InMemoryConnectionStore([connection]), DemoBroker(), audit,
                                      transport=httpx.MockTransport(FakeWiki()), resolver=public)
    result = await harness.invoke(Identity(tenant_id="acme", user_id="alice", roles=["member"]), "c1", "search", {"q": query})
    return result, audit.records


if __name__ == "__main__":
    result, records = asyncio.run(search("onboarding"))
    print(result.passages[0].text, records[0].outcome)
```

```
result for onboarding ok
```

Microsoft 365 and Google Workspace connectors have never run against the real services (`docs/CONNECTORS.md`).

### Ingestion sources

A host-held upload goes through `SourceService`; the host document's access list becomes the index's access list. Alice is in `group:finance`, Bob is not. Ran:

```python
"""Ingest a host-held upload through a source: the host document's access list is mirrored into the index."""
import asyncio

from aiplane.core.adapters.memory import (
    InMemoryDocumentSource,
    InMemoryPrincipalResolver,
)
from aiplane.core.llm import FakeLLM
from aiplane.core.models import DocumentBlob, Identity, SearchRequest
from aiplane.retrieval import CachedEmbedder, InMemoryChunkStore, RetrievalService
from aiplane.retrieval.sources import (
    InMemorySourceStore,
    IntakePolicy,
    NamespacedIdentityMap,
    SourceRef,
    SourceService,
    UploadSourceAdapter,
)


async def main():
    host_documents = InMemoryDocumentSource()  # the DocumentSource port
    host_documents.add(DocumentBlob(tenant_id="acme", doc_id="upload-1", filename="plan.md", media_type="text/markdown",
                                    data=b"# Plan\n\nThe office move is planned for March.\n", acl_principals=["group:finance"]))
    resolver = InMemoryPrincipalResolver({("acme", "alice"): {"group:finance"}, ("acme", "bob"): {"user:bob"}})
    retrieval = RetrievalService(InMemoryChunkStore(), CachedEmbedder(FakeLLM(), "embed-demo"), resolver)
    sources = SourceService(retrieval, {"upload": UploadSourceAdapter(host_documents)}, InMemorySourceStore(),
                            NamespacedIdentityMap(), IntakePolicy())

    alice = Identity(tenant_id="acme", user_id="alice")
    source = await sources.register(SourceRef(kind="upload", uri="upload-1"), alice)
    report = await sources.ingest(source.source_id, alice)
    print([(i.item_key, i.status) for i in report.items])
    for user in ("alice", "bob"):
        hits = await retrieval.search(SearchRequest(tenant_id="acme", user_id=user, query="office move"))
        print(user, len(hits))


asyncio.run(main())
```

```
[('upload-1', 'ingested')]
alice 1
bob 0
```

SharePoint and Drive links, object storage and scheduled sync are in `docs/SOURCES.md`; they have not run against real SharePoint, Drive or S3.

## (b) Service use: one shape from the published chart

The chart installs only the components a "shape" names (`docs/SHAPES.md`). This section deploys shape A, retrieval only: the retrieval API and a migrate Job.

### What is verified

- Verified: the chart, with this values file, renders and lints (`helm lint`, `helm template`) from a package built from the repository (`helm package --version 0.5.1`). The render holds one Deployment (`aiplane-retrieval-api`), one migrate Job, one Service, one HorizontalPodAutoscaler and three NetworkPolicies, and no other component. Images resolve to `ghcr.io/vyantralabs/aiplane-<name>:<tag>`, where the tag is the chart `appVersion`: `0.5.1` in the packaged chart, but `0.1.0` when you render the `deploy/helm/aiplane` directory (the `appVersion` in its `Chart.yaml`). Neither tag is published before the release, so pass `--set image.tag=` as shown below.
- Verified on a local kind cluster (arm64, Calico), with a stub host, stub model and stub identity, by the maintainers: all seven shapes installed from the repository chart with local images and passed their smoke scripts (`docs/SHAPES.md`, `deploy/local/README.md`). Reports: `docs/certification/`.
- Not verified: `helm pull` or `helm install` from `oci://ghcr.io/vyantralabs/charts` (not published until the tag exists), the published images, any cloud cluster, a real model gateway, a real host.

### Prerequisites for shape A

- A Kubernetes cluster and `helm` 3.8 or later (OCI charts).
- PostgreSQL with the pgvector extension (16 is the tested version). Create the database, run `CREATE EXTENSION vector` in it, and create the roles `aiplane_owner` (runs migrations) and `aiplane_retrieval` (the API, `LOGIN NOSUPERUSER NOBYPASSRLS`). Role SQL: `docs/dev/STAGING-RUNBOOK.md` section 5. Do not run the API as a superuser: row-level security would be skipped.
- Secrets in the release namespace (the chart never takes secrets as values):

  | Secret | Key | Content |
  | --- | --- | --- |
  | `aiplane-owner-db` | `url` | PostgreSQL URL of `aiplane_owner` |
  | `aiplane-retrieval-db` | `url` | PostgreSQL URL of `aiplane_retrieval` |
  | `aiplane-host-api` | `token` | the value your host expects in the `Authorization` header on port calls |
  | `aiplane-gateway` | `api-key` | optional: gateway API key |

- A model gateway that serves OpenAI-compatible embeddings, at `config.gatewayUrl`; `migrate.embeddingDim` must equal its embedding size.
- Your host application serving the HTTP port contract of section (c).
- Not needed by shape A: Temporal, Redis or Valkey, NATS, Centrifugo, MinIO. Other shapes need them (`docs/SHAPES.md`, "The shapes"): B durable jobs needs Temporal and a cache; C realtime needs Centrifugo, a cache and NATS; E chat adds PostgreSQL; F the document pipeline adds MinIO or S3.

Shape A serves search only. Documents get into the index through a process that calls `RetrievalService.ingest` (library) or through shape F (job API and workers).

### Install

The values file is `examples/integrate/values-shape-a.yaml`; copy it from the repository (everything is a placeholder to replace: URLs, namespace selectors, embedding size):

```yaml
# Shape A (retrieval only) for a real cluster, as one values file for the published chart.
# Replace every peer and URL below with your own. Nothing here is a credential: Secrets are created by hand.
migrate: {enabled: true, embeddingDim: 1536}   # embeddingDim must match the embedding model behind your gateway
config:
  gatewayUrl: http://gateway.ai.svc:8080       # OpenAI-compatible: /v1/embeddings (and /v1/chat/completions for chat)
components:                                    # a shape turns on only what it needs
  retrieval-api: {enabled: true, replicas: 2}
  job-api: {enabled: false}
  chat-api: {enabled: false}
  worker-interactive: {enabled: false}
  worker-bulk: {enabled: false}
  worker-ingest: {enabled: false}
  worker-parse: {enabled: false}
  bridge: {enabled: false}
files:
  hostPorts: |
    token_verifier:     {adapter: http, base_url: "http://host-api.host.svc:8080/ai/auth",
                         auth_header: ["Authorization", {secret_ref: host-api/token}]}
    principal_resolver: {adapter: http, base_url: "http://host-api.host.svc:8080/ai"}
    document_source:    {adapter: http, base_url: "http://host-api.host.svc:8080/ai"}
    result_sink:        {adapter: http, base_url: "http://host-api.host.svc:8080/ai"}
    notification_sink:  {adapter: http, base_url: "http://host-api.host.svc:8080/ai"}
network:                                       # default-deny; say who may call the API and where it may go
  apiIngressFrom:
    - {namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: host}}}
  egress:
    postgres: {to: [{namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: data}}}]}
    gateway:  {port: 8080, to: [{namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: ai}}}]}
    hostApi:  {port: 8080, to: [{namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: host}}}]}
```

The platform config (model names, tiers, artifact types) is required and is not inside the chart. Take it from the same tag and edit the model names:

```bash
curl -fsSLo platform.yaml https://raw.githubusercontent.com/VyantraLabs/ai-app-components/v0.5.1/config/default.yaml
helm install aiplane oci://ghcr.io/vyantralabs/charts/aiplane --version 0.5.1 \
  -n aiplane --create-namespace \
  -f examples/integrate/values-shape-a.yaml \
  --set-file files.platformConfig=platform.yaml --wait
```

Neither command has been run: the tag and the OCI chart do not exist yet (the `curl` also needs read access to the repository). Until then, install from the repository, which is the form that was rendered:

```bash
helm template aiplane deploy/helm/aiplane -n aiplane \
  -f examples/integrate/values-shape-a.yaml \
  --set-file files.platformConfig=config/default.yaml --set image.tag=0.5.1
```

`--set image.tag=0.5.1` only makes the render match the release; for a real install use the tag of your own build (`local` for `deploy/local/build-images.sh`). Replace `template` by `install ... --create-namespace --wait` for a real install; the images then come from `image.repository` (default `ghcr.io/vyantralabs`) or your own build and `--set image.tag=...`.

Published artifacts (from `.github/workflows/release.yml`): eight images `ghcr.io/vyantralabs/aiplane-{retrieval-api,job-api,chat-api,worker,worker-parse,bridge,migrate,stubhost}` (`worker-parse` is amd64 only), the chart `oci://ghcr.io/vyantralabs/charts/aiplane`, and a wheel and sdist on the GitHub Release. `stubhost` is a stand-in host for dev clusters, never for production.

### Check it

Retrieval answers `POST /v1/search` with `Authorization: Bearer <token>`; the token is verified by your host's `/verify` and tenant and user come only from that. A reranker fallback adds the header `X-Aiplane-Degraded: true`.

```bash
kubectl -n aiplane port-forward svc/aiplane-retrieval-api 8081:8080 &
curl -s -o /dev/null -w "%{http_code}\n" localhost:8081/readyz
curl -s -X POST localhost:8081/v1/search -H "authorization: Bearer $TOKEN" -H 'content-type: application/json' -d '{"query":"office","k":3}'
```

These two calls are the form the maintainers' smoke script uses on kind (`docs/SHAPES.md`); they were not run against your cluster. Other shapes: `docs/SHAPES.md`; chart settings and upgrade order: `deploy/README.md`.

## (c) The ports your application implements

Source of truth: `src/aiplane/core/ports.py` and `src/aiplane/core/adapters/`. aiplane never reads your database or imports your code; it reaches you through these.

| Port | Method | You provide | Adapters |
| --- | --- | --- | --- |
| `TokenVerifier` | `verify(token) -> Identity` | who the bearer is: `tenant_id`, `user_id`, roles. Raise on a bad token | memory, http, plugin |
| `PrincipalResolver` | `principals(tenant_id, user_id) -> set[str]` | the strings the search filter matches against: user, group and role ids | memory, http, sqlmap, plugin |
| `DocumentSource` | `fetch(tenant_id, doc_id) -> DocumentBlob` | the bytes, media type and access list of a document you hold | memory, http, sqlmap, plugin |
| `ResultSink` | `store(artifact)` | where generated artifacts go | memory, http, plugin |
| `NotificationSink` | `notify(job_event)` | job progress, completion, failure | memory, http, plugin |
| `ToolProvider` | `tools(identity) -> list[Tool]` | optional external search tools for the chat agent | memory, plugin |
| `SessionAudience` (config key `session_context`) | `audience(tenant_id, session_id) -> list[str]` and `current(...)` | who may see a session's shared output; needed only if you use `session_id` | http, plugin (agents' `StaticSessionContext` in memory) |

Infrastructure ports (`LLMClient`, `EventBus`, `Reranker`, `Retriever`) are implemented inside aiplane; you configure them, you do not write them. The connectors' `SecretStore` (`aiplane.connectors.contracts`, `get`, `put`, `delete`) is a separate port you choose an implementation for: in-memory, environment, encrypted file, or the Azure Key Vault, AWS Secrets Manager and HashiCorp Vault adapters (`vaults` extra).

Ids are opaque strings: aiplane never parses a tenant, user, session or document id.

### In-memory and HTTP, all ports

`build_ports(spec)` takes one adapter per port. The first half of this file builds every port in memory; the second serves the HTTP contract with a tiny FastAPI app (in process, through an ASGI transport) and builds the same ports with the `http` adapter. In a deployment the HTTP spec is YAML (`files.hostPorts` in the chart, as in the values file above); the Python `transport=` argument exists only to run in process. Ran:

```python
"""Every host port twice: in-memory, then the HTTP adapters against a tiny host app served in process."""
import asyncio

import httpx
from fastapi import FastAPI, HTTPException, Response

from aiplane.agents import StaticSessionContext
from aiplane.connectors.secrets import InMemorySecretStore
from aiplane.core.adapters.registry import build_ports
from aiplane.core.models import Artifact, DocumentBlob, Identity, JobEvent, Passage
from aiplane.core.ports import Tool


# ---- 1. in-memory: one spec dict, one adapter per port ("memory" is for tests, demos and one process)
async def search_wiki(args):
    return [Passage(chunk_id="w1", text="wiki hit", score=1.0, citation={"doc_id": "wiki"})]

MEMORY = {
    "token_verifier": {"adapter": "memory", "tokens": {"t-alice": {"tenant_id": "acme", "user_id": "alice"}}},
    "principal_resolver": {"adapter": "memory", "mapping": {("acme", "alice"): {"user:alice", "group:finance"}}},
    "document_source": {"adapter": "memory"},
    "result_sink": {"adapter": "memory"},
    "notification_sink": {"adapter": "memory"},
    "tool_provider": {"adapter": "memory", "tools": [Tool("wiki", "search the wiki", search_wiki)]},
}

# ---- 2. the host side of the HTTP contract (docs/HOST-INTEGRATION.md)
host = FastAPI()

@host.post("/ai/auth/verify")
def verify(body: dict):
    if body["token"] != "t-alice":
        raise HTTPException(401)
    return {"tenant_id": "acme", "user_id": "alice"}

@host.get("/ai/principals/{tenant}/{user}")
def principals(tenant: str, user: str):
    return {"principals": ["user:alice", "group:finance"]}

@host.get("/ai/documents/{tenant}/{doc}")
def document(tenant: str, doc: str):
    return {"filename": "a.md", "media_type": "text/markdown", "collection_id": None, "acl_principals": ["group:finance"],
            "metadata": {}, "download_url": f"/ai/blobs/{doc}"}

@host.get("/ai/blobs/{doc}")
def blob(doc: str):
    return Response(content=b"# A\n\nhello\n")

RECEIVED = []

@host.post("/ai/artifacts")
def artifacts(body: dict):
    RECEIVED.append(("artifact", body["tenant_id"]))

@host.post("/ai/notifications")
def notifications(body: dict):
    RECEIVED.append(("event", body["tenant_id"]))

# ---- 3. the same ports as YAML-shaped config (what files.hostPorts holds in the chart); transport= only here, to stay in process
transport = httpx.ASGITransport(app=host)
BASE = "http://host.test/ai"
HTTP = {
    "token_verifier": {"adapter": "http", "base_url": f"{BASE}/auth", "transport": transport},
    "principal_resolver": {"adapter": "http", "base_url": BASE, "transport": transport},
    "document_source": {"adapter": "http", "base_url": BASE, "transport": transport},
    "result_sink": {"adapter": "http", "base_url": BASE, "transport": transport},
    "notification_sink": {"adapter": "http", "base_url": BASE, "transport": transport},
}


async def exercise(ports):
    who = await ports.token_verifier.verify("t-alice")
    print(" identity:", who.tenant_id, who.user_id)
    print(" principals:", sorted(await ports.principal_resolver.principals("acme", "alice")))
    return who


async def main():
    print("memory")
    ports = build_ports(MEMORY)
    await exercise(ports)
    ports.document_source.add(DocumentBlob(tenant_id="acme", doc_id="d1", filename="a.md", media_type="text/markdown", data=b"hi"))
    print(" document:", (await ports.document_source.fetch("acme", "d1")).filename)
    await ports.result_sink.store(Artifact(artifact_id="a1", tenant_id="acme", type="note", content={}))
    await ports.notification_sink.notify(JobEvent(tenant_id="acme", job_id="j1", kind="completed"))
    print(" stored:", len(ports.result_sink.artifacts), "events:", len(ports.notification_sink.events))
    print(" tools:", [t.name for t in await ports.tool_provider.tools(Identity(tenant_id="acme", user_id="alice"))])
    try:
        await ports.token_verifier.verify("wrong")
    except PermissionError as e:
        print(" bad token ->", type(e).__name__)

    print("http")
    ports = build_ports({**HTTP, "tool_provider": {"adapter": "memory"}})
    await exercise(ports)
    blob_ = await ports.document_source.fetch("acme", "d1")
    print(" document:", blob_.filename, blob_.acl_principals, blob_.data)
    await ports.result_sink.store(Artifact(artifact_id="a1", tenant_id="acme", type="note", content={}))
    await ports.notification_sink.notify(JobEvent(tenant_id="acme", job_id="j1", kind="completed"))
    print(" host received:", RECEIVED)
    try:
        await ports.token_verifier.verify("wrong")
    except PermissionError as e:
        print(" bad token ->", type(e).__name__)

    print("session audience + secret store")
    sessions = StaticSessionContext(None, audience=["alice", "bob"])
    print(" audience:", await sessions.audience("acme", "s1"))
    secrets = InMemorySecretStore({"wiki/key": "demo"})
    print(" secret store:", secrets, await secrets.get("missing"))


asyncio.run(main())
```

```
memory
 identity: acme alice
 principals: ['group:finance', 'user:alice']
 document: a.md
 stored: 1 events: 1
 tools: ['wiki']
 bad token -> PermissionError
http
 identity: acme alice
 principals: ['group:finance', 'user:alice']
 document: a.md ['group:finance'] b'# A\n\nhello\n'
 host received: [('artifact', 'acme'), ('event', 'acme')]
 bad token -> PermissionError
session audience + secret store
 audience: ['alice', 'bob']
 secret store: InMemorySecretStore(<1 entries>) None
```

The HTTP contract in full (paths, status codes, what makes the APIs answer 503 instead of 401) is in `docs/HOST-INTEGRATION.md`. Two traps: reject a bad token with 401 or 403, never with 200 and empty ids; and do not put credentials in `base_url` (use `auth_header` with a `{secret_ref: ...}`).

Not run: the `sqlmap` adapter (read-only mapping of your tables, needs a database and psycopg) and the `plugin` adapter (`{"adapter": "plugin", "class": "pkg.mod:Class", "options": {...}}`), both described in `docs/HOST-INTEGRATION.md`. The HTTP adapter was run against the demo app above and against the stub host on kind, not against a real application.

Identity strings: what your `PrincipalResolver` returns must match what is stored on documents. Sources that mirror access from Microsoft Entra or Google store provider-prefixed strings (`entra:group:<id>`, `google:user:<email>`); see "Identity" in `docs/HOST-INTEGRATION.md`.

## (d) Retrieval first: a first integration path

Why start here: retrieval is the one component whose access rule you can prove in a screenful, and every other component (chat, jobs) reads through it. The path below uses only in-memory adapters; replacing them is a one-line change each.

1. Install: `pip install -e ".[retrieval]"` from a checkout (or the forms above).
2. Implement `PrincipalResolver` (section (c)). It is the only port search needs.
3. Ingest documents with an access list on each: an empty list means visible to the whole tenant; a list of principals means visible only to holders; the sentinel `__nobody__` (`aiplane.core.access.NOBODY`) means visible to no one.
4. Search with the caller's `tenant_id` and `user_id`. Principals are resolved from your port. The access rule runs inside the store query, before ranking and `LIMIT`, so a restricted best match cannot crowd out an allowed result.
5. Treat `degraded` as a signal. If the optional reranker fails the service falls back to the fused order and sets `degraded` on the result (a `Passages` list with a `.degraded` attribute); over HTTP the response has the header `X-Aiplane-Degraded: true`. The body stays a plain list.
6. Tenant isolation: a user of tenant `globex` never sees `acme` documents, even for a matching query.

Ran:

```python
"""First integration: ingest, search with access rules, the degraded flag, tenant isolation and __nobody__."""
import asyncio

import httpx

from aiplane.core.access import NOBODY
from aiplane.core.adapters.memory import (
    InMemoryPrincipalResolver,
    InMemoryTokenVerifier,
)
from aiplane.core.llm import FakeLLM
from aiplane.core.models import DocumentBlob, Identity, SearchRequest
from aiplane.retrieval import CachedEmbedder, InMemoryChunkStore, RetrievalService
from aiplane.retrieval.api import create_app


class BrokenReranker:  # stands in for a reranker outage
    async def rerank(self, query, passages, top_k):
        raise RuntimeError("down")


def blob(tenant, doc_id, text, acl):
    return DocumentBlob(tenant_id=tenant, doc_id=doc_id, filename=f"{doc_id}.md", media_type="text/markdown",
                        data=text.encode(), acl_principals=acl)


async def main():
    # the host's answer to "what may this user read" (PrincipalResolver port)
    resolver = InMemoryPrincipalResolver({("acme", "alice"): {"user:alice", "group:finance"},
                                          ("acme", "bob"): {"user:bob"},
                                          ("globex", "gil"): {"user:gil"}})
    service = RetrievalService(InMemoryChunkStore(), CachedEmbedder(FakeLLM(), "embed-demo"), resolver)

    # 1. ingest (parses in a child process, chunks, embeds, indexes). Empty access list = whole tenant.
    await service.ingest(blob("acme", "handbook", "# Handbook\n\nThe office opens at nine.\n", []))
    await service.ingest(blob("acme", "salaries", "# Salaries\n\nOffice salary bands are confidential.\n", ["group:finance"]))
    await service.ingest(blob("acme", "sealed", "# Sealed\n\nThe office vault code is archived.\n", [NOBODY]))
    await service.ingest(blob("globex", "other", "# Other\n\nThe office of another tenant.\n", []))

    async def seen(tenant, user):
        hits = await service.search(SearchRequest(tenant_id=tenant, user_id=user, query="office", k=10))
        return sorted({p.citation.doc_id for p in hits})

    # 2. access rules run inside the store query
    print("alice", await seen("acme", "alice"))    # handbook + salaries (group:finance)
    print("bob  ", await seen("acme", "bob"))      # handbook only
    print("gil  ", await seen("globex", "gil"))    # his own tenant only
    print("sealed doc reaches anyone:", "sealed" in await seen("acme", "alice") + await seen("acme", "bob"))

    # 3. the degraded flag: a failing reranker falls back to fused order and says so
    degraded = RetrievalService(service._store, CachedEmbedder(FakeLLM(), "embed-demo"), resolver, reranker=BrokenReranker())
    hits = await degraded.search(SearchRequest(tenant_id="acme", user_id="bob", query="office"))
    print("degraded (library):", hits.degraded)
    verifier = InMemoryTokenVerifier({"bob-token": Identity(tenant_id="acme", user_id="bob")})
    app = create_app(degraded, verifier)  # POST /v1/search; tenant and user come from the verified token only
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client:
        r = await client.post("/v1/search", json={"query": "office", "k": 3}, headers={"authorization": "Bearer bob-token"})
        print("degraded (HTTP):", r.status_code, r.headers.get("x-aiplane-degraded"), [p["citation"]["doc_id"] for p in r.json()])


asyncio.run(main())
```

```
alice ['handbook', 'salaries']
bob   ['handbook']
gil   ['other']
sealed doc reaches anyone: False
degraded (library): True
degraded (HTTP): 200 true ['handbook']
```

Reading the output: alice holds `group:finance` and sees the handbook and the salaries document; bob sees the handbook; gil is in another tenant and sees only his own; the `__nobody__` document reaches no one; a failing reranker gives `degraded` true in the library and the header over HTTP. The log line "reranker failed, using fused order" and a traceback of the deliberate `RuntimeError` go to stderr and are expected there; on macOS a "parsing runs without a sandbox" notice also appears.

Next steps, in order: swap `InMemoryChunkStore` for `PostgresChunkStore` (needs PostgreSQL with pgvector; not run for this document); put the API in front with `create_app(service, token_verifier)` or deploy shape A (section (b)); implement the HTTP ports against your application; ingest real documents through your own parse path or through shape F. What is and is not proven: `README.md`, "Status".
