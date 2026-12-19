# aiplane: portable AI platform components

Six components that replace the failing AI services of a meeting-governance application without touching the application itself. They fit any host application or schema with the same requirements, because they reach the host only through six small ports.

| Component | Package | What it does |
| --- | --- | --- |
| Contracts and ports | `aiplane.core` | Data models, host ports, adapters (in-memory, HTTP, SQL mapping, plugin), gateway LLM client, config |
| Context builder | `aiplane.ctxbuild` | Builds prompts that always fit the model budget; evidence labelling and citation checks |
| Limiter | `aiplane.limiter` | Per-tenant, per-model token bucket (Redis or in-memory); callers wait instead of failing |
| Retrieval | `aiplane.retrieval` | Structure-aware ingestion, hybrid search with access rules inside the query |
| Generation | `aiplane.genflow` | Temporal workflows: pack ingest and four configurable recipes (extract-or-generate, map-reduce, per-item, translate); idempotent activities |
| Agents | `aiplane.agents` | Chat turns, personas, live insights, session budgets |
| Real-time | `aiplane.realtime` | Centrifugo configuration, token issuer, publisher, bus bridge |
| Speech | `aiplane.speech` | Transcript logic around adopted engines: assistant spans, voice matching, corrected pass |
| Connectors | `aiplane.connectors` | Secure connector harness: manifests, pinned approval, OAuth broker, egress guard, audit; Microsoft 365 and Google Workspace connectors |
| Sources | `aiplane.retrieval.sources` | Adapter-based ingestion: uploads, SharePoint and Drive links, object storage; mirrored access, sync, freeze |

`aiplane.wiring` composes them. Components do not import each other.

## Adopted, not rebuilt

Centrifugo (real-time), Temporal (durable execution), Docling (parsing), PostgreSQL with pgvector (search), LiveKit, WhisperLiveKit and WhisperX (audio and speech), openWakeWord (wake word), Envoy AI Gateway (model gateway, already in the host).

## Run the tests

```
uv venv .venv
uv pip install -p .venv/bin/python -e ".[ctxbuild,limiter,retrieval,genflow,agents,realtime,speech,dev]"
.venv/bin/pytest tests -q
```

Integration tests skip themselves when PostgreSQL with pgvector or a Temporal server is absent.

## Local stack

`deploy/compose/docker-compose.yml` starts PostgreSQL with pgvector, Redis, Temporal, Centrifugo, NATS and MinIO.

## Plugging in a host application

See `docs/HOST-INTEGRATION.md`. Implement or configure six ports: `TokenVerifier`, `PrincipalResolver`, `DocumentSource`, `ResultSink`, `NotificationSink`, `ToolProvider`. Domain outputs are artifact types in a domain pack (`src/aiplane_packs/meetings` is the reference one), loaded with `AIPLANE_PACKS`.

## Verification status

Verified here by automated tests: all component logic with fakes, the PostgreSQL store including row-level security against a real PostgreSQL 16 with pgvector (build workspace, and the developer-machine run of 2026-12-19 in BACKLOG T1), the Redis limiter script under fakeredis, an end-to-end path from a pack to an extracted agenda and access-filtered search, and a path from a SharePoint folder link through the connector harness to indexed content whose access follows the source's permissions, including revocation on sync.

Not yet verified, do these first:

1. **Temporal workflows on a real server.** The test-server download was blocked in the build environment. Workflows were exercised through an in-process shim and sandbox import checks only. On 2026-12-19 `tests/genflow/test_workflows_temporal.py` passed on the Temporal time-skipping test server (2 passed), not on a full Temporal cluster; a cluster run is still open.
2. **Centrifugo configuration.** Written from the v6 documentation, never loaded. Run `centrifugo checkconfig`, and confirm that a subscribe without a token is refused.
3. **Docker compose file.** Syntax-checked only. Image tags for Temporal and MinIO are not pinned.
4. **Docling parser.** XLSX (and DOCX/PPTX through `prefer_docling`) tested on generated samples. PDF tested on one hand-written two-page text PDF. Scanned pages, multi-column layouts and real-world documents are untested. Workbooks are capped (200,000 cells and similar items, 1,000,000 XML elements); PDF, PPTX and DOCX have no element cap.
5. **Speech engine adapters.** Interfaces and logic are built and tested with fakes. Bindings to WhisperLiveKit, a LiveKit STT plugin and WhisperX are described in `docs/SPEECH.md`, not written.
6. **Exact token counts.** tiktoken is in the `ctxbuild` extra and is used when its encoding loads. Where the encoding cannot be downloaded (offline), counts fall back to the conservative estimate, so exact counts are not verified here.
7. **Real gateway, real Redis, NATS bus.** Tested with mock transports and fakes only.
8. **Microsoft 365 and Google Workspace connectors.** Never run against the real services. Tests use fake servers shaped like the documented responses. Unconfirmed points are listed in `docs/CONNECTORS.md`; the main ones are the Graph search request for files, folder-scoped delta on SharePoint, and whether a reader's token may list permissions.
9. **MCP and A2A bindings.** Built (MCP 2026-07-28, A2A 1.0 blocking SendMessage) and tested against in-process fakes only; never run against a real MCP server or A2A agent. MCP servers on 2025-11-25 or older are not supported. The rule that a changed tool definition needs re-approval is not enforced per call: only pinned definitions are used and `mcp check` reports drift.
10. **Secret stores.** In-memory, environment and encrypted-file stores exist. The Azure Key Vault, AWS Secrets Manager and HashiCorp Vault adapters now exist, tested against fakes only.
11. **Scheduled source sync.** Registered on the ingest queue under an app-only identity; the job API creates and removes schedules. No identity map is configured, so mirrored content is visible to nobody. Assigned link and connector sources are not synced on a schedule. Never run against a real Temporal server, Microsoft 365 or Google Workspace. App-only manifests fail conformance by design and have no approval path yet. A sync already running can undo a freeze; the PostgreSQL source store drops `status`; nothing calls `complete_authorization`, so Google users cannot finish authorizing.
12. **Dockerfile and Helm chart.** Never built, rendered, linted or installed: the build environment had no Docker daemon or Helm. The offline tests in `tests/deploy` check the deploy files against `docs/DECISIONS.md`, `pyproject.toml` and `config/default.yaml`, that each image's entrypoint imports with only that image's extras, and that the template text contains the render guards. They cannot catch Go-template or YAML errors. First step: `helm lint` and `helm template` for `values-azure.yaml`, `values-aws.yaml` and `values-onprem.yaml`, then build every image with `deploy/docker/build.sh` and start each entrypoint in its image. See `deploy/README.md`.
13. **Connector search in insight generation (T17).** Verified offline with a fake Graph server only; wired, but no persona or profile enables it; not run against Temporal or a real tenant.

Module docs: `docs/CONNECTORS.md`, `docs/SOURCES.md`, `docs/RETRIEVAL.md`, `docs/GENFLOW.md`, `docs/AGENTS.md`, `docs/REALTIME.md`, `docs/SPEECH.md`.
