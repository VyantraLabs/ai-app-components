# aiplane: portable AI platform components

Building blocks for agentic AI applications: retrieval, durable generation, agents, real-time, speech and connectors. Each module installs and runs on its own, carries no application logic, and reaches the host only through six small ports. What is specific to one application (its artifact types, prompts, personas and plug-ins) lives in a pack. `src/aiplane_packs/meetings` is the reference pack.

| Component | Package | What it does |
| --- | --- | --- |
| Contracts and ports | `aiplane.core` | Data models, host ports, adapters (in-memory, HTTP, SQL mapping, plugin), gateway LLM client, config |
| Context builder | `aiplane.ctxbuild` | Builds prompts that always fit the model budget; evidence labelling and citation checks |
| Limiter | `aiplane.limiter` | Per-tenant, per-model token bucket (Redis or in-memory); callers wait instead of failing |
| Retrieval | `aiplane.retrieval` | Structure-aware ingestion, hybrid search with access rules inside the query |
| Generation | `aiplane.genflow` | Temporal workflows: pack ingest and four configurable recipes (extract-or-generate, map-reduce, per-item, translate); idempotent activities |
| Agents | `aiplane.agents` | Chat turns, personas, live insights, session budgets |
| Real-time | `aiplane.realtime` | Centrifugo configuration, token issuer, publisher, bus bridge |
| Speech | `aiplane.speech` | Transcript logic around adopted engines: excluded spans, voice matching, corrected pass |
| Connectors | `aiplane.connectors` | Secure connector harness: manifests, pinned approval, OAuth broker, egress guard, audit; Microsoft 365 and Google Workspace connectors |
| Sources | `aiplane.retrieval.sources` | Adapter-based ingestion: uploads, SharePoint and Drive links, object storage; mirrored access, sync, freeze |

`aiplane.wiring` composes them. Components import `aiplane.core`, and no other component except these edges, which a test allows (`tests/services/test_svc_boundaries.py`): agents, genflow and speech use ctxbuild and limiter; limiter uses ctxbuild; retrieval uses `connectors.contracts`.

## Choose your modules

Install only the extras a module needs. Extras are in `pyproject.toml`.

| Module | Extra | Needs at run time | Other aiplane modules it imports | Gives you |
| --- | --- | --- | --- | --- |
| `aiplane.core` | none (base); `bus` for NATS | nothing; NATS for `NatsBus`; psycopg for the SQL-mapped adapter | none | models, ports, HTTP / SQL / plugin adapters, gateway LLM client, config loader, correlation id |
| `aiplane.ctxbuild` | `ctxbuild` | nothing; without tiktoken offline, counts are estimates | none | prompts that fit the token budget, evidence labels, citation checks |
| `aiplane.limiter` | `limiter` | Redis for a limit shared across processes; in-memory otherwise | ctxbuild | per-tenant, per-model token budget; `guarded_chat` |
| `aiplane.retrieval` | `retrieval`; `parsing` for Docling (PDF) | PostgreSQL with pgvector | connectors (contracts only) | structure-aware ingestion, hybrid search with access rules in the query, sources (uploads, linked folders) |
| `aiplane.genflow` | `genflow` | Temporal server; PostgreSQL for stores (fakes exist) | ctxbuild, limiter | four configurable recipes, job API, worker |
| `aiplane.agents` | `agents` | model gateway (`AIPLANE_GATEWAY_URL`); PostgreSQL for conversations (in-memory exists) | ctxbuild, limiter | chat turns, routing, personas, live insights, session budgets |
| `aiplane.realtime` | `realtime` | Centrifugo v6 (Redis engine in the local stack); NATS only for the bus bridge | none | connection and subscription tokens, publisher, channel policy |
| `aiplane.speech` | `speech` | PostgreSQL for segments (in-memory exists); an adopted engine, not bundled | ctxbuild, limiter | transcript segments, excluded spans, voice matching, corrected pass |
| `aiplane.connectors` | `connectors`; `vaults` for Azure, AWS or Vault secrets | PostgreSQL for approvals and connections (in-memory exists); the services a connector calls | none | harness with manifests, pinned approval, OAuth broker, egress guard, audit; Microsoft 365 and Google Workspace connectors |
| `aiplane_packs.meetings` (reference pack) | none of its own | the genflow and agents modules it configures | core, genflow, agents | example pack: artifact types, prompts, personas, agenda extractor, session context |

Every service also needs the extras of the modules it runs (`aiplane.services`). How to write a pack: `docs/PACKS.md`.

## Adopted, not rebuilt

Centrifugo (real-time), Temporal (durable execution), Docling (parsing), PostgreSQL with pgvector (search), LiveKit, WhisperLiveKit and WhisperX (audio and speech), openWakeWord (wake word), Envoy AI Gateway (model gateway, already in the host).

## Run the tests

```
uv venv .venv
uv pip install -p .venv/bin/python -e ".[ctxbuild,limiter,retrieval,genflow,agents,realtime,speech,connectors,dev]"
.venv/bin/pytest tests -q
```

Integration tests skip themselves when PostgreSQL with pgvector or a Temporal server is absent.

## Local stack

`deploy/compose/docker-compose.yml` starts PostgreSQL with pgvector, Redis, Temporal, Centrifugo, NATS and MinIO.

## Plugging in a host application

See `docs/HOST-INTEGRATION.md`. Implement or configure six ports: `TokenVerifier`, `PrincipalResolver`, `DocumentSource`, `ResultSink`, `NotificationSink`, `ToolProvider`. Application outputs are artifact types in a pack, loaded with `AIPLANE_PACKS`; see `docs/PACKS.md`.

## Verification status

Verified here by automated tests: all component logic with fakes, the PostgreSQL store including row-level security against a real PostgreSQL 16 with pgvector (build workspace, and the developer-machine run of 2026-12-19 in BACKLOG T1), the Redis limiter script under fakeredis, an end-to-end path from ingested documents to an agenda extracted by the meetings pack and access-filtered search, and a path from a SharePoint folder link through the connector harness to indexed content whose access follows the source's permissions, including revocation on sync.

Not yet verified, do these first:

1. **Temporal workflows on a real server.** The recipe workflows are exercised through an in-process shim and sandbox import checks. On 2026-12-19 `tests/packs/meetings/test_workflows_temporal.py` passed on the Temporal time-skipping test server (2 passed), not on a full Temporal cluster; a cluster run is still open.
2. **Centrifugo configuration.** Written from the v6 documentation, never loaded. Run `centrifugo checkconfig`, and confirm that a subscribe without a token is refused.
3. **Docker compose file.** Syntax-checked only. Image tags for Temporal and MinIO are not pinned.
4. **Docling parser.** XLSX (and DOCX/PPTX through `prefer_docling`) tested on generated samples. PDF tested on one hand-written two-page text PDF. Scanned pages, multi-column layouts and real-world documents are untested. DOCX, PPTX and XLSX are capped at 1,000,000 XML elements and 50 MB uncompressed, and workbooks also at 200,000 cells and similar items; PDF has no element cap. Large table grids or `gridSpan` within the caps can still exhaust memory (T38).
5. **Speech engine adapters.** Interfaces and logic are built and tested with fakes. Bindings to WhisperLiveKit, a LiveKit STT plugin and WhisperX are described in `docs/SPEECH.md`, not written.
6. **Exact token counts.** tiktoken is in the `ctxbuild` extra and is used when its encoding loads. Where the encoding cannot be downloaded (offline), counts fall back to the conservative estimate, so exact counts are not verified here.
7. **Real gateway, real Redis, NATS bus.** Tested with mock transports and fakes only.
8. **Microsoft 365 and Google Workspace connectors.** Never run against the real services. Tests use fake servers shaped like the documented responses. Unconfirmed points are listed in `docs/CONNECTORS.md`; the main ones are the Graph search request for files, folder-scoped delta on SharePoint, and whether a reader's token may list permissions.
9. **MCP and A2A bindings.** Built (MCP 2026-07-28, A2A 1.0 blocking SendMessage) and tested against in-process fakes only; never run against a real MCP server or A2A agent. MCP servers on 2025-11-25 or older are not supported. Only reviewed tool definitions are ever used; the ingest worker checks approved MCP manifests on a schedule (default hourly) and blocks a drifted one until it is re-approved. The check has only run against a fake server; a server that makes the check itself fail is never blocked.
10. **Secret stores.** In-memory, environment and encrypted-file stores exist. The Azure Key Vault, AWS Secrets Manager and HashiCorp Vault adapters now exist, tested against fakes only.
11. **Scheduled source sync.** Registered on the ingest queue under an app-only identity; the job API creates and removes schedules. Source grants become provider-prefixed principals (`docs/HOST-INTEGRATION.md`). Sources with assigned access are synced on a schedule only if registered by a holder of an `AIPLANE_SOURCE_ADMIN_ROLES` role; removing the role later does not stop them. Authorisation is completed through `POST /v1/connector-authorizations`. An item being indexed when a freeze lands is still completed; removing a source mid-sync can bring it back (T39). Never run against a real Temporal server, Microsoft 365, Google Workspace or a real secret store.
12. **Dockerfile and Helm chart.** Never built, rendered, linted or installed: the build environment had no Docker daemon or Helm. The offline tests in `tests/deploy` check the deploy files against `docs/DECISIONS.md`, `pyproject.toml` and `config/default.yaml`, that each image's entrypoint imports with only that image's extras, and that the template text contains the render guards. They cannot catch Go-template or YAML errors. First step: `helm lint` and `helm template` for `values-azure.yaml`, `values-aws.yaml` and `values-onprem.yaml`, then build every image with `deploy/docker/build.sh` and start each entrypoint in its image. See `deploy/README.md`.
13. **Connector search in insight generation (T17, T25).** Enabled only for connections with `shared_in_artifacts`; no shipped manifest offers such a search. Verified offline with a fake Graph server only; not run against Temporal or a real tenant. The Helm change was never applied to a cluster, and no real connector or vault was exercised.
14. **Audience access for shared artifacts (T40).** Live insights and batch artifacts of a session are built only from what the whole audience may read; chat answers go to the asker's own channel. Verified offline, on PostgreSQL with pgvector and on the Temporal time-skipping test server; not run against a real host, identity provider or Centrifugo. Connector search in artifacts is not audience-filtered (it relies on `shared_in_artifacts`). A translation job sent by a caller cannot store a session artifact.

Module docs: `docs/CONNECTORS.md`, `docs/SOURCES.md`, `docs/RETRIEVAL.md`, `docs/GENFLOW.md`, `docs/AGENTS.md`, `docs/REALTIME.md`, `docs/SPEECH.md`, `docs/FOUNDATION-API.md`. Integration: `docs/HOST-INTEGRATION.md`, `docs/PACKS.md`.
