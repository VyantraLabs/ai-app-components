# aiplane

Building blocks for AI applications: durable generation, access-aware retrieval, real-time delivery, speech and connectors, as a Python package and Kubernetes services.

[![ci](https://github.com/VyantraLabs/ai-app-components/actions/workflows/ci.yml/badge.svg)](https://github.com/VyantraLabs/ai-app-components/actions/workflows/ci.yml)
[![certify](https://github.com/VyantraLabs/ai-app-components/actions/workflows/certify.yml/badge.svg)](https://github.com/VyantraLabs/ai-app-components/actions/workflows/certify.yml)
[![release](https://img.shields.io/github/v/release/VyantraLabs/ai-app-components?include_prereleases)](https://github.com/VyantraLabs/ai-app-components/releases)
[![license](https://img.shields.io/badge/license-Apache--2.0-blue)](LICENSE)
[![python](https://img.shields.io/badge/python-%3E%3D3.11-blue)](pyproject.toml)
[![OpenSSF Scorecard](https://api.scorecard.dev/projects/github.com/VyantraLabs/ai-app-components/badge)](https://scorecard.dev/viewer/?uri=github.com/VyantraLabs/ai-app-components)
[![OpenSSF Best Practices](https://www.bestpractices.dev/projects/19106/badge)](https://www.bestpractices.dev/projects/19106)
[![coverage](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/VyantraLabs/ai-app-components/badges/coverage.json)](https://github.com/VyantraLabs/ai-app-components/actions/workflows/ci.yml)

```mermaid
flowchart TD
    host["Your application<br/>(ports: token verifier, principal resolver, document source, ...)"]
    svc["aiplane.services and aiplane.wiring<br/>(the only places that compose components)"]
    host --> svc
    svc --> agents & genflow & retrieval & realtime & speech & connectors
    agents --> ctxbuild
    agents --> limiter
    genflow --> ctxbuild
    genflow --> limiter
    speech --> ctxbuild
    speech --> limiter
    limiter --> ctxbuild
    retrieval -. contracts only .-> connectors
    agents & genflow & retrieval & realtime & speech & connectors & ctxbuild & limiter --> core["core: models, ports, events, adapters"]
```

## What is aiplane

aiplane is a set of components that an application adds when it needs retrieval, long-running generation, chat, live updates, speech or access to outside systems. Each component installs on its own, holds no application logic, and reaches your application through a few small ports (token verifier, principal resolver, document source and so on). Application-specific parts (artifact types, prompts, personas) live in a pack; `src/aiplane_packs/meetings` is the reference pack.

## Why

- **Long generations fail midway.** Generation runs as Temporal workflows with idempotent activities, so a killed worker resumes the job instead of restarting it.
- **Retrieval is slow or leaks.** Access rules are part of the search query, so a result the caller may not read is never fetched and then filtered.
- **Real-time fan-out gets pinned to one pod.** Delivery goes through Centrifugo, and a bridge turns job events on NATS into channel publications, so no connection or job state lives in an application pod.
- **Parsing untrusted documents is unsafe.** Every document is parsed in a child process with resource limits, a seccomp filter and, where the kernel has it, Landlock.
- **Connectors become a credential hole.** A harness applies manifests, pinned approval, an OAuth broker, an egress guard and audit to every connector.

## Features

- **Tenant isolation.** `tenant_id` is on every row, cache key and event, and PostgreSQL row-level security backs the stores (`SECURITY.md`, `tests/retrieval`).
- **Access rules inside the query.** An empty access list means tenant-wide; "nobody" is the `__nobody__` sentinel. Covered by the retrieval certification suite ([report](docs/certification/retrieval-2026-12-27.md)).
- **Prompts that fit the model.** `ContextBuilder` fills a token budget by slot priority and every model call goes through `guarded_chat` and a per-tenant, per-model limiter (`examples/context-and-limiter`).
- **Durable jobs.** Four configurable recipes (extract-or-generate, map-reduce, per-item, translate); a worker killed mid-call recovered in 16 s on a local cluster (limit 30 s) ([jobs report](docs/certification/jobs-2026-12-27.md)).
- **Real-time delivery with a durable path.** Final job events use a JetStream stream and a durable consumer; killing every bridge pod lost and duplicated nothing in the certification run ([report](docs/certification/realtime-2026-12-27.md)).
- **Sandboxed parsing.** Docling parses PDF and Office files in a limited child process; hostile inputs are refused with `parse_limit_exceeded` ([docs/RETRIEVAL.md](docs/RETRIEVAL.md)).
- **Connector harness.** Microsoft 365 and Google Workspace connectors, MCP and A2A bindings, secret stores (tested against fakes; see Project status) ([docs/CONNECTORS.md](docs/CONNECTORS.md)).
- **Observability.** Audit events, OpenTelemetry metrics and traces, correlation ids and JSON logs ([docs/OBSERVABILITY.md](docs/OBSERVABILITY.md)).

## Extend without code

A new generated output is configuration on one of the four recipes (`extract_or_generate`, `map_reduce`, `per_item`, `translate`). It is declared as an artifact type, a `recipe_config` entry of the same name and a prompt:

```yaml
artifact_types:
  case_summary:
    name: case_summary
    recipe: map_reduce
    prompt_ref: case_summary
    model_tier: small
    output_schema:
      type: object
      required: [items]
      properties:
        items: {type: array}

recipe_config:
  case_summary: {queue: bulk, task: "Summarise: {title}", reduce: concat}

prompts:
  case_summary: Answer from the evidence only and cite it as [E1].
```

Keys and checks: [docs/GENFLOW.md](docs/GENFLOW.md) and [docs/PACKS.md](docs/PACKS.md). A domain pack is a Python package that carries such a fragment; plug-ins (`STRUCTURE_EXTRACTORS`, `ITEM_SOURCES`) are optional:

```
myapp/packs/cases/
  __init__.py     # CONFIG_PATH = Path(__file__).with_name("config.yaml")
  config.yaml     # the fragment above
```

Set `AIPLANE_PACKS=myapp.packs.cases` (comma-separated for several); every service imports the packs at start-up (`load_packs` in `aiplane.services.compose`) and merges the fragments into `config/default.yaml`. `case_summary` then routes to `MapReduceWorkflow` on the bulk queue. The reference pack is `src/aiplane_packs/meetings`; `tests/packs/case_notes` is a complete configuration-only pack.

## Architecture

The diagram is at the top of this page.

- **core**: data models, host ports, events, in-memory, HTTP, SQL-mapping and plugin adapters, the gateway LLM client and config. Contracts here are fixed.
- **ctxbuild**: builds prompts that fit the model budget, labels evidence and checks citations.
- **limiter**: per-tenant, per-model token bucket on Redis or Valkey, or in memory; callers wait instead of failing.
- **retrieval** (with sources): structure-aware ingestion and hybrid search on PostgreSQL with pgvector; adapter-based sources with mirrored access, sync and freeze.
- **genflow**: Temporal workflows, the job API and workers.
- **agents**: chat turns, personas, live insights and session budgets.
- **realtime**: Centrifugo configuration, token issuer, publisher and the NATS bridge.
- **speech**: transcript logic around adopted engines: excluded spans, voice matching, corrected pass.
- **connectors**: manifests, pinned approval, OAuth broker, egress guard and audit.

Components import only `core`, apart from the edges drawn above, which `tests/services/test_svc_boundaries.py` allows and enforces.

## Quickstart

Five minutes, offline: Python 3.11 and [uv](https://docs.astral.sh/uv/). This runs retrieval with in-memory adapters and a stub model: two tenants, access lists, the `__nobody__` sentinel and the degraded flag. No server, no network, no real model.

```
git clone https://github.com/VyantraLabs/ai-app-components aiplane && cd aiplane
uv venv .venv --python 3.11
uv pip install -p .venv/bin/python -e ".[retrieval]"
.venv/bin/python examples/integrate/retrieval_first.py
```

Output (a "reranker failed" traceback goes to stderr on purpose; on macOS a "parsing runs without a sandbox" notice also appears):

```
alice ['handbook', 'salaries']
bob   ['handbook']
gil   ['other']
sealed doc reaches anyone: False
degraded (library): True
degraded (HTTP): 200 true ['handbook']
```

Next: [docs/INTEGRATE.md](docs/INTEGRATE.md) has one runnable snippet per component, a Helm install of one shape and the ports your application implements.

## Installation

**Library.** There is no PyPI package. After the `v0.5.2` tag is cut (it does not exist before then):

```
pip install "aiplane[retrieval] @ git+https://github.com/VyantraLabs/ai-app-components@v0.5.2"
```

Before the tag, install from a checkout: `pip install "aiplane[retrieval] @ file:///absolute/path/to/checkout"` (run for this README). Pick one extra per component you use (`ctxbuild`, `limiter`, `retrieval`, `genflow`, `agents`, `realtime`, `speech`, `connectors`; optional `parsing`, `bus`, `vaults`, `otel`); the table is in [docs/INTEGRATE.md](docs/INTEGRATE.md).

**Services.** Released by tag: images `ghcr.io/vyantralabs/aiplane-*` (retrieval-api, job-api, chat-api, worker, worker-parse, bridge, migrate, stubhost) and the chart:

```
helm install aiplane oci://ghcr.io/vyantralabs/charts/aiplane --version 0.5.2 -n aiplane --create-namespace -f your-values.yaml
```

`aiplane-worker-parse` is linux/amd64 only; the others are amd64 and arm64. The images, the chart and this command exist only once the `v0.5.2` release workflow has run, and have never been pulled. Values, secrets and database roles: [deploy/README.md](deploy/README.md) and [docs/SHAPES.md](docs/SHAPES.md).

## Deployment shapes

A shape is a values file that deploys only the components one use needs. Details, "needs" and "must not need" per shape: [docs/SHAPES.md](docs/SHAPES.md).

| | Shape | Deploys |
| --- | --- | --- |
| A | Retrieval only | retrieval-api, migrate Job |
| B | Durable jobs | job-api, worker-interactive, worker-bulk, migrate Job |
| C | Realtime | bridge |
| D | Connectors library | no pod: two ConfigMaps and the default-deny policy |
| E | Chat | chat-api, retrieval-api, bridge, migrate Job |
| F | Document pipeline | retrieval-api, job-api, three workers, worker-parse, migrate Job |
| G | Everything | all eight components, migrate Job, staging bucket |

## Compatibility

Versions below are the ones the repository pins and runs (`deploy/compose`, `deploy/local`, CI). Anything not listed was not tested.

| Dependency | Tested version | Where |
| --- | --- | --- |
| Python | 3.11 | CI, images; other versions not tested |
| PostgreSQL with pgvector | 16 (`pgvector/pgvector:pg16`) | compose, kind, tests |
| Temporal | server 1.33.0 (kind); CLI dev server 1.11.0 (compose) | `deploy/local/deps`, `deploy/compose` |
| Redis | 7.4.12 | compose, kind, CI |
| Valkey | 8.1.13 | compose, kind, CI |
| NATS (JetStream) | 2.15.4 | compose, kind |
| Centrifugo | v6.10.6 (Redis engine, also Valkey) | compose, kind |
| Kubernetes | kind v0.33.0 (server v1.37.0 in the bench run), Calico v3.32.4, Helm v4.3.3 | `deploy/local`, `certify.yml` |
| MinIO | pinned by digest | compose, kind |

Not tested: other PostgreSQL, Temporal, Redis, Valkey, NATS or Centrifugo versions; Redis or Valkey Cluster, TLS and managed caches; any cloud Kubernetes (AKS, EKS, GKE); Python 3.12 or newer.

## Project status

Pre-1.0 (0.5.x). Read this before relying on any component.

- **Nothing is certified end to end.** Latest black-box runs (2026-12-27, passed / failed / not certified): retrieval 46/0/1, jobs 68/0/5, agents 49/0/3, connectors 63/0/5, speech 42/0/5, realtime 44/0/1, sources 50/0/18: all "not certified" with no failures (checks that did not run, mostly the upgrade hook). Observability 6/1/0 is "failed" (a chaos target named the wrong object kind; fixed in 0.4.1, not re-run). One check, the sources upgrade from v0.2.0, is "certified". See [docs/certification](docs/certification/README.md).
- **Proven only on a local kind cluster and in compose, with stubs.** All seven shapes were installed there with a stub host, stub model gateway and stub identity.
- **Not run against anything real:** real models or gateways, identity providers, Microsoft 365, Google Workspace, S3, secret vaults, LiveKit, WhisperX, or any cloud.
- **Parsing certification has not run.** It needs a kernel with Landlock, which the local Docker Desktop kernel lacks. Landlock was shown in the chart's parse pod on an amd64 GitHub runner; the suite itself did not run.
- **Benchmarks are laptop scale** and some scenarios are invalid or deferred ([bench/REPORT.md](bench/REPORT.md)). The numbers describe that setup, not capacity.
- **Releases:** v0.5.0 has no images or chart (its release run failed); v0.5.1 and v0.5.2 are the tags to use once published.

The item-by-item verification list: [docs/VERIFICATION.md](docs/VERIFICATION.md).

## Documentation

[docs/README.md](docs/README.md) is the index. Key documents: [INTEGRATE.md](docs/INTEGRATE.md) (adopting aiplane), [HOST-INTEGRATION.md](docs/HOST-INTEGRATION.md) (the HTTP contract), [PACKS.md](docs/PACKS.md), [SHAPES.md](docs/SHAPES.md), [DECISIONS.md](docs/DECISIONS.md), [certification](docs/certification/README.md), [CHANGELOG.md](CHANGELOG.md) and [AGENTS.md](AGENTS.md) for a coding agent doing the integration.

## Roadmap

What is open, with no dates: [ROADMAP.md](ROADMAP.md). It includes two intentions that do not exist yet: an `aiplane init` wizard that writes the values file for a deployment shape, and an installable agent skill for integrating aiplane into another repository.

## Contributing

Setup, tests and the sign-off rule are in [CONTRIBUTING.md](CONTRIBUTING.md). Conduct: [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md). Governance: [GOVERNANCE.md](GOVERNANCE.md).

## Security

Report vulnerabilities privately through GitHub security advisories; see [SECURITY.md](SECURITY.md).

## Built on

[Temporal](https://temporal.io) (durable execution), [PostgreSQL](https://www.postgresql.org) with [pgvector](https://github.com/pgvector/pgvector) (storage and search), [Centrifugo](https://centrifugal.dev) (real-time), [NATS](https://nats.io) with JetStream (bus), [Redis](https://redis.io) and [Valkey](https://valkey.io) (limiter and job watch), [Docling](https://github.com/docling-project/docling) (document parsing), [WhisperX](https://github.com/m-bain/whisperX) and [LiveKit](https://livekit.io) (speech bindings, tested against fakes), [OpenTelemetry](https://opentelemetry.io), [FastAPI](https://fastapi.tiangolo.com), [pydantic](https://docs.pydantic.dev) and [MinIO](https://min.io) (local S3-compatible staging).

## License

Apache-2.0, see [LICENSE](LICENSE) and [NOTICE](NOTICE).
