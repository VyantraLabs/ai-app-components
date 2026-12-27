# Observability

Audit events, metrics, traces and logs. Code: `src/aiplane/core/telemetry.py` and `core/correlation.py`. Decision: `docs/DECISIONS.md`, 2026-12-26.

## Audit events

`AuditEvent` (frozen): `v` (1), `event_id`, `ts` (epoch seconds), `tenant_id` (required), `user_id` (opaque, `__source_sync__` for app-only sync), `service`, `action`, `target` (ids), `outcome` (`success`, `denied`, `error`), `reason`, `attributes`, `duration_ms`, `correlation_id`, `trace_id`, `span_id`.

Actions are a closed tuple (`telemetry.ACTIONS`): access.denied, retrieval.search, chat.turn, job.submitted, job.cancelled, job.retried, job.completed, job.failed, artifact.stored, artifact.refused, transcript.read, source.registered, source.sync_requested, source.synced, source.frozen, source.removed, connector.call, connector.authorized, connector.approved, connector.revoked, connector.blocked, realtime.token_issued, realtime.member_revoked, speech.span_excluded, speech.segments_retracted, parse.rejected, usage.model. A test checks that every `audit("...")` literal in `src/` is in the tuple.

Reserved (in the tuple, no emitter in `src/` yet; the services lane adds them): `connector.call`, `transcript.read`. `usage.model` is emitted only by `limiter/guard.py`.

What never appears: prompts, queries, answers, document text, file names, titles, URLs, exception messages, tokens. The validators enforce it: `target` keys match `*_id` with values of at most 256 characters; `reason` and string attributes match `[A-Za-z0-9._:-]{0,64}` (a deny code or an exception class name); attributes are numbers, booleans or those codes.

Call `audit(action, tenant_id=..., user_id=..., target={"session_id": ...}, outcome=..., reason=..., attributes=..., duration_ms=...)`. It fills time, service, correlation id and trace ids. It is a no-op until a service calls `install(emitter, service=name)`, and it never raises: an invalid event is counted (`aiplane.audit.invalid`) and logged by exception class name. Tests reset with `telemetry.install(None)`.

Deterministic ids: `audit(..., event_id=...)` overrides the random id (default: uuid4 hex). Code that runs inside a Temporal activity, where a retry would emit again, passes `telemetry.deterministic_event_id(workflow_id, activity_id, action)` (sha256 of the parts joined by `|`, first 32 hex chars; never the run id), so `Nats-Msg-Id` repeats and JetStream drops the duplicate. `SourceService.finish` does this for `source.synced`; outside an activity it stays random.

Delivery is best effort: `emit` never blocks; a full queue (10 000) drops the newest event and counts it; a sink that raises is counted and logged by class name, with no retry. Connector call intents are not covered by this path: they stay fail-closed in the connector ledger.

A rejected token is a metric only (`aiplane.auth.rejected`, no attributes): it has no trusted tenant, so it is never an audit event.

## Sinks

Host-port YAML, optional `audit:` list (default: `log`; an empty list is refused in production):

```yaml
audit:
  - adapter: log                      # one JSON line on logger aiplane.audit
  - adapter: bus                      # ai.{tenant}.audit.{subject kind}, Nats-Msg-Id = event_id
  - adapter: plugin
    class: mypkg.audit:Sink
    options:
      endpoint: https://siem.example/ingest
      token: {secret_ref: siem-token}
```

A plugin is any class with `async def record(self, event: AuditEvent) -> None` (`AuditEventSink`).

## Traces

Set the standard `OTEL_*` variables (`OTEL_SERVICE_NAME`, `OTEL_EXPORTER_OTLP_ENDPOINT`, `OTEL_TRACES_EXPORTER`, ...) with the `otel` extra installed, which is in every image. Without the SDK the OTel API still carries W3C `traceparent`: it is read from NATS headers, re-injected into the headers of NATS publishes, and sent on requests to the host API and the model gateway. It is never sent to connector egress. Baggage is not propagated.

Each service creates its `Resources` with a service name (`chat-api`, `retrieval-api`, `job-api`, `bridge`, `worker-<pool>`) and `build_host_ports` installs the audit emitter under that name; closing the resources drains it (at most 5 s) before the bus closes. Production refuses an empty `audit:` list; a `bus` sink connects the process's one bus (so API pods need `AIPLANE_NATS_URL`), and `AIPLANE_EVENTS=off` with a bus sink is refused. Connector calls: the harness's ledger sink is wrapped so each record also becomes one `connector.call` event (`ok` is success, `denied` is denied, `error`/`timeout`/`circuit_open` are errors with that code; `args_hash` is an attribute).

SDK activation (`services/telemetry.py`): only when `OTEL_EXPORTER_OTLP_ENDPOINT` is set, `Resources` builds a `TracerProvider` and `MeterProvider` with OTLP/HTTP exporters that read the other standard `OTEL_*` variables; `OTEL_SERVICE_NAME` overrides the service name. If the endpoint is set but the SDK is missing, production refuses to start and dev logs a warning. Temporal's own runtime metrics go to the same endpoint (`OpenTelemetryConfig(http=True)`, same headers); that the collector accepts them at the base URL is unverified. The Temporal client carries `TracingInterceptor`, and workers made from it inherit it.

Request middleware (`services/correlation.py`): continues the caller's `traceparent` as a server span named `METHOD route-template` and records `http.server.request.duration` with `http.request.method`, `http.route` (the template, `unmatched` when no route matched), `http.response.status_code` and `service`. The bridge and worker health servers are plain asyncio, not ASGI apps, so they have no request metrics. `/healthz` reports `version`. The bridge sets the correlation id and tenant from each job event while it handles it.

Route audit in the job API: `transcript.read` (success with a segment count, or denied with a code), `source.sync_requested` (success, denied, error). `source.registered` and `source.frozen` are audited inside `SourceService`, so the route adds only its own refusals (denied, with the status code). A 401 emits nothing.

## Metrics

Attributes come from closed sets only, never a tenant, user or any other id.

| Metric | Meaning |
| --- | --- |
| http.server.request.duration | HTTP server latency |
| aiplane.auth.rejected | tokens rejected (401), no attributes |
| aiplane.access.denied | session membership refusals, `reason` code |
| aiplane.model.call.duration, aiplane.model.call.tokens | gateway calls |
| aiplane.limiter.rejections | rate-limit refusals |
| aiplane.retrieval.search.duration, .results, .empty | search |
| aiplane.activity.duration | workflow activities |
| aiplane.job.finished | jobs by outcome |
| aiplane.bus.delivery_lag | seconds from `aiplane-published-at` to delivery (NatsBus subscribers) |
| aiplane.bridge.events | bridge events |
| aiplane.parse.duration, .peak_memory, .rejected | document parsing |
| aiplane.connector.calls, .duration | connector calls |
| aiplane.realtime.tokens_issued | realtime tokens |
| aiplane.audit.dropped, .sink_failures{sink}, .invalid | audit pipeline health |

Counter meaning: `aiplane.audit.dropped` counts events that never reached a sink (queue full at 10,000 events, emitter closed, or still queued when the 5 s shutdown drain ends). `aiplane.audit.sink_failures{sink}` counts one event failing in one sink: the sink raised, took longer than `SINK_TIMEOUT_S` (5 s), or, for the `bus` sink, the NATS client was disconnected. nats-py buffers a publish while it reconnects (2 MiB by default) and reports success, so without that last rule an outage was invisible and the events arrived after the reconnect; now each event published during an outage is counted and lost, and nothing is buffered. The bound: an outage shows in `sink_failures` within one event plus at most 5 s, a hung sink costs the drain 5 s per event, requests never wait on any of it, and the queue (10,000 events) is the only buffer. `http.server.request.duration` is restricted by a metric view (`services.telemetry.metric_views`) to `http.request.method`, `http.route`, `http.response.status_code`, `service`; any other attribute a recorder adds is dropped before export.

Instruments are made through `telemetry.counter(name)` and `telemetry.histogram(name, unit)`.

## Logs

`AIPLANE_LOG_FORMAT=json` (default in production) gives one JSON object per line: `ts`, `level`, `logger`, `msg`, `service`, `tenant_id`, `correlation_id`, `trace_id`, `span_id`, and `exc` on exceptions. `CorrelationFilter` supplies the ids; `RedactFilter(redact)` and `JsonFormatter(redact=...)` take the caller's redact function.

Services: `configure_logging(settings, service)` installs `JsonFormatter` and `RedactFilter(settings.redact)` on the root handlers. `AIPLANE_LOG_FORMAT=json|text` picks the format; unset means json in production and text in dev. `Settings.redact` also masks every value in `OTEL_EXPORTER_OTLP_HEADERS` (and the token after a scheme such as `Bearer`).

## Chart

`observability.otlpEndpoint` (`OTEL_EXPORTER_OTLP_ENDPOINT`), `observability.logFormat` (`AIPLANE_LOG_FORMAT`), `observability.otlpHeadersSecret` (a Secret key mounted as `OTEL_EXPORTER_OTLP_HEADERS`) and `audit.sinks` (rendered as the `audit:` list of host-ports.yaml; use it instead of an `audit:` key in `files.hostPorts`). A `bus` sink adds `AIPLANE_NATS_URL` (`audit.natsSecret`) and the nats egress rule to the API pods; the chart refuses it when job events are off. Egress to the collector is not opened by the chart: add it under `network.extraEgress`.

## NATS access and durability

- A tenant's consumer may subscribe to `ai.{tenant}.audit.>`; an auditor to `ai.*.audit.>`.
- Audit on the bus is core NATS. For durable audit the deployment creates a JetStream stream over `ai.*.audit.>`; the `Nats-Msg-Id` header (the event id) removes duplicates.
- The bridge subscribes to `ai.*.job.>` on NATS (job subjects of every tenant), no longer `ai.>`. Core NATS cannot narrow further with this subscribe API, so completed and failed events also arrive there and the bridge skips them when the durable consumer delivers them.

## Certification

Suite `tests/certify/observability/` (`python -m aiplane.certify --component observability --url <chat API> --config observability.yaml`; local recipe `deploy/local/certify/observability.sh`, config `observability.local.yaml`, values `observability.values.yaml`). It observes the deployment from outside: the audit bus, an OTLP/HTTP receiver the suite runs, and the pod logs.

| option | meaning |
| --- | --- |
| `nats_url` | the deployment's NATS as the suite reaches it (a URL with credentials also goes in `options.secrets`). Without it the bus checks are not certified |
| `otlp_listen` | `host:port` the suite listens on as an OTLP collector; the deployment's `OTEL_EXPORTER_OTLP_ENDPOINT` must point at it. Without it the trace, metric and outage checks are not certified |
| `otlp_wait_s` | how long to wait for an export (default 90; the SDK exports metrics every 60 s) |
| `log_target`, `bus_target` | chaos targets: the pods whose logs are read (default `chat`), the NATS server (default `nats`) |

Tenants, users and sessions come from `chat:` (defaults: the stub host). Checks:

| check | category | proves |
| --- | --- | --- |
| a denied turn | functional | on `ai.{tenant}.audit.>`: every event carrying the sent `X-Correlation-Id` is denied with a reason code and the sent `traceparent` trace id; `access.denied` exactly once and no action twice (the chat runtime adds its own `chat.turn` denial: two actions, one event each); neither the question nor the token appears in the JSON |
| tenant isolation | isolation | tenant B's consumer on `ai.{b}.audit.>` receives none of tenant A's events and the reverse; each receives its own (positive control) |
| `GET /healthz` | functional | reports `version` (equal to `deployed_version` when stated) |
| trace and metric | functional | a span with the sent trace id reaches the collector; `http.server.request.duration` arrives with attributes inside the closed set and no tenant, user or token value |
| pod logs | functional | with `AIPLANE_LOG_FORMAT=json` every log line naming the request's correlation id is a JSON object with `ts`, `level`, `logger`, `msg`, `service`, `tenant_id`, `correlation_id`; `tenant_id` is null before the principal resolves and never another tenant's; the question is not in the logs. Needs the chaos hook and a `log` audit sink (what writes a line for a denied turn) |
| audit sink outage | resilience | with the NATS server scaled to 0, requests still answer (403 for the denied turn, 200 for `/healthz`) and `aiplane.audit.dropped` or `aiplane.audit.sink_failures` increases. Needs the chaos hook and the collector |

A check that cannot run is "not certified" with the reason, never passed. Status: the kit is tested offline (receiver decoding, event parser); the suite ran on kind on 2026-12-26 against a real OpenTelemetry collector (`deploy/local/certify/observability.sh`; the collector forwards to the suite's receiver; results and findings T88 to T92 in BACKLOG, not certified). nats-py does buffer while disconnected (read in its source; fixed by T91 and not re-run on the cluster). Still unknown: whether the collector accepts Temporal's runtime metrics at the base URL.
