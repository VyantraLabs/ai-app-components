# Observability

Audit events, metrics, traces and logs. Code: `src/aiplane/core/telemetry.py` and `core/correlation.py`. Decision: `docs/DECISIONS.md`, 2026-12-26.

## Audit events

`AuditEvent` (frozen): `v` (1), `event_id`, `ts` (epoch seconds), `tenant_id` (required), `user_id` (opaque, `__source_sync__` for app-only sync), `service`, `action`, `target` (ids), `outcome` (`success`, `denied`, `error`), `reason`, `attributes`, `duration_ms`, `correlation_id`, `trace_id`, `span_id`.

Actions are a closed tuple (`telemetry.ACTIONS`): access.denied, retrieval.search, chat.turn, job.submitted, job.cancelled, job.retried, job.completed, job.failed, artifact.stored, artifact.refused, transcript.read, source.registered, source.sync_requested, source.synced, source.frozen, source.removed, connector.call, connector.authorized, connector.approved, connector.revoked, connector.blocked, realtime.token_issued, speech.span_excluded, speech.segments_retracted, parse.rejected, usage.model. A test checks that every `audit("...")` literal in `src/` is in the tuple.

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

Instruments are made through `telemetry.counter(name)` and `telemetry.histogram(name, unit)`.

## Logs

`AIPLANE_LOG_FORMAT=json` (default in production) gives one JSON object per line: `ts`, `level`, `logger`, `msg`, `service`, `tenant_id`, `correlation_id`, `trace_id`, `span_id`, and `exc` on exceptions. `CorrelationFilter` supplies the ids; `RedactFilter(redact)` and `JsonFormatter(redact=...)` take the caller's redact function. Wiring in the services is a later phase.

## NATS access and durability

- A tenant's consumer may subscribe to `ai.{tenant}.audit.>`; an auditor to `ai.*.audit.>`.
- Audit on the bus is core NATS. For durable audit the deployment creates a JetStream stream over `ai.*.audit.>`; the `Nats-Msg-Id` header (the event id) removes duplicates.
