"""Build the host ports from a configuration dict, so a deployment never edits code.

Spec shape (one entry per port, keys as in HostPorts):

    {"token_verifier":     {"adapter": "http", "base_url": "https://host/api/auth"},
     "principal_resolver": {"adapter": "sqlmap", "connect": "mypkg.db:connect", "mapping": {...}},
     "document_source":    {"adapter": "plugin", "class": "mypkg.docs:Source", "options": {...}},
     ...}

Adapters: "memory", "http" (options are the adapter's constructor arguments), "sqlmap"
(principal_resolver and document_source only; `connect` and `storage` may be callables or
"module:attr" strings) and "plugin" (importlib-loaded class). `tool_provider` is optional
and defaults to an empty in-memory provider. `session_context` is optional, for the agents'
SessionContextSource: an "http" entry (same options as the other http ports) or a "plugin" entry,
typically an adapter a domain pack provides.
"""
from __future__ import annotations

import importlib
from dataclasses import dataclass, field
from typing import Any

from ..models import Identity
from ..ports import (
    DocumentSource,
    NotificationSink,
    PrincipalResolver,
    ResultSink,
    TokenVerifier,
    ToolProvider,
)
from ..telemetry import AuditEventSink, BusSink, LogSink
from . import http, memory


@dataclass
class HostPorts:
    token_verifier: TokenVerifier
    principal_resolver: PrincipalResolver
    document_source: DocumentSource
    result_sink: ResultSink
    notification_sink: NotificationSink
    tool_provider: ToolProvider
    session_context: Any = None  # agents.SessionContextSource; core cannot import the component's type
    audit: list[AuditEventSink] = field(default_factory=lambda: [LogSink()])


def _load(ref: str) -> Any:
    module_name, _, attr = ref.partition(":")
    if not attr:
        raise ValueError(f"expected 'package.module:Name', got {ref!r}")
    return getattr(importlib.import_module(module_name), attr)


def _resolve(value: Any) -> Any:
    return _load(value) if isinstance(value, str) else value


def _memory(port: str, opts: dict[str, Any]) -> Any:
    if port == "token_verifier":
        tokens = {t: Identity.model_validate(i) for t, i in opts.get("tokens", {}).items()}
        return memory.InMemoryTokenVerifier(tokens)
    if port == "principal_resolver":
        return memory.InMemoryPrincipalResolver(opts.get("mapping", {}))
    if port == "document_source":
        return memory.InMemoryDocumentSource()
    if port == "result_sink":
        return memory.InMemoryResultSink()
    if port == "notification_sink":
        return memory.InMemoryNotificationSink()
    return memory.InMemoryToolProvider(opts.get("tools", []))


_HTTP = {
    "token_verifier": http.HttpTokenVerifier,
    "principal_resolver": http.HttpPrincipalResolver,
    "document_source": http.HttpDocumentSource,
    "result_sink": http.HttpResultSink,
    "notification_sink": http.HttpNotificationSink,
}

_PROTOCOLS = {
    "token_verifier": TokenVerifier,
    "principal_resolver": PrincipalResolver,
    "document_source": DocumentSource,
    "result_sink": ResultSink,
    "notification_sink": NotificationSink,
    "tool_provider": ToolProvider,
}


def _build_one(port: str, spec: dict[str, Any]) -> Any:
    adapter = spec.get("adapter")
    opts = {k: v for k, v in spec.items() if k != "adapter"}
    if adapter == "memory":
        obj = _memory(port, opts)
    elif adapter == "http":
        if port not in _HTTP:
            raise ValueError(f"no http adapter for {port}")
        obj = _HTTP[port](**opts)
    elif adapter == "sqlmap":
        # psycopg is imported only when a port uses it: the bridge image has none
        from . import sqlmap

        connect = _resolve(opts["connect"])
        if port == "principal_resolver":
            obj = sqlmap.SqlMappedPrincipalResolver(connect, opts["mapping"])
        elif port == "document_source":
            obj = sqlmap.SqlMappedDocumentSource(connect, opts["mapping"], _resolve(opts["storage"]))
        else:
            raise ValueError(f"no sqlmap adapter for {port}")
    elif adapter == "plugin":
        obj = _load(opts["class"])(**opts.get("options", {}))
    else:
        raise ValueError(f"unknown adapter {adapter!r} for {port}")
    if not isinstance(obj, _PROTOCOLS[port]):
        raise TypeError(f"{port}: {type(obj).__name__} does not satisfy {_PROTOCOLS[port].__name__}")
    return obj


def _build_session_context(spec: dict[str, Any]) -> Any:
    if spec.get("adapter") == "http":
        obj = http.HttpSessionContext(**{k: v for k, v in spec.items() if k != "adapter"})
    elif spec.get("adapter") == "plugin":
        obj = _load(spec["class"])(**spec.get("options", {}))
    else:
        raise ValueError("session_context: the adapters are http and plugin")
    for method in ("current", "audience"):
        if not callable(getattr(obj, method, None)):
            raise TypeError(f"session_context: {type(obj).__name__} has no {method}(tenant_id, session_id)")
    return obj


def build_audit_sinks(specs: list[dict[str, Any]] | None, bus: Any = None, production: bool = False) -> list[AuditEventSink]:
    """Sinks from the `audit:` list. Absent means the log sink; an empty list means no audit at all,
    which production refuses. `plugin` options arrive with their secret_refs already resolved."""
    if specs is None:
        return [LogSink()]
    if not specs and production:
        raise ValueError("audit: production needs at least one sink")
    sinks: list[AuditEventSink] = []
    for spec in specs:
        adapter = spec.get("adapter")
        if adapter == "log":
            sink = LogSink()
        elif adapter == "bus":
            if bus is None:
                raise ValueError("audit: the bus sink needs the event bus")
            sink = BusSink(bus)
        elif adapter == "plugin":
            sink = _load(spec["class"])(**spec.get("options", {}))
        else:
            raise ValueError(f"audit: unknown adapter {adapter!r}")
        if not isinstance(sink, AuditEventSink):
            raise TypeError(f"audit: {type(sink).__name__} has no async record(event)")
        sinks.append(sink)
    return sinks


def build_ports(spec: dict[str, Any], bus: Any = None, production: bool = False) -> HostPorts:
    context = spec.get("session_context")
    audit = build_audit_sinks(spec.get("audit"), bus, production)
    spec = {port: s for port, s in spec.items() if port not in ("session_context", "audit")}
    unknown = set(spec) - set(_PROTOCOLS)
    if unknown:
        raise ValueError(f"unknown port names: {sorted(unknown)}")
    missing = [p for p in _PROTOCOLS if p != "tool_provider" and p not in spec]
    if missing:
        raise ValueError(f"missing port specs: {missing}")
    spec = {"tool_provider": {"adapter": "memory"}, **spec}
    return HostPorts(
        **{port: _build_one(port, spec[port]) for port in _PROTOCOLS},
        session_context=None if context is None else _build_session_context(context),
        audit=audit,
    )
