"""The connector harness: one policy pipeline in front of every external call.

Why: agents and workflows must not own credentials, network access or policy. Every call
goes through `invoke`, which checks tenant, role, persona, pinned manifest, arguments,
confirmation, rate limit and circuit breaker, in that order, and writes exactly one audit
record whatever the outcome. Audit `detail` holds a short reason code, never user data.

App-only manifests (their own credential, not a user's) are never usable through `invoke`.
Only `scheduled_view()`, for unattended source sync, reaches them, and only by following the
admin-set `settings["sync_connection_id"]` of a delegated connection.

Generation of personal jobs goes through `generation_view()` (session artifacts run no
connector tools): organisation-identity connections an admin marked
`settings["shared_in_artifacts"]`, search operations only, never a user token.

With a `ledger` (see `calls.py`), a call that reaches the external system is bracketed by an
`intent` row written first, which fails closed (`AuditUnavailable`, no credential read, no
request), and an `outcome` row written after, which on failure is spooled to disk and replayed
by `drain_outcomes`; the call is never re-run. `alert_stale_intents` logs
`connector_intent_without_outcome` at ERROR for an intent older than `intent_alert_after_s`.

The `audit` sink still records every request, best effort: its write failures are logged and
swallowed, and counted in `audit_failures`.
"""
from __future__ import annotations

import hashlib
import inspect
import json
import logging
import time
import uuid
from collections import deque
from collections.abc import Awaitable, Callable
from typing import Any

import httpx

from ..core import correlation, telemetry
from ..core.events import audit_subject
from ..core.models import Identity
from ..core.ports import EventBus
from .bindings import executor_for
from .bindings.base import BindingExecutor, validate_args
from .bindings.plugin import DEFAULT_PREFIXES
from .calls import CallIntent, CallLedger, CallOutcome, OutcomeSpool
from .contracts import (
    AuditRecord,
    AuditSink,
    AuthorizationRequired,
    Connection,
    ConnectorDenied,
    ConnectorError,
    ConnectorManifest,
    OperationResult,
    OperationSpec,
)
from .egress import EgressGuard, Resolver, guarded_client
from .errors import (
    AuditUnavailable,
    CircuitOpen,
    ConnectorTimeout,
    InvalidArguments,
    ManifestChanged,
    RateLimitExceeded,
    StateRefused,
    UpstreamError,
)
from .oauth import TokenSource, peek_state
from .registry import ConnectionStore, ManifestRegistry

log = logging.getLogger("aiplane.connectors.harness")

ConfirmationVerifier = Callable[[Identity, str, str, str, str], bool | Awaitable[bool]]


SYNC_USER = "__source_sync__"

Admit = Callable[
    [Identity, str, str, str | None, list[str] | None, dict[str, Any]],
    Awaitable[tuple[Connection, ConnectorManifest]],
]


def is_app_only(manifest: ConnectorManifest) -> bool:
    return manifest.auth_mode == "service_account" or (
        manifest.oauth is not None and manifest.oauth.flow == "client_credentials"
    )


def _is_organisation(manifest: ConnectorManifest) -> bool:
    if manifest.auth_mode == "api_key":
        return True
    # any other grant of a service account reads a stored per-user token or exchanges a user's
    return manifest.auth_mode == "service_account" and (
        manifest.oauth is None or manifest.oauth.flow == "client_credentials"
    )


def args_hash(args: dict[str, Any]) -> str:
    blob = json.dumps(args, sort_keys=True, separators=(",", ":"), default=str, ensure_ascii=False)
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()


class _Deny(ConnectorDenied):
    """Denial carrying a short audit code. The public message is deliberately generic."""

    def __init__(self, code: str, message: str = "access denied"):
        super().__init__(message)
        self.code = code


class _Breaker:
    def __init__(self) -> None:
        self.failures = 0
        self.opened_at: float | None = None
        self.probing = False

    def admit(self, now: float, threshold: int, cooldown: float) -> bool:
        if self.opened_at is None:
            return True
        if now - self.opened_at >= cooldown and not self.probing:
            self.probing = True
            return True
        return False

    def success(self) -> None:
        self.failures, self.opened_at, self.probing = 0, None, False

    def failure(self, now: float, threshold: int) -> None:
        self.failures += 1
        self.probing = False
        if self.failures >= threshold or self.opened_at is not None:
            self.opened_at = now

    def abort(self) -> None:
        self.probing = False


def _counts_for_breaker(exc: Exception) -> bool:
    if isinstance(exc, ConnectorTimeout):
        return True
    return isinstance(exc, UpstreamError) and (exc.status is None or exc.status >= 500 or exc.status == 429)


class DefaultConnectorHarness:
    def __init__(
        self,
        manifests: ManifestRegistry,
        connections: ConnectionStore,
        broker: TokenSource,
        audit: AuditSink,
        *,
        transport: httpx.AsyncBaseTransport | None = None,
        resolver: Resolver | None = None,
        clock: Callable[[], float] = time.time,
        confirmation_verifier: ConfirmationVerifier | None = None,
        breaker_threshold: int = 5,
        breaker_cooldown_s: float = 30,
        plugin_prefixes: tuple[str, ...] = DEFAULT_PREFIXES,
        ledger: CallLedger | None = None,
        spool: OutcomeSpool | None = None,
        intent_alert_after_s: float = 900,
    ):
        if ledger is not None and spool is None:
            raise ValueError("a call ledger needs an outcome spool: outcomes must survive a ledger outage")
        self._ledger, self._spool, self._alert_after = ledger, spool, intent_alert_after_s
        self._alerted: set[tuple[str, str]] = set()
        self._manifests, self._connections, self._broker, self._audit = manifests, connections, broker, audit
        self._transport, self._resolver, self._clock = transport, resolver, clock
        self._verifier = confirmation_verifier
        self._threshold, self._cooldown = breaker_threshold, breaker_cooldown_s
        self._prefixes = plugin_prefixes
        self._executors: dict[str, BindingExecutor] = {}
        self._clients: dict[tuple[str, str], tuple[EgressGuard, httpx.AsyncClient]] = {}
        self._windows: dict[tuple[str, str], deque[float]] = {}
        self._breakers: dict[tuple[str, str], _Breaker] = {}
        self.audit_failures = 0
        self.outcomes_lost = 0

    async def aclose(self) -> None:
        for _, client in self._clients.values():
            await client.aclose()
        self._clients.clear()

    # ------------------------------------------------------------ public

    async def connections(self, identity: Identity) -> list[Connection]:
        rows = await self._connections.list(identity.tenant_id)
        roles = set(identity.roles)
        return [
            c for c in rows
            if c.enabled and c.tenant_id == identity.tenant_id and roles & set(c.allowed_roles)
            and not self._app_only(c)
        ]

    def scheduled_view(self) -> ScheduledHarness:
        """For the scheduled source sync only; a test keeps every other caller out."""
        return ScheduledHarness(self)

    def generation_view(self) -> GenerationHarness:
        """For personal generation jobs; session artifacts run no connector tools."""
        return GenerationHarness(self)

    async def invoke(
        self,
        identity: Identity,
        connection_id: str,
        operation: str,
        args: dict[str, Any],
        *,
        user_token: str | None = None,
        confirmation: str | None = None,
        persona_allowed: list[str] | None = None,
        include_raw: bool = False,
    ) -> OperationResult:
        return await self._invoke(
            self._admit_user, identity, connection_id, operation, args,
            user_token=user_token, confirmation=confirmation, persona_allowed=persona_allowed,
            include_raw=include_raw,
        )

    async def complete_authorization(self, identity: Identity, state: str, code: str) -> None:
        """Finish the caller's own authorisation-code flow. One audit record, never the state or the code."""
        started = self._clock()
        seen: dict[str, Any] = {"connector": "", "kind": None}
        connection_id, outcome, detail = "", "error", "cancelled"  # what stands if neither branch below runs
        try:
            claimed = peek_state(state)
            if claimed is None:
                raise StateRefused("invalid authorization state")
            if claimed[1] != identity.user_id:
                raise _Deny("user_mismatch")  # the claimed connection id is unverified: not audited
            connection_id = claimed[0]
            conn, manifest = await self._admit_user(identity, connection_id, "authorize", None, None, seen)
            if manifest.oauth is None or manifest.oauth.flow != "auth_code":
                raise StateRefused("invalid authorization state")
            await self._broker.complete_authorization(manifest, conn, state, code, user_id=identity.user_id)
            outcome, detail = "ok", "ok"
            telemetry.audit(
                "connector.authorized", tenant_id=identity.tenant_id, user_id=identity.user_id,
                target={"connection_id": connection_id}, attributes={"connector": manifest.name},
            )
        except Exception as exc:
            outcome, detail = self._classify(exc)
            outcome = "error" if outcome == "timeout" else outcome
            detail = "state_refused" if isinstance(exc, StateRefused) else detail
            if isinstance(exc, ConnectorError):
                raise
            log.error("connector internal error type=%s", type(exc).__name__)
            raise ConnectorError("connector internal error") from None
        finally:
            seen["operation"] = "authorize"
            await self._record(identity, connection_id, "authorize", seen, args_hash({}), outcome, detail, 0, started)

    async def _invoke(
        self, admit: Admit, identity: Identity, connection_id: str, operation: str, args: dict[str, Any], *,
        user_token: str | None, confirmation: str | None, persona_allowed: list[str] | None, include_raw: bool,
    ) -> OperationResult:
        started = self._clock()
        ahash = args_hash(args)
        state: dict[str, Any] = {"connector": "", "kind": None}
        breaker: _Breaker | None = None
        try:
            result, breaker = await self._pipeline(
                admit, identity, connection_id, operation, args, ahash, user_token, confirmation,
                persona_allowed, state,
            )
        except Exception as exc:
            outcome, code = self._classify(exc)
            if breaker is None:
                breaker = state.get("breaker")
            if breaker is not None:
                if _counts_for_breaker(exc):
                    breaker.failure(self._clock(), self._threshold)
                elif isinstance(exc, UpstreamError):
                    breaker.success()  # the upstream answered; a 4xx is not an outage
                else:
                    breaker.abort()
            await self._record(identity, connection_id, operation, state, ahash, outcome, code, 0, started)
            await self._write_outcome(identity, state, outcome, code, 0, started)
            if isinstance(exc, ConnectorError):
                raise
            log.error("connector internal error type=%s", type(exc).__name__)
            raise ConnectorError("connector internal error") from None
        if breaker is not None:
            breaker.success()
        size = len(result.content) if result.content else len(result.model_dump_json(exclude={"raw", "content"}))
        await self._record(identity, connection_id, operation, state, ahash, "ok", "", size, started)
        await self._write_outcome(identity, state, "ok", "", size, started)
        return result if include_raw else result.model_copy(update={"raw": None})

    # ------------------------------------------------------------ pipeline

    async def _pipeline(
        self, admit: Admit, identity: Identity, connection_id: str, operation: str, args: dict[str, Any],
        ahash: str, user_token: str | None, confirmation: str | None, persona_allowed: list[str] | None,
        state: dict[str, Any],
    ) -> tuple[OperationResult, _Breaker]:
        conn, manifest = await admit(identity, connection_id, operation, user_token, persona_allowed, state)
        try:
            op = manifest.operation(operation)
        except KeyError:
            raise _Deny("unknown_operation", "unknown operation") from None
        state["kind"], state["operation"] = op.kind, op.name
        validate_args(op, args)
        if op.kind == "action":
            await self._check_confirmation(identity, connection_id, operation, ahash, confirmation)
        self._rate_limit(conn, manifest)
        key = (conn.tenant_id, conn.connection_id)
        breaker = self._breakers.setdefault(key, _Breaker())
        if not breaker.admit(self._clock(), self._threshold, self._cooldown):
            raise CircuitOpen("circuit open")
        state["breaker"] = breaker
        await self._write_intent(identity, conn, operation, op.kind, state)  # before any credential is read
        token = None
        if manifest.auth_mode != "none":
            token = await self._broker.access_token(manifest, conn, identity, user_token=user_token)
        guard, client = self._client_for(manifest)
        result = await self._executor(manifest.binding).execute(
            manifest, conn, op, args, token=token, client=client, guard=guard
        )
        return result, breaker

    # ------------------------------------------------------------ admission: who may use which connection

    async def _admit_user(
        self, identity: Identity, connection_id: str, operation: str, user_token: str | None,
        persona_allowed: list[str] | None, state: dict[str, Any],
    ) -> tuple[Connection, ConnectorManifest]:
        conn = await self._load_connection(identity.tenant_id, connection_id, state)
        if self._app_only(conn):
            raise _Deny("app_only_interactive")
        if not set(identity.roles) & set(conn.allowed_roles):
            raise _Deny("role_denied")
        if persona_allowed is not None and conn.connector not in persona_allowed:
            raise _Deny("persona_denied")
        return conn, self._approved(conn)

    async def _admit_sync(
        self, identity: Identity, connection_id: str, operation: str, user_token: str | None,
        persona_allowed: list[str] | None, state: dict[str, Any],
    ) -> tuple[Connection, ConnectorManifest]:
        """`connection_id` is the delegated one stored on the source; the call runs on its app twin."""
        source = await self._load_connection(identity.tenant_id, connection_id, state)
        if user_token is not None:
            raise _Deny("user_token_refused")
        if persona_allowed is not None and source.connector not in persona_allowed:
            raise _Deny("persona_denied")
        user_manifest = self._approved(source)
        target = source.settings.get("sync_connection_id")
        if not isinstance(target, str) or not target:
            raise _Deny("no_sync_connection")
        conn = await self._load_connection(identity.tenant_id, target, state)
        manifest = self._approved(conn)
        # client_credentials specifically: any other grant would read a stored per-user token.
        if not is_app_only(manifest) or manifest.oauth is None or manifest.oauth.flow != "client_credentials":
            raise _Deny("sync_not_app_only")
        if (manifest.plugin_class, manifest.base_url) != (user_manifest.plugin_class, user_manifest.base_url):
            raise _Deny("sync_mismatch")
        if any(source.settings.get(k) != conn.settings.get(k) for k in ("domain", "entra_tenant")):
            raise _Deny("sync_mismatch")
        if any(o.name == operation and o.kind == "action" for o in manifest.operations):
            raise _Deny("action_not_scheduled")
        return conn, manifest

    async def _admit_generation(
        self, identity: Identity, connection_id: str, operation: str, user_token: str | None,
        persona_allowed: list[str] | None, state: dict[str, Any],
    ) -> tuple[Connection, ConnectorManifest]:
        conn = await self._load_connection(identity.tenant_id, connection_id, state)
        if user_token is not None:
            raise _Deny("user_token_refused")
        manifest = self._approved(conn)
        if not _is_organisation(manifest):
            raise _Deny("not_organisation_identity")
        if conn.settings.get("shared_in_artifacts") is not True:
            raise _Deny("not_shared_in_artifacts")
        if not set(identity.roles) & set(conn.allowed_roles):
            raise _Deny("role_denied")
        if persona_allowed is not None and conn.connector not in persona_allowed:
            raise _Deny("persona_denied")
        if any(o.name == operation and o.kind != "search" for o in manifest.operations):
            raise _Deny("not_search")
        return conn, manifest

    async def _load_connection(self, tenant_id: str, connection_id: str, state: dict[str, Any]) -> Connection:
        conn = await self._connections.get(tenant_id, connection_id)
        if conn is None or conn.tenant_id != tenant_id:
            raise _Deny("connection_not_found", "connection not available")
        state["connector"], state["connection_id"] = conn.connector, conn.connection_id
        if not conn.enabled:
            raise _Deny("connection_disabled")
        return conn

    def _approved(self, conn: Connection) -> ConnectorManifest:
        try:
            return self._manifests.get(conn.connector, conn.version)
        except ConnectorDenied as exc:
            code = "manifest_changed" if isinstance(exc, ManifestChanged) else "manifest_not_approved"
            raise _Deny(code, "connector not approved") from None

    def _app_only(self, conn: Connection) -> bool:
        manifest = self._manifests.registered(conn.connector, conn.version)
        return manifest is not None and is_app_only(manifest)

    async def _check_confirmation(
        self, identity: Identity, connection_id: str, operation: str, ahash: str, confirmation: str | None
    ) -> None:
        if self._verifier is None:
            raise _Deny("actions_disabled", "actions are not enabled")
        if not confirmation:
            raise _Deny("confirmation_required", "confirmation required")
        try:
            ok = self._verifier(identity, connection_id, operation, ahash, confirmation)
            if inspect.isawaitable(ok):
                ok = await ok
        except Exception:  # noqa: BLE001 - a failing verifier means invalid
            ok = False
        if not ok:
            raise _Deny("confirmation_invalid", "confirmation invalid")

    def _rate_limit(self, conn: Connection, manifest: ConnectorManifest) -> None:
        now = self._clock()
        window = self._windows.setdefault((conn.tenant_id, conn.connection_id), deque())
        while window and now - window[0] >= 60:
            window.popleft()
        if len(window) >= manifest.rate_limit_per_minute:
            raise RateLimitExceeded("rate limit exceeded")
        window.append(now)

    def _executor(self, binding: str) -> BindingExecutor:
        if binding not in self._executors:
            self._executors[binding] = executor_for(binding, plugin_prefixes=self._prefixes)
        return self._executors[binding]

    def _client_for(self, manifest: ConnectorManifest) -> tuple[EgressGuard, httpx.AsyncClient]:
        key = (manifest.name, manifest.version)
        entry = self._clients.get(key)
        if entry is None or entry[0].allowed_hosts != manifest.allowed_hosts:
            guard = EgressGuard(manifest.allowed_hosts, self._resolver)
            entry = (guard, guarded_client(guard, self._transport))
            self._clients[key] = entry
        return entry

    # ------------------------------------------------------------ audit

    @staticmethod
    def _classify(exc: Exception) -> tuple[str, str]:
        if isinstance(exc, _Deny):
            return "denied", exc.code
        if isinstance(exc, CircuitOpen):
            return "circuit_open", "circuit_open"
        if isinstance(exc, ConnectorTimeout):
            return "timeout", "timeout"
        if isinstance(exc, AuditUnavailable):
            return "error", "audit_unavailable"
        if isinstance(exc, RateLimitExceeded):
            return "denied", "rate_limited"
        if isinstance(exc, InvalidArguments):
            return "denied", "invalid_args"
        if isinstance(exc, AuthorizationRequired):
            return "denied", "authorization_required"
        if isinstance(exc, ConnectorDenied):
            return "denied", "egress_or_policy"
        if isinstance(exc, UpstreamError):
            return "error", f"upstream_{exc.status}" if exc.status is not None else "upstream_network"
        if isinstance(exc, ConnectorError):
            return "error", type(exc).__name__.lower()
        return "error", "internal"

    async def _write_intent(
        self, identity: Identity, conn: Connection, operation: str, kind: str, state: dict[str, Any]
    ) -> None:
        if self._ledger is None:
            return
        intent = CallIntent(
            call_id=uuid.uuid4().hex, ts=self._clock(), tenant_id=identity.tenant_id, user_id=identity.user_id,
            connection_id=conn.connection_id, connector=conn.connector, operation=operation, kind=kind,  # type: ignore[arg-type]
            correlation_id=correlation.current.get(),
        )
        try:
            await self._ledger.intent(intent)
        except Exception as exc:  # noqa: BLE001 - fail closed: whatever the ledger raised, no call is made
            self.audit_failures += 1
            log.error("call intent write failed type=%s", type(exc).__name__)
            raise AuditUnavailable("audit unavailable: the call was not made") from None
        state["call_id"] = intent.call_id

    async def _write_outcome(
        self, identity: Identity, state: dict[str, Any], outcome: str, code: str, size: int, started: float
    ) -> None:
        call_id = state.get("call_id")
        if self._ledger is None or call_id is None:
            return
        now = self._clock()
        record = CallOutcome(
            call_id=call_id, ts=now, tenant_id=identity.tenant_id, outcome=outcome,  # type: ignore[arg-type]
            detail=code, result_bytes=size, duration_ms=max(0, int((now - started) * 1000)),
        )
        try:
            await self._ledger.outcome(record)
            return
        except Exception as exc:  # noqa: BLE001 - the call already ran: keep the result, queue the record
            self.audit_failures += 1
            log.error("call outcome write failed, queued type=%s", type(exc).__name__)
        try:
            assert self._spool is not None
            self._spool.put(record)
        except OSError as exc:
            self.outcomes_lost += 1
            log.error("call outcome could not be queued call_id=%s type=%s", call_id, type(exc).__name__)

    async def drain_outcomes(self) -> int:
        """Replay queued outcomes into the ledger. Call it on a timer; returns how many were written."""
        if self._ledger is None or self._spool is None:
            return 0
        return await self._spool.drain(self._ledger)

    async def alert_stale_intents(self) -> int:
        """Log each intent older than the threshold that has no outcome (once per process). Returns the count of new alerts."""
        if self._ledger is None:
            return 0
        now = self._clock()
        fresh = 0
        for tenant_id, call_id, ts in await self._ledger.stale_intents(now - self._alert_after):
            if (tenant_id, call_id) not in self._alerted:
                self._alerted.add((tenant_id, call_id))
                fresh += 1
                log.error("connector_intent_without_outcome call_id=%s tenant=%s age_s=%d", call_id, tenant_id, now - ts)
        return fresh

    async def _record(
        self, identity: Identity, connection_id: str, operation: str, state: dict[str, Any],
        ahash: str, outcome: str, code: str, size: int, started: float,
    ) -> None:
        now = self._clock()
        record = AuditRecord(
            correlation_id=correlation.current.get(),
            ts=now, tenant_id=identity.tenant_id, user_id=identity.user_id,
            connection_id=state.get("connection_id", connection_id),
            connector=state.get("connector", ""), operation=operation, kind=state.get("kind"),
            args_hash=ahash, outcome=outcome, detail=code, result_bytes=size,  # type: ignore[arg-type]
            duration_ms=max(0, int((now - started) * 1000)),
        )
        # names come from the manifest; a caller-chosen operation or connection never becomes a label
        labels = {"connector": state.get("connector") or "unknown"}
        telemetry.counter("aiplane.connector.calls").add(
            1, {**labels, "operation": state.get("operation", "unknown"), "outcome": outcome}
        )
        telemetry.histogram("aiplane.connector.duration", "s").record(
            max(0.0, now - started), {**labels, "operation": state.get("operation", "unknown")}
        )
        try:
            await self._audit.record(record)
        except Exception as exc:  # noqa: BLE001 - audit must not break calls
            self.audit_failures += 1
            log.error("audit sink failed type=%s", type(exc).__name__)


class ScheduledHarness:
    """`ConnectorHarness` for unattended source sync: app credentials only, no user and no roles."""

    def __init__(self, harness: DefaultConnectorHarness):
        self._harness = harness

    async def connections(self, identity: Identity) -> list[Connection]:
        """The delegated connections sources are registered against; there is no user to filter by."""
        h = self._harness
        rows = await h._connections.list(identity.tenant_id)
        return [c for c in rows if c.enabled and c.tenant_id == identity.tenant_id and not h._app_only(c)]

    async def invoke(
        self,
        identity: Identity,
        connection_id: str,
        operation: str,
        args: dict[str, Any],
        *,
        user_token: str | None = None,
        confirmation: str | None = None,
        persona_allowed: list[str] | None = None,
        include_raw: bool = False,
    ) -> OperationResult:
        h = self._harness
        return await h._invoke(
            h._admit_sync, Identity(tenant_id=identity.tenant_id, user_id=SYNC_USER),
            connection_id, operation, args, user_token=user_token, confirmation=confirmation,
            persona_allowed=persona_allowed, include_raw=include_raw,
        )


class GenerationHarness:
    """`ConnectorHarness` for personal generation jobs: the requester's roles, the organisation's
    credentials. Session artifacts run no connector tools."""

    def __init__(self, harness: DefaultConnectorHarness):
        self._harness = harness

    async def connections(self, identity: Identity) -> list[Connection]:
        h = self._harness
        rows = await h._connections.list(identity.tenant_id)
        roles = set(identity.roles)
        eligible = []
        for c in rows:
            manifest = h._manifests.registered(c.connector, c.version)
            if (
                c.enabled and c.tenant_id == identity.tenant_id and roles & set(c.allowed_roles)
                and c.settings.get("shared_in_artifacts") is True
                and manifest is not None and _is_organisation(manifest)
            ):
                eligible.append(c)
        return eligible

    async def invoke(
        self,
        identity: Identity,
        connection_id: str,
        operation: str,
        args: dict[str, Any],
        *,
        user_token: str | None = None,
        confirmation: str | None = None,
        persona_allowed: list[str] | None = None,
        include_raw: bool = False,
    ) -> OperationResult:
        h = self._harness
        return await h._invoke(
            h._admit_generation, identity, connection_id, operation, args, user_token=user_token,
            confirmation=confirmation, persona_allowed=persona_allowed, include_raw=include_raw,
        )


class InMemoryAuditSink:
    def __init__(self) -> None:
        self.records: list[AuditRecord] = []

    async def record(self, record: AuditRecord) -> None:
        self.records.append(record)


class BusAuditSink:
    """Publishes each record to `audit_subject(tenant, "connector")` on the event bus."""

    def __init__(self, bus: EventBus):
        self._bus = bus

    async def record(self, record: AuditRecord) -> None:
        await self._bus.publish(audit_subject(record.tenant_id, "connector"), record.model_dump(mode="json"))


__all__ = [
    "SYNC_USER", "BusAuditSink", "DefaultConnectorHarness", "GenerationHarness", "InMemoryAuditSink", "OperationSpec",
    "ScheduledHarness", "args_hash", "is_app_only",
]
