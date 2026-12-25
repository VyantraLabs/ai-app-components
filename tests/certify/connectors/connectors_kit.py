"""Connectors suite helpers (a uniquely named module: suite directories have no __init__.py).

Deployed mode talks HTTP to the job API's connector routes. Library mode (`test_library_*`) drives the connector harness
in process against an adopter module (`--connector-module`) and a fake upstream: that is the only place this suite imports aiplane.
"""
from __future__ import annotations

import asyncio
import subprocess
import time
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlencode

import httpx

from aiplane.certify import NotCertifiable, ensure

AUTHORIZE = "/v1/connector-authorizations"
SOURCES = "/v1/sources"


@dataclass
class Api:
    base: str
    timeout: float = 15

    def call(self, method: str, path: str, token: str | None = None, headers: dict | None = None, **kw) -> httpx.Response:
        h = dict(headers or {})
        if token is not None:
            h["authorization"] = f"Bearer {token}"
        return httpx.request(method, self.base + path, headers=h, timeout=self.timeout, **kw)

    def register(self, token: str | None, uri: str, **body) -> httpx.Response:
        """A connector item with assigned access: only a source administrator may register one."""
        return self.call("POST", SOURCES, token, json={"kind": "connector", "uri": uri, "access_mode": "assigned",
                                                       "assigned_principals": ["group:certify"], **body})

    def attempt(self, token: str | None, options: dict[str, Any], connection_id: str) -> httpx.Response:
        """Register something through `connection_id`. With options.link: a mirrored link source (any signed-in member; the connector is
        picked by the link's host: m365 for SharePoint, google_workspace for Google Drive). Otherwise a connector item (administrators)."""
        if options.get("link"):
            return self.call("POST", SOURCES, token, json={"kind": "link", "uri": options["link"], "connection_id": connection_id})
        return self.register(token, connector_uri(options, connection_id))


def connector_uri(options: dict[str, Any], connection_id: str) -> str:
    """connector://{connection}/{operation}?{args}: the generic item kind, any connector with a fetch operation can serve it."""
    op = options.get("operation")
    if not op:
        raise NotCertifiable("options.operation is not configured (a fetch operation that returns file content)")
    return f"connector://{connection_id}/{op}?{urlencode(options.get('args', {}))}"


def is_admin_refusal(r: httpx.Response) -> bool:
    return r.status_code == 422 and "needs a source administrator" in r.text


def option(options: dict[str, Any], name: str) -> Any:
    if name not in options:
        raise NotCertifiable(f"options.{name} is not configured")
    return options[name]


def wait_ready(api: Api, timeout_s: float) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            if api.call("GET", "/readyz").status_code == 200:
                return
        except httpx.TransportError:
            pass
        time.sleep(1)
    raise AssertionError(f"/readyz not 200 within {timeout_s:.0f}s")


def audit_rows(options: dict[str, Any]) -> list[tuple[str, ...]]:
    """Every row of the audit table, oldest first: (tenant, user, connection, operation, outcome, detail).

    There is no public API for the audit trail. The adopter supplies `options.audit_rows`: a command (argv list) that prints
    one row per line as `tenant|user|connection|operation|outcome|detail`. Without it, checks that need rows are not certified."""
    argv = option(options, "audit_rows")
    done = subprocess.run(argv, capture_output=True, text=True, timeout=60, check=False)
    ensure(done.returncode == 0, f"the audit_rows command exited {done.returncode}")
    return [tuple(line.split("|")) for line in done.stdout.splitlines() if line.strip()]


CALL_COLUMNS = ("tenant", "call_id", "phase", "ts", "connection", "operation", "outcome", "detail")


def call_rows(options: dict[str, Any]) -> list[tuple[str, ...]]:
    """Every row of the call ledger (`ai_connector_calls`), oldest first, as CALL_COLUMNS.

    No public API either. `options.call_rows`: a command (argv list) that prints one row per line as
    `tenant|call_id|phase|ts|connection|operation|outcome|detail` (phase is `intent` or `outcome`). Without it the ledger checks are not certified."""
    argv = option(options, "call_rows")
    done = subprocess.run(argv, capture_output=True, text=True, timeout=60, check=False)
    ensure(done.returncode == 0, f"the call_rows command exited {done.returncode}")
    rows = [tuple(line.split("|")) for line in done.stdout.splitlines() if line.strip()]
    ensure(all(len(r) == len(CALL_COLUMNS) and r[2] in ("intent", "outcome") for r in rows), "call_rows printed a row that is not CALL_COLUMNS")
    return rows


def ledger(rows: list[tuple[str, ...]]) -> tuple[set[tuple[str, str]], set[tuple[str, str]]]:
    """(intents, outcomes), each a set of (tenant, call_id)."""
    return ({(r[0], r[1]) for r in rows if r[2] == "intent"}, {(r[0], r[1]) for r in rows if r[2] == "outcome"})


REFUSED_BODY = {"detail": "invalid_authorization"}
AUDIT_UNAVAILABLE = {"detail": "audit unavailable, try again"}   # 503: the call ledger refused the intent, so no call was made
# What POST /v1/sources may answer for a connector item (routes in services/job_api.py): the body is one of these fixed texts.
OPEN_REFUSED = {"detail": "the link cannot be opened"}
OTHER_ANSWERS = ({"detail": "the source system did not answer"}, {"detail": "too many requests to the source system"},
                 {"detail": "registered but not scheduled; send the same request again"})


def is_authorization_required(body: Any) -> bool:
    d = body.get("detail") if isinstance(body, dict) else None
    return isinstance(d, dict) and d.get("error") == "authorization_required" and isinstance(d.get("authorize_url"), str)


def classify_registration(r: httpx.Response) -> str:
    """'registered', 'refused' (the documented 403: the connector call was admitted or denied, the answer is the same),
    'rejected' (503, the call ledger refused the intent: no connector call was made), 'documented' (another fixed text of the route)
    or 'other'."""
    try:
        body = r.json()
    except ValueError:
        return "other"
    if r.status_code == 201 and isinstance(body, dict) and {"source_id", "kind", "uri", "status"} <= body.keys():
        return "registered"
    if r.status_code == 403 and (body == OPEN_REFUSED or is_authorization_required(body)):
        return "refused"
    if r.status_code == 503 and body == AUDIT_UNAVAILABLE:
        return "rejected"
    if r.status_code in (429, 502, 503) and body in OTHER_ANSWERS:
        return "documented"
    return "other"


# ---------------------------------------------------------------- library mode


class Switch(httpx.AsyncBaseTransport):
    """Wraps the adopter's fake upstream; records every request and can be told to fail instead."""

    def __init__(self, inner: httpx.AsyncBaseTransport):
        self.inner, self.mode, self.seen = inner, "ok", []

    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        self.seen.append((request.url.host, request.headers.get("authorization"), str(request.url), request.content))
        if self.mode == "ok":
            return await self.inner.handle_async_request(request)
        if self.mode == "timeout":
            raise httpx.ReadTimeout("simulated", request=request)
        if self.mode == "network":
            raise httpx.ConnectError("simulated", request=request)
        return httpx.Response(int(self.mode), json={"error": BODY_MARKER}, request=request)


BODY_MARKER = "UPSTREAM-BODY-MARKER-31d7"


class Rig:
    """The adopter's connector in a harness of our own: two tenants, one connection each, a broker that issues a distinct credential
    per (tenant, user), an in-memory audit sink and the fake upstream behind a recording transport. Our broker replaces the connector's
    own OAuth, so the connector's auth flows are not exercised here (the credential's route to the upstream is)."""

    def __init__(self, module: Any, *, threshold: int = 5, cooldown_s: float = 30):
        from aiplane.connectors.bindings.plugin import DEFAULT_PREFIXES
        from aiplane.connectors.contracts import Connection, ConnectorManifest
        from aiplane.connectors.harness import (
            DefaultConnectorHarness,
            InMemoryAuditSink,
        )
        from aiplane.connectors.registry import (
            InMemoryConnectionStore,
            ManifestRegistry,
        )
        from aiplane.core.models import Identity

        self.manifest = ConnectorManifest.model_validate(module.MANIFEST)
        calls = dict(module.SAMPLE_CALLS)
        usable = [o for o in self.manifest.operations if o.kind != "action" and o.name in calls]
        if not usable:
            raise NotCertifiable("SAMPLE_CALLS has no sample for a non-action operation")
        self.op, self.args = usable[0].name, calls[usable[0].name]
        self.loop = asyncio.new_event_loop()
        self.transport = Switch(module.fake_transport())
        self.now = 1_000_000.0
        self.credentials: dict[tuple[str, str], str] = {}
        rig = self

        class Broker:
            async def access_token(self, manifest, connection, identity, *, user_token=None) -> str:
                return rig.credentials.setdefault((identity.tenant_id, identity.user_id), f"cred-{identity.tenant_id}-{identity.user_id}-8c1f")

        settings = dict(getattr(module, "CONNECTION_SETTINGS", {}))
        self.roles = ["certify-role"]
        self.connections = {t: Connection(connection_id=f"conn-{t}", tenant_id=f"tenant-{t}", connector=self.manifest.name,
                                          version=self.manifest.version, allowed_roles=self.roles, secret_ref=f"ref-{t}", settings=settings)
                            for t in ("a", "b")}
        registry = ManifestRegistry()
        registry.approve(self.manifest, "certify")
        self.audit = InMemoryAuditSink()
        prefix = (self.manifest.plugin_class or "").split(":")[0]
        self.harness = DefaultConnectorHarness(
            registry, InMemoryConnectionStore(list(self.connections.values())), Broker(), self.audit, transport=self.transport,
            resolver=_public, clock=lambda: self.now, breaker_threshold=threshold, breaker_cooldown_s=cooldown_s,
            plugin_prefixes=(*DEFAULT_PREFIXES, prefix + ".") if prefix else DEFAULT_PREFIXES)
        self.identity = lambda tenant, user="u1", roles=None: Identity(tenant_id=f"tenant-{tenant}", user_id=user, roles=self.roles if roles is None else roles)

    def go(self, tenant: str, *, connection: str | None = None, user: str = "u1", op: str | None = None, args: dict | None = None,
           roles: list[str] | None = None):
        """One call through the harness. The rig keeps one event loop: the harness caches clients bound to it."""
        return self.loop.run_until_complete(self.harness.invoke(
            self.identity(tenant, user, roles), connection or f"conn-{tenant}", op or self.op, self.args if args is None else args,
            user_token=f"user-token-{tenant}-{user}"))

    def fails(self, *a, **kw) -> Exception | None:
        try:
            self.go(*a, **kw)
        except Exception as exc:  # noqa: BLE001 - the type is what the caller asserts on
            return exc
        return None

    def close(self) -> None:
        self.loop.run_until_complete(self.harness.aclose())
        self.loop.close()


async def _public(_host: str) -> list[str]:
    return ["93.184.216.34"]   # the egress guard sees a public address: the fake upstream stands in for it


def needs_credentials(rig: Rig) -> None:
    if rig.manifest.auth_mode == "none":
        raise NotCertifiable("the manifest's auth_mode is none: there is no credential to isolate")
