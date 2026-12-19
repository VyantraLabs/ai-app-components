"""Contracts of the connector harness. Fixed: implementers must not change this file.

A connector is a manifest plus a binding. Whatever the binding (declarative REST, code
plugin, later MCP or A2A), callers see the same thing: typed operations invoked through
`ConnectorHarness.invoke`, returning items normalised to passages and file references.

Security invariants every implementation must keep:
- Credentials never appear in arguments, results, logs, audit records or exceptions.
- Every call is checked against tenant enablement, the caller's roles and the manifest
  before any network traffic, and is audited whether it succeeds or fails.
- `action` operations are refused unless the call carries a valid confirmation.
- Network traffic only goes to hosts in the manifest's allow-list.
"""
from __future__ import annotations

from typing import Any, Literal, Protocol, runtime_checkable

from pydantic import BaseModel, Field

from ..core.models import Identity, Passage

Binding = Literal["rest", "plugin", "mcp", "a2a"]
AuthMode = Literal["delegated_user", "service_account", "api_key", "none"]
OperationKind = Literal["search", "fetch", "list", "action"]


class OAuthConfig(BaseModel):
    authorize_url: str | None = None
    token_url: str
    scopes: list[str] = Field(default_factory=list)
    # "obo": exchange the host's user token (Entra on-behalf-of).
    # "auth_code": per-user authorisation-code grant with PKCE and refresh tokens.
    # "client_credentials": app-only.
    flow: Literal["obo", "auth_code", "client_credentials"] = "auth_code"


class OperationSpec(BaseModel):
    name: str
    kind: OperationKind
    description: str = ""
    input_schema: dict[str, Any] = Field(default_factory=dict)
    # Binding-specific request and response mapping (REST: method, path, query, body, mapping).
    binding_config: dict[str, Any] = Field(default_factory=dict)
    timeout_s: float = 5.0
    max_response_bytes: int = 5_000_000


class ConnectorManifest(BaseModel):
    name: str
    version: str
    title: str = ""
    binding: Binding
    base_url: str | None = None
    allowed_hosts: list[str]  # exact hosts or "*.example.com"; nothing else is reachable
    auth_mode: AuthMode
    oauth: OAuthConfig | None = None
    operations: list[OperationSpec]
    data_classification: Literal["public", "internal", "confidential", "restricted"] = "confidential"
    rate_limit_per_minute: int = 120
    plugin_class: str | None = None  # "package.module:ClassName" for the plugin binding

    def operation(self, name: str) -> OperationSpec:
        for op in self.operations:
            if op.name == name:
                return op
        raise KeyError(f"connector {self.name!r} has no operation {name!r}")


class Connection(BaseModel):
    """One tenant's enabled instance of a connector."""
    connection_id: str
    tenant_id: str
    connector: str
    version: str
    enabled: bool = True
    allowed_roles: list[str] = Field(default_factory=list)  # empty means no role may use it
    secret_ref: str | None = None  # reference into the SecretStore, never the secret itself
    settings: dict[str, Any] = Field(default_factory=dict)  # e.g. Entra tenant id, Google domain


class FileRef(BaseModel):
    """A file in an external system, described without its bytes."""
    item_id: str
    name: str
    media_type: str | None = None
    size: int | None = None
    web_url: str | None = None
    etag: str | None = None
    modified_at: str | None = None
    is_folder: bool = False
    parent_id: str | None = None
    drive_id: str | None = None


class AccessEntry(BaseModel):
    """One grant on an external item, in the source system's own terms."""
    principal_type: Literal["user", "group", "domain", "anyone"]
    principal_id: str  # opaque id in the source system (object id, email, domain)
    role: str = "read"


class OperationResult(BaseModel):
    connector: str
    operation: str
    passages: list[Passage] = Field(default_factory=list)
    files: list[FileRef] = Field(default_factory=list)
    access: list[AccessEntry] = Field(default_factory=list)
    content: bytes | None = None  # only for fetch operations that return file bytes
    content_type: str | None = None
    next_cursor: str | None = None
    deleted_ids: list[str] = Field(default_factory=list)
    raw: dict[str, Any] | None = None  # never returned to models; for adapters only
    truncated: bool = False


class AuditRecord(BaseModel):
    ts: float
    tenant_id: str
    user_id: str
    connection_id: str | None
    connector: str
    operation: str
    kind: OperationKind | None
    args_hash: str
    outcome: Literal["ok", "denied", "error", "timeout", "circuit_open"]
    detail: str = ""
    result_bytes: int = 0
    duration_ms: int = 0
    correlation_id: str | None = None


class ConnectorError(Exception):
    """Base error. Messages must never contain credentials or response bodies."""


class ConnectorDenied(ConnectorError):
    """Policy refused the call (tenant, role, persona, confirmation, or egress)."""


class AuthorizationRequired(ConnectorError):
    """The user has not granted access yet. Carries the URL the host should send them to."""

    def __init__(self, authorize_url: str):
        super().__init__("user authorisation required")
        self.authorize_url = authorize_url


@runtime_checkable
class SecretStore(Protocol):
    async def get(self, ref: str) -> str | None: ...
    async def put(self, ref: str, value: str) -> None: ...
    async def delete(self, ref: str) -> None: ...


@runtime_checkable
class AuditSink(Protocol):
    async def record(self, record: AuditRecord) -> None: ...


@runtime_checkable
class ConnectorHarness(Protocol):
    async def invoke(
        self,
        identity: Identity,
        connection_id: str,
        operation: str,
        args: dict[str, Any],
        *,
        user_token: str | None = None,       # the host's token for the user, for OBO exchange
        confirmation: str | None = None,     # required for action operations
        persona_allowed: list[str] | None = None,  # connector names the active persona may use
    ) -> OperationResult: ...

    async def connections(self, identity: Identity) -> list[Connection]: ...
