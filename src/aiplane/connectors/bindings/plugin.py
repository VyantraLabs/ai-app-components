"""Plugin binding: small, reviewed Python classes for calls a manifest cannot express.

Why: some APIs need URL encoding schemes, multi-step flows or permission mapping. A plugin
gets a narrow context (token, guarded request, connection settings, and a way to run the
declarative executor) and nothing else: no raw HTTP client, no SecretStore. Only classes
under allow-listed package prefixes load. This is a review boundary, not a sandbox: plugins
run in-process, so they must be first-party code reviewed like any other.
"""
from __future__ import annotations

import asyncio
import importlib
import json
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any, ClassVar
from urllib.parse import urlsplit

import httpx

from ..contracts import (
    Connection,
    ConnectorDenied,
    ConnectorError,
    ConnectorManifest,
    OperationResult,
    OperationSpec,
)
from ..egress import EgressGuard, read_capped, request_following
from ..errors import ConnectorTimeout, ResponseTooLarge, UpstreamError
from .base import validate_args
from .rest import RestExecutor

DEFAULT_PREFIXES = ("aiplane.connectors.plugins.",)


@dataclass(frozen=True)
class PluginResponse:
    status: int
    headers: dict[str, str]
    body: bytes
    truncated: bool

    @property
    def content_type(self) -> str | None:
        return self.headers.get("content-type")

    def json(self) -> Any:
        try:
            return json.loads(self.body)
        except ValueError:
            raise UpstreamError(self.status, "response is not json") from None


class PluginContext:
    """What a plugin may use. The client, guard and token source stay private."""

    __slots__ = ("_client", "_connection", "_guard", "_manifest", "_op", "_rest", "_token")

    def __init__(self, manifest: ConnectorManifest, connection: Connection, op: OperationSpec, token: str | None,
                 client: httpx.AsyncClient, guard: EgressGuard, rest: RestExecutor):
        self._manifest, self._connection, self._op = manifest, connection, op
        self._token, self._client, self._guard, self._rest = token, client, guard, rest

    def __repr__(self) -> str:
        return f"PluginContext(connector={self._manifest.name!r}, op={self._op.name!r})"

    @property
    def connector(self) -> str:
        return self._manifest.name

    @property
    def base_url(self) -> str:
        return (self._manifest.base_url or "").rstrip("/")

    @property
    def token(self) -> str | None:
        return self._token

    @property
    def settings(self) -> dict[str, Any]:
        return dict(self._connection.settings)

    async def request(
        self, method: str, url: str, *, max_bytes: int | None = None, expect_ok: bool = True, **kw: Any
    ) -> PluginResponse:
        """Guarded request. The bearer token goes only to the manifest's base_url host."""
        headers = dict(kw.pop("headers", None) or {})
        base_host = urlsplit(self._manifest.base_url or "").hostname
        if self._token and urlsplit(url).hostname == base_host:
            headers["Authorization"] = f"Bearer {self._token}"
        cap = max_bytes or self._op.max_response_bytes
        try:
            async with asyncio.timeout(self._op.timeout_s):
                resp = await request_following(
                    self._client, self._guard, method, url, headers=headers, timeout=self._op.timeout_s, **kw
                )
                status, hdrs = resp.status_code, dict(resp.headers)
                body, truncated = await read_capped(resp, cap)
        except (TimeoutError, httpx.TimeoutException):
            raise ConnectorTimeout("request timed out") from None
        except httpx.HTTPError:
            raise UpstreamError(None, "network error") from None
        if expect_ok and status >= 400:
            raise UpstreamError(status)
        return PluginResponse(status, {k.lower(): v for k, v in hdrs.items()}, body, truncated)

    async def run_rest(self, op: OperationSpec, args: dict[str, Any], **derived: Any) -> OperationResult:
        """Run an operation's declarative config. `derived` values are trusted, not schema-checked."""
        return await self._rest.execute(
            self._manifest, self._connection, op, args, token=self._token,
            client=self._client, guard=self._guard, derived=derived,
        )

    def require_size(self, response: PluginResponse) -> None:
        if response.truncated:
            raise ResponseTooLarge("response exceeds the allowed size")


class ConnectorPlugin(ABC):
    handles_auth: ClassVar[bool] = False

    @abstractmethod
    async def execute(self, op: OperationSpec, args: dict[str, Any], ctx: PluginContext) -> OperationResult: ...


class PluginExecutor:
    def __init__(self, rest: RestExecutor | None = None, allowed_prefixes: tuple[str, ...] = DEFAULT_PREFIXES):
        self._rest = rest or RestExecutor()
        self._prefixes = allowed_prefixes
        self._instances: dict[str, ConnectorPlugin] = {}

    def _load(self, plugin_class: str | None) -> ConnectorPlugin:
        if not plugin_class or ":" not in plugin_class:
            raise ConnectorError("manifest has no valid plugin_class")
        if plugin_class in self._instances:
            return self._instances[plugin_class]
        module_name, _, cls_name = plugin_class.partition(":")
        if not any(module_name == p.rstrip(".") or module_name.startswith(p if p.endswith(".") else p + ".")
                   for p in self._prefixes):
            raise ConnectorDenied("plugin package is not allow-listed")
        try:
            cls = getattr(importlib.import_module(module_name), cls_name)
        except (ImportError, AttributeError):
            raise ConnectorError("plugin cannot be loaded") from None
        if not (isinstance(cls, type) and issubclass(cls, ConnectorPlugin)):
            raise ConnectorDenied("plugin must subclass ConnectorPlugin")
        self._instances[plugin_class] = instance = cls()
        return instance

    async def execute(
        self,
        manifest: ConnectorManifest,
        connection: Connection,
        op: OperationSpec,
        args: dict[str, Any],
        *,
        token: str | None,
        client: httpx.AsyncClient,
        guard: EgressGuard,
    ) -> OperationResult:
        validate_args(op, args)
        plugin = self._load(manifest.plugin_class)
        ctx = PluginContext(manifest, connection, op, token, client, guard, self._rest)
        try:
            async with asyncio.timeout(op.timeout_s):
                return await plugin.execute(op, args, ctx)
        except TimeoutError:
            raise ConnectorTimeout(f"{manifest.name}.{op.name} timed out") from None
