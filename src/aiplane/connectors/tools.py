"""Expose connector search operations to agents as ToolProvider tools.

Why: models may search through connectors but must never fetch bytes, list drives or run
actions. Only `search` operations become tools, named "{connector}.{operation}". Identity
is bound per `tools(identity)` call because Tool.run has no identity parameter.
"""
from __future__ import annotations

import inspect
from collections.abc import Awaitable, Callable
from typing import Any

from ..core.models import Identity, Passage
from ..core.ports import Tool
from .contracts import Connection, ConnectorDenied, ConnectorHarness, OperationSpec
from .registry import ConnectionStore, ManifestRegistry

UserTokenLookup = Callable[[Identity], str | None | Awaitable[str | None]]


class ConnectorToolProvider:
    def __init__(
        self,
        harness: ConnectorHarness,
        manifests: ManifestRegistry,
        connections: ConnectionStore,
        user_token_lookup: UserTokenLookup | None = None,
    ):
        self._harness = harness
        self._manifests = manifests
        self._connections = connections
        self._lookup = user_token_lookup

    async def tools(self, identity: Identity) -> list[Tool]:
        tools: list[Tool] = []
        used: set[str] = set()
        for conn in await self._harness.connections(identity):
            try:
                manifest = self._manifests.get(conn.connector, conn.version)
            except ConnectorDenied:
                continue
            for op in manifest.operations:
                if op.kind != "search":
                    continue
                name = f"{conn.connector}.{op.name}"
                if name in used:
                    name = f"{name}@{conn.connection_id}"
                used.add(name)
                tools.append(self._tool(identity, conn, op, name))
        return tools

    def _tool(self, identity: Identity, conn: Connection, op: OperationSpec, name: str) -> Tool:
        harness, lookup = self._harness, self._lookup

        async def run(args: dict[str, Any]) -> list[Passage]:
            token = None
            if lookup is not None:
                token = lookup(identity)
                if inspect.isawaitable(token):
                    token = await token
            result = await harness.invoke(identity, conn.connection_id, op.name, args, user_token=token)
            return list(result.passages)

        return Tool(name, op.description or f"Search {conn.connector}", run, timeout_s=op.timeout_s + 1.0)
