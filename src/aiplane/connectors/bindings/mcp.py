"""MCP binding: client for Streamable HTTP revision 2026-07-28 (stateless; no older revisions).

Why: a manifest pins each tool's definition, so a server cannot change what the model sees or what
is sent: the call path never reads tools/list. Authoring and drift detection are the two commands:

    python -m aiplane.connectors.bindings.mcp pin <endpoint-url>
    python -m aiplane.connectors.bindings.mcp check <manifest.yaml>

Both send AIPLANE_MCP_BEARER_TOKEN as the bearer token when it is set.

`sweep` is the scheduled form of `check`: it blocks the approval of a drifted manifest. It never
reads that variable or a tenant connection's credential; its only token is the optional secret
`mcp-check/<manifest name>/bearer`. A check that fails (server unreachable or answering badly)
blocks nothing.
"""
from __future__ import annotations

import argparse
import asyncio
import base64
import copy
import json
import logging
import os
import re
import sys
from collections.abc import Sequence
from importlib.metadata import version
from typing import Any
from urllib.parse import urlsplit

import httpx
import yaml

from ...core import telemetry
from ...core.models import Citation, Passage
from ..contracts import (
    Connection,
    ConnectorError,
    ConnectorManifest,
    FileRef,
    OperationResult,
    OperationSpec,
    SecretStore,
)
from ..egress import EgressGuard, Resolver, guarded_client
from ..errors import ResponseTooLarge, UpstreamError
from ..manifests import load_manifest, manifest_fingerprint
from ..registry import PLATFORM_TENANT, ApprovalStore, ManifestRegistry
from . import jsonrpc
from .base import BindingConfigError, validate_args

log = logging.getLogger("aiplane.connectors.mcp")

PROTOCOL_VERSION = "2026-07-28"
_PLAIN_NAME = re.compile(r"[A-Za-z0-9_.-]+")
_MAX_PAGES = 50
_PAGE_BYTES = 5_000_000
_PAGE_TIMEOUT_S = 30.0
CHECK_TIMEOUT_S = 300.0  # one manifest's whole scheduled check


def check_manifest(manifest: ConnectorManifest) -> None:
    if not manifest.base_url:
        raise BindingConfigError("binding 'mcp' needs base_url")
    for op in manifest.operations:
        cfg = op.binding_config
        tool, definition = cfg.get("tool"), cfg.get("definition")
        schema = definition.get("inputSchema") if isinstance(definition, dict) else None
        if set(cfg) != {"tool", "definition"} or not isinstance(tool, str) or not tool:
            problem = "binding_config must be exactly {tool, definition} with a tool name"
        elif not isinstance(definition, dict) or definition.get("name") != tool:
            problem = "definition.name must equal tool"
        elif not isinstance(schema, dict) or schema.get("type") != "object":
            problem = "definition.inputSchema must have root type object"
        elif _has_header_annotation(schema):
            problem = "x-mcp-header parameters are not supported"
        elif op.input_schema.get("additionalProperties") is not False:
            problem = "input_schema needs root additionalProperties: false"
        else:
            continue
        raise BindingConfigError(f"mcp operation {op.name!r}: {problem}")


def _has_header_annotation(node: Any) -> bool:
    if isinstance(node, dict):
        return "x-mcp-header" in node or any(_has_header_annotation(v) for v in node.values())
    return isinstance(node, list) and any(_has_header_annotation(v) for v in node)


def _headers(method: str, token: str | None, tool: str | None = None) -> dict[str, str]:
    headers = {
        "Accept": "application/json, text/event-stream", "Content-Type": "application/json",
        "MCP-Protocol-Version": PROTOCOL_VERSION, "Mcp-Method": method,
    }
    if tool is not None:
        plain = _PLAIN_NAME.fullmatch(tool)
        headers["Mcp-Name"] = tool if plain else f"=?base64?{base64.b64encode(tool.encode()).decode()}?="
    if token:
        headers["Authorization"] = f"Bearer {token}"
    return headers


def _meta() -> dict[str, Any]:
    return {
        "io.modelcontextprotocol/protocolVersion": PROTOCOL_VERSION,
        "io.modelcontextprotocol/clientCapabilities": {},
        "io.modelcontextprotocol/clientInfo": {"name": "aiplane", "version": version("aiplane")},
    }


def _require_complete(status: int, result: dict[str, Any]) -> None:
    kind = result.get("resultType", "complete")
    if kind == "input_required":
        raise UpstreamError(status, "mcp input_required not supported")
    if kind != "complete":
        raise jsonrpc.invalid(status)


class McpExecutor:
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
        check_manifest(manifest)
        validate_args(op, args)
        tool = op.binding_config["tool"]
        status, raw = await jsonrpc.call(
            client, guard, str(manifest.base_url), "tools/call",
            {"name": tool, "arguments": args, "_meta": _meta()},
            headers=_headers("tools/call", token, tool), timeout_s=op.timeout_s, max_bytes=op.max_response_bytes,
        )
        if raw is None:
            return jsonrpc.over_cap(manifest.name, op)
        _require_complete(status, raw)
        if raw.get("isError"):
            raise UpstreamError(status, "mcp tool error")
        content = raw.get("content", [])
        if not isinstance(content, list):
            raise jsonrpc.invalid(status)
        result = OperationResult(connector=manifest.name, operation=op.name, raw=raw)
        for item in content:
            _map(result, item)
        return result


def _map(result: OperationResult, item: Any) -> None:
    """Images, audio, blobs and unknown content types are dropped."""
    if not isinstance(item, dict):
        return
    kind = item.get("type")
    if kind == "resource_link":
        uri, name, media, size = (item.get(k) for k in ("uri", "name", "mimeType", "size"))
        if isinstance(uri, str) and uri:
            result.files.append(FileRef(
                item_id=uri, name=name if isinstance(name, str) else "",
                media_type=media if isinstance(media, str) else None,
                size=size if type(size) is int else None,
                web_url=uri if uri.startswith("https://") else None,
            ))
        return
    source = item.get("resource") if kind == "resource" else item if kind == "text" else None
    text = source.get("text") if isinstance(source, dict) else None
    if isinstance(text, str) and text:
        i = len(result.passages)
        result.passages.append(Passage(
            chunk_id=f"{result.connector}:{result.operation}:{i}", text=text, score=round(1.0 / (1 + i), 6),
            citation=Citation(doc_id=f"{result.operation}:{i}", external_source=result.connector),
        ))


# ---------------------------------------------------------------- authoring commands

async def _list_tools(
    url: str, token: str | None, transport: httpx.AsyncBaseTransport | None, resolver: Resolver | None
) -> list[dict[str, Any]]:
    guard = EgressGuard([urlsplit(url).hostname or ""], resolver)
    headers = _headers("tools/list", token)
    tools: list[dict[str, Any]] = []
    cursor: str | None = None
    async with guarded_client(guard, transport) as client:
        for _ in range(_MAX_PAGES):
            params: dict[str, Any] = {"_meta": _meta()}
            if cursor is not None:
                params["cursor"] = cursor
            status, result = await jsonrpc.call(
                client, guard, url, "tools/list", params,
                headers=headers, timeout_s=_PAGE_TIMEOUT_S, max_bytes=_PAGE_BYTES,
            )
            if result is None:
                raise ResponseTooLarge(f"tools/list page exceeds {_PAGE_BYTES} bytes")
            _require_complete(status, result)
            page, cursor = result.get("tools"), result.get("nextCursor")
            if not isinstance(page, list) or not all(isinstance(t, dict) and isinstance(t.get("name"), str) for t in page):
                raise jsonrpc.invalid(status)
            if not isinstance(cursor, str | None):
                raise jsonrpc.invalid(status)
            tools += page
            if cursor is None:
                return tools
    raise ConnectorError(f"tools/list has more than {_MAX_PAGES} pages")


def _operation(tool: dict[str, Any]) -> dict[str, Any]:
    name = re.sub(r"(?<=[a-z0-9])(?=[A-Z])", "_", tool["name"]).lower()
    name = re.sub(r"[^a-z0-9]+", "_", name).strip("_")
    if not name[:1].isalpha():
        name = f"tool_{name}"
    schema = tool.get("inputSchema")
    return {
        "name": name,
        "kind": "action",  # annotations are untrusted hints; a reviewer downgrades deliberately
        "description": tool.get("description", ""),
        "input_schema": {**(copy.deepcopy(schema) if isinstance(schema, dict) else {}), "additionalProperties": False},
        "binding_config": {"tool": tool["name"], "definition": tool},
    }


def _canonical(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def _drifted(manifest: ConnectorManifest, tools: list[dict[str, Any]]) -> list[str]:
    """Pinned tools that are missing, differ or are listed twice. Extra server tools are not drift."""
    live: dict[str, list[dict[str, Any]]] = {}
    for t in tools:
        live.setdefault(t["name"], []).append(t)
    return [
        op.binding_config["tool"] for op in manifest.operations
        if _canonical(live.get(op.binding_config["tool"])) != _canonical([op.binding_config["definition"]])
    ]


async def sweep(
    registry: ManifestRegistry, store: ApprovalStore, secrets: SecretStore, *,
    resolver: Resolver | None = None, transport: httpx.AsyncBaseTransport | None = None,
) -> None:
    """Block the approval of every approved MCP manifest whose server has drifted from it."""
    for (name, version_), (fingerprint, _) in (await store.load()).items():
        manifest = registry.registered(name, version_)
        if manifest is None or manifest_fingerprint(manifest) != fingerprint:
            log.warning("mcp check skipped: %s %s is approved but this worker does not hold that manifest", name, version_)
            continue
        if manifest.binding != "mcp":
            continue
        try:
            check_manifest(manifest)
            async with asyncio.timeout(CHECK_TIMEOUT_S):
                token = await secrets.get(f"mcp-check/{name}/bearer")
                tools = await _list_tools(str(manifest.base_url), token, transport, resolver)
            if drifted := _drifted(manifest, tools):
                if await store.block(name, version_, fingerprint):
                    telemetry.audit(
                        "connector.blocked", tenant_id=PLATFORM_TENANT, target={"connector_id": name},
                        outcome="denied", reason="tools_drifted",
                        attributes={"version": version_, "drifted_tools": len(drifted)},
                    )
                await registry.load_approvals(store)
                log.warning("blocked mcp manifest %s %s: tools drifted: %s", name, version_, ", ".join(drifted))
        except Exception as exc:  # noqa: BLE001 - one manifest must not end the sweep; no text, it may echo the peer
            log.warning(
                "checking mcp manifest %s %s failed: %s (status %s)",
                name, version_, type(exc).__name__, getattr(exc, "status", None),
            )


def main(
    argv: Sequence[str] | None = None, *, transport: httpx.AsyncBaseTransport | None = None,
    resolver: Resolver | None = None,
) -> int:
    """Exit 0 on success, 1 when `check` finds drift, 2 on any failure."""
    parser = argparse.ArgumentParser(prog="python -m aiplane.connectors.bindings.mcp")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("pin", help="print manifest operations for a server's tools").add_argument("url")
    commands.add_parser("check", help="compare pinned definitions with the live ones").add_argument("manifest")
    args = parser.parse_args(argv)
    token = os.environ.get("AIPLANE_MCP_BEARER_TOKEN")
    try:
        if args.command == "pin":
            tools = asyncio.run(_list_tools(args.url, token, transport, resolver))
            operations = [_operation(t) for t in tools]
            names = [o["name"] for o in operations]
            if clashes := sorted({n for n in names if names.count(n) > 1}):
                raise ConnectorError(f"tools map to the same operation name: {', '.join(clashes)}")
            # ascii-escaped output, so invisible characters in remote text show up in review
            print(yaml.safe_dump({"operations": operations}, sort_keys=False), end="")
            return 0
        manifest = load_manifest(args.manifest)
        check_manifest(manifest)
        live = asyncio.run(_list_tools(str(manifest.base_url), token, transport, resolver))
    except (ConnectorError, ValueError, OSError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    drifted = _drifted(manifest, live)
    for name in drifted:
        print(name)
    return 1 if drifted else 0


if __name__ == "__main__":
    sys.exit(main())
