"""A2A binding: client for protocol 1.0 over JSON-RPC, blocking SendMessage only.

Why: the manifest holds everything the model sees and everything that is sent. The agent card is
not fetched: the author copies the JSONRPC 1.0 interface url (and tenant, if any) into the manifest.
"""
from __future__ import annotations

from typing import Any
from uuid import uuid4

import httpx

from ...core.models import Citation, Passage
from ..contracts import Connection, ConnectorManifest, OperationResult, OperationSpec
from ..egress import EgressGuard
from ..errors import UpstreamError
from . import jsonrpc
from .base import BindingConfigError, validate_args

PROTOCOL_VERSION = "1.0"
_ARGS = {"query", "context_id", "task_id"}
_MAX_ID = 256


def check_manifest(manifest: ConnectorManifest) -> None:
    if not manifest.base_url:
        raise BindingConfigError("binding 'a2a' needs base_url")
    for op in manifest.operations:
        cfg, schema = op.binding_config, op.input_schema
        tenant, props, required = cfg.get("tenant"), schema.get("properties"), schema.get("required")
        if set(cfg) - {"tenant"} or ("tenant" in cfg and not (isinstance(tenant, str) and tenant)):
            problem = "binding_config may only hold a tenant string"
        elif not isinstance(props, dict) or set(props) - _ARGS or any(not isinstance(p, dict) or p.get("type") != "string" for p in props.values()):
            problem = "input_schema properties may only be the strings query, context_id and task_id"
        elif "query" not in props or not isinstance(required, list) or "query" not in required:
            problem = "input_schema needs a required query property"
        elif schema.get("additionalProperties") is not False:
            problem = "input_schema needs root additionalProperties: false"
        else:
            continue
        raise BindingConfigError(f"a2a operation {op.name!r}: {problem}")


class A2aExecutor:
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
        message = {"messageId": uuid4().hex, "role": "ROLE_USER", "parts": [{"text": args["query"]}]}
        for arg, field in (("task_id", "taskId"), ("context_id", "contextId")):
            if arg in args:
                message[field] = args[arg]
        params = {
            "message": message,
            "configuration": {"acceptedOutputModes": ["text/plain", "application/json"], "returnImmediately": False},
            **op.binding_config,  # nothing but the optional tenant
        }
        headers = {"Accept": "application/json", "Content-Type": "application/json", "A2A-Version": PROTOCOL_VERSION}
        if token:
            headers["Authorization"] = f"Bearer {token}"
        status, raw = await jsonrpc.call(
            client, guard, str(manifest.base_url), "SendMessage", params,
            headers=headers, timeout_s=op.timeout_s, max_bytes=op.max_response_bytes,
        )
        if raw is None:
            return jsonrpc.over_cap(manifest.name, op)
        return _result(manifest.name, op, status, raw)


def _result(connector: str, op: OperationSpec, status: int, raw: dict[str, Any]) -> OperationResult:
    kind = "task" if "task" in raw else "message"
    body = raw.get(kind)
    ref = body.get("id" if kind == "task" else "messageId") if isinstance(body, dict) else None
    if ("task" in raw) == ("message" in raw) or not isinstance(ref, str) or not 0 < len(ref) <= _MAX_ID:
        raise UpstreamError(status, "invalid a2a result")
    result = OperationResult(connector=connector, operation=op.name, raw=raw)
    texts = _texts(body) if kind == "message" else []
    if kind == "task":
        task_status = body.get("status")
        task_status = task_status if isinstance(task_status, dict) else {}
        match task_status.get("state"):
            case "TASK_STATE_COMPLETED":
                artifacts = body.get("artifacts")
                artifacts = artifacts if isinstance(artifacts, list) else []
                texts = [t for a in artifacts for t in _texts(a)] or _texts(task_status.get("message"))
            case "TASK_STATE_INPUT_REQUIRED" | "TASK_STATE_AUTH_REQUIRED" as state:
                # a search caller only gets passages, so a question would pass for an answer
                if op.kind == "search":
                    raise UpstreamError(status, f"a2a task {state.removeprefix('TASK_STATE_').lower()}")
                texts = _texts(task_status.get("message"))
                result.next_cursor = ref
            case "TASK_STATE_FAILED":
                raise UpstreamError(status, "a2a task failed")
            case "TASK_STATE_CANCELED":
                raise UpstreamError(status, "a2a task canceled")
            case "TASK_STATE_REJECTED":
                raise UpstreamError(status, "a2a task rejected")
            case _:
                raise UpstreamError(status, "a2a task not finished")
    result.passages = [
        Passage(
            chunk_id=f"{connector}:{ref}:{i}", text=text, score=round(1.0 / (1 + i), 6),
            citation=Citation(doc_id=ref, external_source=connector),
        )
        for i, text in enumerate(texts)
    ]
    return result


def _texts(holder: Any) -> list[str]:
    """Text parts of a message or artifact; data and file parts stay in raw only."""
    parts = holder.get("parts") if isinstance(holder, dict) else None
    if not isinstance(parts, list):
        return []
    return [p["text"] for p in parts if isinstance(p, dict) and isinstance(p.get("text"), str) and p["text"]]
