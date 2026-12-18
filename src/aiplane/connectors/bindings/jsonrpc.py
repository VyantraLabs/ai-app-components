"""One JSON-RPC 2.0 request over the guarded HTTP client, shared by the remote protocol bindings.

Why: the peer is untrusted. The reply (plain JSON or an event stream) is read under a byte cap,
redirects are refused, and errors carry the numeric code only, never the peer's text.
"""
from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from typing import Any

import httpx

from ..contracts import OperationResult, OperationSpec
from ..egress import EgressGuard, read_capped, request_following
from ..errors import ConnectorTimeout, ResponseTooLarge, UpstreamError

_ID = 1  # one request per HTTP exchange


class _OverCap(Exception):
    pass


def invalid(status: int) -> UpstreamError:
    return UpstreamError(status, "invalid jsonrpc response")


def over_cap(connector: str, op: OperationSpec) -> OperationResult:
    """What an operation yields when `call` reports an over-size reply."""
    if op.kind in ("search", "list"):
        return OperationResult(connector=connector, operation=op.name, truncated=True)
    raise ResponseTooLarge(f"{connector}.{op.name} response exceeds {op.max_response_bytes} bytes")


async def call(
    client: httpx.AsyncClient, guard: EgressGuard, url: str, method: str, params: dict[str, Any], *,
    headers: dict[str, str], timeout_s: float, max_bytes: int,
) -> tuple[int, dict[str, Any] | None]:
    """Return (HTTP status, result object). The result is None when the reply passes max_bytes."""
    body = {"jsonrpc": "2.0", "id": _ID, "method": method, "params": params}
    try:
        async with asyncio.timeout(timeout_s):
            resp = await request_following(
                client, guard, "POST", url, max_redirects=0, json=body, timeout=timeout_s,
                # uncompressed, so one chunk cannot expand far past the cap before it is counted
                headers={**headers, "Accept-Encoding": "identity"},
            )
            status = resp.status_code
            media = resp.headers.get("content-type", "").partition(";")[0].strip().lower()
            if status < 400 and media == "text/event-stream":
                try:
                    message = await _from_stream(resp, max_bytes)
                except _OverCap:
                    return status, None
                finally:
                    await resp.aclose()
            else:
                data, truncated = await read_capped(resp, max_bytes)
                if truncated and status < 400:
                    return status, None
                message = _parse(data)
    except (TimeoutError, httpx.TimeoutException):
        raise ConnectorTimeout("request timed out") from None
    except httpx.HTTPError:
        raise UpstreamError(None, "network error") from None

    envelope = message if isinstance(message, dict) else {}
    error = envelope.get("error")
    code = error.get("code") if isinstance(error, dict) else None
    what = f"jsonrpc error {code}" if type(code) is int else None
    if status >= 400:
        raise UpstreamError(status, what or "upstream error")
    if not _answers(envelope):
        raise invalid(status)
    if what:
        raise UpstreamError(status, what)
    result = envelope.get("result")
    if not isinstance(result, dict):
        raise invalid(status)
    return status, result


def _answers(message: Any) -> bool:
    return (
        isinstance(message, dict) and "method" not in message and message.get("jsonrpc") == "2.0"
        and type(message.get("id")) is int and message["id"] == _ID
        and ("result" in message or "error" in message)
    )


def _parse(data: bytes | str) -> Any:
    try:
        return json.loads(data)
    except (ValueError, RecursionError):
        return None


async def _from_stream(resp: httpx.Response, max_bytes: int) -> Any:
    """The message answering our request; notifications and server requests are skipped."""
    data: list[bytes] = []
    async for line in _lines(resp, max_bytes):
        if line:
            field, _, value = line.partition(b":")
            if field == b"data":
                data.append(value.removeprefix(b" "))
            continue
        event, data = b"\n".join(data), []
        if not event:
            continue
        message = _parse(event)
        if message is None:
            return None
        if _answers(message):
            return message
    return None


async def _lines(resp: httpx.Response, max_bytes: int) -> AsyncIterator[bytes]:
    """Lines ended by CR, LF or CRLF, also when a CRLF is split across chunks."""
    size, buf, after_cr = 0, b"", False
    async for chunk in resp.aiter_bytes():
        size += len(chunk)
        if size > max_bytes:
            raise _OverCap
        if not chunk:
            continue
        if after_cr:
            chunk = chunk.removeprefix(b"\n")
        after_cr = chunk.endswith(b"\r")
        for part in (buf + chunk).splitlines(keepends=True):
            if part.endswith((b"\r", b"\n")):
                yield part.rstrip(b"\r\n")
                buf = b""
            else:
                buf = part
