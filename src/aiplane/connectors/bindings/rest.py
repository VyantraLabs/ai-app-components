"""Declarative REST binding: a manifest describes the request and the response mapping.

Why: most connector operations are one HTTP call. Keeping them as data means adding a
connector needs no code review of network logic. The executor owns the bearer token (the
manifest cannot set auth headers), validates arguments first, streams the response and
stops reading at max_response_bytes.
"""
from __future__ import annotations

import asyncio
import json
from typing import Any
from urllib.parse import urlsplit

import httpx

from ..contracts import Connection, ConnectorManifest, OperationResult, OperationSpec
from ..egress import EgressGuard, read_capped, request_following
from ..errors import ConnectorTimeout, InvalidArguments, ResponseTooLarge, UpstreamError
from ..manifests import FORBIDDEN_HEADERS
from . import mapping
from .base import validate_args

_BODY_METHODS = {"POST", "PUT", "PATCH", "DELETE"}


class RestExecutor:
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
        derived: dict[str, Any] | None = None,
    ) -> OperationResult:
        """`derived` holds trusted values computed by a plugin; they are not schema-validated."""
        validate_args(op, args)
        cfg = op.binding_config
        all_args = {**args, **(derived or {})}
        method = str(cfg.get("method", "GET")).upper()
        url = self._url(manifest, cfg, all_args)
        params = None if cfg.get("url_arg") and all_args.get(cfg["url_arg"]) else self._query(cfg, all_args)
        body = mapping.render_json(cfg["body"], all_args) if cfg.get("body") is not None and method in _BODY_METHODS else None
        headers = {"Accept": "application/json"}
        for k, v in (cfg.get("headers") or {}).items():
            if k.lower() in FORBIDDEN_HEADERS:
                raise InvalidArguments("manifest sets an auth header")
            headers[k] = str(v)
        if token:
            headers["Authorization"] = f"Bearer {token}"
        resp_cfg = cfg.get("response") or {}

        try:
            async with asyncio.timeout(op.timeout_s):
                resp = await request_following(
                    client, guard, method, url, headers=headers, params=params or None,
                    json=body, timeout=op.timeout_s,
                )
                if resp.status_code >= 400:
                    status = resp.status_code
                    await resp.aclose()
                    raise UpstreamError(status)
                content_type = resp.headers.get("content-type")
                data, truncated = await read_capped(resp, op.max_response_bytes)
        except (TimeoutError, httpx.TimeoutException):
            raise ConnectorTimeout(f"{manifest.name}.{op.name} timed out") from None
        except httpx.HTTPError:
            raise UpstreamError(None, "network error") from None

        result = OperationResult(connector=manifest.name, operation=op.name)
        if truncated:
            if op.kind in ("search", "list"):
                result.truncated = True
                return result
            raise ResponseTooLarge(f"{manifest.name}.{op.name} response exceeds {op.max_response_bytes} bytes")
        if resp_cfg.get("content"):
            result.content = data
            result.content_type = content_type
            return result
        if not data.strip():
            return result
        try:
            payload = json.loads(data)
        except ValueError:
            raise UpstreamError(resp.status_code, "response is not json") from None
        self._map(result, payload, resp_cfg, manifest.name)
        result.raw = payload if isinstance(payload, dict) else {"value": payload}
        return result

    # ------------------------------------------------------------ request building

    @staticmethod
    def _url(manifest: ConnectorManifest, cfg: dict[str, Any], args: dict[str, Any]) -> str:
        base = (manifest.base_url or "").rstrip("/")
        url_arg = cfg.get("url_arg")
        if url_arg and args.get(url_arg):
            url = mapping._bare(str(args[url_arg]))
            parts, base_parts = urlsplit(url), urlsplit(base)
            if parts.scheme != "https" or parts.hostname != base_parts.hostname or parts.username or parts.password:
                raise InvalidArguments(f"{url_arg} is not a url for this connector")
            return url
        template = cfg["path"]
        for variant in cfg.get("path_variants") or []:
            if args.get(variant["when"]) is not None:
                template = variant["path"]
                break
        return base + mapping.render_path(template, args)

    @staticmethod
    def _query(cfg: dict[str, Any], args: dict[str, Any]) -> dict[str, str]:
        out: dict[str, str] = {}
        for name, tmpl in (cfg.get("query") or {}).items():
            value = mapping.render(tmpl, args) if isinstance(tmpl, str) else mapping._stringify(tmpl)
            if value not in (None, ""):
                out[name] = value
        return out

    # ------------------------------------------------------------ response mapping

    @staticmethod
    def _map(result: OperationResult, payload: Any, cfg: dict[str, Any], connector: str) -> None:
        items = mapping.flatten_items(payload, cfg["items"]) if cfg.get("items") is not None else []
        deleted_cfg = cfg.get("deleted")
        file_spec = cfg.get("file")
        live: list[Any] = []
        for item in items:
            if deleted_cfg and mapping.value_of(item, deleted_cfg["when"]):
                did = mapping.value_of(item, deleted_cfg.get("id") or (file_spec or {}).get("item_id"))
                if did:
                    result.deleted_ids.append(str(did))
                continue
            live.append(item)
        if cfg.get("passage"):
            result.passages = mapping.passages(live, cfg["passage"], connector)
        if file_spec:
            result.files = [f for f in (mapping.file_ref(i, file_spec) for i in live) if f]
        if cfg.get("access"):
            result.access = [a for a in (mapping.access_entry(i, cfg["access"]) for i in live) if a]
        result.next_cursor = mapping.next_cursor(payload, cfg.get("next_cursor"))
