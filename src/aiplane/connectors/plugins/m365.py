"""Microsoft 365 (Graph) plugin: the calls the declarative REST binding cannot express.

Plugin-handled operations: resolve_link (sharing-URL encoding), download (metadata plus a
redirect to a pre-authenticated URL, no bearer token sent there) and permissions (mapping
of Graph's several grant shapes). Everything else is delegated to the REST executor using
the operation's own binding_config.
"""
from __future__ import annotations

import base64
from typing import Any
from urllib.parse import quote, urlsplit

from ..bindings.mapping import file_ref
from ..bindings.plugin import ConnectorPlugin, PluginContext
from ..contracts import AccessEntry, OperationResult, OperationSpec
from ..errors import InvalidArguments

FILE_SPEC = {
    "item_id": "id", "name": "name", "media_type": "file.mimeType", "size": "size", "web_url": "webUrl",
    "etag": "eTag", "modified_at": "lastModifiedDateTime", "is_folder": "?folder",
    "parent_id": "parentReference.id", "drive_id": "parentReference.driveId",
}
_LINK_SCOPES = {"anonymous": "anyone", "organization": "domain"}
_LINK_TYPES = {"view": "read", "edit": "write", "embed": "read"}


def encode_share_url(url: str) -> str:
    """Graph shares API id: 'u!' + base64url(url) without padding."""
    parts = urlsplit(url)
    if parts.scheme not in ("https", "http") or not parts.hostname or parts.username or len(url) > 2048:
        raise InvalidArguments("url is not a usable sharing link")
    return "u!" + base64.urlsafe_b64encode(url.encode()).decode().rstrip("=")


def map_permissions(perms: list[dict[str, Any]], settings: dict[str, Any]) -> list[AccessEntry]:
    out: list[AccessEntry] = []
    seen: set[tuple[str, str, str]] = set()

    def add(ptype: str, pid: Any, role: str) -> None:
        if pid and (ptype, str(pid), role) not in seen:
            seen.add((ptype, str(pid), role))
            out.append(AccessEntry(principal_type=ptype, principal_id=str(pid), role=role))  # type: ignore[arg-type]

    def identities(entity: dict[str, Any], role: str) -> None:
        user = entity.get("user") or entity.get("siteUser")
        group = entity.get("group") or entity.get("siteGroup")
        if user:
            add("user", user.get("id") or user.get("email"), role)
        if group:
            add("group", group.get("id") or group.get("email"), role)

    for perm in perms:
        link = perm.get("link") or {}
        roles = perm.get("roles") or []
        role = roles[0] if roles else _LINK_TYPES.get(link.get("type", ""), "read")
        if link:
            scope = link.get("scope")
            if scope == "anonymous":
                add("anyone", "anyone", role)
            elif scope == "organization":
                tenant = settings.get("entra_tenant")
                # On a multi-tenant connection the domain setting does not say whose organisation the link means.
                shared = str(tenant).lower() in ("common", "organizations", "consumers")
                add("domain", (not shared and settings.get("domain")) or tenant or "organization", role)
            for entity in perm.get("grantedToIdentitiesV2") or []:
                identities(entity, role)
            continue
        if perm.get("grantedToV2"):
            identities(perm["grantedToV2"], role)
        for entity in perm.get("grantedToIdentitiesV2") or []:
            identities(entity, role)
    return out


class M365Plugin(ConnectorPlugin):
    async def execute(self, op: OperationSpec, args: dict[str, Any], ctx: PluginContext) -> OperationResult:
        handler = op.binding_config.get("handler")
        if handler is None:
            return await ctx.run_rest(op, args)
        return await getattr(self, f"_{handler}")(op, args, ctx)

    async def _resolve_link(self, op: OperationSpec, args: dict[str, Any], ctx: PluginContext) -> OperationResult:
        return await ctx.run_rest(op, args, share_id=encode_share_url(args["url"]))

    async def _download(self, op: OperationSpec, args: dict[str, Any], ctx: PluginContext) -> OperationResult:
        for value in (args["drive_id"], args["item_id"]):
            if ".." in value or any(ord(c) < 32 for c in value):
                raise InvalidArguments("identifier is not usable in a path")
        base = f"{ctx.base_url}/drives/{quote(args['drive_id'], safe='')}/items/{quote(args['item_id'], safe='')}"
        meta = await ctx.request("GET", base, headers={"Accept": "application/json"})
        ctx.require_size(meta)
        ref = file_ref(meta.json(), FILE_SPEC)
        # /content answers 302 to a pre-authenticated URL; the guard drops Authorization on that hop.
        resp = await ctx.request("GET", f"{base}/content")
        ctx.require_size(resp)
        return OperationResult(
            connector=ctx.connector, operation=op.name, content=resp.body,
            content_type=resp.content_type, files=[ref] if ref else [],
        )

    async def _permissions(self, op: OperationSpec, args: dict[str, Any], ctx: PluginContext) -> OperationResult:
        raw = await ctx.run_rest(op, args)
        perms = (raw.raw or {}).get("value", [])
        result = OperationResult(connector=raw.connector, operation=op.name, truncated=raw.truncated)
        result.access = map_permissions(perms, ctx.settings)
        return result
