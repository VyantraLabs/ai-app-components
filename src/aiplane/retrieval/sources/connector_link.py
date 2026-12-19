"""Adapter for share links (SharePoint, OneDrive, Google Drive) served by connectors.

The link's host picks the connector; the connection named in the source must belong to that
connector, so a SharePoint link can never be sent through a Google connection or the reverse.
Host matching works on the parsed hostname with exact-suffix rules (never substring tests),
and only https is accepted. All calls carry the caller's identity and token, so the connector
enforces what that user may open.
"""
from __future__ import annotations

import fnmatch
from collections.abc import Callable
from typing import Any
from urllib.parse import urlsplit

from aiplane.connectors.contracts import (
    ConnectorError,
    ConnectorHarness,
    FileRef,
    OperationResult,
)
from aiplane.core.models import DocumentBlob, Identity

from .models import (
    DEFAULT_MAX_ITEMS,
    AccessInfo,
    ChangeSet,
    SourceItem,
    SourceRef,
    doc_id_for,
)

M365 = "m365"
GOOGLE = "google_workspace"

# (host, allow subdomains). "sharepoint.com" with subdomains means *.sharepoint.com only.
_ROUTES: list[tuple[str, bool, str]] = [
    ("sharepoint.com", True, M365),
    ("onedrive.live.com", False, M365),
    ("1drv.ms", False, M365),
    ("docs.google.com", False, GOOGLE),
    ("drive.google.com", False, GOOGLE),
]


def link_host(url: str) -> str:
    """The validated hostname of an https link, or ValueError."""
    parts = urlsplit(url.strip())
    if parts.scheme != "https":
        raise ValueError("only https links are accepted")
    if parts.username or parts.password:
        raise ValueError("links with credentials are not accepted")
    try:
        port = parts.port
    except ValueError:
        raise ValueError("invalid port") from None
    host = (parts.hostname or "").rstrip(".")
    if not host or not host.isascii() or port not in (None, 443):
        raise ValueError("unsupported link host")
    return host


def default_router(url: str) -> str | None:
    """Connector name for a link, or None when the host is not a known one."""
    try:
        host = link_host(url)
    except ValueError:
        return None
    for suffix, subdomains, connector in _ROUTES:
        if (subdomains and host.endswith("." + suffix)) or (not subdomains and host == suffix):
            return connector
    return None


def item_key_for(file: FileRef) -> str:
    return f"{file.drive_id}:{file.item_id}" if file.drive_id else file.item_id


class ConnectorLinkAdapter:
    def __init__(
        self,
        harness: ConnectorHarness,
        connector_for_url: Callable[[str], str | None] = default_router,
    ):
        self._harness = harness
        self._route = connector_for_url

    # ------------------------------------------------------------ helpers

    async def _connector(self, ref: SourceRef, identity: Identity) -> str:
        if not ref.connection_id:
            raise ValueError("a link source needs a connection_id")
        try:
            link_host(ref.uri)
        except ValueError as e:
            raise ValueError(f"invalid link: {e}") from None
        connector = self._route(ref.uri)
        if connector is None:
            raise ValueError("link host is not supported by any connector")
        for c in await self._harness.connections(identity):
            if c.connection_id == ref.connection_id:
                if c.connector != connector:
                    raise ValueError("connection does not belong to the connector this link needs")
                return connector
        raise ValueError("unknown connection")

    async def _invoke(
        self, ref: SourceRef, identity: Identity, user_token: str | None, op: str, args: dict[str, Any]
    ) -> OperationResult:
        assert ref.connection_id
        return await self._harness.invoke(identity, ref.connection_id, op, args, user_token=user_token)

    @staticmethod
    def _args(connector: str, file: FileRef | None = None, *, item_id: str | None = None,
              drive_id: str | None = None, cursor: str | None = None) -> dict[str, Any]:
        args: dict[str, Any] = {}
        if connector == M365:
            args["drive_id"] = drive_id if file is None else file.drive_id
        if item_id is not None or file is not None:
            args["item_id"] = item_id if file is None else file.item_id
        if cursor:
            args["cursor"] = cursor
        return args

    def _to_item(self, f: FileRef) -> SourceItem:
        return SourceItem(
            source_id="", item_key=item_key_for(f), name=f.name, media_type=f.media_type,
            size=f.size, etag=f.etag, web_url=f.web_url, file=f,
        )

    @staticmethod
    def _wanted(ref: SourceRef, name: str) -> bool:
        globs = [g.lower() for g in ref.options.get("include_globs", [])]
        return not globs or any(fnmatch.fnmatchcase(name.lower(), g) for g in globs)

    # ------------------------------------------------------------ SourceAdapter

    async def resolve(self, ref: SourceRef, identity: Identity, user_token: str | None = None) -> list[SourceItem]:
        connector = await self._connector(ref, identity)
        recursive = bool(ref.options.get("recursive", True))
        limit = int(ref.options.get("max_items", DEFAULT_MAX_ITEMS))
        root = await self._invoke(ref, identity, user_token, "resolve_link", {"url": ref.uri})
        items: dict[str, SourceItem] = {}
        seen_folders: set[str] = set()

        async def walk(folder: FileRef) -> None:
            key = item_key_for(folder)
            if key in seen_folders:
                return
            seen_folders.add(key)
            cursor: str | None = None
            seen_cursors: set[str] = set()
            while len(items) < limit:
                page = await self._invoke(
                    ref, identity, user_token, "list_children", self._args(connector, folder, cursor=cursor)
                )
                for child in page.files:
                    if len(items) >= limit:
                        return
                    if child.is_folder:
                        if recursive:
                            await walk(child)
                    else:
                        add(child)
                cursor = page.next_cursor
                if not cursor or cursor in seen_cursors:
                    return
                seen_cursors.add(cursor)

        def add(f: FileRef) -> None:
            if len(items) < limit and self._wanted(ref, f.name):
                items.setdefault(item_key_for(f), self._to_item(f))

        for f in root.files:
            if len(items) >= limit:
                break
            if f.is_folder:
                await walk(f)
            else:
                add(f)
        return list(items.values())

    async def fetch(
        self, item: SourceItem, ref: SourceRef, identity: Identity, user_token: str | None = None
    ) -> DocumentBlob:
        connector = await self._connector(ref, identity)
        f = item.file
        if f is None:
            raise ConnectorError("item has no file reference")
        result = await self._invoke(ref, identity, user_token, "download", self._args(connector, f))
        if result.content is None:
            raise ConnectorError("download returned no content")
        got = result.files[0] if result.files else None
        etag = (got.etag if got and got.etag else None) or item.etag
        return DocumentBlob(
            tenant_id=identity.tenant_id,
            doc_id=doc_id_for(identity.tenant_id, item.source_id, item.item_key),
            filename=(got.name if got else item.name),
            media_type=result.content_type or (got.media_type if got else None) or item.media_type
            or "application/octet-stream",
            data=result.content,
            metadata={
                "source_id": item.source_id, "item_key": item.item_key,
                "web_url": (got.web_url if got and got.web_url else item.web_url), "etag": etag,
            },
        )

    async def access(
        self, item: SourceItem, ref: SourceRef, identity: Identity, user_token: str | None = None
    ) -> AccessInfo:
        connector = await self._connector(ref, identity)
        if item.file is None:
            raise ConnectorError("item has no file reference")
        result = await self._invoke(ref, identity, user_token, "permissions", self._args(connector, item.file))
        return AccessInfo(entries=list(result.access), provider=result.connector)

    async def changes(
        self, ref: SourceRef, cursor: str | None, identity: Identity, user_token: str | None = None
    ) -> ChangeSet:
        connector = await self._connector(ref, identity)
        known = set(ref.options.get("known_item_keys", []))
        args: dict[str, Any] = {}
        if connector == M365:
            root = await self._invoke(ref, identity, user_token, "resolve_link", {"url": ref.uri})
            top = root.files[0] if root.files else None
            if top is None or not top.is_folder:
                raise NotImplementedError("delta needs a folder link")
            args = self._args(connector, top, cursor=cursor)
        elif cursor:
            args["cursor"] = cursor
        result = await self._invoke(ref, identity, user_token, "delta", args)
        files, deleted_ids = list(result.files), list(result.deleted_ids)
        # The connectors mark an unfinished round with a "more:" cursor. Read every page of the
        # round so the stored cursor is always a completed watermark, never a mid-round page.
        pages = 1
        while (result.next_cursor or "").startswith("more:") and pages < 200:
            args = {**args, "cursor": result.next_cursor}
            result = await self._invoke(ref, identity, user_token, "delta", args)
            files.extend(result.files)
            deleted_ids.extend(result.deleted_ids)
            pages += 1
        changed = []
        for f in files:
            if f.is_folder or not self._wanted(ref, f.name):
                continue
            if connector == GOOGLE and item_key_for(f) not in known:
                continue  # Google's feed is account-wide: only follow files this source has seen
            changed.append(self._to_item(f))
        deleted = []
        for did in deleted_ids:
            deleted.extend(k for k in known if k == did or k.endswith(":" + did))
        return ChangeSet(changed=changed, deleted_keys=list(dict.fromkeys(deleted)), cursor=result.next_cursor)
