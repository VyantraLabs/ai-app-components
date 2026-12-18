"""Google Workspace (Drive v3) plugin: the calls the declarative REST binding cannot express.

Plugin-handled operations: resolve_link (parsing the many Docs/Drive URL shapes), download
(native Docs/Sheets/Slides are exported to Office formats, other files use alt=media) and
the first call of delta (fetching the start page token). Everything else is delegated to
the REST executor using the operation's own binding_config.
"""
from __future__ import annotations

import re
from typing import Any
from urllib.parse import parse_qs, quote, urlsplit

from ..bindings.mapping import CURSOR_DONE, file_ref
from ..bindings.plugin import ConnectorPlugin, PluginContext
from ..contracts import OperationResult, OperationSpec
from ..errors import InvalidArguments

FILE_FIELDS = "id,name,mimeType,size,webViewLink,md5Checksum,version,modifiedTime,parents"
FILE_SPEC = {
    "item_id": "id", "name": "name", "media_type": "mimeType", "size": "size", "web_url": "webViewLink",
    "etag": "md5Checksum|version", "modified_at": "modifiedTime",
    "is_folder": "eq:mimeType=application/vnd.google-apps.folder", "parent_id": "parents[0]",
}
EXPORTS = {
    "application/vnd.google-apps.document": (
        "application/vnd.openxmlformats-officedocument.wordprocessingml.document", ".docx"),
    "application/vnd.google-apps.spreadsheet": (
        "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet", ".xlsx"),
    "application/vnd.google-apps.presentation": (
        "application/vnd.openxmlformats-officedocument.presentationml.presentation", ".pptx"),
}
_ID = r"[A-Za-z0-9_-]{10,}"
_PATHS = (
    re.compile(rf"^/(?:document|spreadsheets|presentation|forms|drawings)/(?:u/\d+/)?d/(?P<id>{_ID})"),
    re.compile(rf"^/file/(?:u/\d+/)?d/(?P<id>{_ID})"),
    re.compile(rf"^/(?:drive/)?(?:u/\d+/)?folders/(?P<id>{_ID})"),
)
_HOSTS = {"docs.google.com", "drive.google.com"}


def parse_drive_url(url: str) -> str:
    """Extract the file or folder id from a docs.google.com or drive.google.com URL."""
    parts = urlsplit(url)
    if parts.scheme != "https" or (parts.hostname or "") not in _HOSTS or parts.username or parts.password:
        raise InvalidArguments("url is not a Google Docs or Drive link")
    for pattern in _PATHS:
        m = pattern.match(parts.path)
        if m:
            return m.group("id")
    ids = parse_qs(parts.query).get("id", [])
    if ids and re.fullmatch(_ID, ids[0]) and parts.path in ("/open", "/uc"):
        return ids[0]
    raise InvalidArguments("no file id found in the url")


class GoogleWorkspacePlugin(ConnectorPlugin):
    async def execute(self, op: OperationSpec, args: dict[str, Any], ctx: PluginContext) -> OperationResult:
        handler = op.binding_config.get("handler")
        if handler is None:
            return await ctx.run_rest(op, args)
        return await getattr(self, f"_{handler}")(op, args, ctx)

    async def _resolve_link(self, op: OperationSpec, args: dict[str, Any], ctx: PluginContext) -> OperationResult:
        return await ctx.run_rest(op, args, item_id=parse_drive_url(args["url"]))

    async def _download(self, op: OperationSpec, args: dict[str, Any], ctx: PluginContext) -> OperationResult:
        file_id = quote(args["item_id"], safe="")
        meta = await ctx.request(
            "GET", f"{ctx.base_url}/files/{file_id}",
            params={"fields": FILE_FIELDS, "supportsAllDrives": "true"},
        )
        ctx.require_size(meta)
        info = meta.json()
        ref = file_ref(info, FILE_SPEC)
        mime = info.get("mimeType", "")
        if mime in EXPORTS:
            export_mime, ext = EXPORTS[mime]
            body = await ctx.request("GET", f"{ctx.base_url}/files/{file_id}/export", params={"mimeType": export_mime})
            content_type = export_mime
            if ref:
                ref = ref.model_copy(update={
                    "media_type": export_mime, "size": None,
                    "name": ref.name if ref.name.lower().endswith(ext) else ref.name + ext,
                })
        elif mime.startswith("application/vnd.google-apps."):
            raise InvalidArguments("this Google file type cannot be downloaded")
        else:
            body = await ctx.request(
                "GET", f"{ctx.base_url}/files/{file_id}", params={"alt": "media", "supportsAllDrives": "true"}
            )
            content_type = body.content_type or mime or None
        ctx.require_size(body)
        return OperationResult(
            connector=ctx.connector, operation=op.name, content=body.body, content_type=content_type,
            files=[ref] if ref else [],
        )

    async def _delta(self, op: OperationSpec, args: dict[str, Any], ctx: PluginContext) -> OperationResult:
        if args.get("cursor"):
            return await ctx.run_rest(op, args)
        resp = await ctx.request(
            "GET", f"{ctx.base_url}/changes/startPageToken", params={"supportsAllDrives": "true"}
        )
        token = resp.json().get("startPageToken")
        if not token:
            raise InvalidArguments("no start page token returned")
        return OperationResult(
            connector=ctx.connector, operation=op.name, next_cursor=CURSOR_DONE + str(token)
        )
