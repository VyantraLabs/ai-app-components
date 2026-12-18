"""Test doubles for the source tests: a scripted connector harness and fixtures builders."""
from __future__ import annotations

import io
import zipfile

from aiplane.connectors.contracts import (
    AccessEntry,
    AuthorizationRequired,
    Connection,
    ConnectorDenied,
    FileRef,
    OperationResult,
)
from aiplane.core.models import Identity

PAGE = 2


def md(text: str) -> bytes:
    return f"# Notes\n\n{text}\n".encode()


class FakeHarness:
    """Implements ConnectorHarness over a tiny in-memory drive per connector.

    `tree[connector]` maps a folder item id to its child ids; `files[connector]` maps item id to
    FileRef; `content` and `perms` hold bytes and grants. `denied_users` raise ConnectorDenied,
    `fail_ops` raise the given exception for an operation, `delta_script` returns scripted
    OperationResults for `delta`.
    """

    def __init__(self) -> None:
        self.calls: list[tuple[str, str, dict]] = []
        self.links: dict[str, FileRef] = {}
        self.files: dict[str, dict[str, FileRef]] = {"m365": {}, "google_workspace": {}}
        self.tree: dict[str, dict[str, list[str]]] = {"m365": {}, "google_workspace": {}}
        self.content: dict[str, bytes] = {}
        self.perms: dict[str, list[AccessEntry]] = {}
        self.denied_users: set[str] = set()
        self.fail_ops: dict[str, Exception] = {}
        self.fail_items: dict[str, Exception] = {}
        self.delta_script: list[OperationResult] = []
        self.conns = [
            Connection(connection_id="c-m365", tenant_id="t1", connector="m365", version="1"),
            Connection(connection_id="c-goog", tenant_id="t1", connector="google_workspace", version="1"),
        ]

    # -- world building
    def add(self, connector: str, item_id: str, name: str, data: bytes | None = None, *,
            parent: str | None = None, folder: bool = False, etag: str | None = None,
            perms: list[AccessEntry] | None = None) -> FileRef:
        ref = FileRef(
            item_id=item_id, name=name, is_folder=folder, parent_id=parent,
            drive_id="d1" if connector == "m365" else None, etag=etag or f"e-{item_id}-1",
            web_url=f"https://example.invalid/{item_id}", media_type="text/markdown",
        )
        self.files[connector][item_id] = ref
        if parent:
            self.tree[connector].setdefault(parent, []).append(item_id)
        if data is not None:
            self.content[item_id] = data
        self.perms[item_id] = perms if perms is not None else []
        return ref

    def link(self, url: str, ref: FileRef) -> None:
        self.links[url] = ref

    def update(self, item_id: str, data: bytes, etag: str) -> None:
        self.content[item_id] = data
        for files in self.files.values():
            if item_id in files:
                files[item_id] = files[item_id].model_copy(update={"etag": etag})

    def remove(self, connector: str, item_id: str) -> None:
        ref = self.files[connector].pop(item_id)
        if ref.parent_id:
            self.tree[connector][ref.parent_id].remove(item_id)

    def op_count(self, op: str) -> int:
        return sum(1 for _, o, _ in self.calls if o == op)

    # -- protocol
    async def connections(self, identity: Identity) -> list[Connection]:
        return [c for c in self.conns if c.tenant_id == identity.tenant_id]

    async def invoke(self, identity, connection_id, operation, args, *, user_token=None,
                     confirmation=None, persona_allowed=None) -> OperationResult:
        self.calls.append((connection_id, operation, dict(args)))
        connector = next(c.connector for c in self.conns if c.connection_id == connection_id)
        if identity.user_id in self.denied_users:
            raise ConnectorDenied("denied")
        if user_token == "needs-auth":
            raise AuthorizationRequired("https://auth.invalid/start")
        if operation in self.fail_ops:
            raise self.fail_ops[operation]
        res = OperationResult(connector=connector, operation=operation)
        item_id = args.get("item_id")
        if item_id in self.fail_items and operation in ("download", "permissions"):
            raise self.fail_items[item_id]
        if operation == "resolve_link":
            res.files = [self.links[args["url"]]]
        elif operation == "list_children":
            kids = self.tree[connector].get(item_id, [])
            start = int(args.get("cursor") or 0)
            res.files = [self.files[connector][k] for k in kids[start:start + PAGE]]
            res.next_cursor = str(start + PAGE) if start + PAGE < len(kids) else None
        elif operation == "download":
            res.content = self.content[item_id]
            res.content_type = "text/markdown"
            res.files = [self.files[connector][item_id]]
        elif operation == "permissions":
            res.access = list(self.perms[item_id])
        elif operation == "delta":
            res = self.delta_script.pop(0) if self.delta_script else OperationResult(
                connector=connector, operation=operation, next_cursor="cur-next")
        return res


def ooxml(kind: str, extra: dict[str, bytes] | None = None, compress: int = zipfile.ZIP_DEFLATED) -> bytes:
    top = {"pptx": "ppt/presentation.xml", "docx": "word/document.xml", "xlsx": "xl/workbook.xml"}[kind]
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w", compress) as z:
        z.writestr("[Content_Types].xml", "<Types/>")
        z.writestr(top, "<x/>")
        for name, data in (extra or {}).items():
            z.writestr(name, data)
    return out.getvalue()


OLE_MAGIC = b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1"
