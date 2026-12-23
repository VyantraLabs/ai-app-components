"""Stub host application for dev clusters: the HTTP contract of docs/HOST-INTEGRATION.md over fixed data.

Stdlib server; python-docx and python-pptx (the `retrieval` extra) build the seeded office files on
first use. Not a real host: the tokens are public and nothing is stored.
Set STUBHOST_AUTH_HEADER to a full Authorization header value to require it on every call but /healthz.
"""
from __future__ import annotations

import io
import json
import os
import re
import zipfile
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote

# token -> Identity JSON. Two tenants, three users; principals are derived below.
TOKENS = {
    "dev-alice": {"tenant_id": "acme", "user_id": "alice", "roles": ["member", "source_admin"]},
    "dev-bob": {"tenant_id": "acme", "user_id": "bob", "roles": ["member"]},
    "dev-carol": {"tenant_id": "globex", "user_id": "carol", "roles": ["member"]},
}
GROUPS = {("acme", "alice"): ["finance", "eng"], ("acme", "bob"): ["eng"], ("globex", "carol"): ["ops"]}
# (tenant, session) -> user ids; alice and bob share a session, carol has her own.
SESSIONS = {("acme", "s-acme"): ["alice", "bob"], ("globex", "s-globex"): ["carol"]}


def principals(tenant: str, user: str) -> list[str]:
    return [f"user:{user}", *(f"group:{g}" for g in GROUPS.get((tenant, user), []))]


def _docx() -> bytes:
    import docx

    d = docx.Document()
    d.add_heading("Board Pack", level=1)
    d.add_paragraph("Revenue grew in the third quarter.")
    out = io.BytesIO()
    d.save(out)
    return out.getvalue()


def _pptx(rows: int = 0) -> bytes:
    from pptx import Presentation

    prs = Presentation()
    slide = prs.slides.add_slide(prs.slide_layouts[1])
    slide.shapes.title.text = "Roadmap"
    slide.placeholders[1].text_frame.text = "Ship the stub host"
    out = io.BytesIO()
    prs.save(out)
    data = out.getvalue()
    if not rows:
        return data
    # Hostile: a table with `rows` x 60 real cells, small on the wire and large once parsed.
    grid = "<a:tblGrid>" + '<a:gridCol w="1"/>' * 60 + "</a:tblGrid>" + f'<a:tr h="1">{"<a:tc/>" * 60}</a:tr>' * rows
    slide_xml = b"<p:sld/>"
    with zipfile.ZipFile(io.BytesIO(data)) as src:
        slide_xml = src.read("ppt/slides/slide1.xml")
    table = (
        '<p:graphicFrame xmlns:p="http://schemas.openxmlformats.org/presentationml/2006/main" '
        'xmlns:a="http://schemas.openxmlformats.org/drawingml/2006/main"><a:graphic><a:graphicData '
        'uri="http://schemas.openxmlformats.org/drawingml/2006/table"><a:tbl>' + grid + "</a:tbl></a:graphicData></a:graphic></p:graphicFrame>"
    ).encode()
    changed = re.sub(rb"</p:spTree>", table + b"</p:spTree>", slide_xml, count=1)
    out = io.BytesIO()
    with zipfile.ZipFile(io.BytesIO(data)) as src, zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as dst:
        for name in src.namelist():
            dst.writestr(name, changed if name == "ppt/slides/slide1.xml" else src.read(name))
    return out.getvalue()


_MD, _DOCX, _PPTX = "text/markdown", "application/vnd.openxmlformats-officedocument.wordprocessingml.document", "application/vnd.openxmlformats-officedocument.presentationml.presentation"
# (tenant, doc_id) -> (filename, media_type, acl_principals, content builder). An empty acl is tenant-wide.
DOCUMENTS = {
    ("acme", "notes"): ("notes.md", _MD, [], lambda: b"# Notes\n\nThe team lunch is on Friday.\n"),
    ("acme", "salaries"): ("salaries.md", _MD, ["group:finance"], lambda: b"# Salaries\n\nThe salary bands are confidential.\n"),
    ("acme", "board"): ("board.docx", _DOCX, [], _docx),
    ("acme", "roadmap"): ("roadmap.pptx", _PPTX, ["group:eng"], _pptx),
    ("acme", "hostile"): ("hostile.pptx", _PPTX, [], lambda: _pptx(rows=15000)),
    ("globex", "notes"): ("notes.md", _MD, [], lambda: b"# Globex notes\n\nOnly globex sees this.\n"),
}


class Handler(BaseHTTPRequestHandler):
    auth_header: str | None = None
    artifacts: list[dict]
    notifications: list[dict]
    _cache: dict[tuple[str, str], bytes]

    def log_message(self, *args):  # no request lines: they carry ids and tokens
        pass

    def _reply(self, status: int, body, content_type: str = "application/json") -> None:
        data = body if isinstance(body, bytes) else json.dumps(body).encode()
        self.send_response(status)
        self.send_header("content-type", content_type)
        self.send_header("content-length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def _allowed(self) -> bool:
        return self.auth_header is None or self.headers.get("authorization") == self.auth_header

    def do_GET(self):
        if self.path == "/healthz":
            return self._reply(200, {"status": "ok"})
        if not self._allowed():
            return self._reply(403, {})
        parts = [unquote(p) for p in self.path.strip("/").split("/")]
        if parts[0] == "principals" and len(parts) == 3:
            return self._reply(200, {"principals": principals(parts[1], parts[2])})
        if parts[0] == "documents" and len(parts) == 3:
            doc = DOCUMENTS.get((parts[1], parts[2]))
            if doc is None:
                return self._reply(404, {})
            filename, media_type, acl, _ = doc
            return self._reply(200, {"filename": filename, "media_type": media_type, "collection_id": None,
                                     "acl_principals": acl, "metadata": {}, "download_url": f"/files/{parts[1]}/{parts[2]}"})
        if parts[0] == "files" and len(parts) == 3 and (parts[1], parts[2]) in DOCUMENTS:
            key = (parts[1], parts[2])
            if key not in self._cache:
                self._cache[key] = DOCUMENTS[key][3]()
            return self._reply(200, self._cache[key], DOCUMENTS[key][1])
        if parts[0] == "sessions" and len(parts) == 4 and parts[3] == "audience":
            members = SESSIONS.get((parts[1], parts[2]))
            return self._reply(404, {}) if members is None else self._reply(200, {"audience": members})
        if parts[0] == "seen":
            return self._reply(200, {"artifacts": self.artifacts, "notifications": self.notifications})
        self._reply(404, {})

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers.get("content-length", 0))) or b"{}")
        if not self._allowed():
            return self._reply(403, {})
        if self.path == "/verify":
            identity = TOKENS.get(body.get("token"))
            return self._reply(401, {}) if identity is None else self._reply(200, identity)
        if self.path in ("/artifacts", "/notifications"):
            (self.artifacts if self.path == "/artifacts" else self.notifications).append(body)
            return self._reply(200, {})
        self._reply(404, {})


def make_server(host: str = "127.0.0.1", port: int = 0, auth_header: str | None = None) -> ThreadingHTTPServer:
    handler = type("BoundHandler", (Handler,), {"auth_header": auth_header, "artifacts": [], "notifications": [], "_cache": {}})
    return ThreadingHTTPServer((host, port), handler)


if __name__ == "__main__":
    ThreadingHTTPServer.allow_reuse_address = True
    make_server("0.0.0.0", int(os.environ.get("PORT", "8080")), os.environ.get("STUBHOST_AUTH_HEADER")).serve_forever()
