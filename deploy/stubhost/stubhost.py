"""Stub host application for dev clusters: the HTTP contract of docs/HOST-INTEGRATION.md over fixed data.

Stdlib server; python-docx and python-pptx (the `retrieval` extra) build the seeded office files on
first use. Not a real host: the tokens are public and nothing is stored.
Also a fake OpenAI-compatible model gateway (/v1/chat/completions, /v1/embeddings): a fixed answer, hashed
bag-of-words embeddings, and a delay (STUBHOST_GATEWAY_DELAY_S, or the request header x-stub-delay-s) so a job runs long enough to kill a worker.
Set STUBHOST_AUTH_HEADER to a full Authorization header value to require it on every call but /healthz.
"""
from __future__ import annotations

import hashlib
import io
import json
import math
import os
import re
import time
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
# s-empty exists with nobody in it; s-broken answers 500 (see do_GET); any other name is 404. All three must make the chat API refuse.
SESSIONS = {("acme", "s-acme"): ["alice", "bob"], ("globex", "s-globex"): ["carol"], ("acme", "s-empty"): []}
BROKEN_SESSIONS = {("acme", "s-broken")}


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
        'xmlns:a="http://schemas.openxmlformats.org/drawingml/2006/main">'
        '<p:nvGraphicFramePr><p:cNvPr id="99" name="grid"/><p:cNvGraphicFramePr/><p:nvPr/></p:nvGraphicFramePr>'
        '<p:xfrm><a:off x="0" y="0"/><a:ext cx="1" cy="1"/></p:xfrm><a:graphic><a:graphicData '
        'uri="http://schemas.openxmlformats.org/drawingml/2006/table"><a:tbl>' + grid + "</a:tbl></a:graphicData></a:graphic></p:graphicFrame>"
    ).encode()
    changed = re.sub(rb"</p:spTree>", table + b"</p:spTree>", slide_xml, count=1)
    out = io.BytesIO()
    with zipfile.ZipFile(io.BytesIO(data)) as src, zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as dst:
        for name in src.namelist():
            dst.writestr(name, changed if name == "ppt/slides/slide1.xml" else src.read(name))
    return out.getvalue()


def _pdf_text() -> bytes:
    """Two pages with a real text layer (Helvetica, no fonts or libraries needed): headings and paragraphs."""
    pages = [
        [(18, "Harbour Report"), (11, "Quarterly harbour inspection found no cracks in the east pier."), (11, "Mooring chains were replaced in March.")],
        [(18, "Findings"), (11, "The crane certificate expires in November."), (11, "Night lighting passed the audit.")],
    ]
    objs: list[bytes] = [b"<< /Type /Catalog /Pages 2 0 R >>", b"", b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>"]
    kids = []
    for lines in pages:
        y, ops = 760, []
        for size, text in lines:
            ops.append(f"BT /F1 {size} Tf 72 {y} Td ({text}) Tj ET")
            y -= size * 2.4
        stream = "\n".join(ops).encode()
        objs.append(b"<< /Length %d >>\nstream\n%s\nendstream" % (len(stream), stream))
        objs.append(b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Resources << /Font << /F1 3 0 R >> >> /Contents %d 0 R >>" % len(objs))
        kids.append(len(objs))
    objs[1] = b"<< /Type /Pages /Count %d /Kids [%s] >>" % (len(pages), b" ".join(b"%d 0 R" % k for k in kids))
    out, offsets = bytearray(b"%PDF-1.4\n"), []
    for i, body in enumerate(objs, 1):
        offsets.append(len(out))
        out += b"%d 0 obj\n%s\nendobj\n" % (i, body)
    xref = len(out)
    out += b"xref\n0 %d\n0000000000 65535 f \n" % (len(objs) + 1) + b"".join(b"%010d 00000 n \n" % o for o in offsets)
    return bytes(out + b"trailer\n<< /Size %d /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF\n" % (len(objs) + 1, xref))


def _pdf_scanned(size: tuple[int, int] = (1240, 700)) -> bytes:
    """One page that is only a bitmap of text (needs OCR): Pillow, which python-pptx already brings.
    A big `size` is small on the wire (white pixels compress) and large once decoded, like the hostile pptx."""
    from PIL import Image, ImageDraw, ImageFont

    image = Image.new("L", size, 255)
    draw, font = ImageDraw.Draw(image), ImageFont.load_default(size=56)
    for i, line in enumerate(["Scanned Memo", "Lighthouse lamp replacement", "approved by the finance committee"]):
        draw.text((60, 60 + i * 130), line, fill=0, font=font)
    out = io.BytesIO()
    image.save(out, "PDF", resolution=150.0)
    return out.getvalue()


_MD, _DOCX, _PPTX, _PDF = "text/markdown", "application/vnd.openxmlformats-officedocument.wordprocessingml.document", "application/vnd.openxmlformats-officedocument.presentationml.presentation", "application/pdf"
# (tenant, doc_id) -> (filename, media_type, acl_principals, content builder). An empty acl is tenant-wide.
DOCUMENTS = {
    ("acme", "notes"): ("notes.md", _MD, [], lambda: b"# Notes\n\nThe team lunch is on Friday.\n"),
    ("acme", "salaries"): ("salaries.md", _MD, ["group:finance"], lambda: b"# Salaries\n\nThe salary bands are confidential.\n"),
    ("acme", "board"): ("board.docx", _DOCX, [], _docx),
    ("acme", "roadmap"): ("roadmap.pptx", _PPTX, ["group:eng"], _pptx),
    ("acme", "memo"): ("memo.pdf", _PDF, [], _pdf_text),
    ("acme", "scan"): ("scan.pdf", _PDF, ["group:finance"], _pdf_scanned),
    ("acme", "bigscan"): ("bigscan.pdf", _PDF, [], lambda: _pdf_scanned((4960, 7016))),   # A4 at 600 dpi: the parse-memory test document
    ("acme", "hostile"): ("hostile.pptx", _PPTX, [], lambda: _pptx(rows=17000)),
    ("globex", "notes"): ("notes.md", _MD, [], lambda: b"# Globex notes\n\nOnly globex sees this.\n"),
}


GATEWAY_ANSWER = "stub answer"
MAX_DELAY_S = 600.0
_WORD = re.compile(r"\w+")


def embed(text: str, dim: int) -> list[float]:
    """Same bag-of-words hashing as aiplane.core.llm.FakeLLM: texts sharing words are close."""
    vec = [0.0] * dim
    for word in _WORD.findall(text.lower()):
        vec[int.from_bytes(hashlib.sha256(word.encode()).digest()[:8], "big") % dim] += 1.0
    norm = math.sqrt(sum(v * v for v in vec))
    if norm == 0.0:
        vec[0] = 1.0
        return vec
    return [v / norm for v in vec]


def _fill(schema: dict, prompt: str):
    """A value for a JSON schema: the fixed answer for strings, 1 for numbers, required keys only."""
    kind = schema.get("type")
    kind = next((k for k in kind if k != "null"), None) if isinstance(kind, list) else kind
    if kind == "object":
        props = schema.get("properties", {})
        out = {k: _fill(props.get(k, {}), prompt) for k in schema.get("required", [])}
        # translate recipe: `text` holds a JSON list of exactly N strings, the strings sit after "Strings to translate:"
        n = re.search(r"JSON list of exactly (\d+)", prompt)
        if n and "text" in out:
            head = prompt.split("Strings to translate:", 1)[-1].lstrip()
            try:
                src, _ = json.JSONDecoder().raw_decode(head)
            except ValueError:
                src = [""] * int(n.group(1))
            out["text"] = json.dumps([f"{GATEWAY_ANSWER}: {s}" for s in src], ensure_ascii=False)
        return out
    return {"string": GATEWAY_ANSWER, "integer": 1, "number": 1.0, "boolean": True, "array": []}.get(kind)


class Handler(BaseHTTPRequestHandler):
    auth_header: str | None = None
    gateway_delay_s: float = 0.0
    embed_dim: int = 1536
    artifacts: list[dict]
    notifications: list[dict]
    chat_requests: list[dict]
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
            if (parts[1], parts[2]) in BROKEN_SESSIONS:
                return self._reply(500, {})
            members = SESSIONS.get((parts[1], parts[2]))
            if members is None:
                return self._reply(404, {})
            return self._reply(200, {"tenant_id": parts[1], "session_id": parts[2], "audience": members})
        if parts[0] == "seen":
            return self._reply(200, {"artifacts": self.artifacts, "notifications": self.notifications,
                                     "chat_requests": self.chat_requests})
        self._reply(404, {})

    def _gateway(self, body: dict) -> None:
        try:  # a bad header value means no extra delay, not a failed call
            delay = float(self.headers.get("x-stub-delay-s", self.gateway_delay_s))
        except ValueError:
            delay = self.gateway_delay_s
        time.sleep(min(max(delay, 0.0), MAX_DELAY_S))
        model = body.get("model", "stub")
        if self.path == "/v1/embeddings":
            texts = body.get("input", [])
            texts = [texts] if isinstance(texts, str) else texts
            return self._reply(200, {"model": model, "data": [{"index": i, "embedding": embed(t, self.embed_dim)} for i, t in enumerate(texts)],
                                     "usage": {"prompt_tokens": 0, "total_tokens": 0}})
        prompt = "\n".join(str(m.get("content", "")) for m in body.get("messages", []))
        self.chat_requests.append({"model": model, "text": prompt})   # what the smoke tests read back from /seen
        del self.chat_requests[:-50]
        schema = ((body.get("response_format") or {}).get("json_schema") or {}).get("schema")
        content = GATEWAY_ANSWER if schema is None else json.dumps(_fill(schema, prompt))
        return self._reply(200, {"model": model, "choices": [{"index": 0, "message": {"role": "assistant", "content": content}, "finish_reason": "stop"}],
                                 "usage": {"prompt_tokens": len(prompt) // 4, "completion_tokens": len(content) // 4}})

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers.get("content-length", 0))) or b"{}")
        if not self._allowed():
            return self._reply(403, {})
        if self.path in ("/v1/chat/completions", "/v1/embeddings"):
            return self._gateway(body)
        if self.path == "/verify":
            identity = TOKENS.get(body.get("token"))
            return self._reply(401, {}) if identity is None else self._reply(200, identity)
        if self.path in ("/artifacts", "/notifications"):
            (self.artifacts if self.path == "/artifacts" else self.notifications).append(body)
            return self._reply(200, {})
        self._reply(404, {})


def make_server(host: str = "127.0.0.1", port: int = 0, auth_header: str | None = None,
                gateway_delay_s: float = 0.0, embed_dim: int = 1536) -> ThreadingHTTPServer:
    handler = type("BoundHandler", (Handler,), {"auth_header": auth_header, "artifacts": [], "notifications": [], "chat_requests": [], "_cache": {},
                                                "gateway_delay_s": gateway_delay_s, "embed_dim": embed_dim})
    return ThreadingHTTPServer((host, port), handler)


if __name__ == "__main__":
    ThreadingHTTPServer.allow_reuse_address = True
    make_server("0.0.0.0", int(os.environ.get("PORT", "8080")), os.environ.get("STUBHOST_AUTH_HEADER"),
                float(os.environ.get("STUBHOST_GATEWAY_DELAY_S", "0")), int(os.environ.get("STUBHOST_EMBED_DIM", "1536"))).serve_forever()
