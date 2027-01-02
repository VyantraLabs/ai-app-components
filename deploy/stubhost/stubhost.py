"""Stub host application for dev clusters: the HTTP contract of docs/HOST-INTEGRATION.md over fixed data.

Stdlib server; python-docx and python-pptx (the `retrieval` extra) build the seeded office files on
first use. Not a real host: the tokens are public and nothing is stored.
Also a fake OpenAI-compatible model gateway (/v1/chat/completions, /v1/embeddings): a fixed answer, hashed
bag-of-words embeddings, and a delay (STUBHOST_GATEWAY_DELAY_S, or the request header x-stub-delay-s) so a job runs long enough to kill a worker.
STUBHOST_GATEWAY_DELAY_CHAT_ONLY=1 limits that default delay to chat completions (embeddings stay fast); the header still applies to both.
Bench additions (bench/README.md): streaming replies at STUBHOST_STREAM_TOKENS_PER_S, answer length STUBHOST_ANSWER_TOKENS, a per-tenant token limiter (STUBHOST_TPM, 429 + Retry-After),
STUBHOST_BENCH_TENANTS=N bench tenants t01..tNN with tokens bench-tNN-uM, and generated documents pdf-<pages>, scan-<pages>.
Set STUBHOST_AUTH_HEADER to a full Authorization header value to require it on every call but /healthz.
"""
from __future__ import annotations

import hashlib
import io
import json
import math
import os
import re
import threading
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
    d.add_heading("Quarterly Report", level=1)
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


def _pdf_text(n_pages: int = 0) -> bytes:
    """Two pages with a real text layer (Helvetica, no fonts or libraries needed): headings and paragraphs.
    `n_pages` gives that many generated pages of the same kind instead (bench documents)."""
    pages = [
        [(18, "Harbour Report"), (11, "Quarterly harbour inspection found no cracks in the east pier."), (11, "Mooring chains were replaced in March.")],
        [(18, "Findings"), (11, "The crane certificate expires in November."), (11, "Night lighting passed the audit.")],
    ] if not n_pages else [
        [(18, f"Section {i}"), (11, f"Inspection {i} found pier {i % 9} sound and the east crane certificate valid."), (11, f"Mooring chain {i % 17} was replaced in month {i % 12 + 1}.")]
        for i in range(1, n_pages + 1)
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


def _pdf_scanned(size: tuple[int, int] = (1240, 700), n_pages: int = 1) -> bytes:
    """`n_pages` pages that are only a bitmap of text (needs OCR): Pillow, which python-pptx already brings.
    A big `size` is small on the wire (white pixels compress) and large once decoded, like the hostile pptx."""
    from PIL import Image, ImageDraw, ImageFont

    image = Image.new("L", size, 255)
    draw, font = ImageDraw.Draw(image), ImageFont.load_default(size=56)
    for i, line in enumerate(["Scanned Memo", "Lighthouse lamp replacement", "approved by the finance committee"]):
        draw.text((60, 60 + i * 130), line, fill=0, font=font)
    out = io.BytesIO()
    image.save(out, "PDF", resolution=150.0, save_all=n_pages > 1, append_images=[image] * (n_pages - 1))
    return out.getvalue()


_MD, _DOCX, _PPTX, _PDF = "text/markdown", "application/vnd.openxmlformats-officedocument.wordprocessingml.document", "application/vnd.openxmlformats-officedocument.presentationml.presentation", "application/pdf"
# (tenant, doc_id) -> (filename, media_type, acl_principals, content builder). An empty acl is tenant-wide.
DOCUMENTS = {
    ("acme", "notes"): ("notes.md", _MD, [], lambda: b"# Notes\n\nThe team lunch is on Friday.\n"),
    ("acme", "salaries"): ("salaries.md", _MD, ["group:finance"], lambda: b"# Salaries\n\nThe salary bands are confidential.\n"),
    ("acme", "report"): ("report.docx", _DOCX, [], _docx),
    ("acme", "roadmap"): ("roadmap.pptx", _PPTX, ["group:eng"], _pptx),
    ("acme", "memo"): ("memo.pdf", _PDF, [], _pdf_text),
    ("acme", "scan"): ("scan.pdf", _PDF, ["group:finance"], _pdf_scanned),
    ("acme", "bigscan"): ("bigscan.pdf", _PDF, [], lambda: _pdf_scanned((4960, 7016))),   # A4 at 600 dpi: the parse-memory test document
    ("acme", "hostile"): ("hostile.pptx", _PPTX, [], lambda: _pptx(rows=17000)),
    ("globex", "notes"): ("notes.md", _MD, [], lambda: b"# Globex notes\n\nOnly globex sees this.\n"),
}


BENCH_USERS = 20   # users u1..u20 in every bench tenant, in four groups
BENCH_TOKEN = re.compile(r"bench-t(\d{2,})-u(\d{1,2})")
BENCH_DOC = re.compile(r"(pdf|scan)-(\d{1,3})(?:-\w{1,16})?")   # an optional suffix makes another id of the same content
MAX_BENCH_PAGES = 400


def bench_group(user: str) -> str:
    """The group of a bench user; bench/seed_corpus.py writes access lists with the same names."""
    return f"g{int(user.removeprefix('u')) % 4}"


def _is_bench_tenant(tenant: str, count: int) -> bool:
    m = re.fullmatch(r"t(\d{2,})", tenant)
    return bool(m) and 1 <= int(m.group(1)) <= count


def _bench_document(tenant: str, doc_id: str, count: int):
    """pdf-<pages> (text layer), scan-<pages> (bitmap only), and the fixed `memo`, `scan`, `bigscan`, for bench tenants."""
    if not _is_bench_tenant(tenant, count):
        return None
    if doc_id in ("memo", "scan", "bigscan"):
        filename, media_type, _, build = DOCUMENTS[("acme", doc_id)]
        return filename, media_type, [], build
    m = BENCH_DOC.fullmatch(doc_id)
    if not m or not 1 <= int(m.group(2)) <= MAX_BENCH_PAGES:
        return None
    pages = int(m.group(2))
    return (f"{doc_id}.pdf", _PDF, [], (lambda: _pdf_text(pages)) if m.group(1) == "pdf" else (lambda: _pdf_scanned(n_pages=pages)))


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
    bench_tenants: int = 0
    tokens_per_min: int = 0
    stream_tokens_per_s: float = 50.0
    delay_chat_only: bool = False   # STUBHOST_GATEWAY_DELAY_CHAT_ONLY: the default delay applies to chat completions, not embeddings (a header still applies to both)
    answer_tokens: int = 0   # default length of a gateway answer, in tokens; the header x-stub-answer-tokens overrides it
    _buckets: dict[str, tuple[float, float]]   # tenant -> (tokens left, time of that reading)
    _bucket_lock = threading.Lock()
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
            if _is_bench_tenant(parts[1], self.bench_tenants) and re.fullmatch(r"u\d{1,2}", parts[2]):
                return self._reply(200, {"principals": [f"user:{parts[2]}", f"group:{bench_group(parts[2])}"]})
            return self._reply(200, {"principals": principals(parts[1], parts[2])})
        if parts[0] == "documents" and len(parts) == 3:
            doc = DOCUMENTS.get((parts[1], parts[2])) or _bench_document(parts[1], parts[2], self.bench_tenants)
            if doc is None:
                return self._reply(404, {})
            filename, media_type, acl, _ = doc
            return self._reply(200, {"filename": filename, "media_type": media_type, "collection_id": None,
                                     "acl_principals": acl, "metadata": {}, "download_url": f"/files/{parts[1]}/{parts[2]}"})
        if parts[0] == "files" and len(parts) == 3 and (doc := DOCUMENTS.get((parts[1], parts[2])) or _bench_document(parts[1], parts[2], self.bench_tenants)):
            key = (parts[1], parts[2])
            if key not in self._cache:
                self._cache[key] = doc[3]()
            return self._reply(200, self._cache[key], doc[1])
        if parts[0] == "sessions" and len(parts) == 4 and parts[3] == "audience":
            if (parts[1], parts[2]) in BROKEN_SESSIONS:
                return self._reply(500, {})
            members = SESSIONS.get((parts[1], parts[2]))
            if members is None and parts[2] == "s-bench" and _is_bench_tenant(parts[1], self.bench_tenants):
                members = [f"u{i}" for i in range(1, BENCH_USERS + 1)]
            if members is None:
                return self._reply(404, {})
            return self._reply(200, {"tenant_id": parts[1], "session_id": parts[2], "audience": members})
        if parts[0] == "seen":
            return self._reply(200, {"artifacts": self.artifacts, "notifications": self.notifications,
                                     "chat_requests": self.chat_requests})
        self._reply(404, {})

    def _bench_identity(self, token: str) -> dict | None:
        m = BENCH_TOKEN.fullmatch(token)
        if not m or not 1 <= int(m.group(1)) <= self.bench_tenants or not 1 <= int(m.group(2)) <= BENCH_USERS:
            return None
        return {"tenant_id": f"t{m.group(1)}", "user_id": f"u{m.group(2)}", "roles": ["member"]}

    def _header_number(self, name: str, default: float) -> float:
        try:  # a bad header value means the default, not a failed call
            return float(self.headers.get(name, default))
        except ValueError:
            return default

    def _take_tokens(self, tenant: str, cost: int) -> float:
        """Token bucket per tenant: capacity and refill are tokens_per_min. Returns 0 when taken, else seconds to wait."""
        rate, now = self.tokens_per_min / 60.0, time.monotonic()
        with self._bucket_lock:
            left, at = self._buckets.get(tenant, (float(self.tokens_per_min), now))
            left = min(float(self.tokens_per_min), left + (now - at) * rate)
            if left < cost:
                self._buckets[tenant] = (left, now)
                return max((cost - left) / rate, 0.001)
            self._buckets[tenant] = (left - cost, now)
            return 0.0

    def _stream(self, model: str, content: str) -> None:
        """SSE, one event per token word. Headers go out with the first token, so a client's time to first byte is the first-token latency."""
        self.send_response(200)
        self.send_header("content-type", "text/event-stream")
        self.send_header("cache-control", "no-cache")
        self.end_headers()
        words = content.split(" ")
        for i, word in enumerate(words):
            if i:
                time.sleep(1.0 / self.stream_tokens_per_s)
            delta = {"role": "assistant", "content": word + (" " if i < len(words) - 1 else "")}
            self.wfile.write(b"data: " + json.dumps({"model": model, "choices": [{"index": 0, "delta": delta, "finish_reason": None}]}).encode() + b"\n\n")
            self.wfile.flush()
        self.wfile.write(b"data: " + json.dumps({"model": model, "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}]}).encode() + b"\n\ndata: [DONE]\n\n")
        self.wfile.flush()
        self.close_connection = True

    def _gateway(self, body: dict) -> None:
        delay = self._header_number("x-stub-delay-s", self.gateway_delay_s)
        model = body.get("model", "stub")
        if self.path == "/v1/embeddings":
            time.sleep(min(max(self._header_number("x-stub-delay-s", 0.0 if self.delay_chat_only else self.gateway_delay_s), 0.0), MAX_DELAY_S))
            texts = body.get("input", [])
            texts = [texts] if isinstance(texts, str) else texts
            return self._reply(200, {"model": model, "data": [{"index": i, "embedding": embed(t, self.embed_dim)} for i, t in enumerate(texts)],
                                     "usage": {"prompt_tokens": 0, "total_tokens": 0}})
        prompt = "\n".join(str(m.get("content", "")) for m in body.get("messages", []))
        schema = ((body.get("response_format") or {}).get("json_schema") or {}).get("schema")
        n_answer = int(self._header_number("x-stub-answer-tokens", self.answer_tokens))
        content = json.dumps(_fill(schema, prompt)) if schema is not None else " ".join(["tok"] * n_answer) if n_answer > 0 else GATEWAY_ANSWER
        usage = {"prompt_tokens": len(prompt) // 4, "completion_tokens": n_answer if n_answer > 0 and schema is None else len(content) // 4}
        if self.tokens_per_min and (wait := self._take_tokens(self.headers.get("x-tenant-id", ""), usage["prompt_tokens"] + usage["completion_tokens"])):
            return self._reply_429(wait)
        time.sleep(min(max(delay, 0.0), MAX_DELAY_S))
        self.chat_requests.append({"model": model, "text": prompt})   # what the smoke tests read back from /seen
        del self.chat_requests[:-50]
        if body.get("stream"):
            return self._stream(model, content)
        return self._reply(200, {"model": model, "choices": [{"index": 0, "message": {"role": "assistant", "content": content}, "finish_reason": "stop"}],
                                 "usage": usage})

    def _reply_429(self, wait_s: float) -> None:
        data = json.dumps({"error": {"type": "rate_limit_exceeded", "message": "token budget used up"}}).encode()
        self.send_response(429)
        self.send_header("retry-after", f"{wait_s:.3f}")
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers.get("content-length", 0))) or b"{}")
        if not self._allowed():
            return self._reply(403, {})
        if self.path in ("/v1/chat/completions", "/v1/embeddings"):
            return self._gateway(body)
        if self.path == "/verify":
            identity = TOKENS.get(body.get("token")) or self._bench_identity(str(body.get("token")))
            return self._reply(401, {}) if identity is None else self._reply(200, identity)
        if self.path in ("/artifacts", "/notifications"):
            (self.artifacts if self.path == "/artifacts" else self.notifications).append(body)
            return self._reply(200, {})
        self._reply(404, {})


def make_server(host: str = "127.0.0.1", port: int = 0, auth_header: str | None = None,
                gateway_delay_s: float = 0.0, embed_dim: int = 1536, bench_tenants: int = 0,
                tokens_per_min: int = 0, stream_tokens_per_s: float = 50.0, answer_tokens: int = 0, delay_chat_only: bool = False) -> ThreadingHTTPServer:
    handler = type("BoundHandler", (Handler,), {"auth_header": auth_header, "artifacts": [], "notifications": [], "chat_requests": [], "_cache": {},
                                                "gateway_delay_s": gateway_delay_s, "embed_dim": embed_dim, "bench_tenants": bench_tenants,
                                                "tokens_per_min": tokens_per_min, "stream_tokens_per_s": stream_tokens_per_s, "answer_tokens": answer_tokens, "delay_chat_only": delay_chat_only, "_buckets": {}})
    return ThreadingHTTPServer((host, port), handler)


if __name__ == "__main__":
    ThreadingHTTPServer.allow_reuse_address = True
    ThreadingHTTPServer.request_queue_size = 256   # the default backlog of 5 resets connections under bench load
    make_server("0.0.0.0", int(os.environ.get("PORT", "8080")), os.environ.get("STUBHOST_AUTH_HEADER"),
                float(os.environ.get("STUBHOST_GATEWAY_DELAY_S", "0")), int(os.environ.get("STUBHOST_EMBED_DIM", "1536")),
                int(os.environ.get("STUBHOST_BENCH_TENANTS", "0")), int(os.environ.get("STUBHOST_TPM", "0")),
                float(os.environ.get("STUBHOST_STREAM_TOKENS_PER_S", "50")),
                int(os.environ.get("STUBHOST_ANSWER_TOKENS", "0")), os.environ.get("STUBHOST_GATEWAY_DELAY_CHAT_ONLY") == "1").serve_forever()
