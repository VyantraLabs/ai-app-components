"""The real HTTP adapters of aiplane.core.adapters against deploy/stubhost, in process, so the stub cannot drift."""
from __future__ import annotations

import io
import json
import threading
import zipfile

import httpx
import pytest

from aiplane.core.adapters.http import (
    HttpDocumentSource,
    HttpNotificationSink,
    HttpPrincipalResolver,
    HttpResultSink,
    HttpSessionContext,
    HttpTokenVerifier,
)
from aiplane.core.models import Artifact, JobEvent
from deploy.stubhost import stubhost

AUTH = ("Authorization", "Bearer stub-test")


@pytest.fixture(scope="module")
def base():
    server = stubhost.make_server(auth_header=AUTH[1])
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_port}"
    server.shutdown()
    server.server_close()


async def test_tokens_resolve_to_two_tenants_and_three_users(base):
    verifier = HttpTokenVerifier(base, auth_header=AUTH)
    seen = {(i.tenant_id, i.user_id) for i in [await verifier.verify(t) for t in stubhost.TOKENS]}
    assert seen == {("acme", "alice"), ("acme", "bob"), ("globex", "carol")}
    with pytest.raises(PermissionError):
        await verifier.verify("nope")
    await verifier.aclose()


async def test_stub_refuses_calls_without_the_host_auth_header(base):
    with pytest.raises(PermissionError):
        await HttpTokenVerifier(base).verify("dev-alice")


async def test_principals_differ_by_user(base):
    resolver = HttpPrincipalResolver(base, auth_header=AUTH)
    alice, bob, carol = [await resolver.principals(t, u) for t, u in [("acme", "alice"), ("acme", "bob"), ("globex", "carol")]]
    assert "group:finance" in alice and "group:finance" not in bob and "group:finance" not in carol
    await resolver.aclose()


async def test_documents_are_served_with_their_access_lists(base):
    source = HttpDocumentSource(base, auth_header=AUTH)
    notes = await source.fetch("acme", "notes")
    assert notes.data.startswith(b"# Notes") and notes.acl_principals == []
    assert (await source.fetch("acme", "salaries")).acl_principals == ["group:finance"]
    assert (await source.fetch("globex", "notes")).data != notes.data
    for doc_id, magic in [("report", "word/document.xml"), ("roadmap", "ppt/slides/slide1.xml"), ("hostile", "ppt/slides/slide1.xml")]:
        blob = await source.fetch("acme", doc_id)
        assert magic in zipfile.ZipFile(io.BytesIO(blob.data)).namelist()
    hostile = zipfile.ZipFile(io.BytesIO((await source.fetch("acme", "hostile")).data))
    info = hostile.getinfo("ppt/slides/slide1.xml")
    assert info.file_size > 100 * info.compress_size
    with pytest.raises(KeyError):
        await source.fetch("globex", "salaries")  # another tenant's id is not found
    await source.aclose()


async def test_sinks_accept_what_aiplane_sends(base):
    artifact = Artifact(artifact_id="a1", tenant_id="acme", type="agenda", content={})
    event = JobEvent(tenant_id="acme", job_id="j1", kind="completed")
    sink, notes = HttpResultSink(base, auth_header=AUTH), HttpNotificationSink(base, auth_header=AUTH)
    await sink.store(artifact)
    await notes.notify(event)
    await sink.aclose()
    await notes.aclose()
    import httpx

    async with httpx.AsyncClient(headers={AUTH[0]: AUTH[1]}) as client:
        seen = (await client.get(f"{base}/seen")).json()
    assert seen["artifacts"][-1]["artifact_id"] == "a1" and seen["notifications"][-1]["job_id"] == "j1"


async def test_session_audience_through_the_real_adapter(base):
    context = HttpSessionContext(base, auth_header=AUTH)
    assert await context.audience("acme", "s-acme") == ["alice", "bob"]
    assert await context.audience("globex", "s-globex") == ["carol"]
    assert set(await context.audience("acme", "s-acme")) <= {
        t["user_id"] for t in stubhost.TOKENS.values() if t["tenant_id"] == "acme"
    }
    # unknown session, and another tenant's session name: both empty, so nobody is a member
    assert await context.audience("acme", "nope") == []
    assert await context.audience("acme", "s-globex") == []
    assert await context.audience("globex", "s-acme") == []
    await context.aclose()


async def test_sessions_for_the_fail_closed_checks(base):
    """s-empty exists with nobody in it; s-broken answers 500; both are what the chat API must refuse."""
    context = HttpSessionContext(base, auth_header=AUTH)
    assert await context.audience("acme", "s-empty") == []
    with pytest.raises(httpx.HTTPStatusError):  # a 5xx is a failure, never an empty audience
        await context.audience("acme", "s-broken")
    await context.aclose()


async def test_pdf_fixtures_one_with_a_text_layer_one_image_only(base):
    from aiplane.core.adapters.http import HttpDocumentSource

    source = HttpDocumentSource(base, auth_header=AUTH)
    text, scan = await source.fetch("acme", "memo"), await source.fetch("acme", "scan")
    await source.aclose()
    assert text.acl_principals == [] and scan.acl_principals == ["group:finance"]
    assert text.media_type == scan.media_type == "application/pdf"
    assert text.data.startswith(b"%PDF-") and b"Quarterly harbour inspection" in text.data
    assert scan.data.startswith(b"%PDF-") and b"/Image" in scan.data
    assert b"BT" not in scan.data and b"harbour" not in scan.data  # nothing but pixels


def test_the_text_pdf_is_structurally_valid():
    """Docling (pypdfium2) rejects a PDF whose page tree or xref is wrong; the first version pointed /Kids at the wrong objects."""
    import re

    pdf = stubhost._pdf_text()
    kids = [int(k) for k in re.findall(rb"(\d+) 0 R", re.search(rb"/Kids \[([^\]]*)\]", pdf).group(1))]
    assert len(kids) == 2
    for number in kids:
        assert re.search(rb"\n%d 0 obj\n<< /Type /Page /Parent 2 0 R" % number, pdf)
    table = re.search(rb"xref\n0 (\d+)\n(.*?)trailer", pdf, re.DOTALL)
    entries = table.group(2).splitlines()[1:]
    assert len(entries) == int(table.group(1)) - 1
    for number, entry in enumerate(entries, 1):
        assert pdf[int(entry[:10]):].startswith(b"%d 0 obj" % number)
    assert int(re.search(rb"startxref\n(\d+)", pdf).group(1)) == pdf.index(b"xref\n")


async def test_session_audience_needs_the_auth_header(base):
    context = HttpSessionContext(base)
    with pytest.raises(httpx.HTTPStatusError):
        await context.audience("acme", "s-acme")
    await context.aclose()


def test_healthz_needs_no_auth(base):
    import urllib.request

    assert urllib.request.urlopen(f"{base}/healthz").status == 200


# ---- fake model gateway: what GatewayLLMClient sends and expects

async def test_gateway_chat_embed_and_delay_through_the_real_client(base):
    import time

    from aiplane.core.llm import GatewayLLMClient
    from aiplane.core.models import Message

    llm = GatewayLLMClient(base, api_key=AUTH[1].removeprefix("Bearer "), default_headers={"x-tenant-id": "acme"})
    plain = await llm.chat([Message(role="user", content="hi")], "gpt-4o-mini")
    assert plain.text == stubhost.GATEWAY_ANSWER and plain.model == "gpt-4o-mini"
    schema = {"type": "object", "required": ["long", "n"], "properties": {"long": {"type": "string"}, "n": {"type": "integer"}}}
    assert (await llm.chat([Message(role="user", content="x")], "m", response_schema=schema)).parsed == {"long": stubhost.GATEWAY_ANSWER, "n": 1}
    # the translate recipe asks for a JSON list of exactly N strings inside `text`
    ask = ("Translate every string into fr. Return an object whose text field holds a JSON list of exactly 2 translated strings.\n"
           'Strings to translate:\n["a", "b"]')
    tr = await llm.chat([Message(role="user", content=ask)], "m", response_schema={"type": "object", "required": ["text"], "properties": {"text": {"type": "string"}}})
    assert json.loads(tr.parsed["text"]) == [f"{stubhost.GATEWAY_ANSWER}: a", f"{stubhost.GATEWAY_ANSWER}: b"]
    vecs = await llm.embed(["salary bands", "salary bands", "team lunch"], "text-embedding-3-small")
    assert len(vecs[0]) == 1536 and vecs[0] == vecs[1] and vecs[0] != vecs[2]
    t0 = time.monotonic()
    await llm._post("/v1/chat/completions", {"model": "m", "messages": []}, {"x-stub-delay-s": "0.4"})
    assert time.monotonic() - t0 >= 0.4
    await llm.aclose()


def test_gateway_default_delay_and_dimension_are_settable():
    server = stubhost.make_server(gateway_delay_s=0.0, embed_dim=8)
    assert server.RequestHandlerClass.embed_dim == 8 and server.RequestHandlerClass.gateway_delay_s == 0.0
    server.server_close()


async def test_seen_lists_the_chat_requests_the_gateway_received(base):
    import httpx

    from aiplane.core.llm import GatewayLLMClient
    from aiplane.core.models import Message

    llm = GatewayLLMClient(base, api_key=AUTH[1].removeprefix("Bearer "), default_headers={"x-tenant-id": "acme"})
    await llm.chat([Message(role="system", content="SYS-MARK"), Message(role="user", content="USER-MARK")], "model-x")
    await llm.embed(["not recorded"], "text-embedding-3-small")
    await llm.aclose()
    async with httpx.AsyncClient(headers={AUTH[0]: AUTH[1]}) as client:
        chats = (await client.get(f"{base}/seen")).json()["chat_requests"]
    assert chats[-1]["model"] == "model-x" and "SYS-MARK" in chats[-1]["text"] and "USER-MARK" in chats[-1]["text"]
    assert all("not recorded" not in c["text"] for c in chats)


async def test_hostile_pptx_is_refused_by_the_parse_limits_not_by_a_parser_error(base):
    """It must trip the element cap (ParseLimitExceeded). It once was a malformed graphicFrame that python-pptx
    rejected with AttributeError, so a sandbox run showed a parser failure and never exercised the limit."""
    from aiplane.core.adapters.http import HttpDocumentSource
    from aiplane.retrieval.isolated import ParseLimitExceeded
    from aiplane.retrieval.parsing import parser_for

    source = HttpDocumentSource(base, auth_header=AUTH)
    blob = await source.fetch("acme", "hostile")
    await source.aclose()
    with pytest.raises(ParseLimitExceeded):
        parser_for(blob.media_type).parse(blob)
