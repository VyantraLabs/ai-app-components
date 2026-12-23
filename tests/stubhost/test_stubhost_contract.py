"""The real HTTP adapters of aiplane.core.adapters against deploy/stubhost, in process, so the stub cannot drift."""
from __future__ import annotations

import io
import threading
import zipfile

import pytest

from aiplane.agents import StaticSessionContext
from aiplane.core.adapters.http import (
    HttpDocumentSource,
    HttpNotificationSink,
    HttpPrincipalResolver,
    HttpResultSink,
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
    for doc_id, magic in [("board", "word/document.xml"), ("roadmap", "ppt/slides/slide1.xml"), ("hostile", "ppt/slides/slide1.xml")]:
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


async def test_session_audience_matches_what_hostports_pins(base):
    """aiplane has no HTTP session adapter: hostPorts pins StaticSessionContext to these members."""
    import httpx

    async with httpx.AsyncClient(headers={AUTH[0]: AUTH[1]}) as client:
        body = (await client.get(f"{base}/sessions/acme/s-acme/audience")).json()
        assert (await client.get(f"{base}/sessions/acme/nope/audience")).status_code == 404
    assert await StaticSessionContext(None, body["audience"]).audience("acme", "s-acme") == ["alice", "bob"]
    assert set(body["audience"]) <= {t["user_id"] for t in stubhost.TOKENS.values() if t["tenant_id"] == "acme"}


def test_healthz_needs_no_auth(base):
    import urllib.request

    assert urllib.request.urlopen(f"{base}/healthz").status == 200
