import httpx
import pytest

from aiplane.core.adapters import http as H
from aiplane.core.adapters import memory as M
from aiplane.core.adapters import sqlmap as S
from aiplane.core.models import Artifact, DocumentBlob, Identity, JobEvent
from aiplane.core.ports import Tool

ID = Identity(tenant_id="t", user_id="u", roles=["admin"])


# ---------------------------------------------------------------- memory

async def test_memory_adapters():
    v = M.InMemoryTokenVerifier({"tok": ID})
    assert await v.verify("tok") == ID
    with pytest.raises(PermissionError):
        await v.verify("bad")

    r = M.InMemoryPrincipalResolver({("t", "u"): {"a", "b"}})
    assert await r.principals("t", "u") == {"a", "b"}
    assert await r.principals("t", "x") == set()

    d = M.InMemoryDocumentSource()
    blob = DocumentBlob(tenant_id="t", doc_id="d", filename="f", media_type="m", data=b"x")
    d.add(blob)
    assert await d.fetch("t", "d") == blob
    with pytest.raises(KeyError):
        await d.fetch("other", "d")

    sink = M.InMemoryResultSink()
    art = Artifact(artifact_id="a", tenant_id="t", type="agenda", content={})
    await sink.store(art)
    assert sink.artifacts == [art]

    n = M.InMemoryNotificationSink()
    ev = JobEvent(tenant_id="t", job_id="j", kind="completed")
    await n.notify(ev)
    assert n.events == [ev]

    async def run(args):
        return []

    tp = M.InMemoryToolProvider([Tool("web", "search", run)])
    assert [t.name for t in await tp.tools(ID)] == ["web"]


# ---------------------------------------------------------------- http

def mk(cls, handler, **kw):
    return cls("http://host/api/", transport=httpx.MockTransport(handler), **kw)


async def test_http_token_verifier():
    def handler(req):
        assert req.url.path == "/api/verify" and req.headers["x-key"] == "s"
        import json
        ok = json.loads(req.content)["token"] == "good"
        return httpx.Response(200, json=ID.model_dump()) if ok else httpx.Response(401)

    v = mk(H.HttpTokenVerifier, handler, auth_header=("x-key", "s"))
    assert await v.verify("good") == ID
    with pytest.raises(PermissionError):
        await v.verify("bad")
    await v.aclose()


async def test_http_token_verifier_server_error():
    v = mk(H.HttpTokenVerifier, lambda r: httpx.Response(500))
    with pytest.raises(httpx.HTTPStatusError):
        await v.verify("x")


async def test_http_principals_quotes_ids():
    seen = []

    def handler(req):
        seen.append(req.url.raw_path.decode())
        return httpx.Response(200, json={"principals": ["p1", "p2"]})

    r = mk(H.HttpPrincipalResolver, handler)
    assert await r.principals("t/1", "u 2") == {"p1", "p2"}
    assert seen == ["/api/principals/t%2F1/u%202"]


async def test_http_document_source():
    def handler(req):
        if req.url.path == "/api/documents/t/d":
            return httpx.Response(200, json={
                "filename": "a.pdf", "media_type": "application/pdf", "collection_id": "c",
                "acl_principals": ["p"], "metadata": {"k": 1}, "download_url": "/files/a",
            })
        if req.url.path == "/files/a":
            return httpx.Response(200, content=b"BYTES")
        return httpx.Response(404)

    s = mk(H.HttpDocumentSource, handler)
    blob = await s.fetch("t", "d")
    assert blob.data == b"BYTES" and blob.collection_id == "c" and blob.acl_principals == ["p"]
    assert blob.metadata == {"k": 1} and blob.tenant_id == "t"
    with pytest.raises(KeyError):
        await s.fetch("t", "missing")


async def test_http_sinks_post_json():
    seen = []

    def handler(req):
        import json
        seen.append((req.method, req.url.path, json.loads(req.content)))
        return httpx.Response(204)

    await mk(H.HttpResultSink, handler).store(Artifact(artifact_id="a", tenant_id="t", type="x", content={"q": 1}))
    await mk(H.HttpNotificationSink, handler).notify(JobEvent(tenant_id="t", job_id="j", kind="progress", percent=5))
    assert seen[0][1] == "/api/artifacts" and seen[0][2]["content"] == {"q": 1}
    assert seen[1][1] == "/api/notifications" and seen[1][2]["percent"] == 5
    bad = mk(H.HttpResultSink, lambda r: httpx.Response(500))
    with pytest.raises(httpx.HTTPStatusError):
        await bad.store(Artifact(artifact_id="a", tenant_id="t", type="x", content={}))


# ---------------------------------------------------------------- sqlmap

class FakeCursor:
    def __init__(self, rows):
        self._rows = rows

    async def fetchall(self):
        return self._rows


class FakeConn:
    def __init__(self, rows):
        self.rows = rows
        self.executed = []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return False

    async def execute(self, query, params):
        self.executed.append((query.as_string(None), params))
        return FakeCursor(self.rows)


PMAP = {"table": "user_roles", "tenant_column": "org_id", "user_column": "uid", "principal_column": "role"}


async def test_sqlmap_principals_sql_and_result():
    conn = FakeConn([("admin",), ("editor",), (None,)])
    r = S.SqlMappedPrincipalResolver(lambda: conn, PMAP)
    assert await r.principals("t", "u") == {"admin", "editor"}
    sql_text, params = conn.executed[0]
    assert sql_text == 'SELECT DISTINCT "role" FROM "user_roles" WHERE "org_id" = %s AND "uid" = %s'
    assert params == ("t", "u")


async def test_sqlmap_awaitable_factory_and_schema_and_quoting():
    conn = FakeConn([])

    async def factory():
        return conn

    m = {**PMAP, "schema": "app", "table": 'we"ird'}
    r = S.SqlMappedPrincipalResolver(factory, m)
    assert await r.principals("t", "u") == set()
    assert '"app"."we""ird"' in conn.executed[0][0]


def test_sqlmap_missing_keys():
    with pytest.raises(ValueError, match="principal_column"):
        S.SqlMappedPrincipalResolver(lambda: None, {k: v for k, v in PMAP.items() if k != "principal_column"})


DMAP = {
    "table": "docs", "tenant_column": "org", "doc_column": "id", "filename_column": "name",
    "media_type_column": "mime", "storage_key_column": "skey", "collection_column": "folder",
    "acl_column": "readers", "metadata_columns": ["title"],
}


async def test_sqlmap_documents():
    conn = FakeConn([("a.pdf", "application/pdf", "s3/key", 7, ["p1", "p2"], "Q3 pack")])
    got = []

    async def storage(key):
        got.append(key)
        return b"DATA"

    d = S.SqlMappedDocumentSource(lambda: conn, DMAP, storage)
    blob = await d.fetch("t", "d1")
    assert d.query().as_string(None) == (
        'SELECT "name", "mime", "skey", "folder", "readers", "title" FROM "docs" '
        'WHERE "org" = %s AND "id" = %s'
    )
    assert conn.executed[0][1] == ("t", "d1")
    assert got == ["s3/key"] and blob.data == b"DATA"
    assert blob.collection_id == "7" and blob.acl_principals == ["p1", "p2"]
    assert blob.metadata == {"title": "Q3 pack"} and blob.filename == "a.pdf"


async def test_sqlmap_documents_minimal_and_missing():
    minimal = {k: v for k, v in DMAP.items() if k not in ("collection_column", "acl_column", "metadata_columns")}

    async def storage(key):
        return b""

    d = S.SqlMappedDocumentSource(lambda: FakeConn([("n", "m", "k")]), minimal, storage)
    blob = await d.fetch("t", "d")
    assert blob.collection_id is None and blob.acl_principals == [] and blob.metadata == {}
    d = S.SqlMappedDocumentSource(lambda: FakeConn([]), minimal, storage)
    with pytest.raises(KeyError):
        await d.fetch("t", "d")


# ---------------------------------------------------------------- http session audience

def audience_body(tenant="t", session="s", members=("u1", "u2")):
    return {"tenant_id": tenant, "session_id": session, "audience": list(members)}


def audience_adapter(handler):
    return mk(H.HttpSessionContext, handler, auth_header=("x-key", "s"))


async def test_http_session_audience_asks_with_tenant_and_the_header():
    seen = []

    def handler(req):
        seen.append(req)
        return httpx.Response(200, json=audience_body("t 1", "s/1"))

    a = audience_adapter(handler)
    assert await a.audience("t 1", "s/1") == ["u1", "u2"]
    assert seen[0].url.raw_path == b"/api/sessions/t%201/s%2F1/audience" and seen[0].headers["x-key"] == "s"
    assert await a.current("t 1", "s/1") is None  # the wire carries no live state


@pytest.mark.parametrize("tenant,session", [("", "s"), ("t", ""), ("acme", "."), ("acme", ".."), ("..", ".."), (".", "s")])
async def test_http_session_audience_refuses_a_missing_id_without_asking(tenant, session):
    def handler(req):
        raise AssertionError("the host must not be asked")

    assert await audience_adapter(handler).audience(tenant, session) == []


async def test_http_session_audience_unknown_session_is_empty():
    assert await audience_adapter(lambda req: httpx.Response(404)).audience("t", "s") == []


async def test_http_session_audience_empty_list_stays_empty():
    a = audience_adapter(lambda req: httpx.Response(200, json=audience_body(members=())))
    assert await a.audience("t", "s") == []


@pytest.mark.parametrize("response", [
    httpx.Response(500), httpx.Response(503), httpx.Response(401), httpx.Response(302, headers={"location": "http://x"}),
    httpx.Response(204),
    httpx.Response(200, content=b"not json"),
    httpx.Response(200, json=["u1"]),
    httpx.Response(200, json={"tenant_id": "t", "session_id": "s"}),
    httpx.Response(200, json=audience_body(members=())| {"audience": "u1"}),
    httpx.Response(200, json={"tenant_id": "t", "session_id": "s", "audience": ["u1", 7]}),
    httpx.Response(200, json={"tenant_id": "t", "session_id": "s", "audience": ["u1", ""]}),
    httpx.Response(200, json={"session_id": "s", "audience": ["u1"]}),
    httpx.Response(200, json=audience_body("other-tenant")),
    httpx.Response(200, json=audience_body(session="other-session")),
])
async def test_http_session_audience_fails_closed_on_anything_else(response):
    with pytest.raises((httpx.HTTPStatusError, ValueError)):
        await audience_adapter(lambda req: response).audience("t", "s")


@pytest.mark.parametrize("response", [None, httpx.Response(500, text="sekret-value")])
async def test_http_session_audience_errors_leak_no_secret(response, caplog):
    def handler(req):
        if response is None:
            raise httpx.ReadTimeout("slow", request=req)
        return response

    a = mk(H.HttpSessionContext, handler, auth_header=("x-key", "sekret-value"))
    with pytest.raises((httpx.ReadTimeout, httpx.HTTPStatusError)) as caught:
        await a.audience("t", "s")
    assert "sekret-value" not in str(caught.value) and "sekret-value" not in caplog.text


@pytest.mark.parametrize("cls", [
    H.HttpTokenVerifier, H.HttpPrincipalResolver, H.HttpDocumentSource,
    H.HttpResultSink, H.HttpNotificationSink, H.HttpSessionContext,
])
def test_http_adapters_refuse_credentials_in_base_url(cls):
    with pytest.raises(ValueError) as caught:
        cls("https://u:secret@h")
    assert "secret" not in str(caught.value)


@pytest.mark.parametrize("body", [{"tenant_id": "", "user_id": ""}, {"tenant_id": "t", "user_id": ""}, {"tenant_id": "", "user_id": "u"}])
async def test_the_http_verifier_refuses_an_identity_without_tenant_or_user(body):
    verifier = H.HttpTokenVerifier("http://host", transport=httpx.MockTransport(lambda r: httpx.Response(200, json=body)))
    with pytest.raises(ValueError, match="verify returned no tenant or user") as raised:
        await verifier.verify("tok")
    assert "tok" not in str(raised.value)
