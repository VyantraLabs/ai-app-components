import asyncio
import json

import httpx
import pytest
from connectors_helpers import IDENT, StubBroker, build, conn, public

from aiplane.connectors.bindings import executor_for
from aiplane.connectors.bindings import mapping as mp
from aiplane.connectors.bindings.rest import RestExecutor
from aiplane.connectors.contracts import ConnectorManifest, OperationSpec
from aiplane.connectors.errors import (
    ConnectorTimeout,
    InvalidArguments,
    ResponseTooLarge,
    UpstreamError,
)

# ---------------------------------------------------------------- path evaluator

DATA = {
    "value": [
        {"hitsContainers": [{"hits": [{"id": 1, "r": {"n": "a"}}, {"id": 2}]}, {"hits": [{"id": 3}]}]},
        {"hitsContainers": [{"hits": []}]},
    ],
    "@odata.nextLink": "https://x/next", "a.b": 5, "list": [10, 20, 30], "flag": False, "empty": "", "obj": {},
}


def test_select_dotted_star_index_and_quoted():
    assert mp.flatten_items(DATA, "value[*].hitsContainers[*].hits") == [{"id": 1, "r": {"n": "a"}}, {"id": 2}, {"id": 3}]
    assert mp.select(DATA, "list[1]") == [20]
    assert mp.select(DATA, "list[9]") == []
    assert mp.select(DATA, '["@odata.nextLink"]') == ["https://x/next"]
    assert mp.select(DATA, "['a.b']") == [5]
    assert mp.select(DATA, "") == [DATA] and mp.select(DATA, "$") == [DATA]
    assert mp.select(DATA, "missing.deeper") == []
    assert mp.flatten_items(DATA, "list") == [10, 20, 30]


def test_select_rejects_code_like_paths():
    for bad in ("__class__()", "a;b", "a[__import__('os')]", "a b"):
        with pytest.raises(ValueError):
            mp.select(DATA, bad)


def test_value_specs():
    assert mp.value_of(DATA, "list[0]") == 10
    assert mp.value_of(DATA, "missing|list[2]") == 30
    assert mp.value_of(DATA, "flag|list[0]") == 10          # False and "" are skipped in alternations
    assert mp.value_of(DATA, "?obj") is True and mp.value_of(DATA, "?nope") is False
    assert mp.value_of(DATA, "eq:list[0]=10") is True and mp.value_of(DATA, "eq:list[0]=11") is False
    assert mp.value_of(DATA, "const:xyz") == "xyz"
    assert mp.value_of(DATA, None) is None


def test_next_cursor_markers():
    assert mp.next_cursor({"n": "N", "d": "D"}, {"more": "n", "final": "d"}) == "more:N"
    assert mp.next_cursor({"d": "D"}, {"more": "n", "final": "d"}) == "done:D"
    assert mp.next_cursor({}, {"more": "n", "final": "d"}) is None
    assert mp.next_cursor({"n": "N"}, "n") == "N"


# ---------------------------------------------------------------- templates

def test_render_missing_args_omit():
    assert mp.render("a {x} b", {"x": 1}) == "a 1 b"
    assert mp.render("{x}-{y}", {"x": 1}) is None
    assert mp.render("{x}", {"x": True}) == "true"


def test_filters_escape_injection():
    assert mp.render("q '{t|gq}'", {"t": "a'b\\c"}) == "q 'a\\'b\\\\c'"
    # a classic breakout attempt stays inside the quotes
    evil = "x' or name contains '"
    out = mp.render("fullText contains '{t|gq}'", {"t": evil})
    assert out == "fullText contains 'x\\' or name contains \\''"
    assert mp.render('"{t|kql}"', {"t": 'a" OR path:secret'}) == '"a  OR path:secret"'
    assert mp.render('"{t|kql}"', {"t": 'x\\"y\n'}).count('"') == 2
    assert mp.render("{c|bare}", {"c": "more:abc"}) == "abc" and mp.render("{c|bare}", {"c": "done:abc"}) == "abc"
    with pytest.raises(ValueError):
        mp.render("{c|nope}", {"c": "x"})


def test_render_path_encodes_and_rejects():
    assert mp.render_path("/f/{a}/c", {"a": "b!x y/z"}) == "/f/b!x%20y%2Fz/c"
    for bad in ("..", "a..b", "x\ny", "\x00", ""):
        with pytest.raises(InvalidArguments):
            mp.render_path("/f/{a}", {"a": bad})
    with pytest.raises(InvalidArguments):
        mp.render_path("/f/{a}", {})


def test_render_json_keeps_types_and_drops_missing():
    tmpl = {"q": "'{t|gq}'", "size": "{n}", "tags": ["a", "{opt}"], "n2": {"k": "{missing}"}, "lit": 3}
    assert mp.render_json(tmpl, {"t": "x", "n": 5}) == {"q": "'x'", "size": 5, "tags": ["a"], "n2": {}, "lit": 3}


# ---------------------------------------------------------------- REST executor

def manifest(**cfg):
    base = {
        "method": "GET", "path": "/items/{id}", "query": {"q": "{q}", "n": "{n}", "fixed": "1"},
        "headers": {"X-Static": "yes"},
        "response": {
            "items": "data.rows", "passage": {"text": "t", "title": "ttl", "url": "u", "id": "id"},
            "file": {"item_id": "id", "name": "ttl", "size": "sz", "is_folder": "?dir"},
            "next_cursor": "data.next",
        },
    }
    base.update(cfg)
    return ConnectorManifest(
        name="demo", version="1", binding="rest", base_url="https://api.example.com/v2",
        allowed_hosts=["api.example.com"], auth_mode="api_key",
        operations=[OperationSpec(
            name="find", kind="search", timeout_s=1.0, max_response_bytes=2000, binding_config=base,
            input_schema={"type": "object", "required": ["id"], "additionalProperties": False,
                          "properties": {"id": {"type": "string"}, "q": {"type": "string"}, "n": {"type": "integer"}}},
        ), OperationSpec(
            name="get", kind="fetch", max_response_bytes=100, binding_config={"path": "/blob", "response": {"content": True}},
        )],
    )


ROWS = {"data": {"rows": [
    {"id": "d1", "t": "first text", "ttl": "T1", "u": "https://u/1", "sz": "42"},
    {"id": "d2", "t": "second", "ttl": "T2", "dir": {}},
    {"t": "no id", "ttl": "T3"},
], "next": "N1"}}


async def run(m, args, handler, op="find", token="tok"):
    h, audit, *_ = build(m, handler, broker=StubBroker(token))
    return await h.invoke(IDENT, "c1", op, args, include_raw=True), audit


def ok_handler(seen):
    def h(request):
        seen.append(request)
        return httpx.Response(200, json=ROWS)
    return h


async def test_rest_request_and_mapping():
    seen = []
    m = manifest()
    h, *_ = build(m, ok_handler(seen), connections=[conn(m)])
    res = await h.invoke(IDENT, "c1", "find", {"id": "a/b c", "q": "hello world"})
    req = seen[0]
    assert req.url.raw_path.decode().startswith("/v2/items/a%2Fb%20c?")
    assert dict(req.url.params) == {"q": "hello world", "fixed": "1"}      # n omitted: arg missing
    assert req.headers["authorization"] == "Bearer tok-123" and req.headers["x-static"] == "yes"
    assert [p.chunk_id for p in res.passages] == ["demo:d1", "demo:d2", "demo:hit2"]
    assert [p.text for p in res.passages] == ["first text", "second", "no id"]
    assert res.passages[0].score > res.passages[1].score > res.passages[2].score
    c = res.passages[0].citation
    assert c.doc_id == "d1" and c.external_source == "demo" and c.heading_path == ["T1"]
    assert [(f.item_id, f.size, f.is_folder) for f in res.files] == [("d1", 42, False), ("d2", None, True)]
    assert res.next_cursor == "N1"
    assert res.raw is None                                                  # stripped by default


async def test_include_raw_is_opt_in():
    m = manifest()
    res, _ = await run(m, {"id": "x"}, ok_handler([]))
    assert res.raw["data"]["next"] == "N1"


async def test_args_validated_before_any_traffic():
    seen = []
    m = manifest()
    h, _audit, *_ = build(m, ok_handler(seen))
    for bad in ({}, {"id": 5}, {"id": "x", "extra": 1}, {"id": "x", "n": "no"}):
        with pytest.raises(InvalidArguments) as ei:
            await h.invoke(IDENT, "c1", "find", bad)
        assert "invalid arguments at $" in str(ei.value)
    assert seen == []
    ex = RestExecutor()
    with pytest.raises(InvalidArguments):
        from aiplane.connectors.egress import EgressGuard, guarded_client
        g = EgressGuard(["api.example.com"], public)
        await ex.execute(m, conn(m), m.operation("find"), {}, token=None, client=guarded_client(g), guard=g)


async def test_path_traversal_args_rejected():
    seen = []
    m = manifest()
    h, *_ = build(m, ok_handler(seen))
    for bad in ("../admin", "a/../b", "x\ny"):
        with pytest.raises(InvalidArguments):
            await h.invoke(IDENT, "c1", "find", {"id": bad})
    assert seen == []


async def test_forbidden_manifest_header_refused_at_runtime():
    m = manifest(headers={"Authorization": "Bearer stolen"})
    h, *_ = build(m, ok_handler([]))
    with pytest.raises(InvalidArguments):
        await h.invoke(IDENT, "c1", "find", {"id": "x"})


async def test_http_errors_become_upstream_errors_without_body():
    m = manifest()
    h, *_ = build(m, lambda r: httpx.Response(500, text="SECRET-BODY"))
    with pytest.raises(UpstreamError) as ei:
        await h.invoke(IDENT, "c1", "find", {"id": "x"})
    assert ei.value.status == 500 and "SECRET-BODY" not in str(ei.value)


async def test_streaming_cap_search_truncates_and_stops_reading():
    sent = {"n": 0}

    class Stream(httpx.AsyncByteStream):
        async def __aiter__(self):
            for _ in range(100_000):
                sent["n"] += 500
                yield b"x" * 500

    m = manifest()
    h, *_ = build(m, lambda r: httpx.Response(200, stream=Stream(), headers={"content-type": "application/json"}))
    res = await h.invoke(IDENT, "c1", "find", {"id": "x"})
    assert res.truncated and not res.passages
    assert sent["n"] <= 2000 + 1000                                          # cap 2000, never reads on


async def test_streaming_cap_fetch_raises():
    m = manifest()
    h, *_ = build(m, lambda r: httpx.Response(200, content=b"y" * 5000, headers={"content-type": "application/pdf"}))
    with pytest.raises(ResponseTooLarge):
        await h.invoke(IDENT, "c1", "get", {})


async def test_content_response_and_type():
    m = manifest()
    h, *_ = build(m, lambda r: httpx.Response(200, content=b"%PDF", headers={"content-type": "application/pdf"}))
    res = await h.invoke(IDENT, "c1", "get", {})
    assert res.content == b"%PDF" and res.content_type == "application/pdf"


async def test_timeout_enforced_for_slow_and_for_transport_timeouts():
    class Slow(httpx.AsyncByteStream):
        async def __aiter__(self):
            await asyncio.sleep(5)
            yield b"{}"

    m = manifest()
    h, *_ = build(m, lambda r: httpx.Response(200, stream=Slow()))
    with pytest.raises(ConnectorTimeout):
        await h.invoke(IDENT, "c1", "find", {"id": "x"})

    def boom(request):
        raise httpx.ConnectTimeout("t", request=request)
    h, *_ = build(m, boom)
    with pytest.raises(ConnectorTimeout):
        await h.invoke(IDENT, "c1", "find", {"id": "x"})


async def test_network_error_and_bad_json():
    m = manifest()

    def boom(request):
        raise httpx.ConnectError("dns", request=request)
    h, *_ = build(m, boom)
    with pytest.raises(UpstreamError):
        await h.invoke(IDENT, "c1", "find", {"id": "x"})
    h, *_ = build(m, lambda r: httpx.Response(200, content=b"<html>"))
    with pytest.raises(UpstreamError):
        await h.invoke(IDENT, "c1", "find", {"id": "x"})


async def test_post_body_template_and_url_arg_safety():
    seen = []
    m = manifest(method="POST", path="/search", body={"query": "{q}", "limit": "{n}", "o": {"x": "{nope}"}},
                 url_arg="cursor")
    m.operations[0].input_schema = {}
    h, *_ = build(m, ok_handler(seen))
    await h.invoke(IDENT, "c1", "find", {"q": "hi", "n": 3})
    assert json.loads(seen[0].content) == {"query": "hi", "limit": 3, "o": {}}
    await h.invoke(IDENT, "c1", "find", {"cursor": "more:https://api.example.com/v2/search?page=2"})
    assert str(seen[1].url) == "https://api.example.com/v2/search?page=2" and not seen[1].url.params.get("q")
    for evil in ("https://evil.example.net/x", "http://api.example.com/x", "https://u:p@api.example.com/x"):
        with pytest.raises(InvalidArguments):
            await h.invoke(IDENT, "c1", "find", {"cursor": evil})
    assert len(seen) == 2


async def test_path_variants():
    seen = []
    m = manifest(path="/a", path_variants=[{"when": "id", "path": "/b/{id}"}])
    h, *_ = build(m, ok_handler(seen))
    await h.invoke(IDENT, "c1", "find", {"id": "z"})
    assert seen[0].url.path == "/v2/b/z"


def test_binding_registry():
    from aiplane.connectors.bindings.plugin import PluginExecutor
    assert isinstance(executor_for("rest"), RestExecutor)
    assert isinstance(executor_for("plugin"), PluginExecutor)
    for b in ("mcp", "a2a"):
        with pytest.raises(NotImplementedError, match=f"binding '{b}' is designed but not built"):
            executor_for(b)
    with pytest.raises(ValueError):
        executor_for("soap")
