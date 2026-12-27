"""SQL builder unit tests (always run) and a real-PostgreSQL integration test (skips cleanly)."""
import re
import uuid

import pytest
from support.tenant_backstop import assert_tenant_backstop, shared_connection_factory

from aiplane.core.models import SearchScope
from aiplane.retrieval.pgstore import (
    build_hybrid_sql,
    build_params,
    parse_vector,
    vector_literal,
)

pytest_plugins = ["support.pg"]

ACCESS = "cardinality(acl_principals) = 0 OR acl_principals && %(principals)s::text[]"


def test_sql_has_access_predicate_in_both_ctes_before_ranking():
    sql = build_hybrid_sql(SearchScope())
    kw = sql[sql.index("kw AS"): sql.index("vec AS")]
    vec = sql[sql.index("vec AS"): sql.index("fused AS")]
    for cte in (kw, vec):
        assert "tenant_id = %(tenant_id)s" in cte and ACCESS in cte
        assert cte.index(ACCESS) < cte.rindex("ORDER BY")  # filter precedes ranking
    assert "websearch_to_tsquery" in sql and "ts_rank_cd" in sql and "<=>" in sql
    assert "doc_ids" not in sql and "collection_ids" not in sql
    assert "c.tenant_id = %(tenant_id)s" in sql  # final join is tenant-scoped too


def test_sql_scope_clauses_in_both_ctes():
    sql = build_hybrid_sql(SearchScope(doc_ids=["a"], collection_ids=["c"]))
    assert sql.count("doc_id = ANY(%(doc_ids)s::text[])") == 2
    assert sql.count("collection_id = ANY(%(collection_ids)s::text[])") == 2
    assert sql.count(ACCESS) == 2


def test_params_cover_every_placeholder():
    for scope in (SearchScope(), SearchScope(doc_ids=["a"]), SearchScope(collection_ids=["c"], doc_ids=[])):
        sql = build_hybrid_sql(scope)
        params = build_params("t1", {"g2", "g1"}, "q text", [0.5, 1.0], scope, 8)
        assert set(re.findall(r"%\((\w+)\)s", sql)) == set(params)
    p = build_params("t1", {"g2", "g1"}, "q", [0.5, 1.0], SearchScope(), 8)
    assert p["principals"] == ["g1", "g2"] and p["qvec"] == "[0.5,1.0]" and p["rrf_k"] == 60
    assert p["limit"] == 8 and p["candidates"] >= 50


def test_vector_roundtrip_and_schema_placeholder():
    assert parse_vector(vector_literal([0.25, -1.0, 3.0])) == [0.25, -1.0, 3.0]
    from importlib import resources

    ddl = resources.files("aiplane.retrieval").joinpath("schema.sql").read_text("utf-8")
    assert "vector(__DIM__)" in ddl and "USING hnsw" in ddl and "USING gin (tsv)" in ddl
    assert "USING gin (acl_principals)" in ddl and "nullif(current_setting(" in ddl
    assert "FORCE ROW LEVEL SECURITY" in ddl and "ARRAY['ai_documents', 'ai_sections', 'ai_chunks']" in ddl


# ---------------------------------------------------------------- integration


@pytest.mark.integration
async def test_postgres_store_end_to_end(pg_app_conninfo):
    import psycopg
    from ret_helpers import blob

    from aiplane.core.llm import FakeLLM
    from aiplane.retrieval.chunking import chunk_tree
    from aiplane.retrieval.embedder import CachedEmbedder
    from aiplane.retrieval.parsing import MarkdownParser
    from aiplane.retrieval.pgstore import PostgresChunkStore

    app_url = pg_app_conninfo
    store = PostgresChunkStore(app_url)
    await store.create_schema(64)
    await store.create_schema(64)  # idempotent

    emb = CachedEmbedder(FakeLLM(), "m")

    async def add(text, doc_id, tenant="t1", acl=None, collection=None):
        tree = MarkdownParser().parse(blob(text, doc_id=doc_id, tenant=tenant))
        cs = await emb.embed_chunks(chunk_tree(tree, acl_principals=acl, collection_id=collection), tenant, {})
        await store.upsert_document(tree, cs, collection_id=collection, acl_principals=acl)

    async def find(q, principals=(), tenant="t1", scope=None, limit=10):
        vec = await emb.embed_query(q, tenant)
        got = await store.hybrid_search(tenant, set(principals), q, vec, scope or SearchScope(), limit)
        return [p.chunk_id for p in got]

    await add("# W\nboard secret budget numbers\n", "wide", collection="c1")
    await add("# F\nboard secret budget finance only\n", "fin", acl=["g:finance"], collection="c1")
    await add("# L\nboard secret budget legal only\n", "leg", acl=["g:legal"], collection="c2")
    await add("# O\nboard secret budget other tenant\n", "oth", tenant="t2")

    q = "board secret budget"
    assert set(await find(q)) == {"wide:s0:0"}
    assert set(await find(q, ["g:finance"])) == {"wide:s0:0", "fin:s0:0"}
    assert set(await find(q, ["g:finance", "g:legal"])) == {"wide:s0:0", "fin:s0:0", "leg:s0:0"}
    assert await find(q, ["g:finance", "g:legal"], tenant="t2") == ["oth:s0:0"]
    assert set(await find(q, ["g:finance", "g:legal"], scope=SearchScope(collection_ids=["c2"]))) == {"leg:s0:0"}
    assert set(await find(q, ["g:finance"], scope=SearchScope(doc_ids=["fin"]))) == {"fin:s0:0"}
    assert await find(q, ["g:finance", "g:legal"], limit=1) != []

    assert await store.get_section_text("t1", "fin", "s0") == "board secret budget finance only"
    assert await store.get_section_text("t1", "fin", "s0", {"g:x"}) is None
    assert [o["title"] for o in await store.get_outline("t1", "fin", {"g:finance"})] == ["F"]
    assert await store.get_outline("t2", "fin") is None
    hashes = await store.existing_hashes("t1", "wide")
    assert len(hashes) == 1 and len(next(iter(hashes.values()))) == 64

    await store.set_document_acl("t1", "leg", ["g:finance"])
    assert set(await find(q, ["g:finance"])) == {"wide:s0:0", "fin:s0:0", "leg:s0:0"}
    assert await store.get_outline("t1", "leg", {"g:finance"}) is not None
    await store.set_document_acl("t2", "leg", ["g:x"])  # other tenant: no effect
    await store.set_document_acl("t1", "leg", ["g:legal"])

    await add("# W\nreplaced words only\n", "wide")
    assert await store.get_section_text("t1", "wide", "s0") == "replaced words only"
    assert len(await store.existing_hashes("t1", "wide")) == 1
    await store.delete_document("t1", "wide")
    assert await store.get_outline("t1", "wide") is None
    assert "wide:s0:0" not in await find(q)

    # row-level security: without the tenant setting a plain connection sees nothing
    async with await psycopg.AsyncConnection.connect(app_url) as conn:
        assert (await (await conn.execute("SELECT count(*) FROM ai_chunks")).fetchone())[0] == 0
        await conn.execute("SELECT set_config('aiplane.tenant_id', 't2', false)")
        rows = await (await conn.execute("SELECT DISTINCT tenant_id FROM ai_chunks")).fetchall()
        assert rows == [("t2",)]


@pytest.mark.integration
async def test_a_pooled_connection_that_sets_no_tenant_sees_and_writes_nothing(pg_app_conninfo):
    import psycopg
    from ret_helpers import blob

    from aiplane.core.llm import FakeLLM
    from aiplane.retrieval.chunking import chunk_tree
    from aiplane.retrieval.embedder import CachedEmbedder
    from aiplane.retrieval.parsing import MarkdownParser
    from aiplane.retrieval.pgstore import PostgresChunkStore

    await PostgresChunkStore(pg_app_conninfo).create_schema(64)
    tenant = f"t-{uuid.uuid4().hex[:8]}"
    tree = MarkdownParser().parse(blob("# W\nboard budget numbers\n", doc_id="d1", tenant=tenant))
    chunks = await CachedEmbedder(FakeLLM(), "m").embed_chunks(chunk_tree(tree), tenant, {})
    async with await psycopg.AsyncConnection.connect(pg_app_conninfo) as conn:
        await PostgresChunkStore(connection_factory=shared_connection_factory(conn)).upsert_document(tree, chunks)
        await assert_tenant_backstop(
            conn,
            ["ai_documents", "ai_sections", "ai_chunks"],
            "INSERT INTO ai_documents (tenant_id, doc_id) VALUES ('', 'x')",
        )


@pytest.mark.integration
async def test_create_schema_uses_the_connection_factory(pg_app_conninfo):
    from contextlib import asynccontextmanager

    import psycopg

    from aiplane.retrieval.pgstore import PostgresChunkStore

    opened = []

    @asynccontextmanager
    async def factory():
        async with await psycopg.AsyncConnection.connect(pg_app_conninfo) as conn:
            opened.append(conn)
            yield conn

    await PostgresChunkStore(connection_factory=factory).create_schema(4)
    assert len(opened) == 1
    async with await psycopg.AsyncConnection.connect(pg_app_conninfo) as conn:
        assert (await (await conn.execute("SELECT to_regclass('ai_chunks')")).fetchone())[0] == "ai_chunks"


@pytest.mark.integration
async def test_postgres_audience_search_filters_in_the_query(pg_app_conninfo):
    from ret_helpers import blob

    from aiplane.core.adapters.memory import InMemoryPrincipalResolver
    from aiplane.core.llm import FakeLLM
    from aiplane.core.models import SearchRequest
    from aiplane.retrieval.embedder import CachedEmbedder
    from aiplane.retrieval.pgstore import PostgresChunkStore
    from aiplane.retrieval.service import RetrievalService

    store = PostgresChunkStore(pg_app_conninfo)
    await store.create_schema(64)
    tenant = f"t-{uuid.uuid4().hex[:8]}"
    service = RetrievalService(store, CachedEmbedder(FakeLLM(), "m"), InMemoryPrincipalResolver({
        (tenant, "ann"): {"g:shared", "u:ann"}, (tenant, "bob"): {"g:shared"},
    }))
    for doc_id, acl in (("shared", ["g:shared"]), ("wide", []), ("ann", ["u:ann"]), ("gone", ["__nobody__"])):
        await service.ingest(blob(f"# H\n\nbudget {doc_id}\n", doc_id=doc_id, tenant=tenant, acl_principals=acl))
    hits = await service.search(SearchRequest(
        tenant_id=tenant, user_id="ann", query="budget", audience=["ann", "bob"], k=8))
    assert {p.citation.doc_id for p in hits} == {"shared", "wide"}
