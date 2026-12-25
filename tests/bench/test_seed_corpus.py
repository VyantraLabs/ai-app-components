"""The bench corpus generator: deterministic, realistic access lists, the stub's embeddings, and (integration) a real COPY under row-level security."""
from __future__ import annotations

import collections
import importlib.resources
import json

import pytest

from bench import seed_corpus as sc
from deploy.stubhost import stubhost

pytest_plugins = ["support.pg"]


def test_rows_are_deterministic_and_embeddings_are_the_stubs_own():
    first, second = sc.document_rows("t03", 7, 16), sc.document_rows("t03", 7, 16)
    assert first == second
    doc, sections, chunks = first
    assert len(sections) == sc.SECTIONS_PER_DOC and len(chunks) == sc.CHUNKS_PER_DOC
    row = dict(zip(sc.CHUNK_COLUMNS.replace(" ", "").split(","), chunks[3], strict=True))
    assert row["tenant_id"] == "t03" and row["doc_id"] == "t03-d00007" and row["chunk_id"].startswith("t03-d00007:s0:")
    assert row["embedding"] == sc.vector_literal(stubhost.embed(row["text"], 16))
    assert len(row["text"].split()) == sc.WORDS_PER_CHUNK and row["acl_principals"] == doc[4]
    assert sc.document_rows("t04", 7, 16)[2][3][5] != row["text"]  # another tenant, other text


def test_access_lists_follow_the_documented_mix_and_name_real_principals():
    seen = collections.Counter()
    for tenant in ("t01", "t02", "t03", "t04"):
        for n in range(500):
            acl = sc.doc_acl(tenant, n)
            seen["open" if not acl else "groups" if acl[0].startswith("group:") and len(acl) == 1 else "users" if acl[0].startswith("user:") else "two-groups"] += 1
    total = sum(seen.values())
    assert 0.55 < seen["open"] / total < 0.65 and 0.20 < seen["groups"] / total < 0.30
    assert 0.07 < seen["users"] / total < 0.13 and 0.02 < seen["two-groups"] / total < 0.08
    granted = {f"group:{stubhost.bench_group(f'u{u}')}" for u in range(1, sc.USERS + 1)}
    assert all(a in granted or a.startswith("user:u") for n in range(200) for a in sc.doc_acl("t01", n))


def test_vocabulary_is_valid_and_vector_literals_have_the_right_width():
    assert len(set(sc.VOCAB)) == len(sc.VOCAB) >= 100
    literal = sc.vector_literal(stubhost.embed("harbour pier", 32))
    assert literal.startswith("[") and literal.endswith("]") and literal.count(",") == 31


def test_a_per_tenant_count_that_is_not_whole_documents_is_refused():
    with pytest.raises(SystemExit, match="multiple of 20"):
        sc.load("postgresql://unused", 1, 30, 8)


def test_k6_scripts_read_the_same_vocabulary_file():
    assert json.loads(importlib.resources.files("bench").joinpath("vocab.json").read_text()) == sc.VOCAB


def test_copy_loads_whole_documents_per_tenant_under_row_level_security_and_resumes(pg_app_conninfo):
    import psycopg

    dim = 8
    with psycopg.connect(pg_app_conninfo, autocommit=True) as conn:
        conn.execute(importlib.resources.files("aiplane.retrieval").joinpath("schema.sql").read_text("utf-8").replace("__DIM__", str(dim)))
    assert sc.load(pg_app_conninfo, 2, 40, dim) == 80
    assert sc.load(pg_app_conninfo, 2, 40, dim) == 0   # already there
    assert sc.load(pg_app_conninfo, 2, 60, dim) == 40  # only the missing document of each tenant
    with psycopg.connect(pg_app_conninfo) as conn:
        assert conn.execute("SELECT count(*) FROM ai_chunks").fetchone()[0] == 0  # no tenant set: row-level security hides everything
        conn.execute("SELECT set_config('aiplane.tenant_id', 't02', true)")
        n, with_vector, with_acl = conn.execute(
            "SELECT count(*), count(embedding), count(*) FILTER (WHERE cardinality(acl_principals) > 0) FROM ai_chunks").fetchone()
        assert n == 60 and with_vector == 60 and 0 <= with_acl <= 60
        assert conn.execute("SELECT count(*) FROM ai_chunks WHERE doc_id NOT LIKE 't02-%'").fetchone()[0] == 0
