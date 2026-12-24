"""Sources and parsing suite fixtures. `urls.sources` is the job API, `urls.retrieval` is retrieval's API (where parsing results are read)."""
import pytest
from sources_kit import A_DOCS, B_DOC, Api, chunk_ids, ensure, ingest, items

from aiplane.certify import NotCertifiable

COMPONENT = "sources"


@pytest.fixture(scope="session")
def jobs(cfg) -> Api:
    if COMPONENT not in cfg.urls:
        raise NotCertifiable("no job API URL configured (--url, urls.sources)")
    return Api(cfg.urls[COMPONENT].rstrip("/"))


@pytest.fixture(scope="session")
def retr(cfg) -> Api:
    if "retrieval" not in cfg.urls:
        raise NotCertifiable("no retrieval URL configured (urls.retrieval): parsing results are read through search")
    return Api(cfg.urls["retrieval"].rstrip("/"))


def _token(cfg, name: str) -> str:
    token = getattr(cfg.tokens, name)
    if not token:
        raise NotCertifiable(f"no {name} token configured")
    return token


@pytest.fixture(scope="session")
def alice(cfg) -> str:
    return _token(cfg, "authorised")


@pytest.fixture(scope="session")
def bob(cfg) -> str:
    return _token(cfg, "unauthorised")


@pytest.fixture(scope="session")
def carol(cfg) -> str:
    return _token(cfg, "other_tenant")


@pytest.fixture(scope="session")
def ingested(jobs, retr, alice, carol):
    """The host's documents ingested through the job API (an upsert, so a rerun is harmless); returns each document's chunk ids."""
    for token, ids in ((alice, [d.doc_id for d in A_DOCS]), (carol, [B_DOC.doc_id])):
        st = ingest(jobs, token, ids)
        bad = {k: v["error"] for k, v in items(st).items() if v["state"] != "done"}
        ensure(st["state"] == "completed" and not bad and set(items(st)) == set(ids), f"seeding by pack_ingest ended {st['state']}: {bad}")
    chunks = {(d.tenant, d.doc_id): chunk_ids(retr, alice if d.tenant == "a" else carol, d) for d in (*A_DOCS, B_DOC)}
    ensure(all(chunks.values()), f"documents with no chunk after ingest: {sorted(k for k, v in chunks.items() if not v)}")
    return chunks


def pytest_collection_modifyitems(items):
    """The first parse of a fresh deployment is the only one that really parses (results are cached by content): the check that kills
    worker-parse in the middle of it runs before anything ingests."""
    items.sort(key=lambda i: "first_parse" not in i.name)
