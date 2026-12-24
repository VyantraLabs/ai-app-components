"""Retrieval suite fixtures: its URL, the three identities, the seed contract. Public API only (HTTP)."""
import pytest
from retrieval_kit import Api

from aiplane.certify import NotCertifiable, ensure

COMPONENT = "retrieval"


@pytest.fixture(scope="session")
def api(cfg) -> Api:
    if COMPONENT not in cfg.urls:
        raise NotCertifiable("no retrieval URL configured")
    return Api(cfg.urls[COMPONENT].rstrip("/"))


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
def docs_a(cfg):
    return [d for d in cfg.documents if d.tenant == "a"]


@pytest.fixture(scope="session")
def docs_b(cfg):
    return [d for d in cfg.documents if d.tenant == "b"]


@pytest.fixture(scope="session")
def restricted(docs_a):
    found = [d for d in docs_a if d.restricted]
    if not found:
        raise NotCertifiable("the seed contract has no restricted document in tenant a")
    return found


@pytest.fixture(scope="session")
def seeded(api, alice, carol, docs_a, docs_b):
    """The seed contract is in place. Missing data is a FAILURE (it cannot be told from lost data), with the fix in the message."""
    for token, docs, who in ((alice, docs_a, "authorised"), (carol, docs_b, "other-tenant")):
        for d in docs:
            ids = {p["citation"]["doc_id"] for p in api.passages(token, d.phrase)}
            ensure(d.doc_id in ids, f"seed contract: document {d.doc_id!r} (tenant {d.tenant}) not found for the {who} user; "
                                    "run python -m aiplane.certify seed, or index it through your host")
