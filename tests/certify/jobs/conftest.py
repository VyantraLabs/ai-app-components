"""Jobs suite fixtures: its URL, the three identities, tenant ids learned through the API. Public API only (HTTP)."""
import pytest
from jobs_kit import Api, tenant_of

from aiplane.certify import NotCertifiable

COMPONENT = "jobs"


@pytest.fixture(scope="session")
def api(cfg) -> Api:
    if COMPONENT not in cfg.urls:
        raise NotCertifiable("no jobs URL configured")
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
def tenant_a(api, alice) -> str:
    return tenant_of(api, alice)


@pytest.fixture(scope="session")
def tenant_b(api, carol) -> str:
    return tenant_of(api, carol)
