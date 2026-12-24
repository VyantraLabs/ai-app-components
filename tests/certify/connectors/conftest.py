"""Connectors suite fixtures. Deployed mode: the job API URL and three identities (alice: tenant A, source administrator; bob:
tenant A, member only; carol: tenant B). Library mode: the adopter module. Options (config file `options:`) are in tests/certify/README.md."""
import importlib

import pytest
from connectors_kit import AUTHORIZE, Api

from aiplane.certify import NotCertifiable

COMPONENT = "connectors"


@pytest.fixture(scope="session")
def api(cfg) -> Api:
    if COMPONENT not in cfg.urls:
        raise NotCertifiable("no job API URL configured for the connector routes (deployed mode)")
    return Api(cfg.urls[COMPONENT].rstrip("/"))


@pytest.fixture(scope="session")
def routes(api):
    """The connector routes are mounted only when connector manifests are configured; without them nothing here can be checked."""
    if api.call("POST", AUTHORIZE).status_code == 404:
        raise NotCertifiable("the job API does not mount the connector routes: configure files.connectorManifests (shape connectors)")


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
def options(cfg) -> dict:
    return cfg.options


@pytest.fixture(scope="session")
def connector_module(options):
    name = options.get("connector_module")
    if not name:
        raise NotCertifiable("library mode: no --connector-module given")
    return importlib.import_module(name)


@pytest.fixture
def make_rig(connector_module):
    """Rigs of the adopter's connector (a harness, two tenants, the fake upstream); closed after the test."""
    from connectors_kit import Rig
    made = []

    def make(**kw):
        made.append(Rig(connector_module, **kw))
        return made[-1]

    yield make
    for rig in made:
        rig.close()
