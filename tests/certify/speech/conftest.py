"""Speech suite fixtures. Deployed mode needs the job API URL (urls.speech) and the stub host's three identities; library mode needs nothing."""
import pytest
from speech_kit import Api

from aiplane.certify import NotCertifiable


@pytest.fixture(scope="session")
def api(cfg) -> Api:
    if "speech" not in cfg.urls:
        raise NotCertifiable("deployed mode: no URL configured for the job API (urls.speech); library-mode checks ran without it")
    return Api(cfg.urls["speech"].rstrip("/"))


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
def contract(cfg):
    return cfg.speech


@pytest.fixture(scope="session")
def seeded(api, alice, carol, contract):
    """The seed contract is in place. Missing data is a FAILURE (it cannot be told from lost data), with the fix in the message."""
    from speech_kit import texts

    from aiplane.certify import ensure
    ensure(texts(api.rows(contract.member_session, alice)) == contract.visible,
           "seed contract: the member session does not hold exactly the expected live transcript; seed it (deploy/local/certify/speech.sh does)")
    ensure(texts(api.rows(contract.other_session, carol)) == contract.other_visible,
           "seed contract: the other tenant's session does not hold the expected transcript; seed it")
