"""Chat suite fixtures: its URL, the identities, the seed contract, the optional observers (gateway, real-time). Public API only."""
import pytest
from agents_kit import Chat, Listener, Seen

from aiplane.certify import NotCertifiable, ensure

COMPONENT = "agents"


@pytest.fixture(scope="session")
def chat(cfg) -> Chat:
    if COMPONENT not in cfg.urls:
        raise NotCertifiable("no chat API URL configured")
    return Chat(cfg.urls[COMPONENT].rstrip("/"))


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
def seen(cfg) -> Seen:
    if "gateway_seen" not in cfg.urls:
        raise NotCertifiable("no gateway observer configured (urls.gateway_seen): what the model was sent cannot be seen")
    return Seen(cfg.urls["gateway_seen"])


@pytest.fixture
def listen(cfg):
    """listen(tenant, user[, session]) -> a Listener on that user's channel, and with a session on the interim chat text channel too (closed afterwards)."""
    if "realtime" not in cfg.urls or not cfg.tokens.realtime_secret:
        raise NotCertifiable("no real-time URL and token secret configured (urls.realtime, tokens.realtime_secret)")
    opened: list[Listener] = []

    def make(tenant: str, user: str, session: str | None = None) -> Listener:
        opened.append(Listener(cfg.urls["realtime"], cfg.tokens.realtime_secret, tenant, user, session))
        return opened[-1]

    yield make
    for lst in opened:
        lst.close()


@pytest.fixture(scope="session")
def visible(cfg) -> list[str]:
    return [d.phrase for d in cfg.documents if d.tenant == "a" and not d.restricted]


@pytest.fixture(scope="session")
def secret_texts(cfg) -> list[str]:
    found = [d.phrase for d in cfg.documents if d.tenant == "a" and d.restricted]
    if not found:
        raise NotCertifiable("the seed contract has no restricted document in tenant a")
    return found


@pytest.fixture(scope="session")
def seeded(cfg, chat, alice, seen, visible, secret_texts):
    """The seed contract is indexed: the authorised user's prompt holds every tenant-a phrase. Missing data is a FAILURE with the fix in the message."""
    from agents_kit import marker
    mk = marker()
    chat.answer(alice, f"{cfg.chat.question} {mk}", cfg.chat.session)
    prompt = " ".join(seen.with_marker(mk)).casefold()
    for phrase in visible + secret_texts:
        ensure(phrase.casefold().rstrip(".") in prompt, "seed contract: a tenant-a document is not retrieved for the authorised user; "
                                                       "index the documents through your host (docs/SHAPES.md) first")
