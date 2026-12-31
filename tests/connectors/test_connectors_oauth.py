import base64
import hashlib
import json
import logging
from urllib.parse import parse_qs, urlsplit

import httpx
import jwt
import pytest
from connectors_helpers import (
    CONFIG,
    IDENT,
    conn,
    google_manifest,
    m365_manifest,
    public,
)
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import ec as ec_mod
from cryptography.hazmat.primitives.asymmetric import rsa

from aiplane.connectors.contracts import (
    AuthorizationRequired,
    ConnectorDenied,
    ConnectorError,
)
from aiplane.connectors.egress import client_factory_for
from aiplane.connectors.errors import UpstreamError
from aiplane.connectors.manifests import load_manifest
from aiplane.connectors.oauth import TokenBroker, peek_state
from aiplane.connectors.secrets import InMemorySecretStore

CLIENT_ID, CLIENT_SECRET, USER_TOKEN = "app-id-111", "SECRET-VALUE-xyz-987", "eyJ.USER.ASSERTION-abc"
REFRESH = "REFRESH-TOKEN-qqq-555"


class Clock:
    def __init__(self):
        self.t = 1000.0

    def __call__(self):
        return self.t


class Idp:
    """Fake token endpoint recording form posts."""

    def __init__(self):
        self.posts: list[tuple[str, dict[str, str]]] = []
        self.next: list[httpx.Response] = []
        self.n = 0

    def __call__(self, request: httpx.Request) -> httpx.Response:
        form = {k: v[0] for k, v in parse_qs(request.content.decode()).items()}
        self.posts.append((str(request.url), form))
        if self.next:
            return self.next.pop(0)
        self.n += 1
        body = {"token_type": "Bearer", "access_token": f"AT-{self.n}", "expires_in": 3600}
        if form.get("grant_type") == "authorization_code":
            body["refresh_token"] = REFRESH
        return httpx.Response(200, json=body)


def setup(manifest, clock=None, secrets=None):
    idp = Idp()
    store = secrets or InMemorySecretStore({
        "s/c1/client_id": CLIENT_ID, "s/c1/client_secret": CLIENT_SECRET,
    })
    factory = client_factory_for(httpx.MockTransport(idp), public)
    return TokenBroker(store, factory, clock or Clock()), idp, store


# ---------------------------------------------------------------- OBO

async def test_obo_request_shape_and_tenant_substitution():
    m, c = m365_manifest(), conn(m365_manifest())
    broker, idp, _ = setup(m)
    token = await broker.access_token(m, c, IDENT, user_token=USER_TOKEN)
    assert token == "AT-1"
    url, form = idp.posts[0]
    assert url == "https://login.microsoftonline.com/contoso.onmicrosoft.com/oauth2/v2.0/token"
    assert form == {
        "grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer", "requested_token_use": "on_behalf_of",
        "assertion": USER_TOKEN, "client_id": CLIENT_ID, "client_secret": CLIENT_SECRET,
        "scope": "https://graph.microsoft.com/Files.Read.All https://graph.microsoft.com/Sites.Read.All",
    }


async def test_obo_requires_user_token_and_safe_tenant():
    m = m365_manifest()
    broker, idp, _ = setup(m)
    with pytest.raises(ConnectorDenied):
        await broker.access_token(m, conn(m), IDENT)
    for bad in ("evil.com/../x", "a b", "", "t?x=1"):
        with pytest.raises(ConnectorError):
            await broker.access_token(m, conn(m, entra_tenant=bad), IDENT, user_token=USER_TOKEN)
    assert idp.posts == []


async def test_obo_cache_keyed_by_user_and_assertion_and_expiry():
    m, c = m365_manifest(), conn(m365_manifest())
    clock = Clock()
    broker, idp, _ = setup(m, clock)
    a1 = await broker.access_token(m, c, IDENT, user_token="assertion-A")
    assert await broker.access_token(m, c, IDENT, user_token="assertion-A") == a1
    assert len(idp.posts) == 1
    assert await broker.access_token(m, c, IDENT, user_token="assertion-B") != a1
    from aiplane.core.models import Identity
    other = Identity(tenant_id="t1", user_id="u2", roles=["member"])
    assert await broker.access_token(m, c, other, user_token="assertion-A") != a1
    assert len(idp.posts) == 3
    clock.t += 3600 - 61           # still valid: expiry minus 60s not reached
    assert await broker.access_token(m, c, IDENT, user_token="assertion-A") == a1
    clock.t += 2                   # inside the 60s safety margin: refetch
    assert await broker.access_token(m, c, IDENT, user_token="assertion-A") != a1


async def test_cache_is_per_tenant_and_connection():
    m = m365_manifest()
    broker, _idp, store = setup(m)
    await store.put("s/c2/client_id", CLIENT_ID)
    await store.put("s/c2/client_secret", CLIENT_SECRET)
    c1, c2 = conn(m, "c1"), conn(m, "c2")
    t1 = await broker.access_token(m, c1, IDENT, user_token="a")
    t2 = await broker.access_token(m, c2, IDENT, user_token="a")
    assert t1 != t2


# ---------------------------------------------------------------- client credentials

def cc_manifest():
    from aiplane.connectors.contracts import OAuthConfig
    m = m365_manifest().model_copy(deep=True)
    m.auth_mode = "service_account"
    m.oauth = OAuthConfig(token_url="https://login.microsoftonline.com/{entra_tenant}/oauth2/v2.0/token",
                          flow="client_credentials", scopes=["https://graph.microsoft.com/.default"])
    return m


async def test_client_credentials_and_cache():
    m = cc_manifest()
    clock = Clock()
    broker, idp, _ = setup(m, clock)
    c = conn(m)
    assert await broker.access_token(m, c, IDENT) == "AT-1"
    assert await broker.access_token(m, c, IDENT) == "AT-1"
    _, form = idp.posts[0]
    assert form["grant_type"] == "client_credentials" and form["scope"] == "https://graph.microsoft.com/.default"
    assert form["client_id"] == CLIENT_ID and form["client_secret"] == CLIENT_SECRET
    clock.t += 3600
    assert await broker.access_token(m, c, IDENT) == "AT-2"


async def test_missing_client_credentials_and_endpoint_errors():
    m = cc_manifest()
    broker, idp, _ = setup(m, secrets=InMemorySecretStore())
    with pytest.raises(ConnectorError):
        await broker.access_token(m, conn(m), IDENT)
    broker, idp, _ = setup(m)
    idp.next = [httpx.Response(500, text="boom")]
    with pytest.raises(UpstreamError) as ei:
        await broker.access_token(m, conn(m), IDENT)
    assert ei.value.status == 500


async def test_api_key_mode():
    m = google_manifest().model_copy(deep=True)
    m.auth_mode = "api_key"
    broker, _, store = setup(m)
    with pytest.raises(ConnectorError):
        await broker.access_token(m, conn(m), IDENT)
    await store.put("s/c1/api_key", "KEY-1")
    assert await broker.access_token(m, conn(m), IDENT) == "KEY-1"


# ---------------------------------------------------------------- auth code

def g_setup(clock=None):
    m = google_manifest()
    broker, idp, store = setup(m, clock)
    c = conn(m, authorize_params={"access_type": "offline", "prompt": "consent", "client_id": "attacker"})
    return m, c, broker, idp, store


async def get_authorize(broker, m, c, user=IDENT):
    with pytest.raises(AuthorizationRequired) as ei:
        await broker.access_token(m, c, user)
    return ei.value.authorize_url


def parse(url):
    parts = urlsplit(url)
    return parts, {k: v[0] for k, v in parse_qs(parts.query).items()}


async def test_authorize_url_has_pkce_state_and_extra_params():
    m, c, broker, _idp, _store = g_setup()
    parts, q = parse(await get_authorize(broker, m, c))
    assert f"{parts.scheme}://{parts.netloc}{parts.path}" == "https://accounts.google.com/o/oauth2/v2/auth"
    assert q["response_type"] == "code" and q["client_id"] == CLIENT_ID      # extras cannot override core params
    assert q["access_type"] == "offline" and q["prompt"] == "consent"
    assert q["redirect_uri"] == "https://app.example.com/cb"
    assert q["scope"] == "https://www.googleapis.com/auth/drive.readonly"
    assert q["code_challenge_method"] == "S256" and len(q["code_challenge"]) == 43
    assert q["state"].count(".") == 1
    assert CLIENT_SECRET not in parts.query


async def complete(broker, m, c, state, code="CODE-1", user="u1"):
    await broker.complete_authorization(m, c, state, code, user_id=user)


async def test_full_auth_code_flow_then_refresh_and_cache():
    clock = Clock()
    m, c, broker, idp, store = g_setup(clock)
    _, q = parse(await get_authorize(broker, m, c))
    await complete(broker, m, c, q["state"])
    url, form = idp.posts[0]
    assert url == "https://oauth2.googleapis.com/token"
    assert form["grant_type"] == "authorization_code" and form["code"] == "CODE-1"
    verifier = form["code_verifier"]
    challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).rstrip(b"=").decode()
    assert challenge == q["code_challenge"]
    assert form["redirect_uri"] == "https://app.example.com/cb"
    key = f"s/c1/users/{hashlib.sha256(b'u1').hexdigest()}/refresh"
    assert await store.get(key) == REFRESH
    tok = await broker.access_token(m, c, IDENT)
    assert idp.posts[1][1]["grant_type"] == "refresh_token" and idp.posts[1][1]["refresh_token"] == REFRESH
    assert await broker.access_token(m, c, IDENT) == tok
    assert len(idp.posts) == 2
    clock.t += 3600
    assert await broker.access_token(m, c, IDENT) != tok


async def test_state_tamper_expiry_replay_and_scope():
    clock = Clock()
    m, c, broker, idp, store = g_setup(clock)
    _, q = parse(await get_authorize(broker, m, c))
    state = q["state"]
    payload, sig = state.split(".")
    forged = json.loads(base64.urlsafe_b64decode(payload + "=="))
    forged["u"] = "attacker"
    fp = base64.urlsafe_b64encode(json.dumps(forged).encode()).rstrip(b"=").decode()
    for bad in (f"{fp}.{sig}", f"{payload}.{sig[:-2]}AA", "garbage", "a.b", ""):
        with pytest.raises(ConnectorDenied):
            await complete(broker, m, c, bad)
    other = conn(m, "c2")
    await store.put("s/c2/client_id", CLIENT_ID)
    with pytest.raises(ConnectorDenied):                       # state signed under another connection's key
        await complete(broker, m, other, state)
    await complete(broker, m, c, state)                        # genuine, first use
    with pytest.raises(ConnectorDenied):                       # replay
        await complete(broker, m, c, state)
    assert len(idp.posts) == 1

    from aiplane.core.models import Identity
    _, q2 = parse(await get_authorize(broker, m, c, Identity(tenant_id="t1", user_id="bob", roles=["member"])))
    clock.t += 601
    with pytest.raises(ConnectorDenied):                       # expired
        await complete(broker, m, c, q2["state"], user="bob")


async def test_another_user_is_refused_and_the_pending_flow_survives():
    m, c, broker, idp, _store = g_setup()
    _, q = parse(await get_authorize(broker, m, c))
    with pytest.raises(ConnectorDenied):
        await complete(broker, m, c, q["state"], user="mallory")
    assert idp.posts == []
    await complete(broker, m, c, q["state"])
    assert len(idp.posts) == 1


async def test_a_second_broker_completes_and_the_first_cannot_replay():
    m, c, first, idp, store = g_setup()
    second = TokenBroker(store, client_factory_for(httpx.MockTransport(idp), public), Clock())
    _, q = parse(await get_authorize(first, m, c))
    await complete(second, m, c, q["state"])
    with pytest.raises(ConnectorDenied):
        await complete(first, m, c, q["state"])
    assert len(idp.posts) == 1


def test_peek_state_reads_connection_and_user_without_trusting_anything_else():
    def state(data):
        return base64.urlsafe_b64encode(json.dumps(data).encode()).decode().rstrip("=") + ".sig"

    assert peek_state(state({"c": "c1", "u": "u1"})) == ("c1", "u1")
    deep = base64.urlsafe_b64encode(b"[" * 3000).decode() + ".sig"
    for bad in ("", "garbage", "a.b", "a.b.c", "é.x", deep, state([1]), state({"c": "c1"}),
                state({"c": 1, "u": "u1"}), state({"c": "c\x001", "u": "u1"})):
        assert peek_state(bad) is None, bad


async def test_state_cannot_cross_tenant():
    m, c, broker, _idp, _store = g_setup()
    _, q = parse(await get_authorize(broker, m, c))
    same_secret_other_tenant = conn(m, "c1", tenant="t2")
    with pytest.raises(ConnectorDenied):
        await complete(broker, m, same_secret_other_tenant, q["state"])


async def test_refresh_invalid_grant_deletes_token_and_reprompts():
    m, c, broker, idp, store = g_setup()
    _, q = parse(await get_authorize(broker, m, c))
    await complete(broker, m, c, q["state"])
    idp.next = [httpx.Response(400, json={"error": "invalid_grant", "error_description": "Token revoked " + REFRESH})]
    with pytest.raises(AuthorizationRequired) as ei:
        await broker.access_token(m, c, IDENT)
    assert "code_challenge" in ei.value.authorize_url
    assert await store.get(f"s/c1/users/{hashlib.sha256(b'u1').hexdigest()}/refresh") is None


async def test_refresh_other_error_keeps_token_and_rotation_is_stored():
    m, c, broker, idp, store = g_setup()
    _, q = parse(await get_authorize(broker, m, c))
    await complete(broker, m, c, q["state"])
    key = f"s/c1/users/{hashlib.sha256(b'u1').hexdigest()}/refresh"
    idp.next = [httpx.Response(503, text="down")]
    with pytest.raises(UpstreamError):
        await broker.access_token(m, c, IDENT)
    assert await store.get(key) == REFRESH
    idp.next = [httpx.Response(200, json={"access_token": "AT-X", "expires_in": 3600, "refresh_token": "ROTATED"})]
    assert await broker.access_token(m, c, IDENT) == "AT-X"
    assert await store.get(key) == "ROTATED"


async def test_users_do_not_share_refresh_tokens():
    from aiplane.core.models import Identity
    m, c, broker, _idp, _store = g_setup()
    _, q = parse(await get_authorize(broker, m, c))
    await complete(broker, m, c, q["state"])
    bob = Identity(tenant_id="t1", user_id="bob", roles=["member"])
    with pytest.raises(AuthorizationRequired):
        await broker.access_token(m, c, bob)


async def test_missing_redirect_uri_is_an_error():
    m = google_manifest()
    broker, _idp, _ = setup(m)
    c = conn(m)
    c.settings.pop("redirect_uri")
    with pytest.raises(ConnectorError):
        await broker.access_token(m, c, IDENT)


# ---------------------------------------------------------------- no secrets leak

async def test_secrets_never_in_logs_exceptions_or_repr(caplog):
    caplog.set_level(logging.DEBUG)
    secrets_ = [CLIENT_SECRET, USER_TOKEN, REFRESH, "AT-1"]
    errors: list[str] = []

    m = m365_manifest()
    broker, idp, _ = setup(m)
    await broker.access_token(m, conn(m), IDENT, user_token=USER_TOKEN)
    idp.next = [httpx.Response(400, json={"error": "invalid_request", "error_description": f"bad {USER_TOKEN} {CLIENT_SECRET}"})]
    try:
        await broker.access_token(m, conn(m), IDENT, user_token="other-assertion")
    except ConnectorError as exc:
        errors.append(repr(exc) + str(exc))
    assert errors

    gm, c, gb, gidp, store = g_setup()
    url = await get_authorize(gb, gm, c)
    _, q = parse(url)
    await complete(gb, gm, c, q["state"])
    gidp.next = [httpx.Response(400, json={"error": "invalid_grant", "error_description": REFRESH})]
    try:
        await gb.access_token(gm, c, IDENT)
    except AuthorizationRequired as exc:
        errors.append(repr(exc) + str(exc))
    for blob in errors + [repr(broker), repr(gb), caplog.text, url]:
        for s in secrets_:
            assert s not in blob, s
    from aiplane.connectors.secrets import EncryptedFileSecretStore
    assert CLIENT_SECRET not in repr(store) and "EncryptedFileSecretStore" not in repr(store)
    assert EncryptedFileSecretStore


# ------------------------------------------------------------------ service account (RFC 7523)

def service_account_setup(private_key: str):
    manifest = load_manifest(CONFIG / "google_workspace_app.yaml")
    store = InMemorySecretStore({"s/c1/client_id": "robot@p.iam.gserviceaccount.com", "s/c1/private_key": private_key})
    broker, idp, _ = setup(manifest, secrets=store)
    return manifest, broker, idp


async def test_private_key_selects_the_jwt_bearer_grant():
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    pem = key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()).decode()
    manifest, broker, idp = service_account_setup(pem)
    assert await broker.access_token(manifest, conn(manifest), IDENT) == "AT-1"
    ((url, form),) = idp.posts
    assert url == manifest.oauth.token_url
    assert set(form) == {"grant_type", "assertion"}
    assert form["grant_type"] == "urn:ietf:params:oauth:grant-type:jwt-bearer"
    claims = jwt.decode(form["assertion"], key.public_key(), algorithms=["RS256"],
                        audience=manifest.oauth.token_url, options={"verify_exp": False, "verify_iat": False})
    assert claims == {
        "iss": "robot@p.iam.gserviceaccount.com", "scope": "https://www.googleapis.com/auth/drive.readonly",
        "aud": manifest.oauth.token_url, "iat": 1000, "exp": 4600,
    }


async def test_unusable_private_key_never_appears_in_errors_or_logs(caplog):
    bad = "-----BEGIN PRIVATE KEY-----\nTOPSECRETKEYMATERIAL\n-----END PRIVATE KEY-----\n"
    manifest, broker, idp = service_account_setup(bad)
    with caplog.at_level(logging.DEBUG), pytest.raises(ConnectorError) as err:
        await broker.access_token(manifest, conn(manifest), IDENT)
    assert idp.posts == [] and err.value.__cause__ is None and err.value.__suppress_context__
    assert "TOPSECRET" not in f"{err.value!r}{caplog.text}"


async def test_an_rsa_key_shorter_than_2048_bits_is_refused_and_not_quoted(caplog):
    small = rsa.generate_private_key(public_exponent=65537, key_size=1024)
    pem = small.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()).decode()
    manifest, broker, idp = service_account_setup(pem)
    with caplog.at_level(logging.DEBUG), pytest.raises(ConnectorError, match="shorter than 2048 bits") as err:
        await broker.access_token(manifest, conn(manifest), IDENT)
    body = pem.splitlines()[1]
    assert idp.posts == [] and err.value.__cause__ is None
    assert body not in f"{err.value!r}{caplog.text}"


async def test_a_non_rsa_key_is_not_subject_to_the_rsa_size_check():
    ec = ec_mod.generate_private_key(ec_mod.SECP256R1())
    pem = ec.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()).decode()
    manifest, broker, _ = service_account_setup(pem)
    with pytest.raises(ConnectorError, match="not usable") as err:  # RS256 cannot sign with EC: unusable, not too short
        await broker.access_token(manifest, conn(manifest), IDENT)
    assert err.value.__cause__ is None


async def test_a_short_stored_state_key_is_refused_without_quoting_it():
    m = google_manifest()
    short = "short-state-key-1234"
    store = InMemorySecretStore({"s/c1/client_id": CLIENT_ID, "s/c1/client_secret": CLIENT_SECRET,
                                 "s/c1/state_key": short})
    broker, _idp, _ = setup(m, secrets=store)
    with pytest.raises(ConnectorError, match="state key shorter than 32 bytes") as err:
        await get_authorize(broker, m, conn(m))
    assert short not in f"{err.value!r}"


async def test_a_revoked_grant_is_audited(telem):
    m, c, broker, idp, _store = g_setup()
    _, q = parse(await get_authorize(broker, m, c))
    await complete(broker, m, c, q["state"])
    idp.next = [httpx.Response(400, json={"error": "invalid_grant", "error_description": REFRESH})]
    with pytest.raises(AuthorizationRequired):
        await broker.access_token(m, c, IDENT)
    (e,) = await telem.events("connector.revoked")
    assert (e.tenant_id, e.user_id, e.target, e.reason) == ("t1", "u1", {"connection_id": "c1"}, "invalid_grant")
    assert REFRESH not in e.model_dump_json()
