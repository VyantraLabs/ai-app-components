import json
from pathlib import Path

import jwt
import pytest

from aiplane.agents import StaticSessionContext
from aiplane.core.config import load_config
from aiplane.core.events import channel, user_channel
from aiplane.core.models import Identity
from aiplane.realtime import ChannelPolicy, RealtimeTokenIssuer
from aiplane_packs.meetings import CONFIG_PATH

SECRET = "s" * 32
ROOT = Path(__file__).parents[2]
PACK_ROLES = load_config(ROOT / "config/default.yaml", CONFIG_PATH).realtime.role_suffixes


MEMBERS = StaticSessionContext(None, audience=["u1", "u@x.com"])


def ident(roles, tenant="t1", session="s1"):
    return Identity(tenant_id=tenant, user_id="u1", session_id=session, roles=roles)


def issuer(now=1000.0, **kw):
    kw.setdefault("sessions", MEMBERS)
    kw.setdefault("policy", ChannelPolicy(role_suffixes=PACK_ROLES))
    return RealtimeTokenIssuer(SECRET, clock=lambda: now, **kw)


def test_connection_token_claims_and_expiry():
    tok = issuer().connection_token(ident(["member"]))
    claims = jwt.decode(tok, SECRET, algorithms=["HS256"], options={"verify_exp": False})
    assert claims["sub"] == "u1" and claims["exp"] == 1900 and claims["iat"] == 1000
    with pytest.raises(jwt.ExpiredSignatureError):
        jwt.decode(tok, SECRET, algorithms=["HS256"], leeway=0)  # real clock is far past 1900


async def test_subscription_token_claims():
    i = ident(["member"])
    ch = "durable:t1.session.s1.transcript"
    claims = jwt.decode(
        await issuer().subscription_token(i, ch), SECRET, algorithms=["HS256"], options={"verify_exp": False}
    )
    assert claims["channel"] == ch and claims["sub"] == "u1" and claims["exp"] == 1900


async def test_cross_tenant_subscription_refused():
    with pytest.raises(PermissionError):
        await issuer().subscription_token(ident(["director"]), "durable:other.session.s1.transcript")


async def test_role_policy_gates_insights():
    iss = issuer()
    assert "durable:t1.session.s1.insights" not in await iss.allowed_channels(ident(["member"]), "s1")
    assert "durable:t1.session.s1.insights" in await iss.allowed_channels(ident(["director"]), "s1")
    with pytest.raises(PermissionError):
        await iss.subscription_token(ident(["member"]), "durable:t1.session.s1.insights")
    assert await iss.subscription_token(ident(["director"]), "durable:t1.session.s1.insights")


CHAT_PARTIALS = channel("ephemeral", "t1", "s1", "chat.u1")  # a member's interim chat text, whatever the role


async def test_interim_chat_text_channel_is_offered_to_that_member_only():
    iss = issuer()
    assert await iss.subscription_token(ident(["member"]), CHAT_PARTIALS)
    other = Identity(tenant_id="t1", user_id="u@x.com", roles=["director"], session_id="s1")
    with pytest.raises(PermissionError):
        await iss.subscription_token(other, CHAT_PARTIALS)
    outsider = Identity(tenant_id="t1", user_id="nobody", roles=["member"], session_id="s1")
    with pytest.raises(PermissionError):
        await iss.subscription_token(outsider, CHAT_PARTIALS)


async def test_unknown_role_gets_only_own_user_channel_and_namespaces_are_right():
    iss = issuer()
    assert await iss.allowed_channels(ident(["stranger"]), "s1") == [CHAT_PARTIALS, "durable:t1.user.u1"]
    chans = await iss.allowed_channels(ident(["member"]), "s1")
    assert "ephemeral:t1.session.s1.captions" in chans and "durable:t1.session.s1.transcript" in chans


async def test_without_a_configured_map_no_role_gets_a_session_channel():
    iss = RealtimeTokenIssuer(SECRET, sessions=MEMBERS)
    assert await iss.allowed_channels(ident(["member", "director"]), "s1") == [CHAT_PARTIALS, "durable:t1.user.u1"]
    with pytest.raises(PermissionError):
        await iss.subscription_token(ident(["director"]), "durable:t1.session.s1.transcript")
    assert load_config(ROOT / "config/default.yaml").realtime.role_suffixes == {}


async def test_custom_policy_and_explicit_session():
    pol = ChannelPolicy(role_suffixes={"guest": ["slides"]})
    iss = issuer(policy=pol)
    i = ident(["guest"], session=None)
    assert await iss.subscription_token(i, "durable:t1.session.s9.slides", session_id="s9")
    with pytest.raises(PermissionError):
        await iss.subscription_token(i, "durable:t1.session.s9.slides")  # no session known


def test_config_json_has_both_namespaces_and_no_secrets():
    path = Path(__file__).parents[2] / "deploy/compose/centrifugo/config.json"
    cfg = json.loads(path.read_text())
    ns = {n["name"]: n for n in cfg["channel"]["namespaces"]}
    assert ns["durable"]["force_recovery"] is True
    assert ns["durable"]["history_size"] > 0 and ns["durable"]["history_ttl"]
    assert "history_size" not in ns["ephemeral"]
    assert cfg["engine"]["type"] == "redis"
    assert "hmac_secret_key" not in path.read_text()


def test_compose_yaml_parses_with_required_services():
    import yaml

    path = Path(__file__).parents[2] / "deploy/compose/docker-compose.yml"
    services = yaml.safe_load(path.read_text())["services"]
    assert {"postgres", "redis", "temporal", "centrifugo", "nats", "minio"} <= set(services)
    assert services["postgres"]["image"] == "pgvector/pgvector:pg16"


async def test_user_id_that_cannot_name_a_channel_is_refused_its_user_channel_not_errored():
    who = Identity(tenant_id="t1", user_id="u@x.com", roles=["member"])
    channels = await issuer().allowed_channels(who, "s1")
    assert user_channel("t1", "u@x.com") in channels and len(channels) > 1
    assert await issuer().subscription_token(who, user_channel("t1", "u@x.com"), session_id=None)


HOSTILE_IDS = ["u@x.com", "a.b", "a:b", "*", "a b", "é", "x" * 300, "~x"]


@pytest.mark.parametrize("uid", HOSTILE_IDS)
async def test_token_channel_claim_is_the_publishers_notify_target(uid):
    from aiplane.realtime import InMemoryPublisher

    who = Identity(tenant_id="t1", user_id=uid, roles=["member"])
    tok = await issuer(sessions=None).subscription_token(who, user_channel("t1", uid))
    claims = jwt.decode(tok, SECRET, algorithms=["HS256"], options={"verify_exp": False})
    pub = InMemoryPublisher()
    await pub.notify_user("t1", uid, "x", {})
    assert claims["channel"] == pub.messages[0].channel and claims["sub"] == uid


async def test_empty_user_id_gets_no_own_channel():
    who = Identity(tenant_id="t1", user_id="", roles=["member"])
    assert await issuer(sessions=None).allowed_channels(who, "s1") == []


@pytest.mark.parametrize("sessions", [StaticSessionContext(None, audience=["someone-else"]), None])
async def test_a_non_member_gets_only_the_own_user_channel(sessions):
    iss = issuer(sessions=sessions)
    who = ident(["director"])
    assert await iss.allowed_channels(who, "s1") == ["durable:t1.user.u1"]
    assert await iss.subscription_token(who, "durable:t1.user.u1")
    with pytest.raises(PermissionError):
        await iss.subscription_token(who, "durable:t1.session.s1.transcript")


async def test_an_audience_port_error_issues_nothing_for_the_session_but_keeps_the_own_channel():
    class Down:
        async def audience(self, tenant_id, session_id):
            raise ConnectionError("down")

    iss = issuer(sessions=Down())
    with pytest.raises(ConnectionError):
        await iss.subscription_token(ident(["director"]), "durable:t1.session.s1.transcript")
    assert await iss.subscription_token(ident(["director"]), "durable:t1.user.u1")


async def test_the_interim_chat_channel_is_refused_to_another_tenant_and_to_a_removed_member():
    iss = issuer()
    foreign = Identity(tenant_id="t2", user_id="u1", roles=["member"], session_id="s1")
    with pytest.raises(PermissionError):
        await iss.subscription_token(foreign, CHAT_PARTIALS)  # t1's channel name, t2's identity
    assert CHAT_PARTIALS not in await issuer(sessions=StaticSessionContext(None, audience=["someone-else"])).allowed_channels(ident(["member"]), "s1")
    with pytest.raises(PermissionError):
        await issuer(sessions=StaticSessionContext(None, audience=["someone-else"])).subscription_token(ident(["member"]), CHAT_PARTIALS)


async def test_a_subscription_token_is_audited_with_the_session_and_no_channel_or_token(telem):
    i = ident(["director"])
    tok = await issuer().subscription_token(i, "durable:t1.session.s1.insights")
    (e,) = await telem.events("realtime.token_issued")
    assert (e.tenant_id, e.user_id, e.outcome, e.target) == ("t1", "u1", "success", {"session_id": "s1"})
    assert e.attributes == {"channel_count": 1}
    assert "insights" not in e.model_dump_json() and tok not in e.model_dump_json()
    (p,) = telem.points("aiplane.realtime.tokens_issued")
    assert p.value == 1 and not p.attributes


async def test_a_refused_subscription_is_not_a_token_event(telem):
    with pytest.raises(PermissionError):
        await issuer().subscription_token(ident(["member"]), "durable:t1.session.s1.insights")
    assert await telem.events() == [] and telem.points("aiplane.realtime.tokens_issued") == []


class _Audience:
    def __init__(self, members):
        self.members = members

    async def audience(self, tenant_id, session_id):
        return self.members


async def test_refresh_after_removal_is_refused_and_an_audience_outage_fails_closed():
    ch = "durable:t1.session.s1.transcript"
    aud = _Audience(["u1"])
    i = issuer(sessions=aud)
    await i.subscription_token(ident(["member"]), ch)
    aud.members = []  # u1 removed
    with pytest.raises(PermissionError):
        await i.subscription_token(ident(["member"]), ch)

    class Down:
        async def audience(self, t, s):
            raise ConnectionError("down")

    with pytest.raises(ConnectionError):  # no token is signed while membership is unknown
        await issuer(sessions=Down()).subscription_token(ident(["member"]), ch)


async def test_revoke_member_unsubscribes_exactly_that_user_from_the_session_channels(telem):
    from aiplane.realtime import InMemoryPublisher

    pub = InMemoryPublisher()
    i = issuer()
    await i.revoke_member(pub, "t1", "s1", "u1")
    expected = {
        channel(i.policy.namespace_for(s), "t1", "s1", s) for s in i.policy.suffixes_for(list(PACK_ROLES))
    } | {channel("ephemeral", "t1", "s1", "chat.u1")}
    assert {c for c, _ in pub.unsubscribed} == expected and {u for _, u in pub.unsubscribed} == {"u1"}
    assert all(":t1.session.s1" in c or c.startswith("ephemeral:t1.") for c, _ in pub.unsubscribed)
    assert user_channel("t1", "u1") not in {c for c, _ in pub.unsubscribed}  # own notification channel stays
    other = InMemoryPublisher()
    await i.revoke_member(other, "t2", "s1", "u1")  # same ids in another tenant: other channels only
    assert not ({c for c, _ in other.unsubscribed} & expected)
    ours = await telem.events("realtime.member_revoked")
    assert len(ours) == 2 and ours[0].outcome == "success" and ours[0].user_id == "u1"
    assert ours[0].tenant_id == "t1" and ours[0].target == {"session_id": "s1"}


async def test_revoke_member_tries_every_channel_then_surfaces_a_failure(telem):
    from aiplane.realtime import PublishError

    class Flaky:
        def __init__(self):
            self.tried = []

        async def unsubscribe(self, channel, user_id):
            self.tried.append(channel)
            if len(self.tried) == 1:
                raise PublishError("boom")

    pub = Flaky()
    i = issuer()
    with pytest.raises(PublishError):
        await i.revoke_member(pub, "t1", "s1", "u1")
    expected = {
        channel(i.policy.namespace_for(s), "t1", "s1", s) for s in i.policy.suffixes_for(list(PACK_ROLES))
    } | {channel("ephemeral", "t1", "s1", "chat.u1")}
    assert len(pub.tried) == len(expected) and set(pub.tried) == expected  # the rest were still attempted
    (e,) = await telem.events("realtime.member_revoked")
    assert e.outcome == "error" and e.user_id == "u1"


async def test_revoke_member_refuses_an_empty_user_id():
    from aiplane.realtime import InMemoryPublisher

    pub = InMemoryPublisher()
    with pytest.raises(ValueError):
        await issuer().revoke_member(pub, "t1", "s1", "")
    assert pub.unsubscribed == []


def test_a_short_secret_is_refused_at_construction_without_quoting_it():
    with pytest.raises(ValueError, match=r"at least 32 bytes.*31") as err:
        RealtimeTokenIssuer("k" * 31, sessions=None)
    assert "kkkk" not in str(err.value)
    assert RealtimeTokenIssuer("k" * 32, sessions=None)
    with pytest.raises(ValueError):  # bytes, not characters: 16 two-byte characters are 32 bytes, 15 are 30
        RealtimeTokenIssuer("é" * 15, sessions=None)
    assert RealtimeTokenIssuer("é" * 16, sessions=None)


def test_a_none_secret_is_refused_like_an_empty_one():
    with pytest.raises(ValueError, match="at least 32 bytes"):
        RealtimeTokenIssuer(None, sessions=None)  # type: ignore[arg-type]
