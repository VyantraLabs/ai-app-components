"""The compose stack: offline checks of the file, and a smoke test against its Centrifugo.

The smoke test drives the real token issuer and publisher. It skips when no Centrifugo answers
`/health`; override the address and dev secrets with the AIPLANE_TEST_CENTRIFUGO_* variables.
"""
import asyncio
import json
import os
import re
import uuid
from pathlib import Path
from typing import ClassVar

import httpx
import pytest
import yaml

from aiplane.agents.runtime import realtime_publish
from aiplane.core.events import user_channel
from aiplane.core.models import Identity
from aiplane.realtime import (
    ChannelPolicy,
    PublishError,
    RealtimePublisher,
    RealtimeTokenIssuer,
)

ROOT = Path(__file__).resolve().parents[2]
SERVICES = yaml.safe_load((ROOT / "deploy" / "compose" / "docker-compose.yml").read_text())["services"]
PACK = yaml.safe_load((ROOT / "src" / "aiplane_packs" / "meetings" / "config.yaml").read_text())
ROLE_SUFFIXES = PACK["realtime"]["role_suffixes"]

URL = os.environ.get("AIPLANE_TEST_CENTRIFUGO_URL", "http://localhost:8000").rstrip("/")
API_KEY = os.environ.get("AIPLANE_TEST_CENTRIFUGO_API_KEY", "dev-api-key-change-me")
TOKEN_SECRET = os.environ.get("AIPLANE_TEST_CENTRIFUGO_TOKEN_SECRET", "dev-token-secret-change-me-0123456789")
PERMISSION_DENIED = 103
UNKNOWN_CHANNEL = 102
INVALID_TOKEN = 3500


def test_every_long_running_compose_service_has_a_healthcheck():
    assert [name for name, s in SERVICES.items() if "healthcheck" not in s and s.get("restart") != "no"] == []


def test_the_minio_init_job_creates_the_staging_bucket_after_minio_is_healthy():
    init = SERVICES["minio-init"]
    assert init["entrypoint"][-1] == "local/aiplane-staging" and init["restart"] == "no"
    assert init["image"] == SERVICES["minio"]["image"]
    assert init["depends_on"]["minio"]["condition"] == "service_healthy"


def test_compose_images_are_pinned_to_a_release_or_digest():
    pinned = re.compile(r"@sha256:[0-9a-f]{64}$|:v?\d+\.\d+\.\d+(-[a-z0-9]+)?$")
    floating = [n for n, s in SERVICES.items() if not pinned.search(s["image"])]
    assert floating == ["postgres"]  # tests/realtime fixes its tag to the major version


@pytest.fixture(scope="module")
def centrifugo():
    pytest.importorskip("websockets")
    try:
        up = httpx.get(f"{URL}/health", timeout=2).status_code == 200
    except httpx.TransportError:
        up = False
    if not up:
        pytest.skip(f"no Centrifugo at {URL}")


@pytest.fixture
async def publisher(centrifugo):
    pub = RealtimePublisher(URL, API_KEY)
    yield pub
    await pub.aclose()


class Members:
    """Every user made by `someone` is in their own session."""

    by_session: ClassVar[dict[str, list[str]]] = {}

    async def audience(self, tenant_id: str, session_id: str) -> list[str]:
        return self.by_session.get(session_id, [])


def issuer() -> RealtimeTokenIssuer:
    return RealtimeTokenIssuer(TOKEN_SECRET, policy=ChannelPolicy(role_suffixes=ROLE_SUFFIXES), sessions=Members())


def someone(roles: list[str]) -> Identity:
    run = uuid.uuid4().hex  # fresh ids, so history from an earlier run is never seen
    Members.by_session[f"s-{run}"] = [f"u-{run}", f"u-{run}@example.com"]
    return Identity(tenant_id=f"t-{run}", user_id=f"u-{run}", session_id=f"s-{run}", roles=roles)


class Client:
    """The part of Centrifugo's JSON websocket protocol these tests need."""

    def __init__(self, ws):
        self.ws = ws
        self.last_id = 0
        self.inbox: list[dict] = []

    async def _next(self) -> dict:
        while not self.inbox:
            frame = await asyncio.wait_for(self.ws.recv(), 5)
            self.inbox += [json.loads(line) for line in frame.splitlines() if line]
        return self.inbox.pop(0)

    async def command(self, name: str, **body) -> dict:
        self.last_id += 1
        await self.ws.send(json.dumps({"id": self.last_id, name: body}))
        while (reply := await self._next()).get("id") != self.last_id:
            pass
        return reply

    async def publication(self) -> dict:
        while "pub" not in (message := await self._next()).get("push", {}):
            pass
        return message["push"]["pub"]["data"]


class connected:
    def __init__(self, identity: Identity):
        self.identity = identity

    async def __aenter__(self) -> Client:
        from websockets.asyncio.client import connect

        self.ws = await connect("ws" + URL.removeprefix("http") + "/connection/websocket")
        client = Client(self.ws)
        reply = await client.command("connect", token=issuer().connection_token(self.identity))
        assert "error" not in reply, reply
        return client

    async def __aexit__(self, *exc):
        await self.ws.close()


async def subscribe(client: Client, identity: Identity, channel: str, **recovery) -> dict:
    token = await issuer().subscription_token(identity, channel)
    reply = await client.command("subscribe", channel=channel, token=token, **recovery)
    assert "error" not in reply, (channel, reply)
    return reply["subscribe"]


@pytest.mark.integration
async def test_every_channel_the_meetings_pack_issues_takes_a_token_and_a_publish(publisher):
    identity = someone(sorted(ROLE_SUFFIXES))
    channels = await issuer().allowed_channels(identity, identity.session_id)
    assert {c.split(":")[0] for c in channels} == {"durable", "ephemeral"}
    async with connected(identity) as client:
        for channel in channels:
            await subscribe(client, identity, channel)
            await publisher.publish(channel, "smoke", {"n": 1})
            assert (await client.publication())["channel"] == channel


@pytest.mark.integration
async def test_code_publish_paths_reach_their_subscribers(publisher):
    """The calls made by transcription, live insights, chat answers and the job bridge."""
    identity = someone(["secretary"])
    t, s, u = identity.tenant_id, identity.session_id, identity.user_id
    ids = {"tenant_id": t, "session_id": s}
    send = realtime_publish(publisher)
    calls = {
        f"ephemeral:{t}.session.{s}.captions": lambda: publisher.publish_ephemeral(t, s, "captions", "caption.interim", {}),
        f"durable:{t}.session.{s}.transcript": lambda: publisher.publish_durable(t, s, "transcript", "segment", {}),
        f"durable:{t}.session.{s}.insights": lambda: send("insights", "insight.live", ids),
        f"durable:{t}.user.{u}": lambda: send("user", "chat.message", {**ids, "user_id": u}),
    }
    async with connected(identity) as client:
        for channel, call in calls.items():
            await subscribe(client, identity, channel)
            await call()
            assert (await client.publication())["channel"] == channel
        await publisher.notify_user(t, u, "job.done", {})  # the bus bridge's call, same user channel
        assert (await client.publication())["type"] == "job.done"


@pytest.mark.integration
async def test_publish_to_an_unknown_namespace_fails(publisher):
    with pytest.raises(PublishError, match=str(UNKNOWN_CHANNEL)):
        await publisher.publish("nosuch:t.s", "smoke", {})


@pytest.mark.integration
async def test_clients_get_only_what_their_token_allows(centrifugo):
    from websockets.exceptions import ConnectionClosed

    identity = someone(["member"])
    own, other = (f"durable:{identity.tenant_id}.session.{identity.session_id}.{s}" for s in ("transcript", "slides"))
    token = await issuer().subscription_token(identity, own)
    async with connected(identity) as client:
        for channel in (own, f"ephemeral:{identity.tenant_id}.session.{identity.session_id}.captions"):
            reply = await client.command("subscribe", channel=channel)
            assert reply["error"]["code"] == PERMISSION_DENIED, reply
        await subscribe(client, identity, own)
        reply = await client.command("publish", channel=own, data={"forged": True})
        assert reply["error"]["code"] == PERMISSION_DENIED, reply
        reply = await client.command("history", channel=own, limit=10)
        assert reply["error"]["code"] == PERMISSION_DENIED, reply
        # a token for another channel is not an error reply: Centrifugo drops the connection
        with pytest.raises(ConnectionClosed, match=str(INVALID_TOKEN)):
            await client.command("subscribe", channel=other, token=token)


@pytest.mark.integration
async def test_connecting_without_a_token_is_refused(centrifugo):
    from websockets.asyncio.client import connect
    from websockets.exceptions import ConnectionClosed

    async with connect("ws" + URL.removeprefix("http") + "/connection/websocket") as ws:
        with pytest.raises(ConnectionClosed):
            await Client(ws).command("connect")


@pytest.mark.integration
async def test_durable_channel_recovers_what_was_published_while_disconnected(publisher):
    identity = someone(["member"])
    channel = f"durable:{identity.tenant_id}.session.{identity.session_id}.transcript"
    async with connected(identity) as client:
        position = await subscribe(client, identity, channel)
    for n in (1, 2):
        await publisher.publish(channel, "segment", {"n": n})
    async with connected(identity) as client:
        result = await subscribe(
            client, identity, channel, recover=True, epoch=position["epoch"], offset=position.get("offset", 0)
        )
    assert result.get("recovered") is True, result
    assert [p["data"]["payload"]["n"] for p in result["publications"]] == [1, 2]


@pytest.mark.integration
@pytest.mark.parametrize("odd", ["{}@example.com", "{}-é-ü", "{}" + "x" * 300])
async def test_email_style_non_ascii_and_long_user_ids_get_session_and_user_channels(publisher, odd):
    base = someone(["member"])
    identity = base.model_copy(update={"user_id": odd.format(base.user_id)})
    Members.by_session[identity.session_id].append(identity.user_id)
    channels = await issuer().allowed_channels(identity, identity.session_id)
    own = user_channel(identity.tenant_id, identity.user_id)
    assert own in channels and len(channels) > 1
    async with connected(identity) as client:
        for name in (channels[0], own):
            await subscribe(client, identity, name)
        await publisher.publish(channels[0], "smoke", {})
        assert (await client.publication())["channel"] == channels[0]
        await publisher.notify_user(identity.tenant_id, identity.user_id, "job.done", {})
        assert (await client.publication())["channel"] == own


@pytest.mark.integration
async def test_history_remove_empties_a_durable_channels_history(publisher):
    identity = someone(["member"])
    channel = f"durable:{identity.tenant_id}.session.{identity.session_id}.transcript"
    await publisher.publish(channel, "segment", {"n": 1})
    await publisher.history_remove(channel)
    async with connected(identity) as client:
        result = await subscribe(client, identity, channel, recover=True, epoch="", offset=0)
    assert result.get("publications", []) == []
