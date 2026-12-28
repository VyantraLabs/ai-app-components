"""Issue a Centrifugo connection token and the channels a member may subscribe to. Needs no Centrifugo."""
import asyncio

import jwt

from aiplane.agents import StaticSessionContext
from aiplane.core.models import Identity
from aiplane.realtime import ChannelPolicy, RealtimeTokenIssuer

SECRET = "demo-secret-not-a-real-one-0123456789"


async def main():
    issuer = RealtimeTokenIssuer(
        SECRET, policy=ChannelPolicy(role_suffixes={"member": ["transcript", "insights"]}),
        sessions=StaticSessionContext(None, audience=["alice"]),  # the host's SessionAudience port
    )
    alice = Identity(tenant_id="acme", user_id="alice", roles=["member"])
    print(jwt.decode(issuer.connection_token(alice), SECRET, algorithms=["HS256"])["sub"])
    print(await issuer.allowed_channels(alice, "s1"))
    print(await issuer.allowed_channels(Identity(tenant_id="acme", user_id="mallory", roles=["member"]), "s1"))  # not in the audience


asyncio.run(main())
