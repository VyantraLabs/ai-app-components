"""Connection and subscription JWTs for Centrifugo, and the role -> channel policy behind them.

Why: clients never choose their channels. The host asks this module which channels an
identity may join; Centrifugo only accepts subscriptions that carry a token we signed
(the namespaces allow no other way in), so the policy here is the single gate. A session's
channels also require membership of that session.
"""
from __future__ import annotations

import time
from collections.abc import Callable
from typing import Any

import jwt
from pydantic import BaseModel, Field

from ..core import telemetry
from ..core.access import NotSessionMember, require_member
from ..core.events import DURABLE_NS, EPHEMERAL_NS, channel, user_channel
from ..core.models import Identity
from ..core.ports import SessionAudience

_EPHEMERAL = {"captions", "presence", "chat_tokens"}


class ChannelPolicy(BaseModel):
    """role -> session channel suffixes that role may subscribe to.

    A role absent from the mapping gets nothing, and there is no built-in mapping: pass
    `PlatformConfig.realtime.role_suffixes`.
    """

    role_suffixes: dict[str, list[str]] = Field(default_factory=dict)
    ephemeral_suffixes: set[str] = Field(default_factory=lambda: set(_EPHEMERAL))

    def suffixes_for(self, roles: list[str]) -> list[str]:
        seen: list[str] = []
        for role in roles:
            for suffix in self.role_suffixes.get(role, []):
                if suffix not in seen:
                    seen.append(suffix)
        return seen

    def namespace_for(self, suffix: str) -> str:
        return EPHEMERAL_NS if suffix in self.ephemeral_suffixes else DURABLE_NS


MIN_SECRET_BYTES = 32


class RealtimeTokenIssuer:
    def __init__(
        self,
        secret: str,
        ttl_s: int = 900,
        clock: Callable[[], float] = time.time,
        policy: ChannelPolicy | None = None,
        *,
        sessions: SessionAudience | None,
    ):
        size = len((secret or "").encode())
        if size < MIN_SECRET_BYTES:  # report the length only, never the secret
            raise ValueError(f"the HS256 token secret must be at least {MIN_SECRET_BYTES} bytes (UTF-8); got {size}")
        self._secret = secret
        self.ttl_s = ttl_s
        self._clock = clock
        self.policy = policy or ChannelPolicy()
        self.sessions = sessions

    def _encode(self, claims: dict) -> str:
        now = int(self._clock())
        return jwt.encode({**claims, "iat": now, "exp": now + self.ttl_s}, self._secret, "HS256")

    def connection_token(self, identity: Identity) -> str:
        return self._encode({"sub": identity.user_id})

    async def allowed_channels(self, identity: Identity, session_id: str) -> list[str]:
        """Session channels a member's roles allow, plus the identity's own notification channel.
        An audience port error propagates."""
        try:
            await require_member(self.sessions, identity.tenant_id, session_id, identity.user_id)
        except NotSessionMember:
            return self._own_channels(identity)
        out = [
            channel(self.policy.namespace_for(s), identity.tenant_id, session_id, s)
            for s in self.policy.suffixes_for(identity.roles)
        ]
        if identity.user_id:  # the member's own interim chat text; the suffix is hashed, so no policy suffix can equal it
            out.append(channel(EPHEMERAL_NS, identity.tenant_id, session_id, f"chat.{identity.user_id}"))
        return out + self._own_channels(identity)

    async def revoke_member(self, publisher: Any, tenant_id: str, session_id: str, user_id: str) -> None:
        """Host calls this after removing a member: unsubscribe them from every session channel any role
        could have granted (their own notification channel stays). Every channel is tried; the first
        failure is raised afterwards, so the host retries rather than assuming the user is cut off."""
        if not user_id:  # an empty user would unsubscribe nobody, or everybody on a channel
            raise ValueError("revoke_member needs a user id")
        suffixes = {s for ss in self.policy.role_suffixes.values() for s in ss}
        names = [channel(self.policy.namespace_for(s), tenant_id, session_id, s) for s in sorted(suffixes)]
        names.append(channel(EPHEMERAL_NS, tenant_id, session_id, f"chat.{user_id}"))
        failure: Exception | None = None
        for name in names:
            try:
                await publisher.unsubscribe(name, user_id)
            except Exception as exc:  # noqa: BLE001 - keep going, then surface
                failure = failure or exc
        telemetry.audit("realtime.member_revoked", tenant_id=tenant_id, user_id=user_id,
                        outcome="error" if failure else "success", target={"session_id": session_id})
        if failure:
            raise failure

    def _own_channels(self, identity: Identity) -> list[str]:
        try:
            return [user_channel(identity.tenant_id, identity.user_id)]
        except ValueError:  # only an empty tenant or user id: it must not cost the session channels
            return []

    async def subscription_token(
        self, identity: Identity, channel_name: str, session_id: str | None = None
    ) -> str:
        """Sign a subscription token, or raise PermissionError.

        The session defaults to `identity.session_id`. Channels of another tenant, outside
        the role policy or of a session the identity is not a member of are never in the
        allowed set, so they are refused.
        """
        sid = session_id or identity.session_id
        allowed = self._own_channels(identity)  # needs no audience, so a port outage spares it
        if channel_name not in allowed and sid:
            allowed = await self.allowed_channels(identity, sid)
        if channel_name not in allowed:
            raise PermissionError(f"identity may not subscribe to {channel_name!r}")
        if sid:  # the issue event names the session only: channel names and tokens stay out
            telemetry.audit(
                "realtime.token_issued", tenant_id=identity.tenant_id, user_id=identity.user_id,
                target={"session_id": sid}, attributes={"channel_count": 1},
            )
        telemetry.counter("aiplane.realtime.tokens_issued").add(1)
        return self._encode({"sub": identity.user_id, "channel": channel_name})
