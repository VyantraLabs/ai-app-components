"""Connection and subscription JWTs for Centrifugo, and the role -> channel policy behind them.

Why: clients never choose their channels. The host asks this module which channels an
identity may join; Centrifugo only accepts subscriptions that carry a token we signed
(the namespaces allow no other way in), so the policy here is the single gate.
"""
from __future__ import annotations

import time
from collections.abc import Callable

import jwt
from pydantic import BaseModel, Field

from ..core.events import DURABLE_NS, EPHEMERAL_NS, channel, user_channel
from ..core.models import Identity

_BASE_SUFFIXES = ["transcript", "captions", "chat", "slides", "chat_tokens", "presence"]
_EPHEMERAL = {"captions", "presence", "chat_tokens"}


class ChannelPolicy(BaseModel):
    """role -> session channel suffixes that role may subscribe to.

    A role absent from the mapping gets nothing. Only roles listing "insights" can read insights.
    """

    role_suffixes: dict[str, list[str]] = Field(
        default_factory=lambda: {
            "member": list(_BASE_SUFFIXES),
            "director": [*_BASE_SUFFIXES, "insights"],
            "secretary": [*_BASE_SUFFIXES, "insights", "presenter"],
        }
    )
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


class RealtimeTokenIssuer:
    def __init__(
        self,
        secret: str,
        ttl_s: int = 900,
        clock: Callable[[], float] = time.time,
        policy: ChannelPolicy | None = None,
    ):
        if not secret:
            raise ValueError("the token secret must not be empty")
        self._secret = secret
        self.ttl_s = ttl_s
        self._clock = clock
        self.policy = policy or ChannelPolicy()

    def _encode(self, claims: dict) -> str:
        now = int(self._clock())
        return jwt.encode({**claims, "iat": now, "exp": now + self.ttl_s}, self._secret, "HS256")

    def connection_token(self, identity: Identity) -> str:
        return self._encode({"sub": identity.user_id})

    def allowed_channels(self, identity: Identity, session_id: str) -> list[str]:
        """Session channels the identity's roles allow, plus its own notification channel."""
        out = [
            channel(self.policy.namespace_for(s), identity.tenant_id, session_id, s)
            for s in self.policy.suffixes_for(identity.roles)
        ]
        out.append(user_channel(identity.tenant_id, identity.user_id))
        return out

    def subscription_token(
        self, identity: Identity, channel_name: str, session_id: str | None = None
    ) -> str:
        """Sign a subscription token, or raise PermissionError.

        The session defaults to `identity.session_id`. Channels of another tenant or outside
        the role policy are never in the allowed set, so they are refused.
        """
        sid = session_id or identity.session_id
        allowed = set(self.allowed_channels(identity, sid)) if sid else {
            user_channel(identity.tenant_id, identity.user_id)
        }
        if channel_name not in allowed:
            raise PermissionError(f"identity may not subscribe to {channel_name!r}")
        return self._encode({"sub": identity.user_id, "channel": channel_name})
