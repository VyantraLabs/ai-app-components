"""Who may act in a session, and who may read something that is shared by several users.

Why: the search filter over one principal list is OR, so shared output must be built with the
principals every member of the audience holds, never with their union or with one member's.
"""
from __future__ import annotations

from collections.abc import Iterable

from . import telemetry
from .models import content_hash
from .ports import SessionAudience

NOBODY = "__nobody__"  # an ACL holding only this is readable by no one


class AudienceUnsupported(ValueError):
    """A retriever that cannot filter for an audience was asked to."""


class NotSessionMember(PermissionError):
    """The requester is not in the audience of the session they named."""


async def require_member(
    sessions: SessionAudience | None, tenant_id: str, session_id: str, user_id: str
) -> None:
    """Raise unless `user_id` is in the session's audience. No port means nobody is.
    A port error propagates."""
    if sessions is None:
        code = "no_audience_port"
    elif not user_id:
        code = "no_user"
    elif user_id not in await sessions.audience(tenant_id, session_id):
        code = "not_member"
    else:
        return
    telemetry.counter("aiplane.access.denied").add(1, {"reason": code})
    telemetry.audit("access.denied", tenant_id=tenant_id, user_id=user_id or None, outcome="denied",
                    reason=code, target={"session_id": session_id})
    raise NotSessionMember("not a member of the session")


def common_principals(sets: Iterable[Iterable[str]]) -> set[str]:
    held = [set(s) for s in sets]
    if not held:
        raise ValueError("an audience needs at least one member")
    return set.intersection(*held) - {NOBODY}


def audience_key(members: Iterable[str]) -> str:
    """Names an audience in cache keys and artifact ids, whatever order it arrives in."""
    return content_hash(sorted(set(members)))[:16]
