"""Who may read something that is shared by several users.

Why: the search filter over one principal list is OR, so shared output must be built with the
principals every member of the audience holds, never with their union or with one member's.
"""
from __future__ import annotations

from collections.abc import Iterable

from .models import content_hash

NOBODY = "__nobody__"  # an ACL holding only this is readable by no one


class AudienceUnsupported(ValueError):
    """A retriever that cannot filter for an audience was asked to."""


def common_principals(sets: Iterable[Iterable[str]]) -> set[str]:
    held = [set(s) for s in sets]
    if not held:
        raise ValueError("an audience needs at least one member")
    return set.intersection(*held) - {NOBODY}


def audience_key(members: Iterable[str]) -> str:
    """Names an audience in cache keys and artifact ids, whatever order it arrives in."""
    return content_hash(sorted(set(members)))[:16]
