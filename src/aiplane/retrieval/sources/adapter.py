"""The contract every source adapter implements.

An adapter knows how to enumerate, download and read the access list of items in one kind of
origin. It never writes to the index and never maps identities: the SourceService does both,
so the rules are enforced in one place.
"""
from __future__ import annotations

from typing import Protocol

from aiplane.core.models import DocumentBlob, Identity

from .models import AccessInfo, ChangeSet, SourceItem, SourceRef


class SourceAdapter(Protocol):
    async def resolve(
        self, ref: SourceRef, identity: Identity, user_token: str | None = None
    ) -> list[SourceItem]:
        """Items the reference currently denotes (a link to a folder expands to its files)."""

    async def fetch(
        self, item: SourceItem, ref: SourceRef, identity: Identity, user_token: str | None = None
    ) -> DocumentBlob:
        """The item's bytes, with the deterministic doc id and the source metadata set."""

    async def access(
        self, item: SourceItem, ref: SourceRef, identity: Identity, user_token: str | None = None
    ) -> AccessInfo: ...

    async def changes(
        self, ref: SourceRef, cursor: str | None, identity: Identity, user_token: str | None = None
    ) -> ChangeSet:
        """Changes since `cursor`; with `cursor=None` only a baseline cursor is wanted.
        Adapters without change tracking raise NotImplementedError."""
