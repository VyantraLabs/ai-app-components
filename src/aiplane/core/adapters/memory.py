"""In-memory host adapters for tests, demos and single-process deployments."""
from __future__ import annotations

from ..models import Artifact, DocumentBlob, Identity, JobEvent
from ..ports import Tool


class InMemoryTokenVerifier:
    def __init__(self, tokens: dict[str, Identity]):
        self._tokens = dict(tokens)

    async def verify(self, token: str) -> Identity:
        try:
            return self._tokens[token]
        except KeyError:
            raise PermissionError("invalid token") from None


class InMemoryPrincipalResolver:
    def __init__(self, mapping: dict[tuple[str, str], set[str]]):
        self._mapping = dict(mapping)

    async def principals(self, tenant_id: str, user_id: str) -> set[str]:
        return set(self._mapping.get((tenant_id, user_id), set()))


class InMemoryDocumentSource:
    def __init__(self) -> None:
        self._docs: dict[tuple[str, str], DocumentBlob] = {}

    def add(self, blob: DocumentBlob) -> None:
        self._docs[(blob.tenant_id, blob.doc_id)] = blob

    async def fetch(self, tenant_id: str, doc_id: str) -> DocumentBlob:
        try:
            return self._docs[(tenant_id, doc_id)]
        except KeyError:
            raise KeyError(f"document {doc_id!r} not found for tenant {tenant_id!r}") from None


class InMemoryResultSink:
    def __init__(self) -> None:
        self.artifacts: list[Artifact] = []

    async def store(self, artifact: Artifact) -> None:
        self.artifacts.append(artifact)


class InMemoryNotificationSink:
    def __init__(self) -> None:
        self.events: list[JobEvent] = []

    async def notify(self, event: JobEvent) -> None:
        self.events.append(event)


class InMemoryToolProvider:
    def __init__(self, tools: list[Tool] | None = None):
        self._tools = list(tools or [])

    async def tools(self, identity: Identity) -> list[Tool]:
        return list(self._tools)
