"""HttpRetriever: the `Retriever` port over the retrieval API, for pods with no database access.

The API takes tenant and user from the bearer token, so each search asks the host's token
provider for a token minted for that exact tenant and user. The ids are never put in the body.
"""
from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable

import httpx
from pydantic import TypeAdapter, ValidationError

from aiplane.core.access import AudienceUnsupported
from aiplane.core.models import Passage, SearchRequest

from .service import Passages

TokenProvider = Callable[[str, str], Awaitable[str]]

_PASSAGES = TypeAdapter(list[Passage])


class RetrievalUnavailable(Exception):
    """The retrieval API timed out, was unreachable, or kept answering 5xx or 429 after one retry."""


class HttpRetriever:
    def __init__(
        self,
        base_url: str,
        token_provider: TokenProvider,
        *,
        timeout_s: float = 3.0,
        transport: httpx.AsyncBaseTransport | None = None,
        retry_backoff_s: float = 0.2,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ):
        self._http = httpx.AsyncClient(base_url=base_url, timeout=timeout_s, transport=transport)
        self._token_provider = token_provider
        self._backoff_s = retry_backoff_s
        self._sleep = sleep

    async def aclose(self) -> None:
        await self._http.aclose()

    async def search(self, request: SearchRequest) -> Passages:
        if request.audience is not None:
            # the API searches as the token's user and takes no audience from a caller
            raise AudienceUnsupported("an audience search cannot go through the retrieval API")
        token = await self._token_provider(request.tenant_id, request.user_id)
        body = {"query": request.query, "scope": request.scope.model_dump(), "k": request.k}
        response = await self._post(body, token)
        if response is None:
            await self._sleep(self._backoff_s)
            response = await self._post(body, token)
        if response is None:
            raise RetrievalUnavailable("retrieval API unavailable after one retry")
        return self._passages(response)

    async def _post(self, body: dict, token: str) -> httpx.Response | None:
        """None means a timeout, connection failure, 429 or 5xx, which the caller may retry."""
        try:
            response = await self._http.post(
                "/v1/search", json=body, headers={"Authorization": f"Bearer {token}"}
            )
        except httpx.TransportError:
            return None
        return None if response.status_code == 429 or response.status_code >= 500 else response

    @staticmethod
    def _passages(response: httpx.Response) -> Passages:
        status = response.status_code
        if status in (401, 403):
            raise PermissionError(f"retrieval API refused the token (HTTP {status})")
        if not 200 <= status < 300:
            raise ValueError(f"retrieval API rejected the request (HTTP {status})")
        try:
            items = _PASSAGES.validate_json(response.content)
            return Passages(items, response.headers.get("X-Aiplane-Degraded", "").lower() == "true")
        except ValidationError:
            # pydantic's message quotes the offending input, which here is tenant document text.
            raise ValueError("retrieval API returned an unexpected body") from None
