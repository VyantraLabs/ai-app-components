"""HTTP surface for retrieval.

Tenant and user always come from the verified bearer token, never from the request body: any
`tenant_id` or `user_id` a client sends in the body is ignored.
"""
from __future__ import annotations

from fastapi import Depends, FastAPI, HTTPException, Response
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel, Field

from aiplane.core import telemetry
from aiplane.core.auth import verified_identity
from aiplane.core.models import Identity, Passage, SearchRequest, SearchScope
from aiplane.core.ports import TokenVerifier

from .service import RetrievalService


class SearchBody(BaseModel):
    query: str
    scope: SearchScope = Field(default_factory=SearchScope)
    k: int = Field(default=8, ge=1, le=50)


def create_app(service: RetrievalService, token_verifier: TokenVerifier) -> FastAPI:
    app = FastAPI(title="aiplane retrieval")
    bearer = HTTPBearer(auto_error=False)

    async def identity(
        creds: HTTPAuthorizationCredentials | None = Depends(bearer),  # noqa: B008
    ) -> Identity:
        if creds is None or not creds.credentials:
            raise HTTPException(401, "missing bearer token")
        return await verified_identity(token_verifier, creds.credentials)

    @app.post("/v1/search", response_model=list[Passage])
    async def search(
        body: SearchBody, response: Response, who: Identity = Depends(identity)  # noqa: B008
    ) -> list[Passage]:
        request = SearchRequest(
            tenant_id=who.tenant_id, user_id=who.user_id, query=body.query, scope=body.scope, k=body.k
        )
        try:
            passages = await service.search(request)
        except PermissionError:  # e.g. a chat audience the caller is not part of; the message is host text, never audited
            telemetry.audit("retrieval.search", tenant_id=who.tenant_id, user_id=who.user_id, outcome="denied",
                            reason="forbidden", attributes={"k": body.k})
            raise HTTPException(403, "forbidden") from None
        except Exception as exc:
            telemetry.audit("retrieval.search", tenant_id=who.tenant_id, user_id=who.user_id, outcome="error",
                            reason=type(exc).__name__, attributes={"k": body.k})
            raise
        telemetry.audit("retrieval.search", tenant_id=who.tenant_id, user_id=who.user_id,
                        attributes={"result_count": len(passages), "empty": not passages, "k": body.k})
        if getattr(passages, "degraded", False):  # additive: the body stays a bare list for old clients
            response.headers["X-Aiplane-Degraded"] = "true"
        return passages

    @app.get("/v1/documents/{doc_id}/outline")
    async def get_outline(doc_id: str, who: Identity = Depends(identity)) -> list[dict]:  # noqa: B008
        result = await service.get_outline(who.tenant_id, who.user_id, doc_id)
        if result is None:
            raise HTTPException(404, "document not found")
        return result

    return app
