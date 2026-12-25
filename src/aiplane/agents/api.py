"""HTTP surface for the agent runtime.

Production note: this returns the answer in the response body. In production the host should
return 202 immediately and let the answer stream to the client over the real-time channel
(see AgentDeps.publish and docs/AGENTS.md).
"""
from __future__ import annotations

import logging

from fastapi import Depends, FastAPI, Header, HTTPException

from ..core.access import NotSessionMember
from ..core.auth import verified_identity
from ..core.models import Identity
from ..core.ports import TokenVerifier
from .models import ChatAnswer, ChatTurn
from .runtime import AgentRuntime, MembershipUnavailable

log = logging.getLogger(__name__)


def create_app(runtime: AgentRuntime, token_verifier: TokenVerifier) -> FastAPI:
    app = FastAPI(title="aiplane agents")

    async def who(authorization: str | None = Header(default=None)) -> Identity:  # a Depends: 401/503 come before body validation (422)
        scheme, _, token = (authorization or "").partition(" ")
        if scheme.lower() != "bearer" or not token:
            raise HTTPException(status_code=401, detail="bearer token required")
        return await verified_identity(token_verifier, token)

    @app.post("/v1/chat/turns", response_model=ChatAnswer)
    async def chat_turn(turn: ChatTurn, identity: Identity = Depends(who)) -> ChatAnswer:  # noqa: B008
        try:
            return await runtime.handle_turn(turn, identity)
        except NotSessionMember:
            raise HTTPException(status_code=403, detail="not_a_session_member") from None
        except MembershipUnavailable as exc:
            log.warning(
                "session membership not checked tenant=%s error=%s",
                identity.tenant_id, type(exc.__cause__).__name__,
            )
            raise HTTPException(status_code=503, detail=str(exc), headers={"Retry-After": "5"}) from None
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    return app
