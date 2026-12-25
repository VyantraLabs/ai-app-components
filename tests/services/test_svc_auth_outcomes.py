"""bearer_caller routes (transcript): a rejected token is 401, a host that cannot say is 503; nothing is read."""
import httpx
from fastapi import FastAPI
from support.auth_cases import TOKEN, cases, check_outcome, debug

from aiplane.realtime import ChannelPolicy
from aiplane.services import job_api
from aiplane.speech.store import InMemorySegmentStore

pytest_plugins = ["support.pg"]


@cases
async def test_transcript(status, make, caplog):
    debug(caplog)
    asked = []

    class Audience:
        async def audience(self, tenant_id, session_id):
            asked.append(session_id)
            return ["alice"]

    app = FastAPI()
    app.include_router(job_api.transcript_router(InMemorySegmentStore(), make(), Audience(), ChannelPolicy(role_suffixes={})))
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as http:
        response = await http.get("/v1/sessions/s1/transcript", headers={"authorization": f"Bearer {TOKEN}"})
    check_outcome(response, status, caplog)
    assert asked == []
