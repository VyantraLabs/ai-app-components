"""Retrieval API: a rejected token is 401, a host that cannot say is 503; nothing is searched either way."""
import httpx
from support.auth_cases import TOKEN, cases, check_outcome, debug

from aiplane.retrieval.api import create_app


@cases
async def test_search(status, make, caplog):
    debug(caplog)
    seen = []

    class Recording:
        async def search(self, request):
            seen.append(request)
            return []

        async def get_outline(self, *a):
            seen.append(a)
            return []

    app = create_app(Recording(), make())
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as http:
        response = await http.post("/v1/search", json={"query": "q"}, headers={"authorization": f"Bearer {TOKEN}"})
    check_outcome(response, status, caplog)
    assert seen == []
