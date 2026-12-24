"""Job API: a host that cannot verify the token is 503, not 401 (a bad token) and not 500."""
from __future__ import annotations

import httpx
import pytest
from conftest import ROOT
from fake_temporal import FakeTemporalClient

from aiplane.core.config import load_config
from aiplane.genflow.api import create_app

CONFIG = load_config(ROOT / "config" / "default.yaml")


class Verifier:
    def __init__(self, error: Exception):
        self.error = error

    async def verify(self, token):
        raise self.error


async def call(error, method="GET", path="/v1/jobs/t1:translation:k"):
    app = create_app(FakeTemporalClient(), Verifier(error), CONFIG, None)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as http:
        return await http.request(method, path, headers={"authorization": "Bearer tok"})


async def test_a_rejected_token_is_401():
    assert (await call(PermissionError("no"))).status_code == 401


@pytest.mark.parametrize("error", [httpx.ConnectError("down http://host/secret"), httpx.ReadTimeout("slow"),
                                   httpx.HTTPStatusError("500", request=httpx.Request("POST", "http://h"), response=httpx.Response(500)), ValueError("junk")])
async def test_a_host_that_cannot_verify_gives_503_with_retry_after_and_no_detail(error):
    r = await call(error)
    assert r.status_code == 503 and r.headers["retry-after"] == "5"
    assert "secret" not in r.text and "host" not in r.text.replace("could not be checked", "")
