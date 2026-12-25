"""Every way the host's token check can end, shared by the test of each API that verifies a bearer token.

Expected: a rejected token is 401; a host that cannot say (anything else) is 503 with Retry-After.
Nothing the host or the verifier said may reach the response or the log.
"""
from __future__ import annotations

import logging

import httpx
import pytest

from aiplane.core.adapters.http import HttpTokenVerifier
from aiplane.core.models import Identity

TOKEN = "tok-never-logged"
HOST = "http://host.invalid:9431"


def _timeout(request):
    raise httpx.ReadTimeout(f"timed out {HOST} {TOKEN}")


def _host(handler):
    return lambda: HttpTokenVerifier(HOST, transport=httpx.MockTransport(handler))


class _Raises:
    async def verify(self, token):
        raise RuntimeError(f"{HOST} refused {token}")


class _ReturnsNone:
    async def verify(self, token):
        return None


class _Blank:
    async def verify(self, token):
        return Identity(tenant_id="", user_id="u")


CASES = [
    ("host-401", 401, _host(lambda r: httpx.Response(401, text=HOST))),
    ("host-403", 401, _host(lambda r: httpx.Response(403, text=HOST))),
    ("host-500", 503, _host(lambda r: httpx.Response(500, text=HOST))),
    ("timeout", 503, _host(_timeout)),
    ("html", 503, _host(lambda r: httpx.Response(200, content=b"<html>" + HOST.encode()))),
    ("host-404", 503, _host(lambda r: httpx.Response(404, text=HOST))),
    ("redirect", 503, _host(lambda r: httpx.Response(302, headers={"location": HOST}))),
    ("no-ids", 503, _host(lambda r: httpx.Response(200, json={"tenant_id": "", "user_id": ""}))),
    ("blank", 503, _host(lambda r: httpx.Response(200, json={"tenant_id": " ", "user_id": " "}))),
    ("plugin-blank", 503, lambda: _Blank()),
    ("raises", 503, lambda: _Raises()),
    ("none", 503, lambda: _ReturnsNone()),
]
cases = pytest.mark.parametrize("status,make", [pytest.param(s, m, id=i) for i, s, m in CASES])


def check_outcome(response, status, caplog):
    assert response.status_code == status
    if status == 503:
        assert response.headers["retry-after"] == "5"
    # httpx's own INFO line names the verify URL when the host app enables it; that is the app's logging config, not ours
    ours = "\n".join(r.getMessage() for r in caplog.records if not r.name.startswith("httpx"))
    for text in (response.text, ours):
        assert TOKEN not in text and "host.invalid" not in text and "9431" not in text


def debug(caplog):
    caplog.set_level(logging.DEBUG)
