"""One correlation id from the X-Correlation-Id header to the job input, audit record, logs and job requests."""
from __future__ import annotations

import logging

import httpx
import pytest
from connectors.connectors_helpers import Graph, build, m365_manifest
from fastapi import FastAPI
from genflow.fake_temporal import FakeTemporalClient

from aiplane.core import correlation
from aiplane.core.models import Identity
from aiplane.services import job_api
from aiplane.services.correlation import add_correlation
from aiplane.services.serve import configure_logging

from .conftest import TOKEN


def client(app):
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://svc")


def body(key="k1", **inputs):
    return {"type": "agenda", "idempotency_key": key, "inputs": {"doc_ids": ["d1"], **inputs}}


@pytest.mark.usefixtures("session_member")
async def test_the_header_reaches_the_workflow_input_and_nothing_else_does(dev_settings):
    temporal = FakeTemporalClient()
    app, res = await job_api.build_app(dev_settings(), temporal=temporal)
    auth = {"authorization": f"Bearer {TOKEN}"}
    async with client(app) as http:
        await http.post("/v1/jobs", json=body(), headers={**auth, "X-Correlation-Id": "req-1.a:b_c"})
        await http.post("/v1/jobs", json=body("k2", correlation_id="from-body"), headers=auth)
    await res.aclose()
    assert [c["arg"].correlation_id for c in temporal.start_calls] == ["req-1.a:b_c", None]
    assert correlation.current.get() is None


@pytest.mark.parametrize("value", ["", "a b", "x" * 129, "id;drop", "a\tb"])
async def test_a_bad_header_is_422_and_starts_nothing(dev_settings, value):
    temporal = FakeTemporalClient()
    app, res = await job_api.build_app(dev_settings(), temporal=temporal)
    headers = {"authorization": f"Bearer {TOKEN}", "X-Correlation-Id": value}
    async with client(app) as http:
        response = await http.post("/v1/jobs", json=body(), headers=headers)
    await res.aclose()
    assert response.status_code == 422 and temporal.start_calls == []


async def test_the_header_reaches_the_audit_record():
    harness, audit, _, _ = build(m365_manifest(), Graph())
    app = FastAPI()
    add_correlation(app)

    @app.get("/search")
    async def search() -> dict:
        who = Identity(tenant_id="t1", user_id="u1", roles=["member"])
        await harness.invoke(who, "c1", "search_files", {"query": "x"})
        return {}

    async with client(app) as http:
        assert (await http.get("/search", headers={"X-Correlation-Id": "req-7"})).status_code == 200
        assert (await http.get("/search")).status_code == 200
    assert [r.correlation_id for r in audit.records] == ["req-7", None]


@pytest.mark.parametrize("module", ["job_api", "chat_api", "retrieval_api"])
async def test_every_api_checks_the_header(dev_settings, module):
    import importlib

    build_app = importlib.import_module(f"aiplane.services.{module}").build_app
    kwargs = {"temporal": FakeTemporalClient()} if module == "job_api" else {}
    app, res = await build_app(dev_settings(), **kwargs)
    async with client(app) as http:
        assert (await http.get("/healthz", headers={"X-Correlation-Id": "no spaces"})).status_code == 422
    await res.aclose()


def test_log_lines_carry_the_correlation_id(dev_settings, monkeypatch, capsys):
    root = logging.getLogger()
    monkeypatch.setattr(root, "handlers", [])
    monkeypatch.setattr(root, "level", root.level)
    configure_logging(dev_settings())
    token = correlation.current.set("req-9")
    try:
        logging.getLogger("aiplane.test").warning("hello")
    finally:
        correlation.current.reset(token)
    logging.getLogger("aiplane.test").warning("bye")
    hello, bye = capsys.readouterr().err.splitlines()
    assert "req-9" in hello and "req-9" not in bye
