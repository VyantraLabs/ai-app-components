"""Job API: a rejected token is 401, a host that cannot say is 503; no job is created either way."""
import httpx
from conftest import ROOT
from fake_temporal import FakeTemporalClient
from support.auth_cases import TOKEN, cases, check_outcome, debug

from aiplane.agents import StaticSessionContext
from aiplane.core.config import load_config
from aiplane.genflow.api import create_app
from aiplane_packs.meetings import CONFIG_PATH

CONFIG = load_config(ROOT / "config" / "default.yaml", CONFIG_PATH)


@cases
async def test_start_job(status, make, caplog):
    debug(caplog)
    temporal, created = FakeTemporalClient(), []

    async def hook(identity, job_id, start):
        created.append(job_id)

    app = create_app(temporal, make(), CONFIG, StaticSessionContext(None, audience=["alice"]), on_job_created=hook)
    body = {"type": "agenda", "idempotency_key": "k", "inputs": {"doc_ids": ["d1"]}}
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as http:
        response = await http.post("/v1/jobs", json=body, headers={"authorization": f"Bearer {TOKEN}"})
    check_outcome(response, status, caplog)
    assert created == [] and not vars(temporal).get("started")
