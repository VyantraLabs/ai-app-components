"""A second application needs configuration only: job route, workflow and artifact come from its pack."""
from __future__ import annotations

from pathlib import Path

import httpx
import pytest
from genflow.fake_temporal import FakeTemporalClient
from genflow.shim import install

from aiplane.agents import StaticSessionContext
from aiplane.core.adapters.memory import (
    InMemoryPrincipalResolver,
    InMemoryTokenVerifier,
)
from aiplane.core.config import DuplicateName, load_config
from aiplane.core.llm import FakeLLM
from aiplane.core.models import Artifact, Identity
from aiplane.genflow.activities import GenflowActivities
from aiplane.genflow.api import create_app
from aiplane.genflow.fakes import blob_for, make_fake_stack
from aiplane.genflow.policies import INTERACTIVE_QUEUE
from aiplane.genflow.recipes import check_plugins, job_routes, recipes
from aiplane.genflow.workflows import PerItemWorkflow
from aiplane.services import compose
from aiplane.services.settings import Settings, SettingsError

from .case_notes import CONFIG_PATH

DEFAULT = Path(__file__).parents[2] / "config" / "default.yaml"
WHO = Identity(tenant_id="t1", user_id="u1", session_id="case-7")


def config():
    return load_config(DEFAULT, CONFIG_PATH)


async def test_a_config_only_pack_produces_an_artifact(monkeypatch):
    cfg = config()
    llm = FakeLLM(responder=lambda *_: {"note": "Refund owed [E1].", "citation_ids": ["E1"]})
    stack = make_fake_stack(cfg, llm)
    stack.documents.add(blob_for("t1", "d1", "# Claim\nThe customer asks for a refund of the deposit."))
    stack.deps.session_context = StaticSessionContext(None, audience=["u1"])
    stack.deps.principals = InMemoryPrincipalResolver({})
    acts = GenflowActivities(stack.deps)
    temporal = FakeTemporalClient()
    app = create_app(temporal, InMemoryTokenVerifier({"tok": WHO}), cfg, stack.deps.session_context)
    body = {
        "type": "case_notes", "idempotency_key": "k",
        "inputs": {
            "doc_ids": ["d1"], "items": [{"id": "q1", "title": "refund deposit"}],
            # none of these may come from the body
            "tenant_id": "evil", "user_id": "evil", "roles": ["admin"], "artifact_type": "translation",
            "spec": {"evidence": "transcript"},
        },
    }
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as http:
        response = await http.post("/v1/jobs", json=body, headers={"authorization": "Bearer tok"})
    assert response.status_code == 202, response.text
    [call] = temporal.start_calls
    assert (call["workflow"], call["task_queue"]) == ("PerItemWorkflow", INTERACTIVE_QUEUE)
    arg = call["arg"]
    assert (arg.tenant_id, arg.user_id, arg.roles) == ("t1", "u1", [])
    assert arg.artifact_type == "case_notes" and arg.spec == recipes(cfg)["case_notes"]

    shim = install(monkeypatch, acts, call["id"])
    await shim.execute_activity_method(GenflowActivities.fetch_and_parse, args=["t1", "d1"])
    result = await PerItemWorkflow().run(arg)
    assert result.state == "completed"
    [art] = stack.results.artifacts
    assert (art.type, art.tenant_id, art.session_id, art.status) == ("case_notes", "t1", "case-7", "draft")
    [note] = art.content["notes"]
    assert note["item_title"] == "refund deposit" and note["item_id"] == "q1"
    assert note["citations"][0]["doc_id"] == "d1" and art.citations
    assert stack.retriever.requests[-1].audience == ["u1"]
    assert "Note the case question: refund deposit" in llm.calls[-1]["messages"][-1].content


async def test_concat_reduce_keeps_items_without_titles():
    cfg = config()
    acts = GenflowActivities(make_fake_stack(cfg).deps)
    part = Artifact(artifact_id="a", tenant_id="t1", type="case_flags",
                    content={"flags": [{"code": "x"}, {"code": "y"}]}).model_dump(mode="json")
    merged = await acts.merge_items("t1", None, "case_flags", recipes(cfg)["case_flags"], [part])
    assert [f["code"] for f in merged.content["flags"]] == ["x", "y"]


def test_routes_come_from_configuration():
    assert set(job_routes(load_config(DEFAULT))) == {"pack_ingest", "translation"}
    assert set(job_routes(config())) == {"pack_ingest", "translation", "case_notes", "case_flags"}


@pytest.mark.parametrize(("change", "message"), [
    ({"extractor": "nowhere"}, "extractor 'nowhere'"),
    ({"items": "nowhere"}, "item source 'nowhere'"),
])
def test_unknown_plugin_names_are_refused(change, message):
    cfg = config()
    cfg.recipe_config["case_notes"].update(change)
    with pytest.raises(ValueError, match=message):
        check_plugins(cfg, {}, {"request": object()})


def test_a_recipe_whose_items_key_is_not_in_the_schema_is_refused():
    cfg = config()
    cfg.recipe_config["case_flags"]["items_key"] = "typo"
    with pytest.raises(ValueError, match="typo"):
        recipes(cfg)


def test_duplicate_names_are_a_startup_error():
    with pytest.raises(DuplicateName, match="case_notes"):
        load_config(DEFAULT, CONFIG_PATH, CONFIG_PATH)
    settings = Settings(mode="dev", config_path=DEFAULT, packs="packs.case_notes,packs.case_notes")
    with pytest.raises(SettingsError, match="duplicate"):
        compose.load_platform_config(compose.Resources(settings))


def test_an_unloadable_pack_is_a_settings_error():
    with pytest.raises(SettingsError, match="AIPLANE_PACKS"):
        compose.load_packs(Settings(mode="dev", packs="no_such_pack"))


async def test_the_worker_refuses_unknown_plugin_names_before_opening_anything(tmp_path):
    bad = tmp_path / "c.yaml"
    bad.write_text(DEFAULT.read_text().replace("translation: {queue: bulk}",
                                               "translation: {queue: bulk, extractor: nowhere}"))
    settings = Settings(mode="dev", config_path=bad, temporal_address="temporal.invalid:7233")
    res = compose.Resources(settings)
    with pytest.raises(SettingsError, match="nowhere"):
        await compose.build_genflow_deps(res)
    assert not any("nats" in name for name in res.in_memory)  # refused before the bus was opened


@pytest.mark.parametrize("merged", [False, True], ids=["assembled", "merged"])
async def test_shared_artifacts_built_from_retrieval_have_one_id_per_audience(merged):
    cfg = config()
    acts = GenflowActivities(make_fake_stack(cfg).deps)

    async def build(user, audience, session="case-7"):
        if merged:
            spec = recipes(cfg)["case_flags"]
            return await acts.merge_items("t1", session, "case_flags", spec, [], 0, user, audience)
        spec = recipes(cfg)["case_notes"]
        return await acts.assemble_items("t1", session, "case_notes", spec, [], [], user, audience)

    shared = await build("u1", ["u1", "u2"])
    assert shared.artifact_id == (await build("u2", ["u2", "u1"])).artifact_id
    assert shared.artifact_id != (await build("u1", ["u1"])).artifact_id
    assert (await build("u1", None, None)).artifact_id != (await build("u2", None, None)).artifact_id


@pytest.mark.parametrize("name", ["case_notes", "case_flags"])
def test_a_recipe_that_iterates_needs_a_task(name):
    cfg = config()
    cfg.recipe_config[name]["task"] = "  "
    with pytest.raises(ValueError, match="task"):
        recipes(cfg)


@pytest.mark.parametrize(("body", "fragment"), [
    ("CONFIG_PATH = Path(__file__).with_suffix('.yaml')", "a: [unclosed"),
    ("CONFIG_PATH = Path(__file__).with_suffix('.yaml')", "- not\n- a mapping"),
    ("CONFIG_PATH = Path(__file__).with_suffix('.yaml')", None),  # the file is missing
    ("CONFIG_PATH = None", None),
    ("", None),
    ("CONFIG_PATH = Path(__file__).with_suffix('.yaml')\nSTRUCTURE_EXTRACTORS = ['x']", "prompts: {}"),
    ("CONFIG_PATH = Path(__file__).with_suffix('.yaml')\nITEM_SOURCES = None", "prompts: {}"),
], ids=["bad-yaml", "not-mapping", "no-file", "none-path", "no-path", "extractors-list", "sources-none"])
def test_a_broken_pack_is_a_settings_error_that_names_it(tmp_path, monkeypatch, request, body, fragment):
    name = "broken_" + str(abs(hash(request.node.name)))
    (tmp_path / f"{name}.py").write_text(f"from pathlib import Path\n{body}\n")
    if fragment is not None:
        (tmp_path / f"{name}.yaml").write_text(fragment)
    monkeypatch.syspath_prepend(str(tmp_path))
    with pytest.raises(SettingsError, match=name):
        compose.load_packs(Settings(mode="dev", packs=name))
