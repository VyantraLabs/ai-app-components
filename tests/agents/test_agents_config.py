"""Agent rules come from configuration and the context source from the host-ports spec."""
from pathlib import Path

import pytest
import yaml

from aiplane.core.adapters.registry import build_ports
from aiplane.core.config import load_config
from aiplane.services import compose
from aiplane.services.settings import Settings
from aiplane_packs.meetings import CONFIG_PATH

DEFAULT = Path(__file__).parents[2] / "config/default.yaml"
MEMORY = {
    p: {"adapter": "memory"}
    for p in ("token_verifier", "principal_resolver", "document_source", "result_sink", "notification_sink")
}
PLUGIN = {
    "adapter": "plugin",
    "class": "aiplane_packs.meetings.context:MeetingContextSource",
    "options": {"source": "test_agents_config:fetch"},
}


async def fetch(tenant_id, session_id):
    return {"slide": 2, "presenter": None, "recent_transcript": "hi"} if tenant_id == "t1" else None


async def test_session_context_is_an_optional_plugin_port():
    assert build_ports(MEMORY).session_context is None
    source = build_ports({**MEMORY, "session_context": PLUGIN}).session_context
    ctx = await source.current("t1", "s1")
    assert ctx.facts == {"slide": "2"} and ctx.recent_text == "hi"
    assert await source.current("t2", "s1") is None


@pytest.mark.parametrize("spec", [{"adapter": "memory"}, {"adapter": "plugin", "class": "builtins:object"}])
def test_an_unusable_session_context_entry_is_refused(spec):
    with pytest.raises((TypeError, ValueError), match="session_context"):
        build_ports({**MEMORY, "session_context": spec})


async def test_the_chat_runtime_gets_the_session_context_of_the_host_spec(tmp_path):
    path = tmp_path / "ports.yaml"
    path.write_text(yaml.safe_dump({**MEMORY, "session_context": PLUGIN}))
    res = compose.Resources(Settings(mode="dev", config_path=DEFAULT, host_ports_path=path))
    ports = await compose.build_host_ports(res, compose.build_secret_store(res))
    llm = compose.build_llm(res)
    config = compose.load_platform_config(res)
    retrieval = compose.build_retrieval(res, config, llm, None, ports)
    runtime = compose.build_agent_runtime(
        res, config, llm, compose.build_limiter(res, None), retrieval, ports, None, None, None
    )
    assert runtime.deps.session_context is ports.session_context


@pytest.mark.parametrize(("path", "value"), [
    (("regenerate", "agenda"), "no_such_type"),
    (("live_insight", "job_type"), "no_such_type"),
    (("live_insight", "items_key"), "no_such_property"),
    (("live_insight", "trigger_facts"), []),
    (("context_patterns",), ["(unclosed"]),
    (("fact_answers",), [{"fact": "slide", "match": "slide", "answer": "{other}"}]),
], ids=["regenerate-type", "live-type", "items-key", "no-triggers", "pattern", "template"])
def test_bad_agent_configuration_stops_the_load(tmp_path, path, value):
    raw = yaml.safe_load(CONFIG_PATH.read_text())
    node = raw["agents"]
    for key in path[:-1]:
        node = node[key]
    node[path[-1]] = value
    fragment = tmp_path / "pack.yaml"
    fragment.write_text(yaml.safe_dump(raw))
    with pytest.raises(ValueError, match="agents"):
        load_config(DEFAULT, fragment)


def test_a_live_job_type_without_output_schema_properties_loads(tmp_path):
    raw = yaml.safe_load(CONFIG_PATH.read_text())
    raw["artifact_types"][raw["agents"]["live_insight"]["job_type"]]["output_schema"] = {}
    fragment = tmp_path / "pack.yaml"
    fragment.write_text(yaml.safe_dump(raw))
    assert load_config(DEFAULT, fragment).agents.live_insight
