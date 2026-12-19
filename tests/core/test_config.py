from pathlib import Path

import pytest
import yaml

from aiplane.core.config import _merge, _read, load_config
from aiplane_packs.meetings import CONFIG_PATH

DEFAULT = Path(__file__).parents[2] / "config" / "default.yaml"


def test_default_config_loads():
    cfg = load_config(DEFAULT, CONFIG_PATH)
    assert cfg.model_for("small").name == "gpt-4o-mini"
    assert cfg.model_for("large").tokenizer == "o200k_base"
    assert cfg.embed_model == "text-embedding-3-small"
    assert set(cfg.artifact_types) == {"agenda", "section_summary", "insights", "minutes", "translation"}
    assert cfg.artifact_type("agenda").recipe == "extract_or_generate"
    assert cfg.artifact_type("section_summary").model_tier == "small"
    for name in cfg.artifact_types:
        assert "[E1]" in cfg.prompt(cfg.artifact_type(name).prompt_ref) or name == "translation"
        assert "only the provided evidence" in cfg.prompt(cfg.artifact_type(name).prompt_ref) or name == "translation"
    assert {p.persona_id for p in cfg.personas} == {"risk", "strategy", "compliance", "research"}


def test_the_base_config_carries_no_application_types():
    cfg = load_config(DEFAULT)
    assert set(cfg.artifact_types) == {"section_summary", "translation"} and cfg.personas == []
    assert set(cfg.recipe_config) == {"translation"}


def test_lookup_errors_are_helpful():
    cfg = load_config(DEFAULT, CONFIG_PATH)
    with pytest.raises(KeyError, match="agenda"):
        cfg.artifact_type("nope")
    with pytest.raises(KeyError, match="nope"):
        cfg.prompt("nope")
    with pytest.raises(KeyError):
        cfg.model_for("huge")


def raw():
    merged = _read(DEFAULT)
    _merge(merged, _read(CONFIG_PATH))
    return merged


def write(tmp_path, data):
    p = tmp_path / "c.yaml"
    p.write_text(yaml.safe_dump(data))
    return p


def test_missing_prompt_ref(tmp_path):
    d = raw()
    del d["prompts"]["agenda"]
    with pytest.raises(ValueError, match="agenda"):
        load_config(write(tmp_path, d))


def test_unknown_tier_model(tmp_path):
    d = raw()
    d["tiers"]["large"] = "ghost"
    with pytest.raises(ValueError, match="ghost"):
        load_config(write(tmp_path, d))


def test_persona_resolution(tmp_path):
    d = raw()
    base = d["personas"][0]
    d["personas"] += [
        {**base, "tenant_id": "t1", "name": "T1 Risk", "status": "published"},
        {**base, "persona_id": "wip", "name": "Draft", "status": "draft"},
        {**base, "persona_id": "wip", "tenant_id": "t2", "name": "T2 wip", "status": "published"},
    ]
    cfg = load_config(write(tmp_path, d))
    assert cfg.persona("risk").name == "Risk Advisor"
    assert cfg.persona("risk", "t1").name == "T1 Risk"
    assert cfg.persona("risk", "t9").name == "Risk Advisor"
    with pytest.raises(KeyError):
        cfg.persona("wip")
    assert cfg.persona("wip", include_drafts=True).name == "Draft"
    assert cfg.persona("wip", "t2").name == "T2 wip"
    with pytest.raises(KeyError):
        cfg.persona("wip", "t3")
