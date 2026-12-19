"""The genflow fake stack with the meetings pack loaded. The extractor reads FakeIngestor's line dialect;
the pack's real one is covered by test_agenda_extractor.py and the end-to-end test."""
from __future__ import annotations

from pathlib import Path

import pytest
from genflow.conftest import (  # noqa: F401 - re-exported for the tests here
    AUDIENCE,
    DOC_NO_AGENDA,
    DOC_WITH_AGENDA,
    SESSION,
    TENANT,
    acts,
    default_responder,
    give_audience,
    override,
    segment,
)

from aiplane.core.config import load_config
from aiplane.core.llm import FakeLLM
from aiplane.core.models import Citation
from aiplane.genflow.fakes import FakeStack, blob_for, make_fake_stack
from aiplane.genflow.ports import StructureItem
from aiplane.genflow.recipes import recipes
from aiplane_packs.meetings import CONFIG_PATH

DEFAULT_CONFIG = Path(__file__).parents[3] / "config" / "default.yaml"
SPECS = recipes(load_config(DEFAULT_CONFIG, CONFIG_PATH))
AGENDA, INSIGHTS, MINUTES = SPECS["agenda"], SPECS["insights"], SPECS["minutes"]


class FakeAgendaExtractor:
    """A section titled "Agenda" whose lines read "- Title | Presenter | page"."""

    def extract(self, tree):
        for s in tree.sections:
            if "agenda" not in s.title.lower():
                continue
            items = []
            for b in s.blocks:
                if not b.text.startswith("-"):
                    continue
                parts = [p.strip() for p in b.text.lstrip("- ").split("|")]
                page = int(parts[2]) if len(parts) > 2 and parts[2].isdigit() else b.page
                items.append(StructureItem(
                    title=parts[0], page=page,
                    fields={"presenter": parts[1] if len(parts) > 1 and parts[1] else None},
                    citation=Citation(
                        doc_id=tree.doc_id, page=b.page, block_id=b.block_id,
                        section_id=s.section_id, heading_path=s.heading_path,
                    ),
                ))
            if items:
                return items
        return None


@pytest.fixture
def config():
    return load_config(DEFAULT_CONFIG, CONFIG_PATH)


@pytest.fixture
def stack(config) -> FakeStack:
    s = make_fake_stack(config, FakeLLM(responder=default_responder))
    give_audience(s)
    s.deps.extractors = {"agenda": FakeAgendaExtractor()}
    s.documents.add(blob_for(TENANT, "docA", DOC_WITH_AGENDA))
    s.documents.add(blob_for(TENANT, "docB", DOC_NO_AGENDA))
    return s
