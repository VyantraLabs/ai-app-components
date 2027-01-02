"""Shared fixtures: default config, a fake stack, deterministic FakeLLM responder, sample documents."""
from __future__ import annotations

from pathlib import Path

import pytest
from support.genflow_stubs import AUDIENCE, default_responder, give_audience  # noqa: F401  (re-exported for the tests)

from aiplane.core.config import load_config
from aiplane.core.llm import FakeLLM
from aiplane.core.models import Segment
from aiplane.genflow.activities import GenflowActivities
from aiplane.genflow.fakes import FakeStack, blob_for, make_fake_stack

ROOT = Path(__file__).resolve().parents[2]
TENANT = "t1"
SESSION = "sess1"

DOC_WITH_AGENDA = """# Quarterly Report
[page 1]
## Agenda
- Approve budget | Alice | 3
- Review risk register | Bob | 5
## Budget
[page 3]
The budget proposes a capex increase of twelve percent for the data centre.
## Risk register
[page 5]
Cyber risk is rated high. Supplier concentration risk is medium.
"""

DOC_NO_AGENDA = """# Strategy Paper
[page 1]
## Market
Competitors expanded into the region and pricing pressure is growing.
## Budget
[page 2]
The budget proposes a capex increase of twelve percent for the data centre.
## Risk register
[page 3]
Cyber risk is rated high. Supplier concentration risk is medium.
"""


@pytest.fixture
def config():
    return load_config(ROOT / "config" / "default.yaml")


@pytest.fixture
def stack(config) -> FakeStack:
    s = make_fake_stack(config, FakeLLM(responder=default_responder))
    give_audience(s)
    s.documents.add(blob_for(TENANT, "docA", DOC_WITH_AGENDA))
    s.documents.add(blob_for(TENANT, "docB", DOC_NO_AGENDA))
    return s


@pytest.fixture
def acts(stack) -> GenflowActivities:
    return GenflowActivities(stack.deps)


def segment(sid, text, *, start=0, end=1000, pass_="corrected", source="primary", session=SESSION):
    return Segment(
        segment_id=sid, tenant_id=TENANT, session_id=session, start_ms=start, end_ms=end,
        text=text, speaker_id="Alice", is_final=True, pass_=pass_, source=source,
    )


def override(stack, required_key, reply):
    """Replace the reply for one artifact type (identified by a required schema key); others stay default."""
    def responder(messages, model, schema):
        if required_key in (schema or {}).get("required", []):
            return reply(messages) if callable(reply) else reply
        return default_responder(messages, model, schema)
    stack.llm.responder = responder
