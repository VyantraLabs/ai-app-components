"""Genflow activity logic without a Temporal server: parse a document, then summarise one section."""
import asyncio
from pathlib import Path

from temporalio.testing import ActivityEnvironment

from aiplane.core.config import load_config
from aiplane.core.llm import FakeLLM
from aiplane.genflow.activities import GenflowActivities
from aiplane.genflow.fakes import blob_for, make_fake_stack

# config/default.yaml is in the repository (a wheel does not carry it): copy it or point at your own file
config = load_config(Path(__file__).resolve().parents[2] / "config" / "default.yaml")
stub_model = lambda messages, model, schema: {"long": "A long summary.", "short": "Short."}


async def main():
    stack = make_fake_stack(config, FakeLLM(responder=stub_model))
    stack.documents.add(blob_for("acme", "doc1", "# Plan\n## Budget\nThe budget grows by twelve percent.\n"))
    acts, env = GenflowActivities(stack.deps), ActivityEnvironment()
    ref = await env.run(acts.fetch_and_parse, "acme", "doc1")
    summary = await env.run(acts.summarise_section, "acme", "doc1", ref.section_ids[0])
    print(ref.title, ref.section_ids, summary.key[:12], "model calls:", len(stack.llm.calls))


asyncio.run(main())
