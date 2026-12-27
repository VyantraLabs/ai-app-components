"""A worker process the test can SIGKILL. Its first model call creates the marker file and then
never answers (a gateway delayed far beyond the test); once the marker exists, calls answer at once.

Usage: lost_worker_main.py ADDRESS MARKER [model|fetch]   (sys.path must reach src and tests/genflow)
"""
from __future__ import annotations

import asyncio
import sys
from pathlib import Path

from support.genflow_stubs import default_responder, give_audience
from temporalio.client import Client
from temporalio.contrib.pydantic import pydantic_data_converter

from aiplane.core.config import load_config
from aiplane.core.llm import FakeLLM
from aiplane.genflow.fakes import blob_for, make_fake_stack
from aiplane.genflow.policies import BULK_QUEUE, INTERACTIVE_QUEUE, PARSE_QUEUE
from aiplane.genflow.worker import run_worker
from aiplane_packs.meetings import CONFIG_PATH


class HangingOnce(FakeLLM):
    def __init__(self, marker: Path):
        super().__init__(responder=default_responder)
        self.marker = marker

    async def chat(self, *args, **kwargs):
        if not self.marker.exists():
            self.marker.write_text("hung")
            await asyncio.sleep(3600)
        return await super().chat(*args, **kwargs)


class HangingFetch:
    """Wraps a document source: the first fetch creates the marker, then never answers."""

    def __init__(self, inner, marker: Path):
        self.inner, self.marker = inner, marker

    async def fetch(self, *args, **kwargs):
        if not self.marker.exists():
            self.marker.write_text("hung")
            await asyncio.sleep(3600)
        return await self.inner.fetch(*args, **kwargs)


def build_deps(llm: FakeLLM):
    stack = make_fake_stack(load_config("config/default.yaml", CONFIG_PATH), llm)
    give_audience(stack)
    stack.documents.add(blob_for("t1", "docA", "# Doc\n\ntext\n"))
    return stack.deps


async def main(address: str, marker: str, hang: str = "model") -> None:
    client = await Client.connect(address, data_converter=pydantic_data_converter)
    if hang == "fetch":  # the host fetch of a document hangs, as a slow host would
        deps = build_deps(FakeLLM(responder=default_responder))
        deps.documents = HangingFetch(deps.documents, Path(marker))
        queues = [BULK_QUEUE, PARSE_QUEUE]
    else:
        deps, queues = build_deps(HangingOnce(Path(marker))), [INTERACTIVE_QUEUE]
    await run_worker(client, deps, queues=queues)


if __name__ == "__main__":
    asyncio.run(main(*sys.argv[1:4]))
