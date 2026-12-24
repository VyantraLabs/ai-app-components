"""A worker process the test can SIGKILL. Its first model call creates the marker file and then
never answers (a gateway delayed far beyond the test); once the marker exists, calls answer at once.

Usage: lost_worker_main.py ADDRESS MARKER   (sys.path must reach src and tests/genflow)
"""
from __future__ import annotations

import asyncio
import sys
from pathlib import Path

from conftest import default_responder
from temporalio.client import Client
from temporalio.contrib.pydantic import pydantic_data_converter

from aiplane.core.config import load_config
from aiplane.core.llm import FakeLLM
from aiplane.genflow.fakes import make_fake_stack
from aiplane.genflow.policies import INTERACTIVE_QUEUE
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


def build_deps(llm: FakeLLM):
    from conftest import give_audience

    stack = make_fake_stack(load_config("config/default.yaml", CONFIG_PATH), llm)
    give_audience(stack)
    return stack.deps


async def main(address: str, marker: str) -> None:
    client = await Client.connect(address, data_converter=pydantic_data_converter)
    await run_worker(client, build_deps(HangingOnce(Path(marker))), queues=[INTERACTIVE_QUEUE])


if __name__ == "__main__":
    asyncio.run(main(*sys.argv[1:3]))
