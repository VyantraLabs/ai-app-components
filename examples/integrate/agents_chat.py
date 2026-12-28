"""One chat turn through AgentRuntime with a stub model and a fake retriever. No server."""
import asyncio
from pathlib import Path

from aiplane.agents import AgentDeps, AgentRuntime, ChatTurn
from aiplane.core.adapters.memory import InMemoryPrincipalResolver
from aiplane.core.config import load_config
from aiplane.core.llm import FakeLLM
from aiplane.core.models import Citation, Identity, Passage
from aiplane.limiter import InMemoryTokenLimiter


class OnePassage:  # a Retriever: swap for RetrievalService, or HttpRetriever in a service deployment
    async def search(self, request):
        return [Passage(chunk_id="c1", text="The office opens at nine.", score=0.9, citation=Citation(doc_id="handbook", page=1, block_id="b1"))]


def stub_model(messages, model, schema):  # first the router asks for a route, then the answer
    return {"route": "documents", "reason": "test"} if schema and "route" in schema.get("properties", {}) else "It opens at nine [E1]."


async def main():
    config = load_config(Path(__file__).resolve().parents[2] / "config" / "default.yaml")
    runtime = AgentRuntime(AgentDeps(llm=FakeLLM(stub_model), limiter=InMemoryTokenLimiter(), config=config,
                                     retriever=OnePassage(), principals=InMemoryPrincipalResolver({})))
    answer = await runtime.handle_turn(ChatTurn(conversation_id="c1", message="When does the office open?"),
                                       Identity(tenant_id="acme", user_id="alice"))
    print(answer.route, answer.grounded, answer.text, [c.doc_id for c in answer.citations])


asyncio.run(main())
