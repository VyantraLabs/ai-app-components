"""Build a budgeted prompt with ContextBuilder and send it through guarded_chat and an in-memory limiter."""
import asyncio

from aiplane.core.llm import FakeLLM
from aiplane.core.models import ModelSpec
from aiplane.ctxbuild import ContextBuilder, Slot
from aiplane.limiter import InMemoryTokenLimiter, RateConfig, guarded_chat

MODEL = ModelSpec(name="demo-model", context_window=400, max_output_tokens=64)  # no tokenizer: estimated, offline
FACTS = [f"Fact {i}: the office closes at {i} pm." for i in range(1, 40)]


async def answer(question: str, llm: FakeLLM, limiter: InMemoryTokenLimiter, tenant_id: str = "acme"):
    built = ContextBuilder(MODEL).build(
        system="Answer from the facts only.",
        task=question,
        slots=[Slot(name="facts", priority=1, content=FACTS, trim="drop_last")],
    )
    response = await guarded_chat(llm, limiter, tenant_id=tenant_id, model=MODEL, built=built, feature="demo")
    return response.text, built


if __name__ == "__main__":
    text, built = asyncio.run(answer("When does the office close?", FakeLLM(), InMemoryTokenLimiter(RateConfig(default_tpm=10_000))))
    print(text, f"prompt_tokens={built.prompt_tokens}/{built.budget}", f"facts dropped={built.dropped.get('facts', 0)}")
