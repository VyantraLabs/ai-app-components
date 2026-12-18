"""Context builder: no prompt is sent unless its token count is known and fits the budget.

Slots are filled by priority; each is trimmed by its own policy until it fits. The final
message layout is independent of fill order and byte-identical for identical inputs:
a system message (system text) then one user message (slots in input order, then the task).
After assembly the real token count is measured and the build is retried with a smaller
budget if tokenisation was not additive, so the returned prompt always fits.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Literal

from ..core.models import Message, ModelSpec
from .tokens import TokenCounter

Trim = Literal["none", "drop_last", "truncate_tail", "truncate_head"]

_SEPARATOR = "\n\n"
_MESSAGE_OVERHEAD = 4  # per-message framing tokens, plus 3 for reply priming
_PRIMING = 3


class ContextOverflow(Exception):
    """The mandatory parts of the prompt (system and task) do not fit the budget."""


@dataclass
class Slot:
    name: str
    priority: int  # lower number = more important
    content: str | list[str]
    trim: Trim = "drop_last"
    max_tokens: int | None = None
    fallback: str | list[str] | None = None  # shorter tier, tried before trimming
    header: str | None = None


@dataclass
class BuiltPrompt:
    messages: list[Message]
    prompt_tokens: int
    budget: int
    slot_tokens: dict[str, int] = field(default_factory=dict)
    dropped: dict[str, int] = field(default_factory=dict)  # list items or str tokens removed
    kept_items: dict[str, list[int]] = field(default_factory=dict)  # indices into the tier used
    max_output_tokens: int = 0


@dataclass
class _Fit:
    items: list[str]
    indices: list[int]
    dropped: int


class ContextBuilder:
    def __init__(
        self, model: ModelSpec, safety_margin: float = 0.05, counter: TokenCounter | None = None
    ):
        self.model = model
        self.safety_margin = safety_margin
        self.counter = counter or TokenCounter(model)
        self._sep = max(1, self.counter.count(_SEPARATOR))

    @property
    def budget(self) -> int:
        return self._budget(self.model.max_output_tokens)

    def _budget(self, max_output_tokens: int) -> int:
        return int(self.model.context_window * (1 - self.safety_margin)) - max_output_tokens

    # ------------------------------------------------------------ public

    def build(
        self, system: str, task: str, slots: list[Slot], *, max_output_tokens: int | None = None
    ) -> BuiltPrompt:
        out = self.model.max_output_tokens if max_output_tokens is None else max_output_tokens
        budget = self._budget(out)
        names = [s.name for s in slots]
        if len(set(names)) != len(names):
            raise ValueError(f"duplicate slot names: {names}")
        effective = budget
        for _ in range(8):
            built = self._attempt(system, task, slots, effective, budget, out)
            if built.prompt_tokens <= budget:
                return built
            effective -= built.prompt_tokens - budget
        raise ContextOverflow("could not fit prompt within budget after repeated trimming")

    # ------------------------------------------------------------ internals

    def _attempt(
        self, system: str, task: str, slots: list[Slot], effective: int, budget: int, out: int
    ) -> BuiltPrompt:
        count = self.counter.count
        fixed = (
            count(system) + count(task) + self._sep
            + 2 * _MESSAGE_OVERHEAD + _PRIMING
        )
        if fixed > effective:
            raise ContextOverflow(
                f"system and task need {fixed} tokens but the budget is {effective}"
            )
        remaining = effective - fixed
        fits: dict[str, _Fit | None] = {}
        for slot in sorted(slots, key=lambda s: s.priority):
            fit = self._fit_slot(slot, remaining)
            fits[slot.name] = fit
            if fit is not None:
                remaining -= self._cost(slot, fit.items)

        parts: list[str] = []
        slot_tokens: dict[str, int] = {}
        dropped: dict[str, int] = {}
        kept: dict[str, list[int]] = {}
        for slot in slots:
            fit = fits[slot.name]
            if fit is None:
                slot_tokens[slot.name] = 0
                dropped[slot.name] = self._size(slot.content)
                kept[slot.name] = []
                continue
            parts.append(self._render(slot, fit.items))
            slot_tokens[slot.name] = self._cost(slot, fit.items)
            dropped[slot.name] = fit.dropped
            kept[slot.name] = fit.indices
        parts.append(task)
        user = _SEPARATOR.join(parts)
        messages = [Message(role="system", content=system), Message(role="user", content=user)]
        prompt_tokens = count(system) + count(user) + 2 * _MESSAGE_OVERHEAD + _PRIMING
        return BuiltPrompt(
            messages=messages,
            prompt_tokens=prompt_tokens,
            budget=budget,
            slot_tokens=slot_tokens,
            dropped=dropped,
            kept_items=kept,
            max_output_tokens=out,
        )

    @staticmethod
    def _size(content: str | list[str]) -> int:
        return len(content) if isinstance(content, list) else (1 if content else 0)

    @staticmethod
    def _as_items(content: str | list[str]) -> list[str]:
        return list(content) if isinstance(content, list) else ([content] if content else [])

    def _body(self, items: list[str]) -> str:
        return _SEPARATOR.join(items)

    def _render(self, slot: Slot, items: list[str]) -> str:
        body = self._body(items)
        return f"{slot.header}\n{body}" if slot.header else body

    def _cost(self, slot: Slot, items: list[str]) -> int:
        """Tokens a slot adds, including the separator that joins it to the next part."""
        return self.counter.count(self._render(slot, items)) + self._sep

    def _fit_slot(self, slot: Slot, remaining: int) -> _Fit | None:
        limit = remaining if slot.max_tokens is None else min(remaining, slot.max_tokens)
        primary = self._as_items(slot.content)
        if not primary:
            return None
        if self._cost(slot, primary) <= limit:
            return _Fit(primary, list(range(len(primary))), 0)
        tier = primary
        is_text = not isinstance(slot.content, list)
        if slot.fallback is not None:
            fb = self._as_items(slot.fallback)
            if fb:
                if self._cost(slot, fb) <= limit:
                    return _Fit(fb, list(range(len(fb))), 0)
                tier = fb
                is_text = not isinstance(slot.fallback, list)
        if slot.trim == "none":
            return None
        if is_text:
            return self._truncate_text(slot, tier[0], limit)
        return self._trim_items(slot, tier, limit)

    def _trim_items(self, slot: Slot, items: list[str], limit: int) -> _Fit | None:
        order = (
            list(reversed(range(len(items)))) if slot.trim == "truncate_head" else list(range(len(items)))
        )
        # Incremental per-item costs keep this linear; the final measurement in build() is exact.
        used = self._cost(slot, [])
        kept: list[int] = []
        for i in order:
            used += self.counter.count(items[i]) + self._sep
            if used > limit:
                break
            kept.append(i)
        kept.sort()
        if not kept:
            return None
        return _Fit([items[i] for i in kept], kept, len(items) - len(kept))

    def _truncate_text(self, slot: Slot, text: str, limit: int) -> _Fit | None:
        def cut(n: int) -> str:
            return text[:n] if slot.trim != "truncate_head" else text[len(text) - n :]

        lo, hi = 0, len(text)
        while lo < hi:  # largest n whose cut fits
            mid = (lo + hi + 1) // 2
            if self._cost(slot, [cut(mid)]) <= limit:
                lo = mid
            else:
                hi = mid - 1
        if lo == 0:
            return None
        kept = cut(lo)
        removed = self.counter.count(text) - self.counter.count(kept)
        return _Fit([kept], [0], max(removed, 0))
