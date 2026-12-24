"""Shared by tests/genflow/conftest.py and lost_worker_main.py (a subprocess, where `conftest` is not this one)."""
from __future__ import annotations

import json
import re

from aiplane.agents import StaticSessionContext
from aiplane.core.adapters.memory import InMemoryPrincipalResolver


def default_responder(messages, model, schema):
    """Valid, deterministic output for every default artifact type."""
    user = messages[-1].content
    required = set((schema or {}).get("required", []))
    first_line = re.search(r"\[E1\][^\n]*\n(.*)", user)
    snippet = first_line.group(1)[:40] if first_line else "none"
    if required == {"long", "short"}:
        return {"long": f"long: {snippet}", "short": f"short: {snippet}"}
    if required == {"items"}:
        return {"items": [
            {"title": "Budget review", "page": 3, "presenter": None, "citation_ids": ["E1"]},
            {"title": "Risk review", "page": 5, "presenter": "Bob", "citation_ids": ["E2"]},
        ]}
    if required == {"insights"}:
        who = "risk" if "risk advisor" in messages[0].content else "other"
        return {"insights": [
            {"title": f"Capex {who}", "body": "Spend is rising [E1].", "severity": "medium",
             "citation_ids": ["E1"]},
        ]}
    if required == {"summary", "decisions", "action_items", "citation_ids"}:
        return {"summary": "Budget approved [E1].", "decisions": ["Approve budget"],
                "action_items": [{"owner": "Alice", "task": "Circulate budget", "due": None}],
                "citation_ids": ["E1"]}
    if required == {"text"}:
        raw = user.split("Strings to translate:\n", 1)[1].split("\n\n", 1)[0]
        return {"text": json.dumps([f"[fr] {s}" for s in json.loads(raw)], ensure_ascii=False)}
    raise AssertionError(f"unexpected schema {required}")


AUDIENCE = ["u1"]


def give_audience(stack, members=AUDIENCE, principals=None):
    stack.deps.session_context = StaticSessionContext(None, audience=list(members))
    stack.deps.principals = InMemoryPrincipalResolver(principals or {})
