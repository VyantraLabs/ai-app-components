"""Evidence slots and citation checking: every claim must trace to a passage that was actually sent."""
from __future__ import annotations

import re

from ..core.models import Citation, Passage
from .builder import Slot

_ID = re.compile(r"(?<![A-Za-z0-9])E(\d+)(?![A-Za-z0-9])")


def evidence_slot(
    passages: list[Passage],
    *,
    priority: int = 2,
    max_tokens: int | None = None,
    use_parent: bool = False,
) -> tuple[Slot, dict[str, Citation]]:
    """Label passages [E1], [E2]... (best first) and return the slot plus id -> Citation."""
    items: list[str] = []
    id_map: dict[str, Citation] = {}
    for n, p in enumerate(passages, start=1):
        cite = p.citation
        where = " > ".join(cite.heading_path)
        if cite.page is not None:
            where = f"{where}, p.{cite.page}" if where else f"p.{cite.page}"
        label = f"[E{n}]" + (f" ({where})" if where else "")
        text = p.parent_text if use_parent and p.parent_text else p.text
        items.append(f"{label}\n{text}")
        id_map[f"E{n}"] = cite
    slot = Slot(
        name="evidence",
        priority=priority,
        content=items,
        trim="drop_last",
        max_tokens=max_tokens,
        header="Evidence:",
    )
    return slot, id_map


def extract_citation_ids(text: str) -> list[str]:
    """E-ids found in text, in first-appearance order, unique."""
    seen: list[str] = []
    for m in _ID.finditer(text):
        eid = f"E{m.group(1)}"
        if eid not in seen:
            seen.append(eid)
    return seen


def verify_citations(
    ids: list[str], id_map: dict[str, Citation], kept: list[int] | None = None
) -> tuple[list[Citation], list[str]]:
    """Split ids into valid citations and invalid ids.

    `kept` holds indices of passages that survived trimming; ids of dropped passages
    are invalid because the model never saw them.
    """
    valid: list[Citation] = []
    invalid: list[str] = []
    for eid in ids:
        cite = id_map.get(eid)
        if cite is None:
            invalid.append(eid)
            continue
        if kept is not None and int(eid[1:]) - 1 not in kept:
            invalid.append(eid)
            continue
        valid.append(cite)
    return valid, invalid
