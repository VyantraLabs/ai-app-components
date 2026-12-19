"""The meetings pack's SessionContextSource: the host's meeting state as generic facts.

Host-ports entry:
    session_context: {adapter: plugin, class: "aiplane_packs.meetings.context:MeetingContextSource",
                      options: {source: "mypkg.meetings:current_state"}}

`source` is `async (tenant_id, session_id) -> dict | None` with the keys of `meeting_context`.
"""
from __future__ import annotations

from pkgutil import resolve_name
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from aiplane.agents import SessionContext


def meeting_context(
    *, slide: int | None = None, slide_title: str | None = None, agenda_item_id: str | None = None,
    agenda_item_title: str | None = None, presenter: str | None = None, recent_transcript: str = "",
) -> SessionContext:
    from aiplane.agents import (
        SessionContext,  # deferred: workers load this spec without the agents extra
    )

    facts = {
        "slide": slide, "slide_title": slide_title, "agenda_item_id": agenda_item_id,
        "agenda_item_title": agenda_item_title, "presenter": presenter,
    }
    return SessionContext(
        facts={k: str(v) for k, v in facts.items() if v is not None and v != ""}, recent_text=recent_transcript
    )


class MeetingContextSource:
    def __init__(self, source: str):
        self._fetch = resolve_name(source)

    async def current(self, tenant_id: str, session_id: str) -> SessionContext | None:
        state = await self._fetch(tenant_id, session_id)
        return None if state is None else meeting_context(**state)
