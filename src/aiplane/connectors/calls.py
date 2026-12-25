"""Call ledger: an `intent` row before every external call and an `outcome` row after it.

Why: the audit trail must show every call that reached an external system. The intent is written
first and fails closed (no row, no call). The outcome is written after; if the ledger is down the
result is still returned and the outcome waits in `OutcomeSpool`, a directory of fsynced files
that survives a restart and is replayed by `drain`. A call is never re-run to repair its audit.
Rows carry identifiers, names and a result class only: no arguments, results or credentials.
"""
from __future__ import annotations

import logging
import os
from pathlib import Path
from typing import Literal, Protocol, runtime_checkable

from pydantic import BaseModel

from .contracts import OperationKind

log = logging.getLogger("aiplane.connectors.calls")


class CallIntent(BaseModel):
    call_id: str
    ts: float
    tenant_id: str
    user_id: str
    connection_id: str
    connector: str
    operation: str
    kind: OperationKind | None
    correlation_id: str | None = None


class CallOutcome(BaseModel):
    call_id: str
    ts: float
    tenant_id: str
    outcome: Literal["ok", "denied", "error", "timeout", "circuit_open"]
    detail: str = ""
    result_bytes: int = 0
    duration_ms: int = 0


@runtime_checkable
class CallLedger(Protocol):
    async def intent(self, intent: CallIntent) -> None: ...

    async def outcome(self, outcome: CallOutcome) -> None:
        """Idempotent on (tenant_id, call_id): a replay after a crash writes nothing new."""

    async def stale_intents(self, older_than: float) -> list[tuple[str, str, float]]:
        """(tenant_id, call_id, ts) of intents written before `older_than` that have no outcome."""


class InMemoryCallLedger:
    def __init__(self) -> None:
        self.intents: list[CallIntent] = []
        self.outcomes: list[CallOutcome] = []

    async def intent(self, intent: CallIntent) -> None:
        self.intents.append(intent)

    async def outcome(self, outcome: CallOutcome) -> None:
        if all((o.tenant_id, o.call_id) != (outcome.tenant_id, outcome.call_id) for o in self.outcomes):
            self.outcomes.append(outcome)

    async def stale_intents(self, older_than: float) -> list[tuple[str, str, float]]:
        done = {(o.tenant_id, o.call_id) for o in self.outcomes}
        return [(i.tenant_id, i.call_id, i.ts) for i in self.intents
                if i.ts < older_than and (i.tenant_id, i.call_id) not in done]


class OutcomeSpool:
    """One file per unwritten outcome, named by call id. Point it at a volume that outlives the pod."""

    def __init__(self, directory: Path | str):
        self._dir = Path(directory)
        self._dir.mkdir(parents=True, exist_ok=True)

    def put(self, outcome: CallOutcome) -> None:
        tmp = self._dir / f"{outcome.call_id}.tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(outcome.model_dump_json())
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, self._dir / f"{outcome.call_id}.json")
        fd = os.open(self._dir, os.O_RDONLY)
        try:
            os.fsync(fd)  # the rename itself must survive a crash
        finally:
            os.close(fd)

    async def drain(self, ledger: CallLedger) -> int:
        """Write queued outcomes oldest first; stop at the first failure. Returns how many were written."""
        written = 0
        for path in sorted(self._dir.glob("*.json"), key=lambda p: p.stat().st_mtime):
            try:
                outcome = CallOutcome.model_validate_json(path.read_text("utf-8"))
            except ValueError:
                log.error("outcome spool file unreadable name=%s", path.name)
                path.rename(path.with_suffix(".bad"))
                continue
            try:
                await ledger.outcome(outcome)
            except Exception as exc:  # noqa: BLE001 - the ledger is still down: keep the file, retry later
                log.warning("outcome retry failed type=%s", type(exc).__name__)
                break
            path.unlink()
            written += 1
        return written
