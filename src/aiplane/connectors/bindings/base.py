"""Executor protocol shared by every binding, plus argument validation."""
from __future__ import annotations

from typing import Any, Protocol

import httpx
from jsonschema import Draft202012Validator

from ..contracts import (
    Connection,
    ConnectorError,
    ConnectorManifest,
    OperationResult,
    OperationSpec,
)
from ..egress import EgressGuard
from ..errors import InvalidArguments


class BindingConfigError(ConnectorError):
    """The manifest's configuration for its binding is unusable."""


class BindingExecutor(Protocol):
    async def execute(
        self,
        manifest: ConnectorManifest,
        connection: Connection,
        op: OperationSpec,
        args: dict[str, Any],
        *,
        token: str | None,
        client: httpx.AsyncClient,
        guard: EgressGuard,
    ) -> OperationResult: ...


def validate_args(op: OperationSpec, args: dict[str, Any]) -> None:
    """Raise InvalidArguments naming the offending path and rule, never the value."""
    if not op.input_schema:
        return
    errors = sorted(Draft202012Validator(op.input_schema).iter_errors(args), key=lambda e: list(e.absolute_path))
    if errors:
        err = errors[0]
        where = "$" + "".join(f"[{p!r}]" if isinstance(p, str) else f"[{p}]" for p in err.absolute_path)
        raise InvalidArguments(f"invalid arguments at {where}: {err.validator}")
