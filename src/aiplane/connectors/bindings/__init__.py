"""Binding registry: maps a manifest's binding name to its executor."""
from __future__ import annotations

from .base import BindingExecutor
from .plugin import DEFAULT_PREFIXES, PluginExecutor
from .rest import RestExecutor


def executor_for(binding: str, *, plugin_prefixes: tuple[str, ...] = DEFAULT_PREFIXES) -> BindingExecutor:
    if binding == "rest":
        return RestExecutor()
    if binding == "plugin":
        return PluginExecutor(RestExecutor(), plugin_prefixes)
    if binding == "mcp":
        # lazy so `python -m ...bindings.mcp` imports it once
        from .mcp import McpExecutor

        return McpExecutor()
    if binding == "a2a":
        raise NotImplementedError(f"binding '{binding}' is designed but not built")
    raise ValueError(f"unknown binding {binding!r}")


__all__ = ["BindingExecutor", "PluginExecutor", "RestExecutor", "executor_for"]
