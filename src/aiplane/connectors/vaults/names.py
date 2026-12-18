"""Shared helpers for the vault adapters: ref-to-name mapping and the one error shape.

Why a digest: refs contain `/`, mixed case and 64-character hashes, and each vault has its own
name alphabet and length limit. A sha256 digest fits all three vaults, never needs truncating
and cannot collide in case-insensitive stores. The cost is that names are not readable and the
mapping is one-way; the vault never learns the ref (tenant and connection ids stay out of it).
"""
from __future__ import annotations

import hashlib

from ..contracts import ConnectorError


def ref_digest(ref: str) -> str:
    return hashlib.sha256(ref.encode()).hexdigest()


def vault_failure(operation: str, kind: str) -> ConnectorError:
    """Deliberately carries nothing from the SDK: its messages can echo names and response bodies."""
    return ConnectorError(f"secret store {operation} failed ({kind})")
