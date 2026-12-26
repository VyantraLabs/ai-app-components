"""Connection storage and the approved-manifest registry.

ManifestRegistry pins each approved manifest by fingerprint. A manifest whose definition
changes after approval is refused until someone approves it again. An approval can also be
blocked (bindings/mcp.py does so when a server no longer matches its pinned tools), which
refuses the manifest in the same way until it is approved again.
"""
from __future__ import annotations

from typing import Protocol

from ..core import telemetry
from .contracts import Connection, ConnectorManifest
from .errors import ManifestChanged, ManifestNotApproved
from .manifests import manifest_fingerprint

PLATFORM_TENANT = "__platform__"  # manifests are approved for the whole platform, so their events have no tenant


class ConnectionStore(Protocol):
    async def get(self, tenant_id: str, connection_id: str) -> Connection | None: ...
    async def list(self, tenant_id: str) -> list[Connection]: ...
    async def put(self, connection: Connection) -> None: ...
    async def delete(self, tenant_id: str, connection_id: str) -> None: ...


class InMemoryConnectionStore:
    def __init__(self, connections: list[Connection] | None = None):
        self._rows: dict[tuple[str, str], Connection] = {}
        for c in connections or []:
            self._rows[(c.tenant_id, c.connection_id)] = c

    async def get(self, tenant_id: str, connection_id: str) -> Connection | None:
        return self._rows.get((tenant_id, connection_id))

    async def list(self, tenant_id: str) -> list[Connection]:
        return [c for (t, _), c in self._rows.items() if t == tenant_id]

    async def put(self, connection: Connection) -> None:
        self._rows[(connection.tenant_id, connection.connection_id)] = connection

    async def delete(self, tenant_id: str, connection_id: str) -> None:
        self._rows.pop((tenant_id, connection_id), None)


class ApprovalStore(Protocol):
    """Where approvals survive restarts. Keys are (name, version); values (fingerprint, approved_by).

    `load` leaves out blocked rows. `block` marks a row only while it still holds that fingerprint, so a
    newer approval is never blocked; `save` clears the mark."""

    async def load(self) -> dict[tuple[str, str], tuple[str, str]]: ...
    async def save(self, name: str, version: str, fingerprint: str, approved_by: str) -> None: ...
    async def block(self, name: str, version: str, fingerprint: str) -> bool: ...
    async def delete(self, name: str, version: str) -> bool: ...


class InMemoryApprovalStore:
    def __init__(self) -> None:
        self._rows: dict[tuple[str, str], tuple[str, str]] = {}
        self._blocked: set[tuple[str, str]] = set()

    async def load(self) -> dict[tuple[str, str], tuple[str, str]]:
        return {k: v for k, v in self._rows.items() if k not in self._blocked}

    async def save(self, name: str, version: str, fingerprint: str, approved_by: str) -> None:
        self._rows[(name, version)] = (fingerprint, approved_by)
        self._blocked.discard((name, version))

    async def block(self, name: str, version: str, fingerprint: str) -> bool:
        key = (name, version)
        row = self._rows.get(key)
        if row is None or row[0] != fingerprint or key in self._blocked:
            return False
        self._blocked.add(key)
        return True

    async def delete(self, name: str, version: str) -> bool:
        self._blocked.discard((name, version))
        return self._rows.pop((name, version), None) is not None


class ManifestRegistry:
    def __init__(self, approvals: dict[tuple[str, str], str] | None = None):
        self._current: dict[tuple[str, str], ConnectorManifest] = {}
        self._approved: dict[tuple[str, str], tuple[str, str]] = {}  # key -> (fingerprint, approved_by)
        for key, fp in (approvals or {}).items():
            self._approved[key] = (fp, "restored")

    def register(self, manifest: ConnectorManifest) -> None:
        """Make a manifest known without approving it (for example after a reload from disk)."""
        self._current[(manifest.name, manifest.version)] = manifest

    def approve(self, manifest: ConnectorManifest, approved_by: str) -> str:
        key = (manifest.name, manifest.version)
        fp = manifest_fingerprint(manifest)
        self._current[key] = manifest
        self._approved[key] = (fp, approved_by)
        return fp

    async def load_approvals(self, store: ApprovalStore) -> None:
        """Make the store's rows the approvals, so a row removed since the last call is no longer approved.

        Manifests still need `register` before `get` works."""
        self._approved = dict(await store.load())

    async def approve_and_save(self, manifest: ConnectorManifest, approved_by: str, store: ApprovalStore) -> str:
        await store.save(manifest.name, manifest.version, manifest_fingerprint(manifest), approved_by)
        telemetry.audit(
            "connector.approved", tenant_id=PLATFORM_TENANT, user_id=approved_by,
            target={"connector_id": manifest.name}, attributes={"version": manifest.version},
        )
        return self.approve(manifest, approved_by)

    def approvals(self) -> dict[tuple[str, str], str]:
        """Fingerprints to persist and pass back to the constructor after a restart."""
        return {k: fp for k, (fp, _) in self._approved.items()}

    def approved_by(self, name: str, version: str) -> str | None:
        entry = self._approved.get((name, version))
        return entry[1] if entry else None

    def registered(self, name: str, version: str) -> ConnectorManifest | None:
        """The known manifest, approved or not. For refusing things; use `get` to call them."""
        return self._current.get((name, version))

    def get(self, name: str, version: str) -> ConnectorManifest:
        key = (name, version)
        manifest = self._current.get(key)
        approved = self._approved.get(key)
        if manifest is None or approved is None:
            raise ManifestNotApproved("manifest not approved")
        if manifest_fingerprint(manifest) != approved[0]:
            raise ManifestChanged("manifest changed since approval")
        return manifest
