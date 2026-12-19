"""Mapping of source-system principals to platform principals.

The chunk store filters on platform principals (the strings the host's PrincipalResolver
returns). External grants arrive in the source's own terms (email, object id, group id), so a
principal string names them: the source's id with its identity provider as a prefix, or an
explicit table for hosts that need one. Anything unmapped is reported, never guessed: an
unmapped grant gives nobody access. `anyone` links are never turned into tenant-wide access unless the source
explicitly opts in, because "anyone with the link" is not "everyone in this tenant".
"""
from __future__ import annotations

from typing import Protocol

from aiplane.connectors.contracts import AccessEntry

from .models import AccessInfo


class IdentityMap(Protocol):
    async def to_principals(
        self, tenant_id: str, entries: list[AccessEntry], provider: str | None = None
    ) -> tuple[list[str], list[AccessEntry]]:
        """(mapped platform principals, entries that could not be mapped). `provider` is the
        name of the connector that reported the grants."""


# Connector name -> identity provider whose ids its grants carry.
_PROVIDERS = {
    "m365": "entra", "m365_app": "entra",
    "google_workspace": "google", "google_workspace_app": "google",
}
# What an organisation-wide link names when the connection is not pinned to one directory.
_SHARED_ENTRA_DOMAINS = {"organization", "common", "organizations", "consumers"}


class NamespacedIdentityMap:
    """`entra:user:<id>`, `google:group:<email>`, `google:domain:<domain>` and so on: the source's
    id exactly as issued behind a provider prefix. The host's PrincipalResolver returns the same
    strings. Unmapped: grants from an unknown connector, `anyone` grants, and Entra domains that many
    organisations share."""

    async def to_principals(
        self, tenant_id: str, entries: list[AccessEntry], provider: str | None = None
    ) -> tuple[list[str], list[AccessEntry]]:
        prefix = _PROVIDERS.get(provider or "")
        mapped: list[str] = []
        unmapped: list[AccessEntry] = []
        for e in entries:
            shared = (
                prefix == "entra" and e.principal_type == "domain"
                and e.principal_id.lower() in _SHARED_ENTRA_DOMAINS
            )
            if prefix is None or shared or e.principal_type == "anyone" or not e.principal_id:
                unmapped.append(e)
            else:
                mapped.append(f"{prefix}:{e.principal_type}:{e.principal_id}")
        return list(dict.fromkeys(mapped)), unmapped


class StaticIdentityMap:
    """Dictionary-backed map. Keys are the source system's ids (emails are case-insensitive);
    a key may be `(tenant_id, id)` to scope it to one tenant, otherwise it applies to all.
    Values are one platform principal or a list of them."""

    def __init__(
        self,
        users: dict | None = None,
        groups: dict | None = None,
        domain_principal: str | None = None,
    ):
        self._users = {self._k(k): v for k, v in (users or {}).items()}
        self._groups = {self._k(k): v for k, v in (groups or {}).items()}
        self._domain = domain_principal

    @staticmethod
    def _k(key):
        if isinstance(key, tuple):
            return (key[0], str(key[1]).lower())
        return str(key).lower()

    @staticmethod
    def _as_list(value) -> list[str]:
        return [value] if isinstance(value, str) else list(value)

    def _lookup(self, table: dict, tenant_id: str, pid: str) -> list[str] | None:
        key = pid.lower()
        hit = table.get((tenant_id, key), table.get(key))
        return None if hit is None else self._as_list(hit)

    async def to_principals(
        self, tenant_id: str, entries: list[AccessEntry], provider: str | None = None
    ) -> tuple[list[str], list[AccessEntry]]:
        mapped: list[str] = []
        unmapped: list[AccessEntry] = []
        for e in entries:
            found: list[str] | None = None
            if e.principal_type == "user":
                found = self._lookup(self._users, tenant_id, e.principal_id)
            elif e.principal_type == "group":
                found = self._lookup(self._groups, tenant_id, e.principal_id)
            elif e.principal_type == "domain" and self._domain:
                found = [self._domain]
            # "anyone" is never mapped here
            if found is None:
                unmapped.append(e)
            else:
                mapped.extend(p for p in found if p not in mapped)
        return mapped, unmapped


async def resolve_access(
    identity_map: IdentityMap, tenant_id: str, info: AccessInfo, *, allow_anyone_links: bool = False
) -> AccessInfo:
    """Complete an adapter's AccessInfo: map raw entries and apply the `anyone` rule."""
    entries = list(info.entries)
    public = info.public_in_tenant
    if allow_anyone_links:
        if any(e.principal_type == "anyone" for e in entries):
            public = True
        entries = [e for e in entries if e.principal_type != "anyone"]
    mapped, unmapped = await identity_map.to_principals(tenant_id, entries, info.provider)
    principals = list(dict.fromkeys([*info.principals, *mapped]))
    return AccessInfo(
        principals=principals, public_in_tenant=public, unmapped=[*info.unmapped, *unmapped], entries=[]
    )
