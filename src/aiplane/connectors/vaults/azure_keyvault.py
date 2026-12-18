"""SecretStore on Azure Key Vault, authenticated with the workload identity (DefaultAzureCredential).

Names are `{prefix}-{sha256(ref)}`: Key Vault allows 1-127 characters of 0-9, a-z, A-Z and `-`.
Key Vault keeps deleted secrets and holds the name until they are purged. `delete` purges to free
the name. A vault with purge protection refuses the purge: the secret is already unreadable after
the soft delete, so that counts as success, and a later `put` recovers the held name before setting.
"""
from __future__ import annotations

import re
from typing import Any

from .names import ref_digest, vault_failure

KIND = "azure_keyvault"
_PREFIX = re.compile(r"^[A-Za-z0-9-]{1,50}$")


class AzureKeyVaultSecretStore:
    def __init__(self, vault_url: str, *, prefix: str = "aiplane", client: Any = None):
        if not _PREFIX.match(prefix):
            raise ValueError("prefix must be 1-50 characters of letters, digits and '-'")
        self._vault_url = vault_url
        self._prefix = prefix
        self._client = client

    def _name(self, ref: str) -> str:
        return f"{self._prefix}-{ref_digest(ref)}"

    def _sdk(self) -> Any:
        if self._client is None:
            from azure.identity.aio import DefaultAzureCredential
            from azure.keyvault.secrets.aio import SecretClient

            self._client = SecretClient(self._vault_url, DefaultAzureCredential())
        return self._client

    async def get(self, ref: str) -> str | None:
        from azure.core.exceptions import AzureError, ResourceNotFoundError

        try:
            return (await self._sdk().get_secret(self._name(ref))).value
        except ResourceNotFoundError:
            return None
        except AzureError:
            raise vault_failure("get", KIND) from None

    async def put(self, ref: str, value: str) -> None:
        from azure.core.exceptions import AzureError, ResourceExistsError

        name = self._name(ref)
        try:
            try:
                await self._sdk().set_secret(name, value)
            except ResourceExistsError:
                await self._sdk().recover_deleted_secret(name)
                await self._sdk().set_secret(name, value)
        except AzureError:
            raise vault_failure("put", KIND) from None

    async def delete(self, ref: str) -> None:
        from azure.core.exceptions import (
            AzureError,
            HttpResponseError,
            ResourceNotFoundError,
        )

        name = self._name(ref)
        try:
            await self._sdk().delete_secret(name)
        except ResourceNotFoundError:
            return
        except AzureError:
            raise vault_failure("delete", KIND) from None
        try:
            await self._sdk().purge_deleted_secret(name)
        except HttpResponseError:
            return  # purge protection or no purge permission: the soft-deleted secret is unreadable
        except AzureError:
            raise vault_failure("delete", KIND) from None

    def __repr__(self) -> str:
        return f"AzureKeyVaultSecretStore({self._vault_url!r})"
