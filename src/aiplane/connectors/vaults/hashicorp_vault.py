"""SecretStore on HashiCorp Vault KV v2, authenticated by Kubernetes auth or a token read from a file.

Paths are `{prefix}/{sha256(ref)}` under the KV v2 mount. The token file is re-read, or the
Kubernetes login repeated, once when Vault answers 403 (token expired or rotated). `delete`
removes the metadata and every version; a soft delete would leave history of the secret behind.
hvac is synchronous, so every call runs in a worker thread.
"""
from __future__ import annotations

import asyncio
import re
from pathlib import Path
from typing import Any

from .names import ref_digest, vault_failure

KIND = "hashicorp_vault"
SERVICE_ACCOUNT_JWT = "/var/run/secrets/kubernetes.io/serviceaccount/token"
_PREFIX = re.compile(r"^[A-Za-z0-9_-]+(/[A-Za-z0-9_-]+)*$")


class HashicorpVaultSecretStore:
    def __init__(
        self,
        address: str,
        *,
        mount: str = "secret",
        prefix: str = "aiplane",
        token_file: str | Path | None = None,
        kubernetes_role: str | None = None,
        kubernetes_mount: str = "kubernetes",
        jwt_file: str | Path = SERVICE_ACCOUNT_JWT,
        client: Any = None,
    ):
        if not _PREFIX.match(prefix):
            raise ValueError("prefix must be letters, digits, '_' and '-', optionally separated by '/'")
        if client is None and (token_file is None) == (kubernetes_role is None):
            raise ValueError("give exactly one of token_file or kubernetes_role")
        self._address = address
        self._mount = mount
        self._prefix = prefix
        self._token_file = Path(token_file) if token_file else None
        self._role = kubernetes_role
        self._kubernetes_mount = kubernetes_mount
        self._jwt_file = Path(jwt_file)
        self._client = client
        self._self_managed = client is None

    def _path(self, ref: str) -> str:
        return f"{self._prefix}/{ref_digest(ref)}"

    def _sdk(self) -> Any:
        if self._client is None:
            import hvac

            self._client = hvac.Client(url=self._address)
            self._authenticate()
        return self._client

    def _authenticate(self) -> None:
        if self._token_file is not None:
            self._client.token = self._token_file.read_text().strip()
        else:
            self._client.auth.kubernetes.login(
                role=self._role, jwt=self._jwt_file.read_text().strip(), mount_point=self._kubernetes_mount
            )

    def _call(self, operation: str, method: str, *, missing_ok: bool = False, **kwargs: Any) -> Any:
        import hvac.exceptions as hvac_errors
        from requests.exceptions import RequestException

        try:
            try:
                return getattr(self._sdk().secrets.kv.v2, method)(mount_point=self._mount, **kwargs)
            except hvac_errors.Forbidden:
                if not self._self_managed:
                    raise
                self._authenticate()
                return getattr(self._sdk().secrets.kv.v2, method)(mount_point=self._mount, **kwargs)
        except hvac_errors.InvalidPath:
            if missing_ok:
                return None
            raise vault_failure(operation, KIND) from None
        except (hvac_errors.VaultError, RequestException, OSError):
            raise vault_failure(operation, KIND) from None

    async def get(self, ref: str) -> str | None:
        reply = await asyncio.to_thread(
            self._call, "get", "read_secret_version",
            missing_ok=True, path=self._path(ref), raise_on_deleted_version=True,
        )
        return None if reply is None else reply["data"]["data"].get("value")

    async def put(self, ref: str, value: str) -> None:
        await asyncio.to_thread(
            self._call, "put", "create_or_update_secret", path=self._path(ref), secret={"value": value}
        )

    async def delete(self, ref: str) -> None:
        await asyncio.to_thread(
            self._call, "delete", "delete_metadata_and_all_versions", missing_ok=True, path=self._path(ref)
        )

    def __repr__(self) -> str:
        return f"HashicorpVaultSecretStore({self._address!r}, mount={self._mount!r})"
