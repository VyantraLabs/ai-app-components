"""SecretStore implementations: in-memory, read-only environment, and an encrypted file.

The Azure Key Vault, AWS Secrets Manager and HashiCorp Vault adapters implement the same
three-method SecretStore port (get, put, delete); they live in `aiplane.connectors.vaults`.
"""
from __future__ import annotations

import asyncio
import json
import os
import re
import tempfile
from pathlib import Path

from .contracts import ConnectorError


class InMemorySecretStore:
    def __init__(self, initial: dict[str, str] | None = None):
        self._data = dict(initial or {})

    async def get(self, ref: str) -> str | None:
        return self._data.get(ref)

    async def put(self, ref: str, value: str) -> None:
        self._data[ref] = value

    async def delete(self, ref: str) -> None:
        self._data.pop(ref, None)

    def __repr__(self) -> str:
        return f"InMemorySecretStore(<{len(self._data)} entries>)"


class EnvSecretStore:
    """Read-only. Ref `a/b-c` maps to env var `{prefix}A_B_C`; refs outside the prefix are unreachable."""

    def __init__(self, prefix: str = "AIPLANE_SECRET_", environ: dict[str, str] | None = None):
        if not prefix:
            raise ValueError("EnvSecretStore requires a non-empty prefix")
        self._prefix = prefix
        self._environ = environ if environ is not None else os.environ

    def env_name(self, ref: str) -> str:
        return self._prefix + re.sub(r"[^A-Za-z0-9]", "_", ref).upper()

    async def get(self, ref: str) -> str | None:
        return self._environ.get(self.env_name(ref))

    async def put(self, ref: str, value: str) -> None:
        raise ConnectorError("EnvSecretStore is read-only")

    async def delete(self, ref: str) -> None:
        raise ConnectorError("EnvSecretStore is read-only")

    def __repr__(self) -> str:
        return f"EnvSecretStore(prefix={self._prefix!r})"


class EncryptedFileSecretStore:
    """Fernet-encrypted JSON file. For on-prem development only: single process, key in env."""

    def __init__(self, path: str | Path, key_env: str = "AIPLANE_SECRET_KEY"):
        from cryptography.fernet import Fernet

        key = os.environ.get(key_env)
        if not key:
            raise ConnectorError(f"environment variable {key_env} must hold a Fernet key")
        try:
            self._fernet = Fernet(key.encode())
        except ValueError:
            raise ConnectorError(f"{key_env} is not a valid Fernet key") from None
        self._path = Path(path)
        self._lock = asyncio.Lock()

    def _load(self) -> dict[str, str]:
        if not self._path.exists():
            return {}
        from cryptography.fernet import InvalidToken

        try:
            return json.loads(self._fernet.decrypt(self._path.read_bytes()))
        except InvalidToken:
            raise ConnectorError("secret file cannot be decrypted with the configured key") from None

    def _save(self, data: dict[str, str]) -> None:
        blob = self._fernet.encrypt(json.dumps(data).encode())
        self._path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=self._path.parent)
        try:
            with os.fdopen(fd, "wb") as fh:
                fh.write(blob)
            os.chmod(tmp, 0o600)
            os.replace(tmp, self._path)
        finally:
            if os.path.exists(tmp):
                os.unlink(tmp)

    async def get(self, ref: str) -> str | None:
        async with self._lock:
            return self._load().get(ref)

    async def put(self, ref: str, value: str) -> None:
        async with self._lock:
            data = self._load()
            data[ref] = value
            self._save(data)

    async def delete(self, ref: str) -> None:
        async with self._lock:
            data = self._load()
            if data.pop(ref, None) is not None:
                self._save(data)

    def __repr__(self) -> str:
        return f"EncryptedFileSecretStore({str(self._path)!r})"
