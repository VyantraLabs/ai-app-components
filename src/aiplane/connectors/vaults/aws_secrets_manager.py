"""SecretStore on AWS Secrets Manager, authenticated by the default boto3 credential chain.

Names are `{prefix}/{sha256(ref)}`: Secrets Manager allows 1-512 characters of letters, digits and
`/_+=.@-`, and advises against names ending in a hyphen plus six characters; a hex digest never
does. `delete` skips the recovery window, otherwise the name stays reserved and `put` could not
reuse it. boto3 is synchronous, so every call runs in a worker thread.
"""
from __future__ import annotations

import asyncio
import re
from typing import Any

from .names import ref_digest, vault_failure

KIND = "aws_secrets_manager"
_PREFIX = re.compile(r"^[A-Za-z0-9/_+=.@-]{1,100}$")


class AwsSecretsManagerSecretStore:
    def __init__(self, region: str, *, prefix: str = "aiplane", client: Any = None):
        if not _PREFIX.match(prefix) or prefix.endswith("/"):
            raise ValueError("prefix must be 1-100 characters of letters, digits and /_+=.@- and not end in '/'")
        self._region = region
        self._prefix = prefix
        self._client = client

    def _name(self, ref: str) -> str:
        return f"{self._prefix}/{ref_digest(ref)}"

    def _call(self, method: str, **kwargs: Any) -> Any:
        # Runs in a worker thread: building a boto3 client reads credential and config files.
        if self._client is None:
            import boto3

            self._client = boto3.client("secretsmanager", region_name=self._region)
        return getattr(self._client, method)(**kwargs)

    async def get(self, ref: str) -> str | None:
        from botocore.exceptions import BotoCoreError, ClientError

        try:
            reply = await asyncio.to_thread(self._call, "get_secret_value", SecretId=self._name(ref))
        except ClientError as exc:
            if _code(exc) == "ResourceNotFoundException":
                return None
            raise vault_failure("get", KIND) from None
        except BotoCoreError:
            raise vault_failure("get", KIND) from None
        return reply.get("SecretString")

    async def put(self, ref: str, value: str) -> None:
        from botocore.exceptions import BotoCoreError, ClientError

        name = self._name(ref)
        try:
            try:
                await asyncio.to_thread(self._call, "put_secret_value", SecretId=name, SecretString=value)
            except ClientError as exc:
                if _code(exc) != "ResourceNotFoundException":
                    raise
                try:
                    await asyncio.to_thread(self._call, "create_secret", Name=name, SecretString=value)
                except ClientError as race:
                    # Another writer created it between our two calls.
                    if _code(race) != "ResourceExistsException":
                        raise
                    await asyncio.to_thread(self._call, "put_secret_value", SecretId=name, SecretString=value)
        except (ClientError, BotoCoreError):
            raise vault_failure("put", KIND) from None

    async def delete(self, ref: str) -> None:
        from botocore.exceptions import BotoCoreError, ClientError

        try:
            await asyncio.to_thread(
                self._call, "delete_secret", SecretId=self._name(ref), ForceDeleteWithoutRecovery=True
            )
        except ClientError as exc:
            if _code(exc) != "ResourceNotFoundException":
                raise vault_failure("delete", KIND) from None
        except BotoCoreError:
            raise vault_failure("delete", KIND) from None

    def __repr__(self) -> str:
        return f"AwsSecretsManagerSecretStore({self._region!r})"


def _code(exc: Any) -> str | None:
    return exc.response.get("Error", {}).get("Code")
