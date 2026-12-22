"""`StagingBlobStore` over an S3-compatible bucket (AWS S3, MinIO) with a boto3 client.

boto3 is blocking, so each call runs in a thread. Credentials come from the client (the standard
AWS_* environment); nothing here logs or raises a key's content. Keys are confined to `staging/`.
"""
from __future__ import annotations

import asyncio
from typing import Any

from .staging_blobs import PREFIX, StagingKeyRefused


class S3StagingBlobs:
    def __init__(self, client: Any, bucket: str):
        self._client, self._bucket = client, bucket

    @staticmethod
    def _checked(key: str) -> str:
        if not key.startswith(PREFIX) or ".." in key.split("/"):
            raise StagingKeyRefused("staging keys live under staging/")
        return key

    async def put(self, key: str, data: bytes) -> None:
        await asyncio.to_thread(self._client.put_object, Bucket=self._bucket, Key=self._checked(key), Body=data)

    async def get(self, key: str) -> bytes:
        def read() -> bytes:
            return self._client.get_object(Bucket=self._bucket, Key=self._checked(key))["Body"].read()

        return await asyncio.to_thread(read)

    async def delete(self, key: str) -> None:
        await asyncio.to_thread(self._client.delete_object, Bucket=self._bucket, Key=self._checked(key))

    async def delete_prefix(self, prefix: str) -> None:
        def sweep() -> None:
            token: str | None = None
            while True:
                kw: dict[str, Any] = {"Bucket": self._bucket, "Prefix": self._checked(prefix)}
                if token:
                    kw["ContinuationToken"] = token
                page = self._client.list_objects_v2(**kw)
                if keys := [{"Key": o["Key"]} for o in page.get("Contents", [])]:
                    done = self._client.delete_objects(Bucket=self._bucket, Delete={"Objects": keys})
                    if errors := done.get("Errors"):  # codes only: a key name can carry a document title
                        raise RuntimeError("staging delete refused: " + ", ".join(sorted({e.get("Code", "?") for e in errors})))
                if not page.get("IsTruncated"):
                    return
                token = page["NextContinuationToken"]

        await asyncio.to_thread(sweep)
