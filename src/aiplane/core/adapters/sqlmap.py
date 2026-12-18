"""Read-only adapters over host tables, driven by a column mapping.

Why: lets a host with an existing schema plug in without writing code. Identifiers come
from configuration and are always quoted with psycopg.sql.Identifier; values are bound
parameters. Only SELECT statements are ever built.

Principal mapping:  {"table", "tenant_column", "user_column", "principal_column", "schema"?}
Document mapping:   {"table", "tenant_column", "doc_column", "filename_column",
                     "media_type_column", "storage_key_column", "schema"?,
                     "collection_column"?, "acl_column"?, "metadata_columns"?: [..]}

The connection factory is a callable returning either an async connection or an async
context manager yielding one (for example a psycopg_pool `pool.connection`). Document bytes
come from `storage`, an async callable taking the storage key.
"""
from __future__ import annotations

import inspect
from collections.abc import Awaitable, Callable
from typing import Any

from psycopg import sql

from ..models import DocumentBlob

ConnectionFactory = Callable[[], Any]
Storage = Callable[[str], Awaitable[bytes]]

_PRINCIPAL_KEYS = ("table", "tenant_column", "user_column", "principal_column")
_DOCUMENT_KEYS = (
    "table", "tenant_column", "doc_column", "filename_column",
    "media_type_column", "storage_key_column",
)


def _check(mapping: dict[str, Any], required: tuple[str, ...]) -> None:
    missing = [k for k in required if not mapping.get(k)]
    if missing:
        raise ValueError(f"mapping is missing keys: {missing}")


def _table(mapping: dict[str, Any]) -> sql.Identifier:
    if mapping.get("schema"):
        return sql.Identifier(mapping["schema"], mapping["table"])
    return sql.Identifier(mapping["table"])


async def _rows(factory: ConnectionFactory, query: sql.Composable, params: tuple) -> list[tuple]:
    opened = factory()
    if inspect.isawaitable(opened):
        opened = await opened
    async with opened as conn:
        cursor = await conn.execute(query, params)
        return list(await cursor.fetchall())


class SqlMappedPrincipalResolver:
    def __init__(self, connect: ConnectionFactory, mapping: dict[str, Any]):
        _check(mapping, _PRINCIPAL_KEYS)
        self._connect = connect
        self._mapping = mapping

    def query(self) -> sql.Composable:
        m = self._mapping
        return sql.SQL("SELECT DISTINCT {p} FROM {t} WHERE {tc} = %s AND {uc} = %s").format(
            p=sql.Identifier(m["principal_column"]),
            t=_table(m),
            tc=sql.Identifier(m["tenant_column"]),
            uc=sql.Identifier(m["user_column"]),
        )

    async def principals(self, tenant_id: str, user_id: str) -> set[str]:
        rows = await _rows(self._connect, self.query(), (tenant_id, user_id))
        return {str(r[0]) for r in rows if r[0] is not None}


class SqlMappedDocumentSource:
    def __init__(self, connect: ConnectionFactory, mapping: dict[str, Any], storage: Storage):
        _check(mapping, _DOCUMENT_KEYS)
        self._connect = connect
        self._mapping = mapping
        self._storage = storage
        self._meta_cols: list[str] = list(mapping.get("metadata_columns", []))

    def query(self) -> sql.Composable:
        m = self._mapping
        fixed = [m["filename_column"], m["media_type_column"], m["storage_key_column"]]
        optional = [c for c in (m.get("collection_column"), m.get("acl_column")) if c]
        selected = sql.SQL(", ").join(
            sql.Identifier(c) for c in fixed + optional + self._meta_cols
        )
        return sql.SQL("SELECT {cols} FROM {t} WHERE {tc} = %s AND {dc} = %s").format(
            cols=selected,
            t=_table(m),
            tc=sql.Identifier(m["tenant_column"]),
            dc=sql.Identifier(m["doc_column"]),
        )

    async def fetch(self, tenant_id: str, doc_id: str) -> DocumentBlob:
        rows = await _rows(self._connect, self.query(), (tenant_id, doc_id))
        if not rows:
            raise KeyError(f"document {doc_id!r} not found for tenant {tenant_id!r}")
        row = list(rows[0])
        filename, media_type, key = row[0], row[1], row[2]
        rest = row[3:]
        collection_id = acl = None
        if self._mapping.get("collection_column"):
            collection_id, rest = rest[0], rest[1:]
        if self._mapping.get("acl_column"):
            acl, rest = rest[0], rest[1:]
        if acl is None:
            acl_list: list[str] = []
        elif isinstance(acl, str):
            acl_list = [acl]
        else:
            acl_list = [str(a) for a in acl]
        metadata = dict(zip(self._meta_cols, rest))
        data = await self._storage(str(key))
        return DocumentBlob(
            tenant_id=tenant_id,
            doc_id=doc_id,
            filename=filename,
            media_type=media_type,
            data=data,
            collection_id=None if collection_id is None else str(collection_id),
            acl_principals=acl_list,
            metadata=metadata,
        )
