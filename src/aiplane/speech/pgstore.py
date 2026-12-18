"""PostgreSQL `SegmentStore` and `VoiceStore`.

Why: transcripts, resume offsets and voice-group names must survive a worker restart, and
enrolled voice prints must be stored as biometric data: only Fernet ciphertext reaches the
table, under a key the caller supplies (from the secret store), and `delete` removes the row.
Rows carry `tenant_id` and are protected by row-level security. The ciphertext holds the tenant
id and speaker id next to the embedding, so a ciphertext copied to another row does not decrypt
into a valid print there.
"""
from __future__ import annotations

import json
import logging
from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import asynccontextmanager
from importlib import resources
from typing import Any

from cryptography.fernet import Fernet, InvalidToken, MultiFernet

from ..core.models import Segment

SCHEMA = resources.files("aiplane.speech").joinpath("schema.sql")
log = logging.getLogger(__name__)

class _Postgres:
    """Connection handling shared by the stores in this module. `connection_factory` returns an
    async context manager yielding a psycopg AsyncConnection (for example `pool.connection`);
    without it one connection is opened per operation from `conninfo`."""

    def __init__(self, conninfo: str | None, connection_factory: Callable[[], Any] | None):
        if conninfo is None and connection_factory is None:
            raise ValueError("give conninfo or connection_factory")
        self._conninfo = conninfo
        self._factory = connection_factory

    @asynccontextmanager
    async def _tx(self, tenant_id: str) -> AsyncIterator[Any]:
        """A transaction with the tenant set for row-level security."""
        async with self._connection() as conn, conn.transaction():
            await conn.execute("SELECT set_config('aiplane.tenant_id', %s, true)", (tenant_id,))
            yield conn

    @asynccontextmanager
    async def _connection(self) -> AsyncIterator[Any]:
        if self._factory is not None:
            async with self._factory() as conn:
                yield conn
            return
        import psycopg

        conn = await psycopg.AsyncConnection.connect(self._conninfo)
        try:
            yield conn
        finally:
            await conn.close()

    async def create_schema(self) -> None:
        """Create tables and policies (idempotent). Run as the role that should own the tables."""
        async with self._connection() as conn:
            await conn.execute(SCHEMA.read_text("utf-8"))  # type: ignore[arg-type]
            await conn.commit()


_SEGMENT_COLUMNS = (
    "pass_", "start_ms", "end_ms", "text", "language", "voice_group_id", "speaker_id",
    "confidence", "is_final", "source",
)
_UPSERT_SEGMENT = (
    "INSERT INTO ai_segments (tenant_id, session_id, segment_id, "
    + ", ".join(_SEGMENT_COLUMNS)
    + ") VALUES (%s, %s, %s, "
    + ", ".join(["%s"] * len(_SEGMENT_COLUMNS))
    + ") ON CONFLICT (tenant_id, session_id, segment_id) DO UPDATE SET "
    + ", ".join(f"{c} = EXCLUDED.{c}" for c in _SEGMENT_COLUMNS)
    # No row comes back when the stored segment is identical, which is how "changed" is known.
    + " WHERE (" + ", ".join(f"ai_segments.{c}" for c in _SEGMENT_COLUMNS) + ")"
    + " IS DISTINCT FROM (" + ", ".join(f"EXCLUDED.{c}" for c in _SEGMENT_COLUMNS) + ")"
    + " RETURNING 1"
)


class PostgresSegmentStore(_Postgres):
    def __init__(self, conninfo: str | None = None, *, connection_factory: Callable[[], Any] | None = None):
        super().__init__(conninfo, connection_factory)

    async def upsert(self, segment: Segment) -> bool:
        s = segment
        async with self._tx(s.tenant_id) as conn:
            cur = await conn.execute(
                _UPSERT_SEGMENT,
                (
                    s.tenant_id, s.session_id, s.segment_id, s.pass_, s.start_ms, s.end_ms, s.text,
                    s.language, s.voice_group_id, s.speaker_id, s.confidence, s.is_final, s.source,
                ),
            )
            return await cur.fetchone() is not None

    async def list(self, tenant_id: str, session_id: str, pass_: str | None = None) -> list[Segment]:
        async with self._tx(tenant_id) as conn:
            cur = await conn.execute(
                "SELECT segment_id, tenant_id, session_id, start_ms, end_ms, text, language, voice_group_id,"
                " speaker_id, confidence, is_final, pass_, source FROM ai_segments"
                " WHERE tenant_id = %s AND session_id = %s AND (%s::text IS NULL OR pass_ = %s)"
                ' ORDER BY start_ms, segment_id COLLATE "C"',
                (tenant_id, session_id, pass_, pass_),
            )
            rows = await cur.fetchall()
        return [
            Segment(
                segment_id=r[0], tenant_id=r[1], session_id=r[2], start_ms=r[3], end_ms=r[4], text=r[5],
                language=r[6], voice_group_id=r[7], speaker_id=r[8], confidence=r[9], is_final=r[10],
                pass_=r[11], source=r[12],
            )
            for r in rows
        ]

    async def delete_pass(self, tenant_id: str, session_id: str, pass_: str) -> None:
        async with self._tx(tenant_id) as conn:
            await conn.execute(
                "DELETE FROM ai_segments WHERE tenant_id = %s AND session_id = %s AND pass_ = %s",
                (tenant_id, session_id, pass_),
            )

    async def last_acked_offset_ms(self, tenant_id: str, session_id: str) -> int:
        async with self._tx(tenant_id) as conn:
            cur = await conn.execute(
                "SELECT acked_offset_ms FROM ai_session_offsets WHERE tenant_id = %s AND session_id = %s",
                (tenant_id, session_id),
            )
            row = await cur.fetchone()
        return 0 if row is None else row[0]

    async def ack_offset(self, tenant_id: str, session_id: str, offset_ms: int) -> None:
        async with self._tx(tenant_id) as conn:
            await conn.execute(
                "INSERT INTO ai_session_offsets (tenant_id, session_id, acked_offset_ms) VALUES (%s, %s, %s)"
                " ON CONFLICT (tenant_id, session_id) DO UPDATE"
                " SET acked_offset_ms = GREATEST(ai_session_offsets.acked_offset_ms, EXCLUDED.acked_offset_ms)",
                (tenant_id, session_id, offset_ms),
            )

    async def set_group_name(self, tenant_id: str, session_id: str, group: str, speaker_id: str) -> None:
        async with self._tx(tenant_id) as conn:
            await conn.execute(
                "INSERT INTO ai_voice_groups (tenant_id, session_id, group_id, speaker_id) VALUES (%s, %s, %s, %s)"
                " ON CONFLICT (tenant_id, session_id, group_id) DO UPDATE SET speaker_id = EXCLUDED.speaker_id",
                (tenant_id, session_id, group, speaker_id),
            )

    async def group_names(self, tenant_id: str, session_id: str) -> dict[str, str]:
        async with self._tx(tenant_id) as conn:
            cur = await conn.execute(
                "SELECT group_id, speaker_id FROM ai_voice_groups WHERE tenant_id = %s AND session_id = %s",
                (tenant_id, session_id),
            )
            return dict(await cur.fetchall())


class PostgresVoiceStore(_Postgres):
    """`encryption_key` is a Fernet key (`Fernet.generate_key()`) owned by the caller, or a list
    of keys for rotation: the first encrypts, every key may decrypt."""

    def __init__(
        self,
        encryption_key: bytes | str | Sequence[bytes | str],
        conninfo: str | None = None,
        *,
        connection_factory: Callable[[], Any] | None = None,
    ):
        super().__init__(conninfo, connection_factory)
        keys = [encryption_key] if isinstance(encryption_key, (bytes, str)) else list(encryption_key)
        self._fernet = MultiFernet([Fernet(k) for k in keys])

    async def put(self, tenant_id: str, speaker_id: str, embedding: list[float]) -> None:
        payload = {"tenant_id": tenant_id, "speaker_id": speaker_id, "embedding": embedding}
        token = self._fernet.encrypt(json.dumps(payload).encode())
        async with self._tx(tenant_id) as conn:
            await conn.execute(
                "INSERT INTO ai_voice_prints (tenant_id, speaker_id, embedding_enc) VALUES (%s, %s, %s)"
                " ON CONFLICT (tenant_id, speaker_id) DO UPDATE"
                " SET embedding_enc = EXCLUDED.embedding_enc, updated_at = now()",
                (tenant_id, speaker_id, token),
            )

    async def delete(self, tenant_id: str, speaker_id: str) -> None:
        async with self._tx(tenant_id) as conn:
            await conn.execute(
                "DELETE FROM ai_voice_prints WHERE tenant_id = %s AND speaker_id = %s", (tenant_id, speaker_id)
            )

    async def all(self, tenant_id: str) -> dict[str, list[float]]:
        async with self._tx(tenant_id) as conn:
            cur = await conn.execute(
                "SELECT speaker_id, embedding_enc FROM ai_voice_prints WHERE tenant_id = %s", (tenant_id,)
            )
            rows = await cur.fetchall()
        prints: dict[str, list[float]] = {}
        for speaker_id, token in rows:
            embedding = self._open(tenant_id, speaker_id, bytes(token))
            if embedding is None:
                log.warning("voice print skipped: unreadable for tenant %s speaker %s", tenant_id, speaker_id)
            else:
                prints[speaker_id] = embedding
        return prints

    def _open(self, tenant_id: str, speaker_id: str, token: bytes) -> list[float] | None:
        try:
            payload = json.loads(self._fernet.decrypt(token))
        except (InvalidToken, ValueError):
            return None
        if not isinstance(payload, dict) or (payload.get("tenant_id"), payload.get("speaker_id")) != (
            tenant_id, speaker_id,
        ):
            return None
        return payload.get("embedding")
