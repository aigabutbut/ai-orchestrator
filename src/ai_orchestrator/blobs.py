"""Penyimpan output node besar (> INLINE_MAX) di Postgres, supaya tidak bergantung pada retensi stream hasil
ai-queue-worker. Kunci = child_id (unik per percobaan node); isi tidak pernah berubah, jadi tulis ulang aman."""

from __future__ import annotations

import logging
import time
from pathlib import Path
from typing import Protocol

log = logging.getLogger(__name__)

SCHEMA = """
CREATE TABLE IF NOT EXISTS orch_outputs (
  child_id   TEXT PRIMARY KEY,
  sha256     TEXT NOT NULL,
  size       INTEGER NOT NULL,
  text       TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
)"""
PRUNE_EVERY_S = 6 * 3600


class Blobs(Protocol):
    async def put(self, key: str, text: str, sha256: str) -> None: ...  # raise = gagal (event ditunda)
    async def get(self, key: str) -> str | None: ...


class PgBlobs:
    def __init__(self, dsn: str, *, retention_days: float) -> None:
        self._dsn, self._retention_days = dsn, retention_days
        self._pool = None
        self._pruned_at = 0.0

    @classmethod
    def from_dsn_file(cls, path: str, **kw) -> PgBlobs:
        """DSN (berisi sandi) dari file secret, bukan dari env berisi nilai."""
        return cls(Path(path).read_text().strip(), **kw)

    async def _p(self):
        if self._pool is None:
            import asyncpg  # import lambat: hanya saat fitur dipakai

            pool = await asyncpg.create_pool(self._dsn, min_size=0, max_size=4, command_timeout=30)
            async with pool.acquire() as c:
                await c.execute(SCHEMA)
            self._pool = pool
        return self._pool

    async def put(self, key: str, text: str, sha256: str) -> None:
        pool = await self._p()
        await pool.execute("INSERT INTO orch_outputs (child_id, sha256, size, text) VALUES ($1, $2, $3, $4) "
                           "ON CONFLICT (child_id) DO NOTHING", key, sha256, len(text.encode()), text)
        if time.time() - self._pruned_at > PRUNE_EVERY_S:  # run lebih tua dari retensi sudah disapu dari KV
            self._pruned_at = time.time()
            n = await pool.execute("DELETE FROM orch_outputs WHERE created_at < now() - make_interval(days => $1)",
                                   int(self._retention_days) + 1)
            log.info("output lama dibersihkan", extra={"result": n})

    async def get(self, key: str) -> str | None:
        return await (await self._p()).fetchval("SELECT text FROM orch_outputs WHERE child_id = $1", key)

    async def aclose(self) -> None:
        if self._pool is not None:
            await self._pool.close()
