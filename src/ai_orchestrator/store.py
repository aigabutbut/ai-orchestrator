"""Record run di JetStream KV `ORCH_RUNS`: satu key per run, setiap tulis CAS (TECHNICAL_DESIGN §5)."""

from __future__ import annotations

from typing import Protocol

from nats.js.api import KeyValueConfig
from nats.js.errors import (
    BadRequestError,
    BucketNotFoundError,
    KeyNotFoundError,
    KeyWrongLastSequenceError,
    NoKeysError,
)

from .models import Run

WRONG_LAST_SEQUENCE = 10071  # nats-py: delete(last=) basi = BadRequestError, bukan KeyWrongLastSequenceError
RUNS_BUCKET = "ORCH_RUNS"
LEADER_BUCKET = "ORCH_LEADER"


class Conflict(Exception):
    """CAS gagal: key sudah ada (create) atau revisi berubah (update/delete)."""


class KV(Protocol):
    async def get(self, key: str): ...  # -> Entry(value, revision)
    async def create(self, key: str, value: bytes) -> int: ...
    async def update(self, key: str, value: bytes, last: int | None = None) -> int: ...
    async def delete(self, key: str, last: int | None = None) -> bool: ...
    async def keys(self) -> list[str]: ...


class RunStore:
    def __init__(self, kv: KV) -> None:
        self._kv = kv

    async def create(self, run: Run) -> int:
        try:
            return await self._kv.create(run.run_id, run.model_dump_json().encode())
        except KeyWrongLastSequenceError as exc:
            raise Conflict(run.run_id) from exc

    async def get(self, run_id: str) -> tuple[Run, int] | None:
        try:
            entry = await self._kv.get(run_id)
        except KeyNotFoundError:  # termasuk KeyDeletedError
            return None
        if not entry.value:
            return None
        return Run.model_validate_json(entry.value), entry.revision

    async def update(self, run: Run, last: int) -> int:
        try:
            return await self._kv.update(run.run_id, run.model_dump_json().encode(), last=last)
        except KeyWrongLastSequenceError as exc:
            raise Conflict(run.run_id) from exc

    async def delete(self, run_id: str, last: int) -> None:
        try:
            await self._kv.delete(run_id, last=last)
        except (KeyWrongLastSequenceError, KeyNotFoundError) as exc:
            raise Conflict(run_id) from exc
        except BadRequestError as exc:
            if exc.err_code != WRONG_LAST_SEQUENCE:
                raise
            raise Conflict(run_id) from exc

    async def keys(self) -> list[str]:
        try:
            return list(await self._kv.keys())
        except NoKeysError:
            return []


async def open_buckets(js, *, lease_ttl_s: float):
    """Buka (atau buat) `ORCH_RUNS` tanpa TTL (D2) dan `ORCH_LEADER` dengan TTL = 3x lease.

    Untuk admin/tes: service hanya membuka bucket (`__main__`), karena user NATS-nya tidak boleh membuat (CONTRACTS §7).
    """

    async def bucket(cfg: KeyValueConfig):
        try:
            return await js.key_value(cfg.bucket)
        except BucketNotFoundError:
            return await js.create_key_value(cfg)

    runs = await bucket(KeyValueConfig(bucket=RUNS_BUCKET, history=1))
    leader = await bucket(KeyValueConfig(bucket=LEADER_BUCKET, history=1, ttl=3 * lease_ttl_s))
    return runs, leader
