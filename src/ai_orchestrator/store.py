"""Dokumen di JetStream KV `ORCH_RUNS`: satu key per dokumen, setiap tulis CAS (revisi KV = token konkurensi).

Satu bucket, awalan key per jenis: `run.<id>`, `agent.<id>`, `flow.<id>`, `flowver.<id>.<revisi>`.
shortcut: berbagi bucket ORCH_RUNS karena ACL NATS user `aiq-orchestrator` hanya membuka bucket itu; pisah bucket
bila jumlah run besar membuat daftar key lambat (perlu ubah ACL di ai-queue-worker + skrip admin).
Key lama tanpa awalan (run v1) diabaikan.
"""

from __future__ import annotations

from typing import Generic, Protocol, TypeVar

from nats.js.api import KeyValueConfig
from nats.js.errors import (
    BadRequestError,
    BucketNotFoundError,
    KeyNotFoundError,
    KeyWrongLastSequenceError,
)
from pydantic import BaseModel

from .models import AgentProfile, Flow, Run

WRONG_LAST_SEQUENCE = 10071  # nats-py: delete(last=) basi = BadRequestError, bukan KeyWrongLastSequenceError
RUNS_BUCKET = "ORCH_RUNS"
LEADER_BUCKET = "ORCH_LEADER"
FLOW_VERSIONS_KEEP = 10

M = TypeVar("M", bound=BaseModel)


class Conflict(Exception):
    """CAS gagal: key sudah ada (create) atau revisi berubah (update/delete)."""


class KV(Protocol):
    async def get(self, key: str): ...  # -> Entry(value, revision)
    async def create(self, key: str, value: bytes) -> int: ...
    async def update(self, key: str, value: bytes, last: int | None = None) -> int: ...
    async def delete(self, key: str, last: int | None = None) -> bool: ...
    async def status(self): ...  # -> BucketStatus(values)
    async def watchall(self, **kwargs): ...  # -> KeyWatcher


async def kv_keys(kv: KV) -> list[str]:
    """Semua key hidup, atau TimeoutError bila daftar tidak lengkap (API: 503); tidak pernah daftar terpotong.

    Bukan `kv.keys()`: nats-py menandai "selesai" (None) bila consumer_info menjawab num_pending=0 sebelum pesan
    pertamanya tiba (bucket berisi terbaca kosong), dan bisa melewatkan key yang sedang ditulis ulang. Di sini
    selesai = jumlah key yang diterima sama dengan isi stream saat itu.
    shortcut: values = jumlah key hanya untuk bucket history=1 (ORCH_RUNS), pakai subjects_filter bila history > 1.
    """
    if not (await kv.status()).values:
        return []
    live: dict[str, bool] = {}
    watcher = await kv.watchall(meta_only=True)
    try:
        while True:
            entry = await watcher.updates()
            if entry is None:
                continue
            live[entry.key] = entry.operation is None
            if entry.delta == 0 and len(live) >= (await kv.status()).values:  # keduanya termasuk tombstone
                return [k for k, ok in live.items() if ok]
    finally:
        await watcher.stop()


class DocStore(Generic[M]):
    def __init__(self, kv: KV, prefix: str, model: type[M]) -> None:
        self._kv, self.prefix, self.model = kv, prefix, model

    async def create(self, doc_id: str, doc: M) -> int:
        try:
            return await self._kv.create(self.prefix + doc_id, doc.model_dump_json().encode())
        except KeyWrongLastSequenceError as exc:
            raise Conflict(doc_id) from exc

    async def get(self, doc_id: str) -> tuple[M, int] | None:
        try:
            entry = await self._kv.get(self.prefix + doc_id)
        except KeyNotFoundError:  # termasuk KeyDeletedError
            return None
        if not entry.value:
            return None
        return self.model.model_validate_json(entry.value), entry.revision

    async def update(self, doc_id: str, doc: M, last: int) -> int:
        try:
            return await self._kv.update(self.prefix + doc_id, doc.model_dump_json().encode(), last=last)
        except KeyWrongLastSequenceError as exc:
            raise Conflict(doc_id) from exc

    async def delete(self, doc_id: str, last: int | None = None) -> None:
        try:
            await self._kv.delete(self.prefix + doc_id, last=last)
        except (KeyWrongLastSequenceError, KeyNotFoundError) as exc:
            raise Conflict(doc_id) from exc
        except BadRequestError as exc:
            if exc.err_code != WRONG_LAST_SEQUENCE:
                raise
            raise Conflict(doc_id) from exc

    async def keys(self) -> list[str]:
        n = len(self.prefix)
        return [k[n:] for k in await kv_keys(self._kv) if k.startswith(self.prefix)]

    async def all(self) -> list[tuple[M, int]]:
        out = []
        for k in await self.keys():
            got = await self.get(k)
            if got is not None:
                out.append(got)
        return out


class RunStore(DocStore[Run]):
    def __init__(self, kv: KV) -> None:
        super().__init__(kv, "run.", Run)

    async def create(self, run: Run) -> int:  # type: ignore[override]
        return await super().create(run.run_id, run)

    async def update(self, run: Run, last: int) -> int:  # type: ignore[override]
        return await super().update(run.run_id, run, last)


class Stores:
    """Semua dokumen orkestrator di satu bucket."""

    def __init__(self, kv: KV) -> None:
        self.kv = kv
        self.runs = RunStore(kv)
        self.agents: DocStore[AgentProfile] = DocStore(kv, "agent.", AgentProfile)
        self.flows: DocStore[Flow] = DocStore(kv, "flow.", Flow)
        self.versions: DocStore[Flow] = DocStore(kv, "flowver.", Flow)

    async def save_version(self, flow: Flow, revision: int) -> None:
        """Simpan isi flow lama (sebelum ditimpa) sebagai versi; sisakan FLOW_VERSIONS_KEEP terbaru."""
        try:
            await self.versions.create(f"{flow.flow_id}.{revision}", flow)
        except Conflict:
            pass  # versi itu sudah tersimpan (tulis ulang setelah CAS gagal)
        revs = await self.version_revisions(flow.flow_id)
        for old in revs[FLOW_VERSIONS_KEEP:]:
            try:
                await self.versions.delete(f"{flow.flow_id}.{old}")
            except Conflict:
                pass

    async def version_revisions(self, flow_id: str) -> list[int]:
        pre = flow_id + "."
        return sorted((int(k[len(pre):]) for k in await self.versions.keys()
                       if k.startswith(pre) and k[len(pre):].isdigit()), reverse=True)


async def open_buckets(js, *, lease_ttl_s: float):
    """Buka (atau buat) `ORCH_RUNS` tanpa TTL dan `ORCH_LEADER` dengan TTL = 3x lease.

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
