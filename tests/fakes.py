"""Fake untuk tes engine/store/lease: KV in-memory dengan revisi + CAS, dan pelaksana yang bisa diprogram."""

from __future__ import annotations

from dataclasses import dataclass
from types import SimpleNamespace

from nats.js.errors import BadRequestError, KeyNotFoundError, KeyWrongLastSequenceError

from ai_orchestrator import adapters as ad


@dataclass
class _Entry:
    value: bytes
    revision: int


class _Watcher:
    def __init__(self, entries: list) -> None:
        self._entries = iter(entries)

    async def updates(self):
        return next(self._entries)

    async def stop(self) -> None:
        pass


class FakeKV:
    """Meniru semantik JetStream KV (revisi global, CAS). Disalin dari tests/conftest.py ai-queue-worker @ ac716d9
    + `status()`/`watchall()` dan kait `before_write` untuk injeksi konflik/crash."""

    def __init__(self) -> None:
        self.data: dict[str, _Entry] = {}
        self._seq = 0
        self.before_write = None  # callable(op, key) dipanggil sebelum tulis; boleh raise atau mengubah data

    def _next(self) -> int:
        self._seq += 1
        return self._seq

    def _hook(self, op: str, key: str) -> None:
        if self.before_write is not None:
            self.before_write(op, key)

    async def get(self, key: str) -> _Entry:
        if key not in self.data:
            raise KeyNotFoundError
        return self.data[key]

    async def create(self, key: str, value: bytes) -> int:
        self._hook("create", key)
        if key in self.data:
            raise KeyWrongLastSequenceError(description="key exists")
        rev = self._next()
        self.data[key] = _Entry(value, rev)
        return rev

    async def update(self, key: str, value: bytes, last: int | None = None) -> int:
        self._hook("update", key)
        cur = self.data.get(key)
        if cur is None or cur.revision != last:
            raise KeyWrongLastSequenceError(description="wrong last sequence")
        rev = self._next()
        self.data[key] = _Entry(value, rev)
        return rev

    async def delete(self, key: str, last: int | None = None) -> bool:
        self._hook("delete", key)
        cur = self.data.get(key)
        if cur is None or (last is not None and cur.revision != last):
            # seperti nats-server 2.12 + nats-py: delete(last=) basi tidak diterjemahkan ke KeyWrongLastSequenceError
            raise BadRequestError(code=400, err_code=10071, description="wrong last sequence")
        del self.data[key]  # disederhanakan: tombstone = key tidak ada
        return True

    async def status(self) -> SimpleNamespace:
        return SimpleNamespace(values=len(self.data))

    async def watchall(self, **_) -> _Watcher:
        n = len(self.data)
        return _Watcher([SimpleNamespace(key=k, operation=None, delta=n - i) for i, k in enumerate(self.data, 1)])

    def bump(self, key: str) -> None:
        """Tulis pihak lain: revisi naik, isi sama."""
        self.data[key] = _Entry(self.data[key].value, self._next())


class InvariantBroken(BaseException):  # BaseException: tidak ditelan `except Exception` di engine.scan
    pass


class FakeExecutor:
    """Satu instance untuk target `ai` dan `agent`. Menegakkan invarian: per (run, langkah) tidak pernah ada dua child
    berbeda yang aktif (Pending) bersamaan. POST ulang child_id sama = idempoten (seperti gateway)."""

    def __init__(self) -> None:
        self.children: dict[str, ad.StatusResult] = {}
        self.specs: dict[str, ad.ChildSpec] = {}
        self.posts: list[str] = []  # setiap POST, termasuk ulang
        self.cancels: list[str] = []
        self.outputs: dict[str, str] = {}  # untuk fetch_output (hasil besar)
        self.partials: dict[str, str | ad.Transient] = {}
        self.dispatch_reply: ad.DispatchResult | None = None  # paksa Rejected/Transient
        self.cancel_works = True
        self.crash: str | None = None  # "before_post" | "after_post": raise sekali

    def _maybe_crash(self, point: str) -> None:
        if self.crash == point:
            self.crash = None
            raise RuntimeError(f"crash {point}")

    async def dispatch(self, spec: ad.ChildSpec) -> ad.DispatchResult:
        self._maybe_crash("before_post")
        if self.dispatch_reply is not None:
            return self.dispatch_reply
        self.posts.append(spec.child_id)
        if spec.child_id not in self.children:
            meta = spec.body["metadata"]
            for cid, st in self.children.items():
                other = self.specs[cid].body["metadata"]
                if isinstance(st, ad.Pending) and (other["orchestrator_run"], other["step"]) \
                        == (meta["orchestrator_run"], meta["step"]):
                    raise InvariantBroken(f"{cid} masih aktif saat {spec.child_id}")
            self.children[spec.child_id] = ad.Pending()
            self.specs[spec.child_id] = spec
        self._maybe_crash("after_post")
        return ad.Accepted()

    async def status(self, child_id: str) -> ad.StatusResult:
        return self.children.get(child_id, ad.Missing())

    async def cancel(self, child_id: str, reason: str) -> object:
        self.cancels.append(child_id)
        if self.cancel_works and isinstance(self.children.get(child_id, ad.Pending()), ad.Pending):
            self.children[child_id] = ad.Cancelled()  # belum ada = tombstone cancelled (gateway)
        return None

    async def fetch_output(self, child_id: str) -> str | ad.Missing | ad.Transient:
        return self.outputs.get(child_id, ad.Missing())

    async def fetch_partial(self, child_id: str) -> str | ad.Transient | None:
        return self.partials.get(child_id)

    # --- skrip tes ---

    def active(self) -> list[str]:
        return [cid for cid, st in self.children.items() if isinstance(st, ad.Pending)]

    def finish(self, child_id: str, result: ad.StatusResult) -> None:
        assert isinstance(self.children[child_id], ad.Pending), child_id
        self.children[child_id] = result
        if isinstance(result, ad.Succeeded):
            self.outputs[child_id] = result.text
