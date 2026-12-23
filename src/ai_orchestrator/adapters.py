"""Adapter pelaksana (CONTRACTS §5-6): gateway HTTP ai-queue-worker dan agent-runner -> hasil bertipe.

Tanpa retry di adapter: semua retry diputuskan engine. Bentuk respons mengikuti `job_view`/`run_view` gateway
@ eedd8aa (ai-queue-worker `src/ai_worker/gateway.py`, `src/agent_runner/gateway.py`).
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal, Protocol

import httpx

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class ChildSpec:
    target: Literal["ai", "agent"]
    child_id: str
    body: dict[str, Any]  # body POST gateway apa adanya (CONTRACTS §5)


@dataclass(frozen=True)
class Accepted:
    pass


@dataclass(frozen=True)
class Rejected:
    error: str


@dataclass(frozen=True)
class Transient:
    error: str


@dataclass(frozen=True)
class Succeeded:
    text: str
    worker: str | None = None  # instance yang mengerjakan (`worker_id` hasil job)


@dataclass(frozen=True)
class ChecksFailed:
    summary: str


@dataclass(frozen=True)
class Failed:
    error: str


@dataclass(frozen=True)
class Cancelled:
    pass


@dataclass(frozen=True)
class Pending:
    pass


@dataclass(frozen=True)
class Missing:
    pass


@dataclass(frozen=True)
class Cancelling:
    pass


@dataclass(frozen=True)
class AlreadyTerminal:
    pass


DispatchResult = Accepted | Rejected | Transient
StatusResult = Succeeded | ChecksFailed | Failed | Cancelled | Pending | Missing | Transient


class Executor(Protocol):
    async def dispatch(self, spec: ChildSpec) -> DispatchResult: ...
    async def status(self, child_id: str) -> StatusResult: ...
    async def cancel(self, child_id: str, reason: str) -> object: ...  # hasil diabaikan: konfirmasi lewat status
    async def fetch_output(self, child_id: str) -> str | Missing | Transient: ...
    async def fetch_partial(self, child_id: str) -> str | Transient | None: ...  # jawaban yang belum selesai


PENDING = frozenset({"queued", "processing", "running", "retry_wait"})


class _Gateway:
    path: str  # "/v1/jobs" | "/v1/runs"

    def __init__(self, base_url: str, key: str, *, client: httpx.AsyncClient | None = None,
                 timeout: float = 10.0) -> None:
        self._client = client or httpx.AsyncClient(timeout=timeout)
        self._base = base_url.rstrip("/")
        self._headers = {"Authorization": f"Bearer {key}"}

    @classmethod
    def from_key_file(cls, base_url: str, key_file: str | Path, **kw: Any):
        """Key dari file (TECHNICAL_DESIGN §4), bukan dari env berisi nilai."""
        return cls(base_url, Path(key_file).read_text().strip(), **kw)

    async def aclose(self) -> None:
        await self._client.aclose()

    async def _call(self, method: str, child_id: str = "", **kw: Any) -> httpx.Response | Transient:
        url = f"{self._base}{self.path}" + (f"/{child_id}" if child_id else "")
        try:
            return await self._client.request(method, url, headers=self._headers, **kw)
        except httpx.HTTPError as exc:  # timeout, jaringan putus, dsb.
            return Transient(f"{type(exc).__name__}: {exc}")

    @staticmethod
    def _error(resp: httpx.Response) -> str:
        try:
            detail = resp.json().get("error")
        except (ValueError, AttributeError):
            detail = None
        return f"HTTP {resp.status_code}: {detail or resp.text[:200]}"

    async def dispatch(self, spec: ChildSpec) -> DispatchResult:
        resp = await self._call("POST", json=spec.body)
        if isinstance(resp, Transient):
            return resp
        if resp.status_code in (200, 202):  # 200 = child sudah terminal (POST ulang); status dibaca putaran berikut
            return Accepted()
        if 400 <= resp.status_code < 500 and resp.status_code not in (408, 429):
            return Rejected(self._error(resp))  # body/kebijakan/key salah: deterministik
        return Transient(self._error(resp))

    async def status(self, child_id: str) -> StatusResult:
        resp = await self._call("GET", child_id)
        if isinstance(resp, Transient):
            return resp
        if resp.status_code == 404:
            return Missing()
        if resp.status_code not in (200, 202):
            log.warning("status child tidak terbaca", extra={"child_id": child_id, "http": resp.status_code})
            return Transient(self._error(resp))
        view = resp.json()
        st = view.get("status")
        if st in PENDING:
            return Pending()
        if st == "failed":
            return Failed(str(view.get("error") or "gagal tanpa pesan"))
        if st == "cancelled":
            return Cancelled()
        if st == "unknown":
            return Missing()
        if st == "completed":
            return self._completed(view)
        log.warning("status child tidak dikenal", extra={"child_id": child_id, "status": st})
        return Transient(f"status tidak dikenal: {st!r}")

    def _completed(self, view: dict[str, Any]) -> StatusResult:
        raise NotImplementedError

    async def cancel(self, child_id: str, reason: str) -> Cancelled | Cancelling | AlreadyTerminal | Transient:
        resp = await self._call("DELETE", child_id, params={"reason": reason[:200]})
        if isinstance(resp, Transient):
            return resp
        if resp.status_code == 200:
            return Cancelled()
        if resp.status_code == 202:
            return Cancelling()
        if resp.status_code == 409:
            return AlreadyTerminal()
        log.warning("cancel child ditolak", extra={"child_id": child_id, "http": resp.status_code})
        return Transient(self._error(resp))

    async def fetch_output(self, child_id: str) -> str | Missing | Transient:
        st = await self.status(child_id)
        if isinstance(st, Succeeded):
            return st.text
        if isinstance(st, Transient):
            return st
        return Missing()

    async def fetch_partial(self, child_id: str) -> str | Transient | None:
        resp = await self._call("GET", child_id)
        if isinstance(resp, Transient):
            return resp
        return (resp.json().get("partial") or None) if resp.status_code in (200, 202) else None


class AiGateway(_Gateway):
    """Gateway ai-queue-worker. Pakai gateway heavy (:8091): `LLM_MAX_TOKENS_CAP` 16384 (stack 1 :8088 = 4096)."""

    path = "/v1/jobs"

    def _completed(self, view: dict[str, Any]) -> StatusResult:
        result = view.get("result")
        if not isinstance(result, dict) or not isinstance(result.get("output"), str):
            # hasil besar yang pesannya sudah hilang dari stream: gateway tidak bisa memuat `result_ref`
            return Failed("completed tanpa hasil terbaca (result_ref hilang)")
        return Succeeded(result["output"], result.get("worker_id"))


class AgentGateway(_Gateway):
    path = "/v1/runs"

    def _completed(self, view: dict[str, Any]) -> StatusResult:
        result = view.get("result")
        if not isinstance(result, dict) or not isinstance(result.get("passed"), bool):
            return Failed("completed tanpa hasil run")
        if not result["passed"]:
            return ChecksFailed(str(result.get("summary") or "tes gagal"))
        return Succeeded(json.dumps({"passed": True, "summary": result.get("summary"),
                                     "commit": result.get("commit")}, ensure_ascii=False))
