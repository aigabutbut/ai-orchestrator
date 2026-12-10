"""Kontrak adapter pelaksana (CONTRACTS §6): hasil bertipe, tanpa retry di adapter.

Langkah 2 hanya mendefinisikan tipe + Protocol (engine dites dengan fake). Kelas HTTP `AiGateway`/`AgentGateway`
menyusul di langkah 3.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Literal, Protocol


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


DispatchResult = Accepted | Rejected | Transient
StatusResult = Succeeded | ChecksFailed | Failed | Cancelled | Pending | Missing | Transient


class Executor(Protocol):
    async def dispatch(self, spec: ChildSpec) -> DispatchResult: ...
    async def status(self, child_id: str) -> StatusResult: ...
    async def cancel(self, child_id: str, reason: str) -> object: ...  # hasil diabaikan: konfirmasi lewat status
    async def fetch_output(self, child_id: str) -> str | Missing | Transient: ...
