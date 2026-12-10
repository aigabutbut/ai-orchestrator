"""Model pipeline dan run (kanonik: docs/planning/CONTRACTS.md §3-§4, STATE_MACHINE.md §1-§2).

Pola: AWS Step Functions (definisi alur deklaratif, divalidasi sebelum dipakai) dan Temporal (run membawa
salinan definisi yang dipakainya). Waktu disimpan sebagai epoch detik (float), sama dengan `lease_until`
ai-queue-worker.
"""

from __future__ import annotations

from enum import StrEnum
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Discriminator, Field, Tag, model_validator

NAME_PATTERN = r"^[a-z][a-z0-9-]{0,31}$"
RUN_ID_PATTERN = r"^[A-Za-z0-9][A-Za-z0-9_-]{0,79}$"
# Disalin dari ai-queue-worker @ ac716d9 (kontrak gateway, bukan import): ai_worker.routes.KIND_PATTERN,
# ai_worker.models.JOB_ID_PATTERN, agent_runner.models.REPO_PATTERN / REF_PATTERN.
KIND_PATTERN = r"^[a-z][a-z0-9-]{1,31}$"
JOB_ID_PATTERN = r"^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$"
REPO_PATTERN = r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$"
REF_PATTERN = r"^[A-Za-z0-9_][A-Za-z0-9._/-]{0,199}$"

MAX_STEPS = 10
INPUT_TEXT_MAX = 65536
RUN_INPUT = "run"  # sumber input_from: teks input run


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


# --- pipeline -----------------------------------------------------------------------------------------------


def _check_fallback(step):
    if step.fallback_kind is not None:
        if step.retries < 1:
            raise ValueError(f"{step.name}.fallback_kind butuh retries >= 1 (fallback dipakai di retry)")
        if step.fallback_kind == step.kind:
            raise ValueError(f"{step.name}.fallback_kind harus beda dari kind")
    return step


class AiParams(_Strict):
    temperature: float | None = Field(default=None, ge=0.0, le=2.0)
    top_p: float | None = Field(default=None, gt=0.0, le=1.0)
    max_tokens: int | None = Field(default=None, ge=1)


class AiStep(_Strict):
    name: str = Field(pattern=NAME_PATTERN)
    target: Literal["ai"]
    kind: str = Field(pattern=KIND_PATTERN)
    system_prompt: str | None = Field(default=None, max_length=16384)
    input_from: list[str] = Field(default_factory=lambda: [RUN_INPUT], min_length=1, max_length=MAX_STEPS)
    params: AiParams | None = None
    timeout_s: int = Field(ge=10, le=86400)
    retries: int = Field(default=0, ge=0, le=2)
    # Fallback cloud (OPEN_QUESTIONS Q5, diputuskan 2026-12-10): hanya untuk run `data_class: normal`. Attempt pertama
    # tetap lokal (+ `routing.escalate_on_fail`: jawaban terpotong dioper worker ke cloud dalam job yang sama); retry
    # (gagal/timeout, mis. PC mati) memakai kind ini. Run `sensitive` mengabaikannya (tidak pernah ke cloud).
    fallback_kind: str | None = Field(default=None, pattern=KIND_PATTERN)

    @model_validator(mode="after")
    def _fallback_needs_retry(self) -> AiStep:
        return _check_fallback(self)


class Repair(_Strict):
    """Technician: AI yang menulis diff baru saat langkah agent merah, lalu langkah agent diulang dengan diff itu.

    Loop terbatas (pola Step Functions Catch → state perbaikan → kembali, dengan batas putaran). Output technician
    tersimpan di `outputs[name]`; langkah sesudahnya bisa merujuk `name` = diff terakhir (fallback ke `patch_from`
    langkah agent bila technician tidak pernah jalan).
    """

    name: str = Field(pattern=NAME_PATTERN)
    kind: str = Field(pattern=KIND_PATTERN)
    system_prompt: str | None = Field(default=None, max_length=16384)
    params: AiParams | None = None
    timeout_s: int = Field(ge=10, le=86400)
    retries: int = Field(default=0, ge=0, le=2)
    max_rounds: int = Field(ge=1, le=3)
    # Fallback cloud (OPEN_QUESTIONS Q5, diputuskan 2026-12-10): hanya untuk run `data_class: normal`. Attempt pertama
    # tetap lokal (+ `routing.escalate_on_fail`: jawaban terpotong dioper worker ke cloud dalam job yang sama); retry
    # (gagal/timeout, mis. PC mati) memakai kind ini. Run `sensitive` mengabaikannya (tidak pernah ke cloud).
    fallback_kind: str | None = Field(default=None, pattern=KIND_PATTERN)

    @model_validator(mode="after")
    def _fallback_needs_retry(self) -> Repair:
        return _check_fallback(self)


class AgentStep(_Strict):
    name: str = Field(pattern=NAME_PATTERN)
    target: Literal["agent"]
    task: Literal["check", "test", "audit"]
    patch_from: str | None = None
    timeout_s: int = Field(ge=10, le=86400)
    retries: int = Field(default=0, ge=0, le=2)
    repair: Repair | None = None

    @model_validator(mode="after")
    def _repair_needs_patch(self) -> AgentStep:
        if self.repair is not None and self.patch_from is None:
            raise ValueError(f"{self.name}.repair butuh patch_from (technician memperbaiki diff)")
        return self


class HumanGate(_Strict):
    name: str = Field(pattern=NAME_PATTERN)
    gate: Literal["human"]


def _step_tag(v: Any) -> str | None:
    if isinstance(v, dict):
        return "human" if "gate" in v else v.get("target")
    return "human" if isinstance(v, HumanGate) else getattr(v, "target", None)


Step = Annotated[
    Annotated[AiStep, Tag("ai")] | Annotated[AgentStep, Tag("agent")] | Annotated[HumanGate, Tag("human")],
    Discriminator(_step_tag),
]


class Pipeline(_Strict):
    steps: list[Step] = Field(min_length=1, max_length=MAX_STEPS)

    @model_validator(mode="after")
    def _refs(self) -> Pipeline:
        seen: dict[str, Any] = {}  # nama → langkah / Repair yang sudah lewat
        for step in self.steps:
            names = [step.name] + ([step.repair.name] if isinstance(step, AgentStep) and step.repair else [])
            for n in names:
                if n in seen or n == RUN_INPUT or names.count(n) > 1:
                    raise ValueError(f"nama langkah ganda/terlarang: {n}")
            if isinstance(step, AiStep):
                for src in step.input_from:
                    if src != RUN_INPUT and not isinstance(seen.get(src), AiStep | AgentStep | Repair):
                        raise ValueError(f"{step.name}.input_from {src!r} harus 'run' atau langkah otomatis "
                                         "sebelumnya")
            if isinstance(step, AgentStep) and step.patch_from is not None \
                    and not isinstance(seen.get(step.patch_from), AiStep | Repair):
                raise ValueError(f"{step.name}.patch_from {step.patch_from!r} harus langkah ai/technician sebelumnya")
            seen[step.name] = step
            if isinstance(step, AgentStep) and step.repair:
                seen[step.repair.name] = step.repair
        if all(isinstance(s, HumanGate) for s in self.steps):
            raise ValueError("pipeline butuh minimal satu langkah otomatis")
        return self


class PipelineFile(_Strict):
    schema_version: Literal[1]
    pipelines: dict[Annotated[str, Field(pattern=NAME_PATTERN)], Pipeline] = Field(min_length=1)


# --- run ----------------------------------------------------------------------------------------------------


class RunStatus(StrEnum):
    RUNNING = "running"
    AWAITING_APPROVAL = "awaiting_approval"
    CANCELLING = "cancelling"
    NEEDS_ATTENTION = "needs_attention"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"


TERMINAL = frozenset({RunStatus.SUCCEEDED, RunStatus.FAILED, RunStatus.CANCELLED})


class Phase(StrEnum):
    DISPATCHING = "dispatching"
    WAITING = "waiting"
    STOPPING = "stopping"
    BACKOFF = "backoff"


class RunInput(_Strict):
    text: str = Field(min_length=1, max_length=INPUT_TEXT_MAX)
    repo: str | None = Field(default=None, pattern=REPO_PATTERN)
    ref: str | None = Field(default=None, pattern=REF_PATTERN)


class PipelineSnapshot(_Strict):
    name: str = Field(pattern=NAME_PATTERN)
    hash: str = Field(pattern=r"^[0-9a-f]{64}$")
    schema_version: Literal[1] = 1
    steps: list[Step]


class OutputRef(_Strict):
    target: Literal["ai", "agent"]
    child_id: str = Field(pattern=JOB_ID_PATTERN)


class Output(_Strict):
    text: str | None = None  # None = terlalu besar, ambil ulang lewat `ref`
    ref: OutputRef | None = None
    size: int = Field(ge=0)
    sha256: str = Field(pattern=r"^[0-9a-f]{64}$")

    @model_validator(mode="after")
    def _one(self) -> Output:
        if (self.text is None) == (self.ref is None):
            raise ValueError("isi tepat salah satu dari 'text' atau 'ref'")
        return self


class Current(_Strict):
    role: Literal["main", "repair"] = "main"  # repair = child technician langkah agent ini
    round: int = Field(default=0, ge=0)  # putaran perbaikan ke-n (0 = belum pernah diperbaiki)
    attempt: int = Field(default=0, ge=0)
    child_id: str | None = Field(default=None, pattern=JOB_ID_PATTERN)
    phase: Phase | None = None
    dispatch_first_at: float | None = None
    accepted_at: float | None = None
    deadline: float | None = None
    not_before: float | None = None
    cancel_deadline: float | None = None
    last_error: str | None = Field(default=None, max_length=1000)


class Decision(_Strict):
    action: Literal["approve", "reject"]
    by: str = Field(max_length=64)
    at: float
    comment: str | None = Field(default=None, max_length=2000)


class RunError(_Strict):
    code: str
    message: str | None = Field(default=None, max_length=1000)


class HistoryEntry(_Strict):
    model_config = ConfigDict(extra="forbid", populate_by_name=True, serialize_by_alias=True)

    at: float
    event: str
    from_: str = Field(alias="from")
    to: str
    child_id: str | None = None
    by: str | None = None
    detail: str | None = Field(default=None, max_length=1000)


class Run(_Strict):
    schema_version: Literal[1] = 1
    run_id: str = Field(pattern=RUN_ID_PATTERN)
    fingerprint: str = Field(pattern=r"^[0-9a-f]{64}$")
    pipeline: PipelineSnapshot
    input: RunInput
    data_class: Literal["sensitive", "normal"] = "sensitive"
    status: RunStatus
    step_index: int = Field(default=0, ge=0)
    current: Current = Field(default_factory=Current)
    outputs: dict[str, Output] = Field(default_factory=dict)
    decision: Decision | None = None
    error: RunError | None = None
    history: list[HistoryEntry] = Field(default_factory=list)
    created_at: float
    updated_at: float
    finished_at: float | None = None

    @property
    def label(self) -> str:
        """`status` atau `running/<fase>` (notasi tabel transisi)."""
        return f"running/{self.current.phase}" if self.status == RunStatus.RUNNING else str(self.status)


def child_id(run_id: str, step_index: int, attempt: int, round_: int = 0, role: str = "main") -> str:
    """Id job anak deterministik (idempotent consumer): attempt yang sama selalu id yang sama.

    Putaran perbaikan: technician `o-<run>-<i>-t<n>-<a>`, langkah agent ulang `o-<run>-<i>-q<n>-<a>`.
    """
    if round_ == 0:
        return f"o-{run_id}-{step_index}-{attempt}"
    return f"o-{run_id}-{step_index}-{'t' if role == 'repair' else 'q'}{round_}-{attempt}"
