"""Model v2: profil agen, flow graf (node + edge), dan run (kanonik: docs/v2.md).

Pola: OpenBot / n8n (workflow = node + edge yang diedit di kanvas, disimpan sebagai data) dan Temporal (run membawa
salinan definisi yang dipakainya, jadi mengedit flow tidak mengubah run yang sedang jalan). Waktu = epoch detik.
"""

from __future__ import annotations

from enum import StrEnum
from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Discriminator, Field, Tag

ID_PATTERN = r"^[a-z0-9][a-z0-9-]{0,31}$"  # id agen / flow / node: aman dipakai di key KV dan child_id
RUN_ID_PATTERN = r"^[A-Za-z0-9][A-Za-z0-9_-]{0,79}$"
# Disalin dari ai-queue-worker (kontrak gateway, bukan import): ai_worker.routes.KIND_PATTERN,
# ai_worker.models.JOB_ID_PATTERN.
KIND_PATTERN = r"^[a-z][a-z0-9-]{1,31}$"
JOB_ID_PATTERN = r"^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$"

MAX_NODES = 50
MAX_EDGES = 100
INPUT_TEXT_MAX = 65536

MODEL_PATTERN = r"^[\w./:@+~-]{1,200}$"


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


# --- profil agen ---------------------------------------------------------------------------------------------


class AiParams(_Strict):
    temperature: float | None = Field(default=None, ge=0.0, le=2.0)
    top_p: float | None = Field(default=None, gt=0.0, le=1.0)
    max_tokens: int | None = Field(default=None, ge=1)
    reasoning_effort: Literal["none", "minimal", "low", "medium", "high", "xhigh", "max"] | None = None


class Backup(_Strict):
    kind: str = Field(pattern=KIND_PATTERN)
    model: str | None = Field(default=None, pattern=MODEL_PATTERN)  # hanya dipakai di rute cloud


class AgentProfile(_Strict):
    """Persona yang bisa dipakai di banyak flow: peran + rute antrean ai-queue-worker."""

    agent_id: str = Field(pattern=ID_PATTERN)
    name: str = Field(min_length=1, max_length=60)
    role: str = Field(default="", max_length=200)  # deskripsi singkat untuk kartu/kanvas
    avatar: str = Field(default="", max_length=8)  # emoji; kosong = avatar dari nama
    system_prompt: str = Field(default="", max_length=16384)
    kind: str = Field(default="general", pattern=KIND_PATTERN)  # rute antrean: general/heavy/analysis/cloud-...
    fallback_kind: str | None = Field(default=None, pattern=KIND_PATTERN)  # retry ke rute ini (Flow.cloud_ok)
    model: str | None = Field(default=None, pattern=MODEL_PATTERN)  # hanya dipakai di rute cloud
    fallbacks: list[Backup] = Field(default_factory=list, max_length=10)  # urut; terisi = menggantikan fallback_kind
    params: AiParams | None = None
    updated_at: float = 0

    def backups(self, cloud_ok: bool) -> list[Backup]:
        """Cadangan yang boleh dipakai run ini, sesuai urutan pemilik."""
        if self.fallbacks:
            return [b for b in self.fallbacks if cloud_ok or not b.kind.startswith("cloud")]
        return [Backup(kind=self.fallback_kind, model=self.model)] if self.fallback_kind and cloud_ok else []


# --- flow --------------------------------------------------------------------------------------------------


class _Node(_Strict):
    id: str = Field(pattern=ID_PATTERN)
    x: float = 0
    y: float = 0
    label: str = Field(default="", max_length=80)


class InputNode(_Node):
    """Teks yang diketik saat flow dijalankan."""

    type: Literal["input"]
    hint: str = Field(default="", max_length=500)


class AgentNode(_Node):
    type: Literal["agent"]
    agent_id: str | None = Field(default=None, pattern=ID_PATTERN)  # None = draf (jadi `problem`)
    task: str = Field(default="", max_length=8000)  # instruksi khusus node ini, ditambah ke prompt
    timeout_s: int = Field(default=900, ge=30, le=86400)
    retries: int = Field(default=1, ge=0, le=2)


class ConditionNode(_Node):
    """Cabang ya/tidak. `contains`: teks input memuat salah satu kata kunci. `ai`: agen menjawab YA/TIDAK."""

    type: Literal["condition"]
    mode: Literal["contains", "ai"] = "contains"
    keywords: list[Annotated[str, Field(min_length=1, max_length=100)]] = Field(default_factory=list, max_length=20)
    question: str = Field(default="", max_length=2000)
    agent_id: str | None = Field(default=None, pattern=ID_PATTERN)
    timeout_s: int = Field(default=300, ge=30, le=86400)
    retries: int = Field(default=1, ge=0, le=2)


class ApprovalNode(_Node):
    """Menunggu pemilik setuju (lanjut) atau tolak (run gagal)."""

    type: Literal["approval"]
    note: str = Field(default="", max_length=2000)


class OutputNode(_Node):
    type: Literal["output"]


class NoteNode(_Node):
    """Catatan di kanvas; tidak dijalankan."""

    type: Literal["note"]
    text: str = Field(default="", max_length=4000)


Node = Annotated[
    Annotated[InputNode, Tag("input")] | Annotated[AgentNode, Tag("agent")]
    | Annotated[ConditionNode, Tag("condition")] | Annotated[ApprovalNode, Tag("approval")]
    | Annotated[OutputNode, Tag("output")] | Annotated[NoteNode, Tag("note")],
    Discriminator("type"),
]


class Edge(_Strict):
    id: str = Field(pattern=ID_PATTERN)
    source: str
    target: str
    branch: Literal["yes", "no"] | None = None  # wajib untuk edge keluar dari node condition


class Flow(_Strict):
    flow_id: str = Field(pattern=ID_PATTERN)
    name: str = Field(min_length=1, max_length=80)
    description: str = Field(default="", max_length=500)
    data_class: Literal["sensitive", "normal"] = "sensitive"  # sensitive = tidak ke rute cloud, kecuali allow_cloud
    allow_cloud: bool = False  # izin pemilik: agen cloud boleh di flow sensitive (hasilnya tetap berkelas sensitive)
    nodes: list[Node] = Field(default_factory=list, max_length=MAX_NODES)
    edges: list[Edge] = Field(default_factory=list, max_length=MAX_EDGES)
    updated_at: float = 0

    @property
    def cloud_ok(self) -> bool:
        return self.data_class == "normal" or self.allow_cloud

    def node(self, node_id: str) -> Any:
        return next((n for n in self.nodes if n.id == node_id), None)


class FlowSnapshot(_Strict):
    """Flow + profil agen yang dipakainya, dibekukan saat run dibuat."""

    flow: Flow
    agents: dict[str, AgentProfile] = Field(default_factory=dict)
    hash: str = Field(pattern=r"^[0-9a-f]{64}$")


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
    EVALUATING = "evaluating"  # condition `contains`: engine membaca teks input lalu memilih cabang


NodeStatus = Literal["pending", "running", "awaiting", "done", "skipped", "failed", "cancelled"]
NODE_FINAL = frozenset({"done", "skipped", "failed", "cancelled"})
LIVE_PHASES = frozenset({Phase.DISPATCHING, Phase.WAITING, Phase.STOPPING})  # mungkin ada child aktif


class RunInput(_Strict):
    text: str = Field(min_length=1, max_length=INPUT_TEXT_MAX)


class OutputRef(_Strict):
    child_id: str = Field(pattern=JOB_ID_PATTERN)


class Output(_Strict):
    text: str | None = None  # None = terlalu besar, ambil ulang lewat `ref`
    ref: OutputRef | None = None
    size: int = Field(ge=0)
    sha256: str = Field(pattern=r"^[0-9a-f]{64}$")


class Decision(_Strict):
    action: Literal["approve", "reject"]
    by: str = Field(max_length=64)
    at: float
    comment: str | None = Field(default=None, max_length=2000)


class NodeState(_Strict):
    status: NodeStatus = "pending"
    phase: Phase | None = None
    attempt: int = Field(default=0, ge=0)
    child_id: str | None = Field(default=None, pattern=JOB_ID_PATTERN)
    sources: list[str] = Field(default_factory=list)  # node asal input yang aktif (cabang terpilih)
    output: Output | None = None  # None untuk node terusan (output/approval/condition): teks = gabungan sources
    branch: Literal["yes", "no"] | None = None
    decision: Decision | None = None
    dispatch_first_at: float | None = None
    deadline: float | None = None
    not_before: float | None = None
    cancel_deadline: float | None = None
    last_error: str | None = Field(default=None, max_length=1000)
    started_at: float | None = None
    finished_at: float | None = None


class RunError(_Strict):
    code: str
    node: str | None = None
    message: str | None = Field(default=None, max_length=1000)


class HistoryEntry(_Strict):
    at: float
    event: str
    node: str | None = None
    to: str
    child_id: str | None = None
    by: str | None = None
    detail: str | None = Field(default=None, max_length=1000)


class Run(_Strict):
    schema_version: Literal[2] = 2
    run_id: str = Field(pattern=RUN_ID_PATTERN)
    fingerprint: str = Field(pattern=r"^[0-9a-f]{64}$")
    flow: FlowSnapshot
    input: RunInput
    data_class: Literal["sensitive", "normal"] = "sensitive"
    status: RunStatus
    nodes: dict[str, NodeState] = Field(default_factory=dict)
    error: RunError | None = None
    cancel_deadline: float | None = None
    history: list[HistoryEntry] = Field(default_factory=list)
    created_at: float
    updated_at: float
    finished_at: float | None = None

    @property
    def label(self) -> str:
        return str(self.status)

    @property
    def cloud_ok(self) -> bool:
        return self.data_class == "normal" or self.flow.flow.allow_cloud

    def backups(self, nid: str) -> list[Backup]:
        return self.flow.agents[self.flow.flow.node(nid).agent_id].backups(self.cloud_ok)


def child_id(run_id: str, node_id: str, attempt: int) -> str:
    """Id job anak deterministik (idempotent consumer): attempt yang sama selalu id yang sama."""
    return f"o-{run_id}-{node_id}-{attempt}"
