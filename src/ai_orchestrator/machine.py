"""State machine run v2: fungsi murni `decide(run, event, now)` di atas graf flow (spesifikasi: docs/v2.md).

Tanpa I/O: engine mengamati pelaksana, memanggil `decide`, menulis hasilnya dengan CAS, lalu menjalankan aksi.
Tiap node punya status sendiri, jadi cabang paralel jalan bersamaan. Siklus hidup satu job anak per node sama dengan
v1 (AWS Step Functions Task/Timeout/Retry, Temporal activity timeout → cancel → retry):

    dispatching → waiting → (sukses) done
                          → (gagal) backoff → dispatching attempt+1 … → node gagal = run gagal
                          → (deadline) stopping → cancel terkonfirmasi → backoff/gagal

Invarian: attempt baru hanya dibuat dari `backoff`, dan `backoff` hanya dimasuki setelah child attempt sebelumnya
terkonfirmasi terminal: tidak pernah ada dua attempt aktif untuk satu node.
"""

from __future__ import annotations

import hashlib
import random
from dataclasses import dataclass
from typing import Literal

from .graph import PASSIVE
from .models import (
    LIVE_PHASES,
    NODE_FINAL,
    TERMINAL,
    Decision,
    FlowSnapshot,
    HistoryEntry,
    NodeState,
    Output,
    Phase,
    Run,
    RunError,
    RunInput,
    RunStatus,
    child_id,
)

CHILD_EVENTS = frozenset({"dispatch_accepted", "dispatch_rejected", "input_unavailable", "child_succeeded",
                          "child_failed", "child_cancelled", "child_missing"})
CHILD_TERMINAL = frozenset({"child_succeeded", "child_failed", "child_cancelled"})
PROTECTED_EVENTS = frozenset({"create", "approve", "reject", "cancel_request"})
YES_WORDS = ("ya", "yes", "y", "iya", "benar", "true")

ActionType = Literal["dispatch", "cancel_child", "evaluate", "alert", "delete"]
Outcome = Literal["applied", "noop", "invalid"]


@dataclass(frozen=True)
class Config:
    cancel_grace_s: float = 180.0
    retry_base_s: float = 30.0
    retry_max_s: float = 600.0
    dispatch_giveup_s: float = 86400.0
    retention_s: float = 30 * 86400.0
    history_max: int = 300


@dataclass(frozen=True)
class Event:
    type: str
    node: str | None = None
    child_id: str | None = None
    output: Output | None = None
    error: str | None = None
    by: str | None = None
    comment: str | None = None
    branch: Literal["yes", "no"] | None = None  # `evaluated`


@dataclass(frozen=True)
class Action:
    type: ActionType
    node: str | None = None
    child_id: str | None = None


@dataclass(frozen=True)
class Result:
    """`applied` + `run` = tulis CAS lalu jalankan `actions`; `applied` + run None = hapus (sweep);
    `noop` = tanpa tulis (actions boleh ada: kirim ulang idempoten); `invalid` = transisi tidak sah (API 409)."""

    outcome: Outcome
    run: Run | None = None
    actions: tuple[Action, ...] = ()


NOOP = Result("noop")
INVALID = Result("invalid")


def text_output(text: str) -> Output:
    return Output(text=text, size=len(text.encode()), sha256=hashlib.sha256(text.encode()).hexdigest())


def new_run(*, run_id: str, snap: FlowSnapshot, input_: RunInput, data_class: str, fingerprint: str,
            now: float, cfg: Config = Config()) -> Result:
    """Run baru: node input langsung selesai, node yang siap langsung dimulai (dispatch dikirim pemindai)."""
    nodes = {n.id: NodeState(status="done", started_at=now, finished_at=now) if n.type == "input" else NodeState()
             for n in snap.flow.nodes if n.type not in PASSIVE}
    run = Run(run_id=run_id, fingerprint=fingerprint, flow=snap, input=input_, data_class=data_class,
              status=RunStatus.RUNNING, nodes=nodes, created_at=now, updated_at=now)
    actions = _propagate(run, now)
    _settle(run, now)
    _record(run, Event("create"), now, cfg)
    return Result("applied", run, tuple(actions))


def decide(run: Run, ev: Event, now: float, cfg: Config = Config(),
           rng: random.Random | None = None) -> Result:
    if run.status in TERMINAL:
        return _terminal(run, ev, now, cfg)
    if ev.type == "sweep":
        return NOOP  # run aktif tidak pernah dihapus
    r = run.model_copy(deep=True)
    out = _step(r, ev, now, cfg, rng or random.Random())
    if isinstance(out, Result):
        return out
    actions = tuple(out or ())
    if r.status in (RunStatus.RUNNING, RunStatus.AWAITING_APPROVAL):
        _settle(r, now)
    if r == run:
        return Result("noop", None, actions)  # hanya kirim ulang idempoten (dispatch/cancel/evaluate)
    _record(r, ev, now, cfg)
    return Result("applied", r, actions)


# --- per status ---------------------------------------------------------------------------------------------


def _terminal(run: Run, ev: Event, now: float, cfg: Config) -> Result:
    if ev.type == "sweep":
        if run.finished_at is not None and now >= run.finished_at + cfg.retention_s:
            return Result("applied", None, (Action("delete"),))
        return NOOP
    if ev.type == "cancel_request":
        return NOOP if run.status == RunStatus.CANCELLED else INVALID
    if ev.type in ("approve", "reject"):
        return INVALID
    return NOOP


def _step(r: Run, ev: Event, now: float, cfg: Config, rng: random.Random) -> list[Action] | Result | None:
    t = ev.type
    if t in CHILD_EVENTS:
        st = r.nodes.get(ev.node or "")
        if st is None or st.child_id != ev.child_id or st.phase not in LIVE_PHASES:
            return NOOP  # event basi
    if r.status == RunStatus.NEEDS_ATTENTION:
        if t == "cancel_request":  # operator menerima ketidakpastian
            acts = _cancel_live(r, now)
            _finish(r, RunStatus.CANCELLED, now)
            return acts
        return INVALID if t in ("approve", "reject") else None
    if r.status == RunStatus.CANCELLING:
        if t in ("approve", "reject"):
            return INVALID
        if t in CHILD_TERMINAL:
            _close(r.nodes[ev.node], "cancelled", now)
            if not _live(r):
                _finish(r, RunStatus.CANCELLED, now)
            return []
        if t == "tick":
            if _due(r.cancel_deadline, now):
                return _attention(r, "cancel_unconfirmed", None)
            return [Action("cancel_child", nid, st.child_id) for nid, st in _live(r)]
        return None

    # running / awaiting_approval
    if t == "cancel_request":
        live = _live(r)
        for st in r.nodes.values():
            if st.status in ("running", "awaiting", "pending") and st.phase not in LIVE_PHASES:
                _close(st, "cancelled", now)
        if not live:
            _finish(r, RunStatus.CANCELLED, now)
            return []
        r.status, r.cancel_deadline = RunStatus.CANCELLING, now + cfg.cancel_grace_s
        return [Action("cancel_child", nid, st.child_id) for nid, st in live]
    if t in ("approve", "reject"):
        st = r.nodes.get(ev.node or "")
        if st is None or st.status != "awaiting":
            return INVALID
        st.decision = Decision(action=t, by=ev.by or "-", at=now, comment=ev.comment)
        if t == "reject":
            _close(st, "failed", now)
            return _fail(r, "rejected_by_reviewer", ev.node, now, ev.comment)
        _close(st, "done", now)
        return _propagate(r, now)
    if t == "evaluated":
        st = r.nodes.get(ev.node or "")
        if st is None or st.phase != Phase.EVALUATING:
            return NOOP
        st.branch = ev.branch
        _close(st, "done", now)
        return _propagate(r, now)
    if t in CHILD_EVENTS:
        return _child(r, ev, now, cfg, rng)
    if t == "tick":
        return _tick(r, now, cfg)
    return None


def _child(r: Run, ev: Event, now: float, cfg: Config, rng: random.Random) -> list[Action] | Result | None:
    nid, t = ev.node, ev.type
    st, node = r.nodes[nid], r.flow.flow.node(nid)
    if st.phase == Phase.DISPATCHING:
        if t == "dispatch_accepted":
            st.phase, st.deadline = Phase.WAITING, now + node.timeout_s
            return []
        if t == "dispatch_rejected":
            if st.attempt <= _listed(r, nid):  # rute/model ini ditolak: cadangan berikutnya mungkin diterima
                return _retry_or_fail(r, nid, "executor_rejected", now, cfg, rng, ev.error)
            return _fail_node(r, nid, "executor_rejected", now, ev.error)
        if t == "input_unavailable":
            return _fail_node(r, nid, "input_unavailable", now, ev.error)
        return None
    if t == "child_succeeded":  # termasuk hasil terlambat saat stopping: tetap sah
        if ev.output is None:
            raise ValueError("child_succeeded butuh output")
        if node.type == "condition":
            words = (ev.output.text or "").strip().lower().split()
            st.branch = "yes" if words and words[0].strip(".,:!*") in YES_WORDS else "no"
        else:
            st.output = ev.output
        _close(st, "done", now)
        return _propagate(r, now)
    if t == "child_failed":
        return _retry_or_fail(r, nid, "executor_failed", now, cfg, rng, ev.error)
    if st.phase == Phase.WAITING:
        if t == "child_cancelled":
            return _fail_node(r, nid, "child_cancelled_externally", now)
        if t == "child_missing":
            return _attention(r, "child_lost", nid)
        return None
    if t == "child_cancelled":  # stopping: berhenti terkonfirmasi setelah timeout
        return _retry_or_fail(r, nid, "step_timeout", now, cfg, rng)
    if t == "child_missing":
        return _attention(r, "cancel_unconfirmed", nid)
    return None


def _tick(r: Run, now: float, cfg: Config) -> list[Action] | Result:
    acts: list[Action] = []
    for nid, st in r.nodes.items():
        if st.status != "running":
            continue
        if st.phase == Phase.DISPATCHING:
            if _due((st.dispatch_first_at or now) + cfg.dispatch_giveup_s, now):
                return _attention(r, "dispatch_stuck", nid)
            acts.append(Action("dispatch", nid, st.child_id))  # kirim ulang, child_id sama
        elif st.phase == Phase.WAITING and _due(st.deadline, now):
            st.phase, st.cancel_deadline = Phase.STOPPING, now + cfg.cancel_grace_s
            acts.append(Action("cancel_child", nid, st.child_id))
        elif st.phase == Phase.STOPPING:
            if _due(st.cancel_deadline, now):
                return _attention(r, "cancel_unconfirmed", nid)
            acts.append(Action("cancel_child", nid, st.child_id))
        elif st.phase == Phase.BACKOFF and _due(st.not_before, now):
            acts += _dispatch(r, nid, st.attempt + 1, now)
        elif st.phase == Phase.EVALUATING:
            acts.append(Action("evaluate", nid))
    return acts


# --- helper -------------------------------------------------------------------------------------------------


def _due(at: float | None, now: float) -> bool:
    return at is not None and now >= at


def _live(r: Run) -> list[tuple[str, NodeState]]:
    return [(nid, st) for nid, st in r.nodes.items() if st.status == "running" and st.phase in LIVE_PHASES]


def _close(st: NodeState, status: str, now: float) -> None:
    st.status, st.phase, st.finished_at = status, None, now
    st.deadline = st.cancel_deadline = st.not_before = None


def _propagate(r: Run, now: float) -> list[Action]:
    """Mulai setiap node pending yang semua sumbernya sudah final. Tanpa sumber aktif (cabang lain) = dilewati."""
    acts: list[Action] = []
    flow = r.flow.flow
    changed = True
    while changed:
        changed = False
        for n in flow.nodes:
            st = r.nodes.get(n.id)
            if st is None or st.status != "pending":
                continue
            inc = [e for e in flow.edges if e.target == n.id]
            srcs = [r.nodes[e.source] for e in inc]
            if not all(s.status in NODE_FINAL for s in srcs):
                continue
            changed = True
            active = [e.source for e, s in zip(inc, srcs, strict=True)
                      if s.status == "done" and (e.branch is None or e.branch == s.branch)]
            st.sources, st.started_at = list(dict.fromkeys(active)), now
            if not active:
                _close(st, "skipped", now)
            elif n.type == "output":
                _close(st, "done", now)
            elif n.type == "approval":
                st.status = "awaiting"
            elif n.type == "condition" and n.mode == "contains":
                st.status, st.phase = "running", Phase.EVALUATING
                acts.append(Action("evaluate", n.id))
            else:  # agent / condition ai
                acts += _dispatch(r, n.id, 1, now)
    return acts


def _dispatch(r: Run, nid: str, attempt: int, now: float) -> list[Action]:
    st = r.nodes[nid]
    st.status, st.phase, st.attempt = "running", Phase.DISPATCHING, attempt
    st.child_id, st.dispatch_first_at = child_id(r.run_id, nid, attempt), now
    st.deadline = st.cancel_deadline = st.not_before = None
    return [Action("dispatch", nid, st.child_id)]


def _listed(r: Run, nid: str) -> int:
    """Panjang daftar cadangan pemilik: dicoba sampai habis walau `retries` lebih kecil."""
    return len(r.backups(nid)) if r.flow.agents[r.flow.flow.node(nid).agent_id].fallbacks else 0


def _retry_or_fail(r: Run, nid: str, code: str, now: float, cfg: Config, rng: random.Random,
                   msg: str | None = None) -> list[Action]:
    st, node = r.nodes[nid], r.flow.flow.node(nid)
    if st.attempt <= max(node.retries, _listed(r, nid)):
        d = min(cfg.retry_max_s, cfg.retry_base_s * 2 ** (st.attempt - 1))
        st.phase, st.not_before, st.last_error = Phase.BACKOFF, now + d / 2 + rng.uniform(0, d / 2), msg
        st.deadline = st.cancel_deadline = None
        return []
    return _fail_node(r, nid, code, now, msg)


def _fail_node(r: Run, nid: str, code: str, now: float, msg: str | None = None) -> list[Action]:
    st = r.nodes[nid]
    st.last_error = (msg or None) and msg[:1000]
    _close(st, "failed", now)
    return _fail(r, code, nid, now, msg)


def _fail(r: Run, code: str, nid: str | None, now: float, msg: str | None = None) -> list[Action]:
    """Satu node gagal = run gagal; cabang lain yang masih jalan dibatalkan (tanpa menunggu konfirmasi)."""
    acts = _cancel_live(r, now)
    r.error = RunError(code=code, node=nid, message=(msg or None) and msg[:1000])
    _finish(r, RunStatus.FAILED, now)
    return acts


def _cancel_live(r: Run, now: float) -> list[Action]:
    acts = [Action("cancel_child", nid, st.child_id) for nid, st in _live(r)]
    for st in r.nodes.values():
        if st.status not in NODE_FINAL:
            _close(st, "cancelled", now)
    return acts


def _attention(r: Run, code: str, nid: str | None) -> list[Action]:
    r.status, r.error = RunStatus.NEEDS_ATTENTION, RunError(code=code, node=nid)
    return [Action("alert", nid)]


def _settle(r: Run, now: float) -> None:
    states = list(r.nodes.values())
    if all(s.status in NODE_FINAL for s in states):
        _finish(r, RunStatus.SUCCEEDED, now)
    elif any(s.status == "awaiting" for s in states):
        r.status = RunStatus.AWAITING_APPROVAL
    else:
        r.status = RunStatus.RUNNING


def _finish(r: Run, status: RunStatus, now: float) -> None:
    r.status, r.finished_at, r.cancel_deadline = status, now, None


def _record(r: Run, ev: Event, now: float, cfg: Config) -> None:
    r.updated_at = now
    detail = ev.error or ev.comment
    r.history.append(HistoryEntry(at=now, event=ev.type, node=ev.node, to=r.label, child_id=ev.child_id, by=ev.by,
                                  detail=detail[:1000] if detail else None))
    excess = len(r.history) - cfg.history_max
    if excess > 0:  # buang baris lama yang tidak dilindungi (keputusan & transisi ke terminal tetap)
        terminal = {str(s) for s in TERMINAL}
        keep = []
        for h in r.history:
            if excess > 0 and h.event not in PROTECTED_EVENTS and h.to not in terminal:
                excess -= 1
                continue
            keep.append(h)
        r.history = keep
