"""State machine run: fungsi murni `decide(run, event, now)` (spesifikasi: docs/planning/STATE_MACHINE.md §4).

Tanpa I/O dan tanpa membaca jam sendiri: engine (langkah 2) mengamati pelaksana, memanggil `decide`, menulis hasilnya
dengan CAS, lalu menjalankan aksi. Rujukan: AWS Step Functions (Task/Timeout/Retry/Catch), Temporal (activity
timeout → cancel → retry, hasil basi diabaikan), Kubernetes controller (rekonsiliasi dari state tersimpan).

Invarian: attempt baru hanya dibuat dari fase `backoff`, dan `backoff` hanya dimasuki setelah child attempt
sebelumnya terkonfirmasi terminal — tidak pernah ada dua attempt aktif untuk satu langkah.
"""

from __future__ import annotations

import hashlib
import random
from dataclasses import dataclass
from typing import Literal

from .models import (
    TERMINAL,
    AgentStep,
    AiStep,
    Current,
    Decision,
    HistoryEntry,
    HumanGate,
    Output,
    Phase,
    PipelineSnapshot,
    Repair,
    Run,
    RunError,
    RunInput,
    RunStatus,
    child_id,
)

CHILD_EVENTS = frozenset({"dispatch_accepted", "dispatch_rejected", "dispatch_transient", "child_succeeded",
                          "child_checks_failed", "child_failed", "child_cancelled", "child_missing",
                          "input_unavailable"})
CHILD_TERMINAL = frozenset({"child_succeeded", "child_checks_failed", "child_failed", "child_cancelled"})
PROTECTED_EVENTS = frozenset({"create", "approve", "reject", "cancel_request"})
API_EVENTS = frozenset({"cancel_request", "approve", "reject"})

ActionType = Literal["dispatch", "cancel_child", "alert", "delete"]
Outcome = Literal["applied", "noop", "invalid"]


@dataclass(frozen=True)
class Config:
    cancel_grace_s: float = 180.0
    retry_base_s: float = 30.0
    retry_max_s: float = 600.0
    dispatch_giveup_s: float = 86400.0
    retention_s: float = 30 * 86400.0
    history_max: int = 200


@dataclass(frozen=True)
class Event:
    type: str
    child_id: str | None = None
    output: Output | None = None
    error: str | None = None
    by: str | None = None
    comment: str | None = None


@dataclass(frozen=True)
class Action:
    type: ActionType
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


def new_run(*, run_id: str, pipeline: PipelineSnapshot, input_: RunInput, data_class: str, fingerprint: str,
            now: float, cfg: Config = Config()) -> Result:
    """R1: run baru langsung masuk langkah 0 (tanpa status `created`)."""
    run = Run(run_id=run_id, fingerprint=fingerprint, pipeline=pipeline, input=input_, data_class=data_class,
              status=RunStatus.RUNNING, created_at=now, updated_at=now)
    actions = _advance(run, 0, now)
    _record(run, Event("create"), "-", now, cfg)
    return Result("applied", run, tuple(actions))


def decide(run: Run, ev: Event, now: float, cfg: Config = Config(),
           rng: random.Random | None = None) -> Result:
    if run.status in TERMINAL:
        return _terminal(run, ev, now, cfg)
    if ev.type == "sweep":
        return NOOP  # R29: run aktif tidak pernah dihapus
    if ev.type in CHILD_EVENTS and ev.child_id != run.current.child_id:
        return NOOP  # event basi
    r = run.model_copy(deep=True)
    before = run.label
    out = _step(r, ev, now, cfg, rng or random.Random())
    if out is None or isinstance(out, Result):
        return out or NOOP
    _record(r, ev, before, now, cfg)
    return Result("applied", r, tuple(out))


# --- per status ---------------------------------------------------------------------------------------------


def _terminal(run: Run, ev: Event, now: float, cfg: Config) -> Result:
    if ev.type == "sweep":
        if run.finished_at is not None and now >= run.finished_at + cfg.retention_s:
            return Result("applied", None, (Action("delete"),))  # R28
        return NOOP
    if ev.type == "cancel_request":
        return NOOP if run.status == RunStatus.CANCELLED else INVALID
    if ev.type in ("approve", "reject"):
        return INVALID
    return NOOP


def _step(r: Run, ev: Event, now: float, cfg: Config, rng: random.Random) -> list[Action] | Result | None:
    t = ev.type
    if t in ("approve", "reject") and r.status != RunStatus.AWAITING_APPROVAL:
        return INVALID
    if r.status == RunStatus.NEEDS_ATTENTION:
        if t == "cancel_request":  # R27: operator menerima ketidakpastian
            child = r.current.child_id
            _finish(r, RunStatus.CANCELLED, now)
            return [Action("cancel_child", child)] if child else []
        return None
    if r.status == RunStatus.AWAITING_APPROVAL:
        if t in ("approve", "reject"):
            r.decision = Decision(action=t, by=ev.by or "-", at=now, comment=ev.comment)
            if t == "approve":
                return _advance(r, r.step_index + 1, now)  # R24
            _fail(r, "rejected_by_reviewer", now, ev.comment)  # R25
            return []
        if t == "cancel_request":
            _finish(r, RunStatus.CANCELLED, now)  # R26
            return []
        return None
    if r.status == RunStatus.CANCELLING:
        if t in CHILD_TERMINAL:
            _finish(r, RunStatus.CANCELLED, now)  # R21
            return []
        if t == "grace_passed" and _due(r.current.cancel_deadline, now):
            return _attention(r, "cancel_unconfirmed", now)  # R22
        if t == "tick":
            return Result("noop", None, (Action("cancel_child", r.current.child_id),))  # R23
        return None
    return _running(r, ev, now, cfg, rng)


def _running(r: Run, ev: Event, now: float, cfg: Config, rng: random.Random) -> list[Action] | Result | None:
    t, c, step = ev.type, r.current, r.pipeline.steps[r.step_index]
    spec = step.repair if c.role == "repair" else step  # child aktif: langkah itu sendiri atau technician-nya
    if t == "cancel_request":
        if c.phase == Phase.BACKOFF:
            _finish(r, RunStatus.CANCELLED, now)  # R20: child terakhir sudah terminal
            return []
        r.status = RunStatus.CANCELLING  # R19
        c.cancel_deadline = now + cfg.cancel_grace_s
        return [Action("cancel_child", c.child_id)]

    if c.phase == Phase.DISPATCHING:
        if t == "dispatch_accepted":  # R2
            c.phase, c.accepted_at, c.deadline = Phase.WAITING, now, now + spec.timeout_s
            return []
        if t == "dispatch_rejected":
            _fail(r, "executor_rejected", now, ev.error)  # R4
            return []
        if t == "input_unavailable":
            _fail(r, "input_unavailable", now, ev.error)  # R30
            return []
        if t == "dispatch_giveup" and _due((c.dispatch_first_at or now) + cfg.dispatch_giveup_s, now):
            return _attention(r, "dispatch_stuck", now)  # R5
        if t == "tick":
            return Result("noop", None, (Action("dispatch", c.child_id),))  # R3: kirim ulang, child_id sama
        return None

    if c.phase in (Phase.WAITING, Phase.STOPPING):
        if t == "child_succeeded":  # R6 / R13 (hasil terlambat tetap sah)
            if ev.output is None:
                raise ValueError("child_succeeded butuh output")
            r.outputs[spec.name] = ev.output
            if c.role == "repair":  # R32: diff baru dari technician → langkah agent diulang dengannya
                return _dispatch(r, "main", c.round, now)
            return _advance(r, r.step_index + 1, now)
        if t == "child_failed":  # R7 / R14
            return _retry_or_fail(r, spec, "executor_failed", now, cfg, rng, ev.error)
        if t == "child_checks_failed":
            if c.role == "main" and isinstance(step, AgentStep) and step.repair and c.round < step.repair.max_rounds:
                # R31: technician memperbaiki. Ringkasan tes merah disimpan sebagai output langkah agent (input
                # technician) agar tetap ada saat technician di-retry; ditimpa hasil hijau nanti.
                r.outputs[step.name] = text_output(ev.error or "")
                return _dispatch(r, "repair", c.round + 1, now)
            _fail(r, "checks_failed", now, ev.error)  # R8 / R15: tanpa technician / putaran habis
            return []
        if c.phase == Phase.WAITING:
            if t == "deadline_passed" and _due(c.deadline, now):  # R9
                c.phase, c.cancel_deadline = Phase.STOPPING, now + cfg.cancel_grace_s
                return [Action("cancel_child", c.child_id)]
            if t == "child_cancelled":
                _fail(r, "child_cancelled_externally", now)  # R10
                return []
            if t == "child_missing":
                return _attention(r, "child_lost", now)  # R11
            return None
        if t == "child_cancelled":  # R12: berhenti terkonfirmasi
            return _retry_or_fail(r, spec, "step_timeout", now, cfg, rng)
        if t == "child_missing" or (t == "grace_passed" and _due(c.cancel_deadline, now)):
            return _attention(r, "cancel_unconfirmed", now)  # R16
        if t == "tick":
            return Result("noop", None, (Action("cancel_child", c.child_id),))  # R17
        return None

    if c.phase == Phase.BACKOFF and t == "backoff_elapsed" and _due(c.not_before, now):  # R18
        return _dispatch(r, c.role, c.round, now, c.attempt + 1)
    return None


def text_output(text: str) -> Output:
    return Output(text=text, size=len(text.encode()), sha256=hashlib.sha256(text.encode()).hexdigest())


# --- helper -------------------------------------------------------------------------------------------------


def _due(at: float | None, now: float) -> bool:
    return at is not None and now >= at


def _advance(r: Run, i: int, now: float) -> list[Action]:
    """STATE_MACHINE §5: lanjut ke langkah `i`."""
    steps = r.pipeline.steps
    if i >= len(steps):
        r.current = Current()
        _finish(r, RunStatus.SUCCEEDED, now)
        return []
    r.step_index, step = i, steps[i]
    if isinstance(step, HumanGate):
        r.status, r.current = RunStatus.AWAITING_APPROVAL, Current()
        return []
    if not _inputs_ready(r, step):
        _fail(r, "input_unavailable", now, "output langkah sumber tidak ada")
        return []
    r.status = RunStatus.RUNNING
    return _dispatch(r, "main", 0, now)


def _dispatch(r: Run, role: str, round_: int, now: float, attempt: int = 1) -> list[Action]:
    """Child baru (fase `dispatching`) untuk langkah aktif: langkah itu sendiri (`main`) atau technician-nya."""
    r.current = Current(role=role, round=round_, attempt=attempt,
                        child_id=child_id(r.run_id, r.step_index, attempt, round_, role),
                        phase=Phase.DISPATCHING, dispatch_first_at=now)
    return [Action("dispatch", r.current.child_id)]


def source_key(r: Run, name: str) -> str | None:
    """Key `outputs` untuk sumber `name`. Nama technician yang belum pernah jalan = diff asal langkah agentnya
    (sehingga `security` merujuk `technician` dan selalu mendapat diff terakhir)."""
    if name in r.outputs:
        return name
    for s in r.pipeline.steps:
        if isinstance(s, AgentStep) and s.repair and s.repair.name == name and s.patch_from:
            return source_key(r, s.patch_from)
    return None


def _inputs_ready(r: Run, step: AiStep | AgentStep) -> bool:
    if isinstance(step, AiStep):
        return all(src == "run" or source_key(r, src) for src in step.input_from)
    return r.input.repo is not None and (step.patch_from is None or source_key(r, step.patch_from) is not None)


def _retry_or_fail(r: Run, step: AiStep | AgentStep | Repair, code: str, now: float, cfg: Config,
                   rng: random.Random, msg: str | None = None) -> list[Action]:
    c = r.current
    if c.attempt <= step.retries:
        d = min(cfg.retry_max_s, cfg.retry_base_s * 2 ** (c.attempt - 1))
        c.phase, c.not_before, c.last_error = Phase.BACKOFF, now + d / 2 + rng.uniform(0, d / 2), msg
        return []
    _fail(r, code, now, msg)
    return []


def _fail(r: Run, code: str, now: float, msg: str | None = None) -> None:
    r.error = RunError(code=code, message=(msg or None) and msg[:1000])
    _finish(r, RunStatus.FAILED, now)


def _attention(r: Run, code: str, now: float) -> list[Action]:
    r.status, r.error = RunStatus.NEEDS_ATTENTION, RunError(code=code)
    return [Action("alert", r.current.child_id)]


def _finish(r: Run, status: RunStatus, now: float) -> None:
    r.status, r.finished_at = status, now


def _record(r: Run, ev: Event, before: str, now: float, cfg: Config) -> None:
    r.updated_at = now
    r.history.append(HistoryEntry(at=now, event=ev.type, from_=before, to=r.label,
                                  child_id=ev.child_id or r.current.child_id, by=ev.by,
                                  detail=(ev.error or ev.comment or None) and (ev.error or ev.comment)[:1000]))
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
