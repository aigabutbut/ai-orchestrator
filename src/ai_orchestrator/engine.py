"""Engine: putaran pemindai leader (TECHNICAL_DESIGN §2): lease → semua run → observasi → decide → CAS → aksi.

Pola rekonsiliasi level-based (Kubernetes controller): setiap putaran membandingkan state tersimpan dengan status
pelaksana. Aksi hanya dijalankan setelah CAS sukses (atau dari `noop` yang idempoten: kirim ulang child_id sama).
Kebenaran = CAS per run + `child_id` deterministik (D8); lease hanya mencegah kerja ganda.
"""

from __future__ import annotations

import hashlib
import json
import logging
import random
import time
from collections.abc import Callable, Mapping

from . import adapters as ad
from . import metrics
from .lease import KvLease, LeaseConflict
from .machine import CHILD_TERMINAL, Config, Event, Result, decide, source_key, text_output
from .models import TERMINAL, AgentStep, AiStep, Output, OutputRef, Phase, Run, RunStatus
from .store import Conflict, RunStore

log = logging.getLogger(__name__)

CAS_ATTEMPTS = 5  # pola `request_cancel` ai-queue-worker
INLINE_MAX = 32 * 1024  # output > 32 KB disimpan sebagai referensi ke child (CONTRACTS §3)


class Unavailable(Exception):
    """Input belum bisa dibangun sekarang (gateway Transient); coba putaran berikut."""


class Engine:
    def __init__(self, store: RunStore, executors: Mapping[str, ad.Executor], *, lease: KvLease | None = None,
                 cfg: Config | None = None, clock: Callable[[], float] = time.time,
                 rng: random.Random | None = None) -> None:
        self.store = store
        self.executors = executors
        self.lease = lease
        self.cfg = cfg or Config()
        self.clock = clock
        self.rng = rng or random.Random()

    # --- putaran ------------------------------------------------------------------------------------------

    async def scan(self) -> bool:
        """Satu putaran pemindai. False = bukan leader (tidak menyentuh run apa pun)."""
        if not await self._lead():
            metrics.LEADER.set(0)
            return False
        seen = []
        for run_id in await self.store.keys():
            try:
                run = await self.reconcile(run_id)
                if run is not None:
                    seen.append(run)
            except Exception:  # satu run rusak tidak menghentikan run lain
                log.exception("reconcile gagal", extra={"run_id": run_id})
        metrics.snapshot(seen, self.clock(), True, self.cfg.cancel_grace_s)
        return True

    @property
    def is_leader(self) -> bool:
        return self.lease is None or (self.lease.revision is not None and not self.lease.lost)

    async def _lead(self) -> bool:
        if self.lease is None:
            return True
        if self.lease.revision is not None and await self.lease.renew():
            return True
        try:
            await self.lease.acquire()
            return True
        except LeaseConflict:
            return False

    async def reconcile(self, run_id: str) -> Run | None:
        """Satu run: observasi → apply. Mengembalikan state yang dibaca di awal (untuk metrik)."""
        got = await self.store.get(run_id)
        if got is None:
            return None
        for ev in await self._observe(got[0]):
            if (await self.apply(run_id, ev)).outcome == "applied":
                break  # state berubah: observasi sisanya basi, putaran berikut mengamati ulang
        return got[0]

    async def _observe(self, run: Run) -> list[Event]:
        if run.status in TERMINAL:
            return [Event("sweep")]
        c = run.current
        if run.status == RunStatus.CANCELLING:
            st = await self._status(run)
            return [*([st] if st and st.type in CHILD_TERMINAL else []), Event("grace_passed"), Event("tick")]
        if run.status != RunStatus.RUNNING:
            return []  # awaiting_approval / needs_attention: digerakkan API
        if c.phase == Phase.DISPATCHING:
            return [Event("dispatch_giveup"), Event("tick")]
        if c.phase == Phase.BACKOFF:
            return [Event("backoff_elapsed")]
        st = await self._status(run)
        if c.phase == Phase.WAITING:
            return [*([st] if st else []), Event("deadline_passed")]
        return [*([st] if st else []), Event("grace_passed"), Event("tick")]  # stopping

    async def _status(self, run: Run) -> Event | None:
        cid = run.current.child_id
        st = await self._executor(run).status(cid)
        if isinstance(st, ad.Transient):
            metrics.EXECUTOR_ERRORS.labels(self._target(run), "transient").inc()
        match st:
            case ad.Succeeded(text):
                return Event("child_succeeded", cid, output=self._output(run, text))
            case ad.ChecksFailed(summary):
                return Event("child_checks_failed", cid, error=summary)
            case ad.Failed(error):
                return Event("child_failed", cid, error=error)
            case ad.Cancelled():
                return Event("child_cancelled", cid)
            case ad.Missing():
                return Event("child_missing", cid)
        return None  # Pending / Transient: tunggu

    # --- tulis + aksi ---------------------------------------------------------------------------------------

    async def apply(self, run_id: str, ev: Event) -> Result:
        """decide + CAS (baca ulang dan putuskan lagi saat konflik, maks 5x), lalu aksi. Dipakai juga oleh API."""
        for _ in range(CAS_ATTEMPTS):
            got = await self.store.get(run_id)
            if got is None:
                return Result("noop")
            run, rev = got
            res = decide(run, ev, self.clock(), self.cfg, self.rng)
            if res.outcome == "applied":
                try:
                    if res.run is None:
                        await self.store.delete(run_id, rev)
                    else:
                        await self.store.update(res.run, rev)
                except Conflict:
                    metrics.CAS_CONFLICTS.inc()
                    continue
                metrics.transition(run, res.run, self.clock())
            await self._execute(res.run or run, res)
            return res
        raise Conflict(run_id)

    async def _execute(self, run: Run, res: Result) -> None:
        for act in res.actions:
            if act.type == "dispatch":
                ev = await self._dispatch(run)
                if ev is not None:
                    await self.apply(run.run_id, ev)
            elif act.type == "cancel_child" and act.child_id:
                await self._executor(run).cancel(act.child_id, f"orchestrator run {run.run_id}")
            elif act.type == "alert":
                log.warning("run butuh perhatian", extra={"run_id": run.run_id, "error": run.error and run.error.code})

    async def _dispatch(self, run: Run) -> Event | None:
        cid = run.current.child_id
        try:
            spec = await self.child_spec(run)
        except Unavailable:
            return None
        except LookupError as exc:  # output sumber hilang / sha256 tidak cocok (R30)
            return Event("input_unavailable", cid, error=str(exc))
        match await self._executor(run).dispatch(spec):
            case ad.Accepted():
                return Event("dispatch_accepted", cid)
            case ad.Rejected(error):
                metrics.EXECUTOR_ERRORS.labels(spec.target, "rejected").inc()
                return Event("dispatch_rejected", cid, error=error)
        metrics.EXECUTOR_ERRORS.labels(spec.target, "transient").inc()
        return None  # Transient: R3, tick berikut kirim ulang

    @staticmethod
    def _target(run: Run) -> str:
        return "ai" if run.current.role == "repair" else run.pipeline.steps[run.step_index].target

    def _executor(self, run: Run) -> ad.Executor:
        return self.executors[self._target(run)]

    def _output(self, run: Run, text: str) -> Output:
        if len(text.encode()) <= INLINE_MAX:
            return text_output(text)
        return Output(ref=OutputRef(target=self._target(run), child_id=run.current.child_id), size=len(text.encode()),
                      sha256=hashlib.sha256(text.encode()).hexdigest())

    # --- body child (CONTRACTS §5) --------------------------------------------------------------------------

    async def child_spec(self, run: Run) -> ad.ChildSpec:
        step, c = run.pipeline.steps[run.step_index], run.current
        meta = {"orchestrator_run": run.run_id, "step": step.name, "attempt": c.attempt}
        if c.role == "repair":
            rep = step.repair
            prompt = await self._blocks(run, [("input", "run"), ("diff", rep.name), (f"hasil {step.name}", step.name)])
            return ad.ChildSpec("ai", c.child_id, self._ai_body(run, rep, prompt, {**meta, "round": c.round}))
        if isinstance(step, AiStep):
            prompt = await self._blocks(run, [("input" if s == "run" else s, s) for s in step.input_from])
            return ad.ChildSpec("ai", c.child_id, self._ai_body(run, step, prompt, meta))
        assert isinstance(step, AgentStep)
        patch_src = step.repair.name if step.repair else step.patch_from
        return ad.ChildSpec("agent", c.child_id, {
            "schema_version": 1, "job_id": c.child_id, "repo": run.input.repo, "ref": run.input.ref or "main",
            "task": step.task, "patch": await self._text(run, patch_src) if patch_src else None,
            "metadata": {**meta, "round": c.round}})

    @staticmethod
    def _ai_body(run: Run, spec, prompt: str, meta: dict) -> dict:
        body = {"schema_version": 3, "job_id": run.current.child_id, "kind": spec.kind, "prompt": prompt,
                "data_class": run.data_class, "metadata": meta}
        if spec.fallback_kind and run.data_class == "normal":  # run sensitive tidak pernah ke cloud
            if run.current.attempt > 1:
                body["kind"] = spec.fallback_kind  # retry (lokal gagal/timeout) -> rute cloud
                meta["fallback_from"] = spec.kind
            else:
                body["routing"] = {"escalate_on_fail": True}  # jawaban terpotong -> worker oper ke cloud
        if spec.system_prompt is not None:
            body["system_prompt"] = spec.system_prompt
        if spec.params is not None:
            body["params"] = spec.params.model_dump(exclude_none=True)
        return body

    async def _blocks(self, run: Run, parts: list[tuple[str, str]]) -> str:
        return "\n\n".join([f"## {title}\n{await self._text(run, src)}" for title, src in parts])

    async def _text(self, run: Run, src: str) -> str:
        if src == "run":
            return run.input.text
        key = source_key(run, src)
        if key is None:
            raise LookupError(f"output {src!r} tidak ada")
        out = run.outputs[key]
        if out.text is not None:
            return out.text
        got = await self.executors[out.ref.target].fetch_output(out.ref.child_id)
        if isinstance(got, ad.Transient):
            raise Unavailable(got.error)
        if isinstance(got, ad.Missing) or hashlib.sha256(got.encode()).hexdigest() != out.sha256:
            raise LookupError(f"output {src!r} ({out.ref.child_id}) hilang atau berubah")
        return got


def lease_codec(holder: str) -> dict:
    """Argumen `make_value`/`read_expiry` untuk KvLease leader (nilai JSON `{holder, lease_until}`)."""

    def make_value(until: float) -> bytes:
        return json.dumps({"holder": holder, "lease_until": until}).encode()

    def read_expiry(raw: bytes) -> float | None:
        try:
            return float(json.loads(raw)["lease_until"])
        except (ValueError, KeyError, TypeError):
            return None

    return {"make_value": make_value, "read_expiry": read_expiry}
