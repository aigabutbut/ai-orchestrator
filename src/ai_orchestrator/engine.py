"""Engine: putaran pemindai leader: lease → semua run → observasi child tiap node → decide → CAS → aksi.

Pola rekonsiliasi level-based (Kubernetes controller). Aksi hanya dijalankan setelah CAS sukses (atau dari `noop`
yang idempoten: kirim ulang child_id sama). Kebenaran = CAS per run + `child_id` deterministik; lease hanya mencegah
kerja ganda. Pelaksana = gateway ai-queue-worker (job LLM per node agent / kondisi ai).
"""

from __future__ import annotations

import hashlib
import json
import logging
import random
import time
from collections.abc import Callable

from . import adapters as ad
from . import metrics
from .blobs import Blobs
from .lease import KvLease, LeaseConflict
from .machine import Config, Event, Result, decide, text_output
from .models import TERMINAL, Output, OutputRef, Phase, Run, RunStatus, child_id
from .store import Conflict, Stores

log = logging.getLogger(__name__)

CAS_ATTEMPTS = 5
INLINE_MAX = 32 * 1024  # output > 32 KB disimpan sebagai referensi ke child
RESUME_MAX_BYTES = 240_000  # MAX_PAYLOAD_BYTES gateway 256 KB; lebih dari ini langkah diulang dari awal
JUDGE = "Jawab hanya dengan satu kata: YA atau TIDAK."


class Unavailable(Exception):
    """Input belum bisa dibangun sekarang (gateway Transient); coba putaran berikut."""


class Engine:
    def __init__(self, stores: Stores, executor: ad.Executor, *, lease: KvLease | None = None,
                 cfg: Config | None = None, clock: Callable[[], float] = time.time,
                 rng: random.Random | None = None, blobs: Blobs | None = None) -> None:
        self.stores = stores
        self.blobs = blobs
        self.store = stores.runs
        self.executor = executor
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
        """Satu run: amati child setiap node lalu `tick`. Event per node membawa child_id, jadi event basi aman."""
        got = await self.store.get(run_id)
        if got is None:
            return None
        run = got[0]
        if run.status in TERMINAL:
            await self.apply(run_id, Event("sweep"))
            return run
        if run.status == RunStatus.NEEDS_ATTENTION:
            return run  # digerakkan API (cancel)
        # saat cancelling, child yang masih dispatching juga diamati: DELETE gateway menulis tombstone `cancelled`
        # yang hanya terlihat lewat status (tanpa ini run menunggu sampai cancel_unconfirmed)
        watch = (Phase.WAITING, Phase.STOPPING) + ((Phase.DISPATCHING,) if run.status == RunStatus.CANCELLING else ())
        for nid, st in run.nodes.items():
            if st.status == "running" and st.phase in watch:
                ev = await self._status(nid, st.child_id)
                if ev is not None:
                    await self.apply(run_id, ev)
        await self.apply(run_id, Event("tick"))
        return run

    async def _status(self, nid: str, cid: str) -> Event | None:
        st = await self.executor.status(cid)
        if isinstance(st, ad.Transient):
            metrics.EXECUTOR_ERRORS.labels("ai", "transient").inc()
        match st:
            case ad.Succeeded(text, worker):
                out = self._output(cid, text)
                if out.ref is not None and self.blobs is not None:
                    try:
                        await self.blobs.put(cid, text, out.sha256)
                    except Exception as exc:  # Postgres mati: tunda event, putaran berikut coba lagi
                        log.warning("simpan output besar gagal", extra={"child_id": cid, "error": repr(exc)})
                        return None
                return Event("child_succeeded", nid, cid, output=out, by=worker)
            case ad.ChecksFailed(summary):
                return Event("child_failed", nid, cid, error=summary)
            case ad.Failed(error):
                return Event("child_failed", nid, cid, error=error)
            case ad.Cancelled():
                return Event("child_cancelled", nid, cid)
            case ad.Missing():
                return Event("child_missing", nid, cid)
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
                ev = await self._dispatch(run, act.node)
                if ev is not None:
                    await self.apply(run.run_id, ev)
            elif act.type == "evaluate":
                ev = await self._evaluate(run, act.node)
                if ev is not None:
                    await self.apply(run.run_id, ev)
            elif act.type == "cancel_child" and act.child_id:
                await self.executor.cancel(act.child_id, f"orchestrator run {run.run_id}")
            elif act.type == "alert":
                log.warning("run butuh perhatian", extra={"run_id": run.run_id, "node": act.node,
                                                          "error": run.error and run.error.code})

    async def _dispatch(self, run: Run, nid: str) -> Event | None:
        st = run.nodes[nid]
        if st.phase != Phase.DISPATCHING:
            return None
        try:
            spec = await self.child_spec(run, nid)
        except Unavailable:
            return None
        except LookupError as exc:  # output sumber hilang / sha256 tidak cocok
            return Event("input_unavailable", nid, st.child_id, error=str(exc))
        match await self.executor.dispatch(spec):
            case ad.Accepted():
                return Event("dispatch_accepted", nid, st.child_id)
            case ad.Rejected(error):
                metrics.EXECUTOR_ERRORS.labels("ai", "rejected").inc()
                return Event("dispatch_rejected", nid, st.child_id, error=error)
        metrics.EXECUTOR_ERRORS.labels("ai", "transient").inc()
        return None  # Transient: tick berikut kirim ulang

    async def _evaluate(self, run: Run, nid: str) -> Event | None:
        """Kondisi `contains`: cabang ya bila teks input memuat salah satu kata kunci (tanpa beda huruf besar)."""
        if run.nodes[nid].phase != Phase.EVALUATING:
            return None
        try:
            text = (await self.text(run, nid)).casefold()
        except Unavailable:
            return None
        except LookupError:
            text = ""
        node = run.flow.flow.node(nid)
        hit = any(k.casefold() in text for k in node.keywords)
        return Event("evaluated", nid, branch="yes" if hit else "no")

    def _output(self, cid: str, text: str) -> Output:
        if len(text.encode()) <= INLINE_MAX:
            return text_output(text)
        return Output(ref=OutputRef(child_id=cid), size=len(text.encode()),
                      sha256=hashlib.sha256(text.encode()).hexdigest())

    # --- body child (gateway ai-queue-worker /v1/jobs, schema 3) ---------------------------------------------

    async def child_spec(self, run: Run, nid: str) -> ad.ChildSpec:
        st, node = run.nodes[nid], run.flow.flow.node(nid)
        profile = run.flow.agents[node.agent_id]
        blocks = [f"## {self.title(run, s)}\n{await self.text(run, s)}" for s in st.sources]
        system = profile.system_prompt
        if node.type == "condition":
            blocks.append(f"## Pertanyaan\n{node.question}\n\n{JUDGE}")
            system = f"{system}\n\n{JUDGE}".strip()
        elif node.task.strip():
            blocks.append(f"## Tugas\n{node.task}")
        kind, model, backups = profile.kind, profile.model, run.backups(nid)
        if st.attempt > 1 and backups:
            backup = backups[min(st.attempt - 2, len(backups) - 1)]  # cadangan ke-1, ke-2, …; habis = yang terakhir
            kind, model = backup.kind, backup.model
        body = {"schema_version": 3, "job_id": st.child_id, "kind": kind, "prompt": "\n\n".join(blocks),
                "data_class": "normal" if run.cloud_ok else run.data_class,  # gateway menolak cloud untuk sensitive
                "metadata": {"orchestrator_run": run.run_id, "step": nid, "agent": profile.agent_id,
                             "attempt": st.attempt}}
        if backups and st.attempt > 1:
            body["metadata"]["fallback_from"] = profile.kind
        elif backups and run.cloud_ok and (not profile.fallbacks or (
                backups[0].kind.startswith("cloud") and not backups[0].model)):
            # jawaban terpotong -> worker oper ke cloud. Worker memakai model bawaannya, jadi hanya bila
            # cadangan pertama pemilik memang bawaan antrean.
            body["routing"] = {"escalate_on_fail": True}
        if model and kind.startswith("cloud"):  # rute lokal: nama lain membuat llama.cpp ganti model
            body["model"] = model
        if system:
            body["system_prompt"] = system
        if profile.params is not None:
            body["params"] = profile.params.model_dump(exclude_none=True)
        if st.attempt > 1 and node.type != "condition":  # jawaban ya/tidak terlalu pendek untuk diteruskan
            partial = await self._partial(run, nid)
            if partial and len(json.dumps(body, ensure_ascii=False).encode()) + len(
                    partial.encode()) < RESUME_MAX_BYTES:
                body["resume_text"] = partial
        return ad.ChildSpec("ai", st.child_id, body)

    async def _partial(self, run: Run, nid: str) -> str | None:
        """Jawaban setengah jadi dari percobaan sebelumnya (yang ditolak gateway tidak punya, jadi mundur terus)."""
        for n in range(run.nodes[nid].attempt - 1, 0, -1):
            got = await self.executor.fetch_partial(child_id(run.run_id, nid, n))
            if isinstance(got, ad.Transient):
                raise Unavailable(got.error)
            if got:
                return got
        return None

    @staticmethod
    def title(run: Run, nid: str) -> str:
        node = run.flow.flow.node(nid)
        if node.label:
            return node.label
        if node.type == "input":
            return "Input"
        if getattr(node, "agent_id", None) in run.flow.agents:
            return run.flow.agents[node.agent_id].name
        return nid

    async def text(self, run: Run, nid: str) -> str:
        """Teks output node: hasil child, input run, atau gabungan sumbernya (node terusan)."""
        st, node = run.nodes[nid], run.flow.flow.node(nid)
        if node.type == "input":
            return run.input.text
        out = st.output
        if out is None:
            if len(st.sources) == 1:
                return await self.text(run, st.sources[0])
            return "\n\n".join([f"## {self.title(run, s)}\n{await self.text(run, s)}" for s in st.sources])
        if out.text is not None:
            return out.text
        got = None
        if self.blobs is not None:
            try:
                got = await self.blobs.get(out.ref.child_id)
            except Exception as exc:
                raise Unavailable(f"postgres: {exc!r}") from exc
        if got is None:  # run lama / tanpa Postgres: ambil dari hasil child di gateway
            got = await self.executor.fetch_output(out.ref.child_id)
        if isinstance(got, ad.Transient):
            raise Unavailable(got.error)
        if isinstance(got, ad.Missing) or hashlib.sha256(got.encode()).hexdigest() != out.sha256:
            raise LookupError(f"output {nid!r} ({out.ref.child_id}) hilang atau berubah")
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
