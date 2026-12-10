"""Engine dengan fake KV + fake pelaksana: alur factory, injeksi crash, dua engine, lease, retensi (ACCEPTANCE §3)."""

from __future__ import annotations

import json
import random

import pytest
from conftest import NOW, start
from fakes import FakeExecutor, FakeKV

from ai_orchestrator import adapters as ad
from ai_orchestrator.engine import INLINE_MAX, Engine, lease_codec
from ai_orchestrator.lease import KvLease
from ai_orchestrator.machine import Config, Event
from ai_orchestrator.models import Phase, RunStatus
from ai_orchestrator.store import Conflict, RunStore

CFG = Config()


class Clock:
    def __init__(self, now: float = NOW) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now


class World:
    def __init__(self, steps=None, run_id="r1", data_class="sensitive") -> None:
        self.kv, self.ex, self.clock = FakeKV(), FakeExecutor(), Clock()
        self.store = RunStore(self.kv)
        self.run_id = run_id
        self.steps = steps
        self.data_class = data_class

    def engine(self, **kw) -> Engine:
        return Engine(self.store, {"ai": self.ex, "agent": self.ex}, cfg=CFG, clock=self.clock,
                      rng=random.Random(0), **kw)

    async def create(self) -> None:
        await self.store.create(start(self.steps, self.run_id, data_class=self.data_class).run)

    async def run(self):
        return (await self.store.get(self.run_id))[0]

    def only_active(self) -> str:
        (cid,) = self.ex.active()
        return cid

    def body(self, cid: str) -> dict:
        return self.ex.specs[cid].body


async def ok(w: World, e: Engine, text: str) -> str:
    """Selesaikan child aktif dengan sukses, lalu satu putaran."""
    cid = w.only_active()
    w.ex.finish(cid, ad.Succeeded(text))
    await e.scan()
    return cid


async def to_qa(w: World, e: Engine) -> None:
    await w.create()
    await e.scan()
    await ok(w, e, "rencana")
    await ok(w, e, "DIFF-B")
    assert w.body(w.only_active())["task"] == "test"


# --- alur factory -----------------------------------------------------------------------------------------


async def test_factory_happy_path_until_approve():
    w = World()
    e = w.engine()
    await to_qa(w, e)
    builder = w.body("o-r1-1-1")
    assert builder["kind"] == "heavy"
    assert builder["prompt"] == "## input\nissue #1: tambah tombol\n\n## architect\nrencana"
    assert builder["data_class"] == "sensitive" and builder["params"] == {"max_tokens": 16000}
    qa = w.body("o-r1-2-1")
    assert qa["patch"] == "DIFF-B" and qa["repo"] == "aigabutbut/coffeetip" and qa["schema_version"] == 1
    await ok(w, e, json.dumps({"passed": True, "summary": "12 lulus", "commit": "abc"}))
    sec = w.body("o-r1-3-1")
    assert "## technician\nDIFF-B" in sec["prompt"] and '"12 lulus"' in sec["prompt"]  # fallback ke diff builder
    await ok(w, e, "aman, setujui")
    assert (await w.run()).status == RunStatus.AWAITING_APPROVAL
    res = await w.engine().apply("r1", Event("approve", by="telegram:1", comment="ok"))  # FS-14: engine baru
    assert res.outcome == "applied" and (await w.run()).status == RunStatus.SUCCEEDED


async def test_technician_repairs_then_qa_green():
    w = World()
    e = w.engine()
    await to_qa(w, e)
    w.ex.finish("o-r1-2-1", ad.ChecksFailed("2 tes merah"))
    await e.scan()
    tech = w.body(w.only_active())
    assert tech["job_id"] == "o-r1-2-t1-1" and tech["kind"] == "heavy" and tech["metadata"]["round"] == 1
    assert tech["prompt"] == "## input\nissue #1: tambah tombol\n\n## diff\nDIFF-B\n\n## hasil qa\n2 tes merah"
    await ok(w, e, "DIFF-T1")
    assert w.only_active() == "o-r1-2-q1-1"
    assert w.body("o-r1-2-q1-1")["patch"] == "DIFF-T1"
    await ok(w, e, '{"passed": true}')
    assert "## technician\nDIFF-T1" in w.body(w.only_active())["prompt"]


async def test_technician_rounds_exhausted():
    w = World()
    e = w.engine()
    await to_qa(w, e)
    for n in (1, 2):
        w.ex.finish(w.only_active(), ad.ChecksFailed(f"merah {n}"))
        await e.scan()
        await ok(w, e, f"DIFF-T{n}")
    assert w.body("o-r1-2-t2-1")["prompt"].endswith("## diff\nDIFF-T1\n\n## hasil qa\nmerah 2")
    w.ex.finish(w.only_active(), ad.ChecksFailed("merah 3"))
    await e.scan()
    run = await w.run()
    assert run.status == RunStatus.FAILED and run.error.code == "checks_failed"


async def test_dispatch_rejected_and_transient():
    w = World()
    e = w.engine()
    await w.create()
    w.ex.dispatch_reply = ad.Transient("503")
    await e.scan()
    assert (await w.run()).label == "running/dispatching"
    w.ex.dispatch_reply = ad.Rejected("403 kind cloud")
    await e.scan()
    run = await w.run()
    assert run.status == RunStatus.FAILED and run.error.code == "executor_rejected"


# --- injeksi crash (FS-01..03, 05, 07) ----------------------------------------------------------------------


@pytest.mark.parametrize("point", ["before_post", "after_post"])
async def test_crash_around_post_dispatches_once(point):
    w = World()
    e = w.engine()
    await w.create()
    w.ex.crash = point
    await e.scan()  # crash ditelan per run
    assert (await w.run()).label == "running/dispatching"
    await w.engine().scan()  # proses baru
    assert (await w.run()).label == "running/waiting"
    assert list(w.ex.children) == ["o-r1-0-1"]


async def test_crash_after_result_read_before_cas():
    w = World()
    e = w.engine()
    await w.create()
    await e.scan()
    w.ex.finish("o-r1-0-1", ad.Succeeded("rencana"))

    def boom(op, key):
        w.kv.before_write = None
        raise RuntimeError("crash sebelum CAS")

    w.kv.before_write = boom
    await e.scan()
    assert (await w.run()).step_index == 0
    await w.engine().scan()
    run = await w.run()
    assert run.step_index == 1 and [h.event for h in run.history].count("child_succeeded") == 1
    assert w.ex.posts.count("o-r1-1-1") == 1


async def test_crash_after_cas_before_next_dispatch():
    w = World()
    e = w.engine()
    await w.create()
    await e.scan()
    w.ex.finish("o-r1-0-1", ad.Succeeded("rencana"))
    w.ex.crash = "before_post"  # CAS ke langkah 1 sukses, POST langkah 1 crash
    await e.scan()
    assert (await w.run()).label == "running/dispatching" and "o-r1-1-1" not in w.ex.children
    await w.engine().scan()
    assert (await w.run()).label == "running/waiting" and w.ex.active() == ["o-r1-1-1"]


async def test_cas_conflict_rereads_and_decides_again():
    w = World()
    e = w.engine()
    await w.create()
    bumps = iter([True, True])

    def other_writer(op, key):
        if next(bumps, False):
            w.kv.bump(key)

    w.kv.before_write = other_writer
    await e.scan()
    assert (await w.run()).label == "running/waiting"


async def test_cas_gives_up_after_five():
    w = World()
    await w.create()
    w.kv.before_write = lambda op, key: w.kv.bump(key)
    with pytest.raises(Conflict):
        await w.engine().apply("r1", Event("cancel_request"))


# --- timeout + cancel (FS-08, 09, 10) -----------------------------------------------------------------------


async def qa_waiting(w: World, e: Engine) -> None:
    await to_qa(w, e)
    w.clock.now += 1800 + 1  # lewat deadline qa


async def test_timeout_cancel_confirmed_then_retry():
    w = World()
    e = w.engine()
    await qa_waiting(w, e)
    w.ex.cancel_works = False
    await e.scan()
    run = await w.run()
    assert run.current.phase == Phase.STOPPING and w.ex.cancels == ["o-r1-2-1"]
    await e.scan()  # tick: kirim ulang cancel, attempt 2 belum boleh
    assert w.ex.cancels == ["o-r1-2-1"] * 2 and "o-r1-2-2" not in w.ex.children
    w.ex.cancel_works = True
    await e.scan()  # cancel ke-3 berhasil di fake, status dibaca putaran berikut
    await e.scan()
    run = await w.run()
    assert run.current.phase == Phase.BACKOFF
    w.clock.now = run.current.not_before
    await e.scan()
    assert w.ex.active() == ["o-r1-2-2"]


async def test_cancel_never_confirmed_needs_attention():
    w = World()
    e = w.engine()
    await qa_waiting(w, e)
    w.ex.cancel_works = False
    await e.scan()
    w.clock.now += CFG.cancel_grace_s
    await e.scan()
    run = await w.run()
    assert run.status == RunStatus.NEEDS_ATTENTION and run.error.code == "cancel_unconfirmed"
    assert "o-r1-2-2" not in w.ex.children


async def test_user_cancel_while_waiting():
    w = World()
    e = w.engine()
    await w.create()
    await e.scan()
    await e.apply("r1", Event("cancel_request", by="pemilik"))
    assert (await w.run()).status == RunStatus.CANCELLING and w.ex.cancels == ["o-r1-0-1"]
    await e.scan()  # R21: status child cancelled terbaca
    assert (await w.run()).status == RunStatus.CANCELLED


# --- hasil besar / input hilang (FS-17) -------------------------------------------------------------------


async def test_large_output_stored_as_ref_and_fetched():
    w = World()
    e = w.engine()
    await w.create()
    await e.scan()
    big = "x" * (INLINE_MAX + 1)
    await ok(w, e, big)
    out = (await w.run()).outputs["architect"]
    assert out.text is None and out.ref.child_id == "o-r1-0-1" and out.size == INLINE_MAX + 1
    assert w.body("o-r1-1-1")["prompt"].endswith(big)


@pytest.mark.parametrize("stored", [None, "berubah"])
async def test_ref_missing_or_changed_fails_input_unavailable(stored):
    steps = [{"name": "a", "target": "ai", "kind": "general", "timeout_s": 60},
             {"name": "b", "target": "ai", "kind": "general", "timeout_s": 60, "input_from": ["a"]}]
    w = World(steps)
    e = w.engine()
    await w.create()
    await e.scan()
    w.ex.finish("o-r1-0-1", ad.Succeeded("y" * (INLINE_MAX + 1)))
    if stored is None:
        del w.ex.outputs["o-r1-0-1"]  # hasil dihapus dari stream sebelum langkah b dibangun
    else:
        w.ex.outputs["o-r1-0-1"] = stored  # sha256 tidak cocok
    await e.scan()
    run = await w.run()
    assert run.status == RunStatus.FAILED and run.error.code == "input_unavailable"
    assert "o-r1-1-1" not in w.ex.children


# --- dua engine, lease (FS-12, 13) ----------------------------------------------------------------------


async def test_two_engines_same_kv_never_double_attempt():
    w = World()
    a, b = w.engine(), w.engine()
    await w.create()
    rng = random.Random(7)
    for _ in range(200):
        await rng.choice([a, b]).scan()
        run = await w.run()
        if run.status == RunStatus.AWAITING_APPROVAL:
            break
        act = w.ex.active()
        if act and rng.random() < 0.5:
            spec = w.ex.specs[act[0]]
            red = spec.target == "agent" and rng.random() < 0.5
            w.ex.finish(act[0], ad.ChecksFailed("merah") if red else ad.Succeeded("hasil"))
        if run.status == RunStatus.FAILED:
            break
    run = await w.run()  # invarian "≤ 1 child aktif per langkah" ditegakkan FakeExecutor.dispatch
    assert run.status in (RunStatus.AWAITING_APPROVAL, RunStatus.FAILED)


async def test_lease_one_leader_and_takeover_after_expiry():
    w = World()
    await w.create()
    leader_kv = FakeKV()

    def lease(holder):
        return KvLease(leader_kv, "leader", ttl=15, clock=w.clock, **lease_codec(holder))

    a, b = w.engine(lease=lease("a")), w.engine(lease=lease("b"))
    assert await a.scan() is True and await b.scan() is False
    assert w.ex.active() == ["o-r1-0-1"]
    w.clock.now += 16  # a mati (tidak renew)
    assert await b.scan() is True
    assert await a.scan() is False  # renew gagal (lost), lease b masih hidup


# --- retensi (R28/R29) -------------------------------------------------------------------------------------


async def test_sweep_deletes_old_terminal_only():
    w = World()
    e = w.engine()
    await w.create()
    await e.apply("r1", Event("cancel_request"))  # dispatching → cancelling
    await e.scan()  # tick: DELETE → tombstone cancelled
    await e.scan()
    assert (await w.run()).status == RunStatus.CANCELLED
    w.clock.now += CFG.retention_s - 1
    await e.scan()
    assert await w.run() is not None
    w.clock.now += 2
    await e.scan()
    assert await w.store.get("r1") is None


async def test_sweep_never_deletes_active_run():
    w = World()
    e = w.engine()
    await w.create()
    await e.scan()
    w.clock.now += 10 * CFG.retention_s
    w.ex.cancel_works = False
    await e.scan()
    assert await w.store.get("r1") is not None


# --- fallback cloud (Q5) ---------------------------------------------------------------------------------

FB_STEPS = [{"name": "a", "target": "ai", "kind": "analysis", "timeout_s": 60, "retries": 1,
             "fallback_kind": "cloud-analysis"}]


async def _fail_first(w: World) -> tuple[dict, dict]:
    e = w.engine()
    await w.create()
    await e.scan()
    first = w.body("o-r1-0-1")
    w.ex.finish("o-r1-0-1", ad.Failed("backend down"))
    await e.scan()
    w.clock.now = (await w.run()).current.not_before
    await e.scan()
    return first, w.body("o-r1-0-2")


async def test_fallback_normal_run_escalates_then_retries_on_cloud():
    first, retry = await _fail_first(World(FB_STEPS, data_class="normal"))
    assert first["kind"] == "analysis" and first["routing"] == {"escalate_on_fail": True}
    assert retry["kind"] == "cloud-analysis" and "routing" not in retry
    assert retry["metadata"]["fallback_from"] == "analysis" and retry["data_class"] == "normal"


async def test_fallback_ignored_for_sensitive_run():
    first, retry = await _fail_first(World(FB_STEPS))
    assert "routing" not in first and "routing" not in retry
    assert retry["kind"] == "analysis" and retry["data_class"] == "sensitive"
