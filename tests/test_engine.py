"""Engine v2 dengan fake KV + fake pelaksana: alur graf, body job, injeksi crash, dua engine, lease, retensi."""

from __future__ import annotations

import random

import pytest
from conftest import AGENTS, BRANCH, NOW, PARALLEL, e, n, start
from fakes import FakeExecutor, FakeKV

from ai_orchestrator import adapters as ad
from ai_orchestrator.engine import INLINE_MAX, JUDGE, Engine, lease_codec
from ai_orchestrator.lease import KvLease
from ai_orchestrator.machine import Config, Event
from ai_orchestrator.models import AiParams, Backup, Phase, RunStatus
from ai_orchestrator.store import Conflict, Stores

CFG = Config()


class Clock:
    def __init__(self, now: float = NOW) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now


class World:
    def __init__(self, graph=None, run_id="r1", data_class="sensitive", text="topik: kopi") -> None:
        self.kv, self.ex, self.clock = FakeKV(), FakeExecutor(), Clock()
        self.stores = Stores(self.kv)
        self.store = self.stores.runs
        self.run_id, self.graph, self.data_class, self.text = run_id, graph, data_class, text

    def engine(self, **kw) -> Engine:
        return Engine(self.stores, self.ex, cfg=CFG, clock=self.clock, rng=random.Random(0), **kw)

    async def create(self) -> None:
        await self.store.create(start(self.graph, self.run_id, text=self.text, data_class=self.data_class).run)

    async def run(self):
        got = await self.store.get(self.run_id)
        return got and got[0]

    def body(self, cid: str) -> dict:
        return self.ex.specs[cid].body


async def finish(w: World, e: Engine, cid: str, text: str = "ok") -> None:
    w.ex.finish(cid, ad.Succeeded(text))
    await e.scan()


async def test_linear_flow_end_to_end_and_prompt_blocks():
    w = World()
    e = w.engine()
    await w.create()
    await e.scan()
    body = w.body("o-r1-riset-1")
    assert body["kind"] == "analysis" and body["system_prompt"] == "ROLE:riset" and body["schema_version"] == 3
    assert body["prompt"] == "## Input\ntopik: kopi\n\n## Tugas\ncari fakta"
    assert body["metadata"] == {"orchestrator_run": "r1", "step": "riset", "agent": "riset", "attempt": 1}
    assert (await w.run()).nodes["riset"].phase == Phase.WAITING
    await finish(w, e, "o-r1-riset-1", "fakta kopi")
    assert w.body("o-r1-tulis-1")["prompt"] == "## Periset\nfakta kopi"
    await finish(w, e, "o-r1-tulis-1", "artikel")
    run = await w.run()
    assert run.status == RunStatus.SUCCEEDED
    assert await e.text(run, "out") == "artikel"


async def test_parallel_children_dispatched_together_and_joined():
    w = World(PARALLEL)
    e = w.engine()
    await w.create()
    await e.scan()
    assert sorted(w.ex.active()) == ["o-r1-a-1", "o-r1-b-1"]
    await finish(w, e, "o-r1-b-1", "B")
    await finish(w, e, "o-r1-a-1", "A")
    assert w.body("o-r1-gabung-1")["prompt"] == "## Periset\nA\n\n## Juri\nB"


async def test_condition_contains_evaluated_by_engine():
    for text, expect in (("tolong URGENT", RunStatus.AWAITING_APPROVAL), ("santai saja", RunStatus.RUNNING)):
        w = World(BRANCH, text=text)
        e = w.engine()
        await w.create()
        await e.scan()
        run = await w.run()
        assert run.status == expect, text
        assert (w.ex.active() == ["o-r1-tulis-1"]) == (expect == RunStatus.RUNNING)


async def test_condition_ai_body_asks_yes_no():
    g = {"nodes": [n("in", "input"), n("cek", "condition", mode="ai", question="Perlu revisi?", agent_id="juri"),
                   n("out", "output")],
         "edges": [e("in", "cek"), e("cek", "out", "yes")]}
    w = World(g)
    eng = w.engine()
    await w.create()
    await eng.scan()
    body = w.body("o-r1-cek-1")
    assert body["prompt"].endswith(f"## Pertanyaan\nPerlu revisi?\n\n{JUDGE}") and JUDGE in body["system_prompt"]
    await finish(w, eng, "o-r1-cek-1", "Ya")
    assert (await w.run()).status == RunStatus.SUCCEEDED


async def test_dispatch_rejected_and_transient():
    w = World()
    e = w.engine()
    await w.create()
    w.ex.dispatch_reply = ad.Transient("503")
    await e.scan()
    assert (await w.run()).nodes["riset"].phase == Phase.DISPATCHING
    w.ex.dispatch_reply = ad.Rejected("403 kind cloud")
    await e.scan()
    run = await w.run()
    assert run.status == RunStatus.FAILED and run.error.code == "executor_rejected"


@pytest.mark.parametrize("point", ["before_post", "after_post"])
async def test_crash_around_post_dispatches_once(point):
    w = World()
    e = w.engine()
    await w.create()
    w.ex.crash = point
    await e.scan()  # crash ditelan per run
    assert (await w.run()).nodes["riset"].phase == Phase.DISPATCHING
    await w.engine().scan()  # proses baru
    assert (await w.run()).nodes["riset"].phase == Phase.WAITING
    assert list(w.ex.children) == ["o-r1-riset-1"]


async def test_crash_after_result_read_before_cas():
    w = World()
    e = w.engine()
    await w.create()
    await e.scan()
    w.ex.finish("o-r1-riset-1", ad.Succeeded("fakta"))

    def boom(op, key):
        w.kv.before_write = None
        raise RuntimeError("crash sebelum CAS")

    w.kv.before_write = boom
    await e.scan()
    assert (await w.run()).nodes["riset"].status == "running"
    await w.engine().scan()
    run = await w.run()
    assert run.nodes["riset"].status == "done" and [h.event for h in run.history].count("child_succeeded") == 1
    assert w.ex.posts.count("o-r1-tulis-1") == 1


async def test_cas_conflict_rereads_and_gives_up_after_five():
    w = World()
    e = w.engine()
    await w.create()
    bumps = iter([True, True])
    w.kv.before_write = lambda op, key: next(bumps, False) and w.kv.bump(key)
    await e.scan()
    assert (await w.run()).nodes["riset"].phase == Phase.WAITING
    w.kv.before_write = lambda op, key: w.kv.bump(key)
    with pytest.raises(Conflict):
        await w.engine().apply("r1", Event("cancel_request"))


async def test_timeout_cancel_confirmed_then_retry():
    w = World()
    e = w.engine()
    await w.create()
    await e.scan()
    w.clock.now += 900 + 1
    await e.scan()  # deadline → stopping + DELETE (fake: langsung cancelled)
    await e.scan()  # cancelled terkonfirmasi → backoff
    assert (await w.run()).nodes["riset"].phase == Phase.BACKOFF
    w.clock.now = (await w.run()).nodes["riset"].not_before
    await e.scan()
    assert w.ex.active() == ["o-r1-riset-2"]


async def test_cancel_never_confirmed_needs_attention():
    w = World()
    e = w.engine()
    await w.create()
    await e.scan()
    w.ex.cancel_works = False
    await e.apply("r1", Event("cancel_request"))
    w.clock.now += CFG.cancel_grace_s
    await e.scan()
    run = await w.run()
    assert run.status == RunStatus.NEEDS_ATTENTION and run.error.code == "cancel_unconfirmed"


async def test_cancel_while_dispatching_confirmed_by_tombstone():
    """E-4: gateway mati → child tertahan dispatching; cancel → DELETE menulis tombstone → run `cancelled`."""
    w = World()
    e = w.engine()
    await w.create()
    w.ex.dispatch_reply = ad.Transient("gateway mati")
    await e.scan()
    (node,) = [st for st in (await w.run()).nodes.values() if st.phase == Phase.DISPATCHING]
    await e.apply("r1", Event("cancel_request"))
    assert (await w.run()).status == RunStatus.CANCELLING
    w.ex.dispatch_reply = None  # gateway hidup lagi
    await e.scan()
    run = await w.run()
    assert run.status == RunStatus.CANCELLED, (run.status, run.error)
    assert node.child_id in w.ex.cancels and w.ex.posts == []


class DictBlobs:
    def __init__(self) -> None:
        self.data: dict[str, str] = {}
        self.down = False

    async def put(self, key: str, text: str, sha256: str) -> None:
        if self.down:
            raise ConnectionError("pg mati")
        self.data.setdefault(key, text)

    async def get(self, key: str) -> str | None:
        if self.down:
            raise ConnectionError("pg mati")
        return self.data.get(key)


async def test_large_output_in_postgres_survives_gateway_loss():
    """Output > INLINE_MAX masuk blob store; Postgres mati saat selesai = event ditunda (tidak hilang);
    dibaca dari blob store walau hasil child di gateway sudah kedaluwarsa."""
    w = World()
    blobs = DictBlobs()
    e = w.engine(blobs=blobs)
    await w.create()
    await e.scan()
    (cid,) = w.ex.active()
    big = "x" * (INLINE_MAX + 10)
    w.ex.finish(cid, ad.Succeeded(big))
    blobs.down = True
    await e.scan()
    run = await w.run()
    node = next(n for n, st in run.nodes.items() if st.child_id == cid)
    assert run.nodes[node].status == "running" and not blobs.data  # ditunda, bukan gagal
    blobs.down = False
    await e.scan()
    run = await w.run()
    assert run.nodes[node].output.ref is not None and blobs.data[cid] == big
    w.ex.children.pop(cid)  # gateway sudah lupa hasilnya
    assert await e.text(run, node) == big


async def test_large_output_stored_as_ref_and_fetched():
    w = World()
    e = w.engine()
    await w.create()
    await e.scan()
    big = "x" * (INLINE_MAX + 1)
    await finish(w, e, "o-r1-riset-1", big)
    out = (await w.run()).nodes["riset"].output
    assert out.text is None and out.ref.child_id == "o-r1-riset-1" and out.size == INLINE_MAX + 1
    assert w.body("o-r1-tulis-1")["prompt"].endswith(big)


@pytest.mark.parametrize("stored", [None, "berubah"])
async def test_ref_missing_or_changed_fails_input_unavailable(stored):
    w = World()
    e = w.engine()
    await w.create()
    await e.scan()
    w.ex.finish("o-r1-riset-1", ad.Succeeded("y" * (INLINE_MAX + 1)))
    if stored is None:
        del w.ex.outputs["o-r1-riset-1"]
    else:
        w.ex.outputs["o-r1-riset-1"] = stored
    await e.scan()
    run = await w.run()
    assert run.status == RunStatus.FAILED and run.error.code == "input_unavailable"
    assert "o-r1-tulis-1" not in w.ex.children


async def test_two_engines_same_kv_never_double_attempt():
    w = World(PARALLEL)
    a, b = w.engine(), w.engine()
    await w.create()
    rng = random.Random(7)
    for _ in range(300):
        await rng.choice([a, b]).scan()
        run = await w.run()
        if run.status in (RunStatus.SUCCEEDED, RunStatus.FAILED):
            break
        for cid in w.ex.active():
            if rng.random() < 0.5:
                w.ex.finish(cid, ad.Failed("x") if rng.random() < 0.2 else ad.Succeeded("hasil"))
    assert (await w.run()).status in (RunStatus.SUCCEEDED, RunStatus.FAILED)  # invarian dijaga FakeExecutor


async def test_lease_one_leader_and_takeover_after_expiry():
    w = World()
    await w.create()
    leader_kv = FakeKV()

    def lease(holder):
        return KvLease(leader_kv, "leader", ttl=15, clock=w.clock, **lease_codec(holder))

    a, b = w.engine(lease=lease("a")), w.engine(lease=lease("b"))
    assert await a.scan() is True and await b.scan() is False
    assert w.ex.active() == ["o-r1-riset-1"]
    w.clock.now += 16
    assert await b.scan() is True
    assert await a.scan() is False


async def test_sweep_deletes_old_terminal_only():
    w = World()
    e = w.engine()
    await w.create()
    await e.scan()
    await e.apply("r1", Event("cancel_request"))
    await e.scan()
    assert (await w.run()).status == RunStatus.CANCELLED
    w.clock.now += CFG.retention_s + 1
    await e.scan()
    assert await w.run() is None


FB = {"nodes": [n("in", "input"), n("a", "agent", agent_id="penulis"), n("out", "output")],
      "edges": [e("in", "a"), e("a", "out")]}


async def _fail_first(w: World) -> tuple[dict, dict]:
    eng = w.engine()
    await w.create()
    await eng.scan()
    first = w.body("o-r1-a-1")
    w.ex.finish("o-r1-a-1", ad.Failed("backend down"))
    await eng.scan()
    w.clock.now = (await w.run()).nodes["a"].not_before
    await eng.scan()
    return first, w.body("o-r1-a-2")


async def test_fallback_normal_run_escalates_then_retries_on_cloud():
    first, retry = await _fail_first(World(FB, data_class="normal"))
    assert first["kind"] == "general" and first["routing"] == {"escalate_on_fail": True}
    assert retry["kind"] == "cloud-analysis" and "routing" not in retry
    assert retry["metadata"]["fallback_from"] == "general" and retry["data_class"] == "normal"


async def test_fallback_ignored_for_sensitive_run():
    first, retry = await _fail_first(World(FB))
    assert "routing" not in first and "routing" not in retry
    assert retry["kind"] == "general" and retry["data_class"] == "sensitive"


async def test_allow_cloud_lets_sensitive_run_use_cloud_but_keeps_its_class():
    w = World({**FB, "allow_cloud": True})
    first, retry = await _fail_first(w)
    assert first["routing"] == {"escalate_on_fail": True} and retry["kind"] == "cloud-analysis"
    assert first["data_class"] == retry["data_class"] == "normal" and (await w.run()).data_class == "sensitive"


async def test_model_is_sent_to_cloud_routes_only(monkeypatch):
    monkeypatch.setitem(AGENTS, "penulis", AGENTS["penulis"].model_copy(update={"model": "openrouter/x:free"}))
    first, retry = await _fail_first(World(FB, data_class="normal"))
    assert "model" not in first and retry["model"] == "openrouter/x:free"


async def _all_fail(w: World) -> list[dict]:
    """Gagalkan setiap percobaan; kembalikan isi job per percobaan."""
    eng = w.engine()
    await w.create()
    bodies = []
    while (await w.run()).status not in (RunStatus.FAILED, RunStatus.SUCCEEDED):
        await eng.scan()
        cid = (await w.run()).nodes["a"].child_id
        bodies.append(w.body(cid))
        w.ex.finish(cid, ad.Failed("backend down"))
        await eng.scan()
        w.clock.now = (await w.run()).nodes["a"].not_before or w.clock.now
        assert len(bodies) < 9
    return bodies


ORDERED = [Backup(kind="cloud-analysis", model="a/satu"), Backup(kind="heavy"), Backup(kind="cloud-analysis")]


async def test_ordered_backups_are_all_tried_in_order(monkeypatch):
    monkeypatch.setitem(AGENTS, "penulis", AGENTS["penulis"].model_copy(update={
        "fallbacks": ORDERED, "params": AiParams(reasoning_effort="high")}))
    bodies = await _all_fail(World(FB, data_class="normal"))
    assert [(b["kind"], b.get("model")) for b in bodies] == [
        ("general", None), ("cloud-analysis", "a/satu"), ("heavy", None), ("cloud-analysis", None)]
    assert "routing" not in bodies[0]  # worker tidak boleh melompati model pilihan pemilik
    assert all(b["params"]["reasoning_effort"] == "high" for b in bodies)


async def test_ordered_backups_skip_cloud_in_sensitive_run(monkeypatch):
    monkeypatch.setitem(AGENTS, "penulis", AGENTS["penulis"].model_copy(update={"fallbacks": ORDERED}))
    bodies = await _all_fail(World(FB))
    assert [b["kind"] for b in bodies] == ["general", "heavy"] and "routing" not in bodies[0]


async def test_default_cloud_first_still_escalates(monkeypatch):
    monkeypatch.setitem(AGENTS, "penulis", AGENTS["penulis"].model_copy(update={"fallbacks": ORDERED[2:]}))
    first, retry = await _fail_first(World(FB, data_class="normal"))
    assert first["routing"] == {"escalate_on_fail": True} and retry["kind"] == "cloud-analysis"


async def test_rejected_model_moves_to_next_backup(monkeypatch):
    monkeypatch.setitem(AGENTS, "penulis", AGENTS["penulis"].model_copy(update={"fallbacks": ORDERED[1:2]}))
    w = World(FB)
    eng = w.engine()
    await w.create()
    w.ex.dispatch_reply = ad.Rejected("403 model")
    await eng.scan()
    run = await w.run()
    assert run.status == RunStatus.RUNNING and run.nodes["a"].phase == Phase.BACKOFF


async def test_next_attempt_resumes_partial_answer_of_failed_child(monkeypatch):
    monkeypatch.setitem(AGENTS, "penulis", AGENTS["penulis"].model_copy(update={"fallbacks": ORDERED}))
    w = World(FB, data_class="normal")
    first = "o-r1-a-1"
    w.ex.partials[first] = "Bab 1 selesai. "
    bodies = await _all_fail(w)
    assert bodies[0]["job_id"] == first and "resume_text" not in bodies[0]
    assert [b.get("resume_text") for b in bodies[1:]] == ["Bab 1 selesai. "] * 3  # percobaan tanpa teks dilewati


async def test_unreadable_or_oversized_partial(monkeypatch):
    monkeypatch.setitem(AGENTS, "penulis", AGENTS["penulis"].model_copy(update={"fallbacks": ORDERED[1:2]}))
    w = World(FB)
    eng = w.engine()
    await w.create()
    await eng.scan()
    cid = (await w.run()).nodes["a"].child_id
    w.ex.partials[cid] = ad.Transient("503")
    w.ex.finish(cid, ad.Failed("x"))
    await eng.scan()
    w.clock.now = (await w.run()).nodes["a"].not_before
    await eng.scan()
    assert len(w.ex.posts) == 1  # gateway belum terbaca: tunggu, jangan buang jawaban lama
    w.ex.partials[cid] = "x" * 250_000
    await eng.scan()
    assert len(w.ex.posts) == 2 and "resume_text" not in w.body(w.ex.posts[1])
