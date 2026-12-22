"""Stores (run, agen, flow, versi): tes sama untuk fake KV dan NATS asli (e2e)."""

from __future__ import annotations

import asyncio
import itertools
import os
import shutil
import socket
import subprocess
from types import SimpleNamespace

import nats
import pytest
from conftest import BRANCH, LINEAR, NOW, flow, start
from fakes import FakeExecutor, FakeKV
from nats.js.kv import KeyValue

from ai_orchestrator.engine import Engine
from ai_orchestrator.machine import Config, Event
from ai_orchestrator.models import RunStatus
from ai_orchestrator.store import FLOW_VERSIONS_KEEP, Conflict, Stores, open_buckets


def nats_server_bin() -> str | None:
    return os.environ.get("NATS_SERVER_BIN") or shutil.which("nats-server")


@pytest.fixture
def nats_url(tmp_path):
    binary = nats_server_bin()
    if binary is None:
        pytest.skip("nats-server tidak ada (set NATS_SERVER_BIN)")
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    with open(tmp_path / "nats.log", "w") as log:
        proc = subprocess.Popen([binary, "-js", "-a", "127.0.0.1", "-p", str(port), "-sd", str(tmp_path / "js")],
                                stdout=log, stderr=subprocess.STDOUT)
        try:
            yield f"nats://127.0.0.1:{port}"
        finally:
            proc.terminate()
            proc.wait(10)


@pytest.fixture(params=["fake", pytest.param("nats", marks=pytest.mark.e2e)])
async def store(request):
    if request.param == "fake":
        yield Stores(FakeKV())
        return
    url = request.getfixturevalue("nats_url")
    nc = None
    for _ in range(100):
        try:
            nc = await nats.connect(url, connect_timeout=1, max_reconnect_attempts=0)
            break
        except Exception:
            await asyncio.sleep(0.1)
    assert nc is not None, "nats-server tidak siap"
    try:
        runs, leader = await open_buckets(nc.jetstream(), lease_ttl_s=15)
        again, _ = await open_buckets(nc.jetstream(), lease_ttl_s=15)  # idempoten: bucket yang ada dipakai
        assert again is not None and leader is not None
        yield Stores(runs)
    finally:
        await nc.close()


def run_(run_id: str = "r1"):
    return start(BRANCH, run_id=run_id).run


@pytest.fixture
def runs(store):
    return store.runs


async def test_create_twice_conflicts(runs):  # N-1
    await runs.create(run_())
    with pytest.raises(Conflict):
        await runs.create(run_())


async def test_get_roundtrip_and_missing(runs):
    rev = await runs.create(run_())
    run, got_rev = await runs.get("r1")
    assert run == run_() and got_rev == rev
    assert await runs.get("tidak-ada") is None


async def test_stale_update_conflicts_and_keeps_value(runs):  # N-2
    rev = await runs.create(run_())
    changed = run_().model_copy(update={"updated_at": NOW + 1})
    rev2 = await runs.update(changed, rev)
    with pytest.raises(Conflict):
        await runs.update(run_(), rev)
    run, cur = await runs.get("r1")
    assert run.updated_at == NOW + 1 and cur == rev2


async def test_delete_cas_and_recreate(runs):
    rev = await runs.create(run_())
    with pytest.raises(Conflict):
        await runs.delete("r1", rev + 100)
    await runs.delete("r1", rev)
    assert await runs.get("r1") is None and await runs.keys() == []
    await runs.create(run_())  # run_id boleh dipakai lagi setelah sweep
    assert await runs.keys() == ["r1"]


async def test_keys_lists_all_runs(runs):  # N-3
    assert await runs.keys() == []
    for i in range(20):
        await runs.create(run_(f"r{i}"))
    assert sorted(await runs.keys()) == sorted(f"r{i}" for i in range(20))


async def test_sweep_old_terminal_keeps_active(store):  # N-4
    clock = [NOW]
    e = Engine(store, FakeExecutor(), cfg=Config(), clock=lambda: clock[0])
    await store.runs.create(run_("aktif"))
    await store.runs.create(run_("selesai"))
    await e.apply("selesai", Event("cancel_request"))
    await e.scan()
    await e.scan()
    assert (await store.runs.get("selesai"))[0].status == RunStatus.CANCELLED
    clock[0] += Config().retention_s + 1
    await e.scan()
    assert await store.runs.keys() == ["aktif"]


async def test_delete_missing_key_conflicts(runs):
    await runs.create(run_())
    rev = (await runs.get("r1"))[1]
    await runs.delete("r1", rev)
    with pytest.raises(Conflict):
        await runs.delete("r1", rev)


async def test_legacy_keys_without_prefix_are_ignored(store):
    await store.kv.create("ct-156-1", b'{"schema_version": 1}')  # run v1
    await store.runs.create(run_())
    assert await store.runs.keys() == ["r1"] and await store.flows.keys() == []


async def test_flow_versions_keep_newest(store):
    f = flow(LINEAR)
    rev = await store.flows.create("f1", f)
    for i in range(FLOW_VERSIONS_KEEP + 3):
        await store.save_version(f.model_copy(update={"name": f"v{i}"}), rev + i)
    revs = await store.version_revisions("f1")
    assert len(revs) == FLOW_VERSIONS_KEEP and revs[0] == rev + FLOW_VERSIONS_KEEP + 2
    got, _ = await store.versions.get(f"f1.{revs[0]}")
    assert got.name == f"v{FLOW_VERSIONS_KEEP + 2}"


class LateJS:
    """JetStream tiruan untuk KeyValue nats-py asli: consumer_info menjawab num_pending=0 SEBELUM pesan tiba
    (server sudah mengirim semuanya, balasan info mendahului). `lost` = pesan terakhir yang tidak pernah tiba."""

    _timeout, _prefix = 1, "$JS.API"

    def __init__(self, keys: list[str], lost: int = 0) -> None:
        self.names, self.lost, self.delivered = keys, lost, 0

    async def stream_info(self, _):
        return SimpleNamespace(state=SimpleNamespace(messages=len(self.names)))

    async def subscribe(self, _subject, *, cb, **_):
        async def deliver():
            await asyncio.sleep(0.02)
            n = len(self.names)
            for i, k in enumerate(self.names[:n - self.lost], 1):
                self.delivered += 1
                await cb(SimpleNamespace(subject=f"$KV.B.{k}", data=b"", header=None, metadata=SimpleNamespace(
                    num_pending=n - i, sequence=SimpleNamespace(stream=i), timestamp=None)))

        self.task = asyncio.create_task(deliver())
        return self

    async def consumer_info(self):
        return SimpleNamespace(num_pending=0, config=None)

    async def unsubscribe(self) -> None:
        self.task.cancel()


def late_store(js: LateJS) -> Stores:
    return Stores(KeyValue(name="B", stream="KV_B", pre="$KV.B.", js=js, direct=True))


async def test_keys_complete_when_consumer_info_overtakes_messages():
    """Regresi: GET /v1/runs menjawab kosong (200) padahal ada run."""
    runs = late_store(LateJS(["run.r1", "agent.a1", "run.r2"])).runs
    assert await runs.keys() == ["r1", "r2"]


async def test_incomplete_keys_raise_instead_of_short_list(monkeypatch):
    updates = KeyValue.KeyWatcher.updates
    monkeypatch.setattr(KeyValue.KeyWatcher, "updates", lambda self: updates(self, timeout=0.1))
    with pytest.raises(TimeoutError):  # API: 503 store_unavailable
        await late_store(LateJS(["run.r1", "run.r2"], lost=1)).runs.keys()


@pytest.mark.parametrize("store", [pytest.param("nats", marks=pytest.mark.e2e)], indirect=True)
async def test_keys_never_short_under_load(store):
    """NATS nyata: daftar key dibaca paralel sementara key ditulis ulang dan dibuat; setiap daftar harus lengkap."""
    want = {f"r{i}" for i in range(12)}
    for r in want:
        await store.runs.create(run_(r))
    await store.runs.create(run_("hapus"))
    await store.runs.delete("hapus")

    async def write():
        for i in itertools.count():
            run, rev = await store.runs.get("r0")
            await store.runs.update(run, rev)
            if i % 20 == 0:
                await store.kv.create(f"lain.{i}", b"{}")

    writer = asyncio.create_task(write())
    try:
        short = 0
        for _ in range(100):
            got = await asyncio.gather(*(store.runs.keys() for _ in range(20)))
            short += sum(set(keys) != want for keys in got)
    finally:
        writer.cancel()
    assert short == 0, f"{short} dari 2000 daftar tidak lengkap"
