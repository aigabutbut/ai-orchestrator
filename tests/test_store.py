"""RunStore: tes sama terhadap FakeKV (unit) dan nats-server asli (`pytest -m e2e`, ACCEPTANCE §4 N-1..N-4)."""

from __future__ import annotations

import asyncio
import os
import shutil
import socket
import subprocess

import nats
import pytest
from conftest import NOW, start
from fakes import FakeExecutor, FakeKV

from ai_orchestrator.engine import Engine
from ai_orchestrator.machine import Config, Event
from ai_orchestrator.models import RunStatus
from ai_orchestrator.store import Conflict, RunStore, open_buckets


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
        yield RunStore(FakeKV())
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
        yield RunStore(runs)
    finally:
        await nc.close()


def run_(run_id: str = "r1"):
    return start(run_id=run_id).run


async def test_create_twice_conflicts(store):  # N-1
    await store.create(run_())
    with pytest.raises(Conflict):
        await store.create(run_())


async def test_get_roundtrip_and_missing(store):
    rev = await store.create(run_())
    run, got_rev = await store.get("r1")
    assert run == run_() and got_rev == rev
    assert await store.get("tidak-ada") is None


async def test_stale_update_conflicts_and_keeps_value(store):  # N-2
    rev = await store.create(run_())
    changed = run_().model_copy(update={"updated_at": NOW + 1})
    rev2 = await store.update(changed, rev)
    with pytest.raises(Conflict):
        await store.update(run_(), rev)
    run, cur = await store.get("r1")
    assert run.updated_at == NOW + 1 and cur == rev2


async def test_delete_cas_and_recreate(store):
    rev = await store.create(run_())
    with pytest.raises(Conflict):
        await store.delete("r1", rev + 100)
    await store.delete("r1", rev)
    assert await store.get("r1") is None and await store.keys() == []
    await store.create(run_())  # run_id boleh dipakai lagi setelah sweep
    assert await store.keys() == ["r1"]


async def test_keys_lists_all_runs(store):  # N-3
    assert await store.keys() == []
    for i in range(20):
        await store.create(run_(f"r{i}"))
    assert sorted(await store.keys()) == sorted(f"r{i}" for i in range(20))


async def test_sweep_old_terminal_keeps_active(store):  # N-4
    clock = [NOW]
    e = Engine(store, {"ai": (ex := FakeExecutor()), "agent": ex}, cfg=Config(), clock=lambda: clock[0])
    await store.create(run_("aktif"))
    await store.create(run_("selesai"))
    await e.apply("selesai", Event("cancel_request"))
    await e.scan()
    await e.scan()
    assert (await store.get("selesai"))[0].status == RunStatus.CANCELLED
    clock[0] += Config().retention_s + 1
    await e.scan()
    assert await store.keys() == ["aktif"]


async def test_delete_missing_key_conflicts(store):
    await store.create(run_())
    rev = (await store.get("r1"))[1]
    await store.delete("r1", rev)
    with pytest.raises(Conflict):
        await store.delete("r1", rev)
