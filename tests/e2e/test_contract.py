"""E2E kontrak (IMPLEMENTATION_PLAN §6): orkestrator dari source vs ai-queue-worker + agent-runner yang DIPIN.

Pelaksana dijalankan dari checkout ai-queue-worker di commit yang dipin (`AQW_SRC`, CI: env `AQW_REF`), dengan
helper E2E-nya sendiri: nats-server mode `auth` dari `docker-compose.nats.yml` commit itu, worker + gateway,
agent-runner + gateway-nya (sandbox Docker asli). LLM = `fake_llm.py`. Tiap pelaksana login dengan user NATS-nya,
orkestrator dengan `aiq-orchestrator` (bucket dibuat admin lewat `scripts/ensure_orchestrator_kv.py`).
Tanpa `AQW_SRC` / nats-server / docker → dilewati.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import random
import shutil
import signal
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

import httpx
import nats
import pytest
import pytest_asyncio

from ai_orchestrator import adapters as ad

HERE = Path(__file__).resolve().parent
AQW = os.environ.get("AQW_SRC")
if AQW:
    sys.path.insert(0, str(Path(AQW) / "tests" / "e2e"))
    from e2e_stack import NATS_PASSWORDS, AuthStack, WorkerProc, find_nats_server, free_port, wait_port
else:  # pragma: no cover - modul dilewati
    AuthStack = object
NATS_BIN = find_nats_server() if AQW else None

pytestmark = [
    pytest.mark.e2e,
    pytest.mark.asyncio(loop_scope="module"),
    pytest.mark.skipif(not AQW or NATS_BIN is None or shutil.which("docker") is None,
                       reason="butuh AQW_SRC (ai-queue-worker dipin), nats-server, dan docker"),
]

AI_KEY, RUNNER_KEY = "ai-gw-e2e", "runner-gw-e2e"
KEYS = {"n8n": "orch-n8n-e2e", "n8n-approve": "orch-approve-e2e"}
ROUTES = {"general": {"subject": "jobs.ai.process", "backend_id": "b1"},
          "cloud-analysis": {"subject": "jobs.ai.cloud.analysis", "backend_id": "cloud-b", "provider": "cloud",
                             "data_class": "normal"}}


def ai(name: str, *, timeout: int = 60, kind: str = "general", **kw) -> dict:
    return {"name": name, "target": "ai", "kind": kind, "timeout_s": timeout, "system_prompt": f"ROLE:{name}", **kw}


PIPELINES = {"schema_version": 1, "pipelines": {
    "factory": {"steps": [
        ai("architect"),
        ai("builder", input_from=["run", "architect"]),
        {"name": "qa", "target": "agent", "task": "test", "patch_from": "builder", "timeout_s": 600,
         "repair": {"name": "technician", "kind": "general", "timeout_s": 60, "max_rounds": 2,
                    "system_prompt": "ROLE:technician"}},
        ai("security", input_from=["run", "technician", "qa"]),
        {"name": "review", "gate": "human"}]},
    "slow": {"steps": [ai("lambat", timeout=10, retries=1)]},
    "cloud": {"steps": [ai("awan", kind="cloud-analysis")]},
    "big": {"steps": [ai("gen"), {"name": "tahan", "gate": "human"}, ai("pakai", input_from=["gen"])]},
    "plain": {"steps": [ai("biasa")]},
    "e6": {"steps": [ai("e6a"), ai("e6b", input_from=["run", "e6a"]), {"name": "tahan", "gate": "human"},
                     ai("e6c", input_from=["run", "e6b"])]},
}}
LOGIN = {"admin": "NATS_ADMIN_PASSWORD", "aiq-worker": "NATS_WORKER_PASSWORD", "aiq-gateway": "NATS_GATEWAY_PASSWORD",
         "agent-runner": "NATS_RUNNER_PASSWORD", "agent-gateway": "NATS_RUNNER_GATEWAY_PASSWORD",
         "aiq-orchestrator": "NATS_ORCHESTRATOR_PASSWORD"}


def login(user: str) -> dict[str, str]:
    return {"NATS_USER": "aiq-admin" if user == "admin" else user, "NATS_PASSWORD": NATS_PASSWORDS[LOGIN[user]]}


def sha(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


class ContractStack(AuthStack):  # type: ignore[misc,valid-type]
    """Stack E2E ai-queue-worker yang dipin, dengan fake LLM milik orkestrator."""

    def start(self) -> None:
        self.workdir.mkdir(parents=True, exist_ok=True)
        self._start_nats()
        self._spawn([sys.executable, "-I", str(HERE / "fake_llm.py"), str(self.llama_port)], "llm.log")
        wait_port(self.nats_port)
        wait_port(self.llama_port)

    def restart_nats(self, down_s: float) -> None:
        nats_proc = self._procs[0]
        nats_proc.send_signal(signal.SIGTERM)
        nats_proc.wait(15)
        time.sleep(down_s)
        self._procs[0] = self._spawn_nats()

    def _spawn_nats(self):
        self._start_nats()
        return self._procs.pop()

    def llm_calls(self, role: str | None = None) -> list[dict]:
        with urllib.request.urlopen(f"http://127.0.0.1:{self.llama_port}/stats", timeout=5) as r:
            calls = json.load(r)["calls"]
        return [c for c in calls if role is None or c["role"] == role]


def make_repo(root: Path) -> Path:
    """Repo node kecil: `npm test` hijau hanya bila feature.txt berisi "ok"."""
    root.mkdir()
    pkg = {"name": "app", "version": "1.0.0", "private": True, "scripts": {"test": "node test.js"}}
    lock = {"name": "app", "version": "1.0.0", "lockfileVersion": 3, "requires": True,
            "packages": {"": {"name": "app", "version": "1.0.0"}}}
    (root / "package.json").write_text(json.dumps(pkg))
    (root / "package-lock.json").write_text(json.dumps(lock))
    (root / "test.js").write_text(
        "const fs = require('fs');\n"
        "const v = fs.existsSync('feature.txt') ? fs.readFileSync('feature.txt', 'utf8').trim() : '';\n"
        "if (v !== 'ok') { console.error('feature.txt harus ok, dapat: ' + v); process.exit(1); }\n"
        "console.log('lulus');\n")
    git = ["git", "-c", "user.name=e2e", "-c", "user.email=e2e@example.invalid"]
    subprocess.run(["git", "init", "-q", "-b", "main"], cwd=root, check=True)
    subprocess.run([*git, "add", "."], cwd=root, check=True)
    subprocess.run([*git, "commit", "-q", "-m", "awal"], cwd=root, check=True)
    return root


@pytest.fixture(scope="module")
def stack(tmp_path_factory):
    s = ContractStack(tmp_path_factory.mktemp("contract"), NATS_BIN)
    s.start()
    assert "nats: mode auth" in s.nats_log, s.nats_log
    yield s
    s.stop()


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def svc(stack: ContractStack) -> dict:
    w = stack.workdir
    env = {k: v for k, v in os.environ.items() if not k.startswith("NATS_")}
    script = Path(AQW) / "scripts" / "ensure_orchestrator_kv.py"
    proc = await asyncio.to_thread(subprocess.run, [sys.executable, str(script), "--url", stack.nats_url,
                                                     "--leader-ttl", "9"],
                                   capture_output=True, text=True, timeout=60, env={**env, **login("admin")})
    assert proc.returncode == 0 and proc.stdout.count("DIBUAT") == 2, (proc.stdout, proc.stderr)

    procs: dict[str, WorkerProc] = {}
    common = {"ROUTES_JSON": json.dumps(ROUTES), "BACKEND_ID": "b1", "CANCEL_ENABLED": "true",
              "LLM_CANCEL_VERIFIED": "true", "KV_MAX_RESULT_BYTES": "1024"}  # hasil besar → stream (result_ref)
    procs["worker"] = stack.start_worker("worker", **common, **login("aiq-worker"))
    assert await procs["worker"].wait_ready(), procs["worker"].log
    clients = {"orchestrator": {"key_sha256": sha(AI_KEY), "kinds": ["*"]}}  # kind lokal saja (D16 ADR)
    gw_env = {**common, "GATEWAY_CLIENTS_JSON": json.dumps(clients), **login("aiq-gateway")}
    procs["gateway"] = stack.start_gateway("gateway", **gw_env)
    assert await procs["gateway"].wait_ready(marker="gateway siap"), procs["gateway"].log
    procs["gateway"].env = gw_env  # type: ignore[attr-defined]  # untuk start ulang (E-4)

    repo = make_repo(w / "app")
    runner_port = free_port()
    base = {**env, "PYTHONPATH": str(Path(AQW) / "src"), "NATS_URL": stack.nats_url, "RUNNER_ID": "e2e-runner",
            "WORK_DIR": str(w / "runner-work"), "REPOS": json.dumps({"demo/app": {"url": f"file://{repo}"}}),
            "MAX_ATTEMPTS": "1", "NATS_MAX_DELIVER": "3", "NATS_ACK_WAIT": "30", "NATS_NAK_DELAY": "1",
            "JOB_TIMEOUT": "300", "STEP_TIMEOUT": "240", "METRICS_PORT": "0", "SHUTDOWN_TIMEOUT": "5",
            "ALIVE_FILE": str(w / "runner.alive"), "GATEWAY_PORT": str(runner_port), "GATEWAY_API_KEY": RUNNER_KEY,
            "NATS_CONNECT_TIMEOUT": "10", "CANCEL_ENABLED": "true", "SANDBOX_NETWORK_PREFIX": "orche2e",
            "SANDBOX_USER": f"{os.getuid()}:{os.getgid()}"}
    for name, module, marker in (("agent-runner", "agent_runner", "agent-runner siap"),
                                 ("agent-gateway", "agent_runner.gateway", "gateway runner siap")):
        p = stack._spawn([sys.executable, "-m", module], f"{name}.log", env={**base, **login(name)})
        procs[name] = WorkerProc(p, w / f"{name}.log")
        assert await procs[name].wait_ready(marker=marker), procs[name].log

    (w / "nats-password").write_text(NATS_PASSWORDS["NATS_ORCHESTRATOR_PASSWORD"])
    (w / "ai-key").write_text(AI_KEY)
    (w / "runner-key").write_text(RUNNER_KEY)
    (w / "pipelines.json").write_text(json.dumps(PIPELINES))
    orch_port = free_port()
    orch_clients = {"n8n": {"key_sha256": sha(KEYS["n8n"]), "scopes": ["runs:write"]},
                    "n8n-approve": {"key_sha256": sha(KEYS["n8n-approve"]), "scopes": ["runs:approve"]}}
    orch_env = {**env, "NATS_URL": stack.nats_url, "NATS_USER": "aiq-orchestrator",
                "NATS_PASSWORD_FILE": str(w / "nats-password"), "PIPELINES_FILE": str(w / "pipelines.json"),
                "ORCH_CLIENTS_JSON": json.dumps(orch_clients),
                "AI_GATEWAY_URL": f"http://127.0.0.1:{stack.gateway_port}", "AI_GATEWAY_KEY_FILE": str(w / "ai-key"),
                "AGENT_GATEWAY_URL": f"http://127.0.0.1:{runner_port}",
                "AGENT_GATEWAY_KEY_FILE": str(w / "runner-key"), "HTTP_HOST": "127.0.0.1",
                "HTTP_PORT": str(orch_port), "METRICS_PORT": "0", "SCAN_INTERVAL_S": "1", "CANCEL_GRACE_S": "10",
                "RETRY_BASE_S": "1", "RETRY_MAX_S": "2", "INSTANCE_ID": "orch-e2e"}
    procs["orchestrator"] = await start_orch(stack, orch_env, "orchestrator.log")
    procs["agent-gateway"].port = runner_port  # type: ignore[attr-defined]
    return procs


# --- helper ----------------------------------------------------------------------------------------------------


async def start_orch(stack: ContractStack, env: dict, log_name: str) -> WorkerProc:
    p = WorkerProc(stack._spawn([sys.executable, "-m", "ai_orchestrator"], log_name, env=env),
                   stack.workdir / log_name)
    assert await p.wait_ready(marker="orkestrator siap"), p.log
    p.port, p.env = int(env["HTTP_PORT"]), env  # type: ignore[attr-defined]
    return p


def api(port: int, method: str, path: str, body: dict | None = None, who: str = "n8n") -> tuple[int, dict]:
    req = urllib.request.Request(f"http://127.0.0.1:{port}{path}", method=method,
                                 data=json.dumps(body).encode() if body is not None else None,
                                 headers={"Content-Type": "application/json", "Authorization": f"Bearer {KEYS[who]}"})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, json.load(r)
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")


async def wait_status(svc: dict, run_id: str, statuses: set[str], within: float) -> dict:
    deadline = time.time() + within
    while True:
        code, last = await asyncio.to_thread(api, svc["orchestrator"].port, "GET", f"/v1/runs/{run_id}")
        if code == 200 and last.get("status") in statuses:
            return last
        assert time.time() < deadline, (run_id, code, last, svc["orchestrator"].log[-4000:])
        await asyncio.sleep(1)


async def wait_child(gw, child_id: str, within: float):
    for _ in range(int(within * 2)):
        st = await gw.status(child_id)
        if not isinstance(st, ad.Pending):
            return st
        await asyncio.sleep(0.5)
    return st


def child_ids(run: dict) -> list[str]:
    seen: list[str] = []
    for h in run["history"]:
        if h.get("child_id") and h["child_id"] not in seen:
            seen.append(h["child_id"])
    return seen


async def create(svc: dict, run_id: str, pipeline: str, text: str, **inp) -> dict:
    code, run = await asyncio.to_thread(api, svc["orchestrator"].port, "POST", "/v1/runs",
                                        {"run_id": run_id, "pipeline": pipeline, "input": {"text": text, **inp}})
    assert code == 201, run
    return run


# --- skenario --------------------------------------------------------------------------------------------------


async def test_factory_red_technician_green_approve(stack, svc) -> None:
    """E-7 (+ E-1): ai → ai → agent merah → technician → agent hijau → security (diff technician) → approve."""
    await create(svc, "e7", "factory", "issue #7: tambah feature.txt REDFIRST", repo="demo/app")
    run = await wait_status(svc, "e7", {"awaiting_approval", "failed", "needs_attention"}, 600)
    assert run["status"] == "awaiting_approval", run
    assert any("-t1-" in c for c in child_ids(run)), child_ids(run)  # technician putaran 1
    qa = json.loads(run["outputs"]["qa"]["text"])
    assert qa["passed"] is True and qa["commit"], qa
    (sec,) = stack.llm_calls("security")
    assert "+ok" in sec["user"] and "+salah" not in sec["user"], sec["user"]

    port = svc["orchestrator"].port
    code, run = await asyncio.to_thread(api, port, "POST", "/v1/runs/e7/approve", {"comment": "telegram:1"},
                                        "n8n-approve")
    assert code == 200 and run["status"] == "succeeded", run
    assert run["decision"]["by"] == "n8n-approve"


async def test_duplicate_dispatch_runs_once(stack, svc) -> None:
    """FS-03/FS-04: child_id sama dikirim 3x → 1 inference, 1 run agent."""
    gw = ad.AiGateway(f"http://127.0.0.1:{stack.gateway_port}", AI_KEY)
    prompt = "## input\nFS04 sekali saja"
    spec = ad.ChildSpec("ai", "fs04-ai", {"schema_version": 3, "job_id": "fs04-ai", "kind": "general",
                                          "prompt": prompt, "data_class": "sensitive", "system_prompt": "ROLE:fs04",
                                          "metadata": {"step": "fs04"}})
    for _ in range(3):
        assert isinstance(await gw.dispatch(spec), ad.Accepted)
    st = await wait_child(gw, "fs04-ai", 30)
    assert isinstance(st, ad.Succeeded), st
    assert len([c for c in stack.llm_calls("fs04") if c["key"] == sha(prompt)]) == 1
    await gw.aclose()

    runner = ad.AgentGateway(f"http://127.0.0.1:{svc['agent-gateway'].port}", RUNNER_KEY)
    body = {"schema_version": 1, "job_id": "fs04-agent", "repo": "demo/app", "ref": "main", "task": "test",
            "patch": "bukan diff\n", "metadata": {"step": "fs04"}}
    for _ in range(3):
        assert isinstance(await runner.dispatch(ad.ChildSpec("agent", "fs04-agent", body)), ad.Accepted)
    st = await wait_child(runner, "fs04-agent", 120)
    assert isinstance(st, ad.ChecksFailed), st  # patch tidak bisa diterapkan = tes merah, bukan error infra
    await runner.aclose()
    async with httpx.AsyncClient() as c:
        view = (await c.get(f"http://127.0.0.1:{svc['agent-gateway'].port}/v1/runs/fs04-agent",
                            headers={"Authorization": f"Bearer {RUNNER_KEY}"})).json()
    assert view["attempts"] == 1, view


async def test_timeout_cancel_confirmed_before_retry(stack, svc) -> None:
    """FS-08 + FS-10: attempt 2 baru di-POST setelah gateway mengonfirmasi attempt 1 `cancelled`, walau LLM-nya
    (fake mengabaikan putus koneksi) masih berjalan."""
    await create(svc, "fs08", "slow", "SLOWONCE:25 lambat sekali")
    run = await wait_status(svc, "fs08", {"succeeded", "failed", "needs_attention"}, 120)
    assert run["status"] == "succeeded", run
    first, _second = child_ids(run)
    _, job = await asyncio.to_thread(stack.gateway, "GET", f"/v1/jobs/{first}", None, "gw-e2e")
    assert job["status"] == "cancelled", job
    left_stopping = min(h["at"] for h in run["history"]
                        if h.get("child_id") == first and h["from"].endswith("stopping"))
    calls = stack.llm_calls("lambat")
    assert len(calls) == 2, calls
    assert calls[1]["t"] >= left_stopping, (calls, run["history"])
    assert calls[1]["t"] < calls[0]["t"] + 25, "attempt 2 seharusnya tidak menunggu LLM attempt 1 selesai"


async def test_submit_idempotent_and_conflict(svc) -> None:
    """FS-16: 20 create bersamaan → 1 record; isi beda → 409."""
    port = svc["orchestrator"].port
    body = {"run_id": "fs16", "pipeline": "plain", "input": {"text": "FS16"}}
    results = await asyncio.gather(*[asyncio.to_thread(api, port, "POST", "/v1/runs", body) for _ in range(20)])
    codes = sorted(code for code, _ in results)
    assert codes.count(201) == 1 and set(codes) <= {200, 201}, codes
    assert len({r["run_id"] for _, r in results}) == 1
    code, out = await asyncio.to_thread(api, port, "POST", "/v1/runs", {**body, "input": {"text": "lain"}})
    assert code == 409 and out["error"] == "run_id_conflict"
    await wait_status(svc, "fs16", {"succeeded"}, 60)


async def test_cloud_kind_rejected_for_orchestrator(stack, svc) -> None:
    """FS-18: klien gateway `orchestrator` hanya kind lokal → 403 → `failed executor_rejected`, tanpa job cloud."""
    await create(svc, "fs18", "cloud", "data rahasia")
    run = await wait_status(svc, "fs18", {"failed", "succeeded", "needs_attention"}, 60)
    assert run["status"] == "failed" and run["error"]["code"] == "executor_rejected", run
    nc = await nats.connect(stack.nats_url, user="aiq-admin", password=NATS_PASSWORDS["NATS_ADMIN_PASSWORD"])
    info = await nc.jetstream().stream_info("AI_JOBS", subjects_filter="jobs.ai.cloud.>")
    await nc.close()
    assert not info.state.subjects, info.state.subjects


async def test_big_output_ref_and_expired(stack, svc) -> None:
    """Q12 + FS-17: output > 32 KB disimpan sebagai ref dan diambil ulang dari gateway; bila pesan hasil sudah
    hilang dari stream → `failed input_unavailable` tanpa child langkah berikut."""
    port = svc["orchestrator"].port
    for run_id in ("big-ok", "big-gone"):
        await create(svc, run_id, "big", f"BIG {run_id}")
        run = await wait_status(svc, run_id, {"awaiting_approval", "failed"}, 60)
        gen = run["outputs"]["gen"]
        assert gen["text"] is None and gen["ref"] and gen["size"] == 40_000, gen
    code, _ = await asyncio.to_thread(api, port, "POST", "/v1/runs/big-ok/approve", {}, "n8n-approve")
    assert code == 200
    run = await wait_status(svc, "big-ok", {"succeeded", "failed"}, 60)
    assert run["status"] == "succeeded", run
    (pakai,) = stack.llm_calls("pakai")
    assert "x" * 1000 in pakai["user"]

    nc = await nats.connect(stack.nats_url, user="aiq-admin", password=NATS_PASSWORDS["NATS_ADMIN_PASSWORD"])
    await nc.jetstream().purge_stream("AI_JOBS")
    await nc.close()
    code, _ = await asyncio.to_thread(api, port, "POST", "/v1/runs/big-gone/approve", {}, "n8n-approve")
    assert code == 200
    run = await wait_status(svc, "big-gone", {"succeeded", "failed"}, 60)
    assert run["status"] == "failed" and run["error"]["code"] == "input_unavailable", run
    assert len(stack.llm_calls("pakai")) == 1  # langkah `pakai` run kedua tidak pernah di-dispatch


async def test_cancel_while_processing(stack, svc) -> None:
    """E-3: cancel run saat langkah ai `processing` → `cancelled`, job pelaksana `cancelled`, slot dilepas."""
    await create(svc, "e3", "plain", "E3 SLOWONCE:30 proses")
    for _ in range(40):
        if any("E3" in c["user"] for c in stack.llm_calls("biasa")):
            break
        await asyncio.sleep(0.5)
    else:
        raise AssertionError("langkah e3 tidak pernah sampai ke LLM")
    code, run = await asyncio.to_thread(api, svc["orchestrator"].port, "POST", "/v1/runs/e3/cancel", {})
    assert code == 202 and run["status"] == "cancelling", run
    run = await wait_status(svc, "e3", {"cancelled", "succeeded", "failed", "needs_attention"}, 30)
    assert run["status"] == "cancelled", run
    (child,) = child_ids(run)
    _, job = await asyncio.to_thread(stack.gateway, "GET", f"/v1/jobs/{child}", None, "gw-e2e")
    assert job["status"] == "cancelled", job
    nc = await nats.connect(stack.nats_url, user="aiq-admin", password=NATS_PASSWORDS["NATS_ADMIN_PASSWORD"])
    kv = await nc.jetstream().key_value("AI_LLM_SLOTS")
    held = []
    for key in await kv.keys():
        entry = await kv.get(key)
        if key.split(".")[-1].isdigit() and entry.value and json.loads(entry.value).get("job_id") == child:
            held.append(key)
    await nc.close()
    assert not held, held


async def test_cancel_while_dispatching_tombstone(stack, svc) -> None:
    """E-4: gateway mati → child tertahan `dispatching`; cancel; gateway hidup → DELETE menulis tombstone,
    run `cancelled`, child tidak pernah dijalankan."""
    gw = svc["gateway"]
    gw.terminate()
    await gw.wait_exit()
    await create(svc, "e4", "plain", "E4 tidak boleh jalan")
    await asyncio.sleep(3)  # beberapa scan: POST child ditolak koneksi, tetap dispatching
    code, run = await asyncio.to_thread(api, svc["orchestrator"].port, "POST", "/v1/runs/e4/cancel", {})
    assert code == 202 and run["status"] == "cancelling", run
    svc["gateway"] = stack.start_gateway("gateway-e4", **gw.env)
    assert await svc["gateway"].wait_ready(marker="gateway siap"), svc["gateway"].log
    svc["gateway"].env = gw.env
    run = await wait_status(svc, "e4", {"cancelled", "succeeded", "failed", "needs_attention"}, 30)
    assert run["status"] == "cancelled", run
    (child,) = child_ids(run)
    _, job = await asyncio.to_thread(stack.gateway, "GET", f"/v1/jobs/{child}", None, "gw-e2e")
    assert job["status"] == "cancelled", job
    await asyncio.sleep(3)
    assert not [c for c in stack.llm_calls("biasa") if "E4" in c["user"]]


async def test_orchestrator_kill9_every_phase(stack, svc) -> None:
    """E-6: kill -9 orkestrator 20 kali pada titik acak (dispatching/waiting/gerbang/approve) → semua run berakhir
    `succeeded`, satu child per langkah, satu panggilan LLM per langkah."""
    rng = random.Random(6)
    port, runs = svc["orchestrator"].port, [f"e6-{i}" for i in range(4)]
    for k in range(20):
        if k % 5 == 0:
            await create(svc, runs[k // 5], "e6", f"{runs[k // 5]} SLOWONCE:2")
        await asyncio.sleep(rng.uniform(0.2, 2.5))
        old = svc["orchestrator"]
        old.kill()
        svc["orchestrator"] = await start_orch(stack, old.env, f"orchestrator-k{k}.log")
        for run_id in runs[: k // 5 + 1]:
            code, run = await asyncio.to_thread(api, port, "GET", f"/v1/runs/{run_id}")
            if code == 200 and run["status"] == "awaiting_approval":
                await asyncio.to_thread(api, port, "POST", f"/v1/runs/{run_id}/approve", {}, "n8n-approve")
    for run_id in runs:
        run = await wait_status(svc, run_id, {"awaiting_approval", "succeeded", "failed", "needs_attention"}, 60)
        if run["status"] == "awaiting_approval":
            await asyncio.to_thread(api, port, "POST", f"/v1/runs/{run_id}/approve", {}, "n8n-approve")
        run = await wait_status(svc, run_id, {"succeeded", "failed", "needs_attention"}, 60)
        assert run["status"] == "succeeded", run
        assert len(child_ids(run)) == 3, child_ids(run)
    for role in ("e6a", "e6b", "e6c"):
        assert len(stack.llm_calls(role)) == len(runs), (role, stack.llm_calls(role))


async def test_nats_outage_then_run_completes(stack, svc) -> None:
    """FS-11 (terakhir: mengganggu semua): NATS mati → API 503; nyala lagi → run yang sedang jalan selesai."""
    port = svc["orchestrator"].port
    await create(svc, "fs11", "plain", "SLOWONCE:6 saat NATS mati")
    await asyncio.sleep(2)
    stop = asyncio.create_task(asyncio.to_thread(stack.restart_nats, 8))
    await asyncio.sleep(3)
    code, out = await asyncio.to_thread(api, port, "POST", "/v1/runs",
                                        {"run_id": "fs11-b", "pipeline": "plain", "input": {"text": "x"}})
    assert code == 503 and out["error"] == "store_unavailable", out
    await stop
    run = await wait_status(svc, "fs11", {"succeeded", "failed", "needs_attention"}, 120)
    assert run["status"] == "succeeded", run
