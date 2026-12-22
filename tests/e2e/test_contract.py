"""E2E kontrak v2: orkestrator dari source vs ai-queue-worker yang DIPIN.

Pelaksana dijalankan dari checkout ai-queue-worker di commit yang dipin (`AQW_SRC`, CI: env `AQW_REF`), dengan
helper E2E-nya sendiri: nats-server mode `auth` dari `docker-compose.nats.yml` commit itu, worker + gateway.
LLM = `fake_llm.py`. Profil agen & flow dibuat lewat API (klien `studio`). Orkestrator login sebagai
`aiq-orchestrator` (bucket dibuat admin lewat `scripts/ensure_orchestrator_kv.py`).
Tanpa `AQW_SRC` / nats-server → dilewati.
"""

from __future__ import annotations

import asyncio
import hashlib
import itertools
import json
import os
import random
import signal
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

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
    pytest.mark.skipif(not AQW or NATS_BIN is None, reason="butuh AQW_SRC (ai-queue-worker dipin) dan nats-server"),
]

AI_KEY = "ai-gw-e2e"
KEYS = {"studio": "orch-studio-e2e", "n8n": "orch-n8n-e2e", "approve": "orch-approve-e2e"}
ROUTES = {"general": {"subject": "jobs.ai.process", "backend_id": "b1"},
          "cloud-analysis": {"subject": "jobs.ai.cloud.analysis", "backend_id": "cloud-b", "provider": "cloud",
                             "data_class": "normal"}}
AGENTS = [{"agent_id": r, "name": r.title(), "system_prompt": f"ROLE:{r}", "kind": "general"}
          for r in ("riset", "kritik", "gabung", "lambat", "gen", "pakai", "biasa", "e6a", "e6b", "e6c")]
AGENTS.append({"agent_id": "awan", "name": "Awan", "system_prompt": "ROLE:awan", "kind": "cloud-analysis"})


def n(id_: str, type_: str, **kw) -> dict:
    return {"id": id_, "type": type_, **kw}


def e(src: str, dst: str, branch: str | None = None) -> dict:
    return {"id": f"{src}-{dst}", "source": src, "target": dst, "branch": branch}


def agent_flow(*agents: str, timeout: int = 60, retries: int = 0) -> dict:
    """input → agen berurutan → output."""
    ids = ["in", *agents, "out"]
    nodes = [n("in", "input"), *[n(a, "agent", agent_id=a, timeout_s=timeout, retries=retries) for a in agents],
             n("out", "output")]
    return {"nodes": nodes, "edges": [e(a, b) for a, b in itertools.pairwise(ids)]}


FLOWS = {
    # input → (riset ‖ kritik) → gabung → kondisi "lanjut" → ya: approval → output ; tidak: output-tolak
    "studio": {"nodes": [n("in", "input"), n("riset", "agent", agent_id="riset"),
                         n("kritik", "agent", agent_id="kritik"), n("gabung", "agent", agent_id="gabung"),
                         n("cek", "condition", keywords=["ok"]), n("izin", "approval"), n("out", "output"),
                         n("tolak", "output")],
               "edges": [e("in", "riset"), e("in", "kritik"), e("riset", "gabung"), e("kritik", "gabung"),
                         e("gabung", "cek"), e("cek", "izin", "yes"), e("cek", "tolak", "no"), e("izin", "out")]},
    "slow": agent_flow("lambat", timeout=30, retries=1),
    "cloud": {**agent_flow("awan"), "data_class": "normal"},
    "big": {"nodes": [n("in", "input"), n("gen", "agent", agent_id="gen"), n("tahan", "approval"),
                      n("pakai", "agent", agent_id="pakai"), n("out", "output")],
            "edges": [e("in", "gen"), e("gen", "tahan"), e("tahan", "pakai"), e("pakai", "out")]},
    "plain": agent_flow("biasa"),
    "e6": {"nodes": [n("in", "input"), n("e6a", "agent", agent_id="e6a"), n("e6b", "agent", agent_id="e6b"),
                     n("tahan", "approval"), n("e6c", "agent", agent_id="e6c"), n("out", "output")],
           "edges": [e("in", "e6a"), e("e6a", "e6b"), e("e6b", "tahan"), e("tahan", "e6c"), e("e6c", "out")]},
}
LOGIN = {"admin": "NATS_ADMIN_PASSWORD", "aiq-worker": "NATS_WORKER_PASSWORD", "aiq-gateway": "NATS_GATEWAY_PASSWORD",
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
              "LLM_CANCEL_VERIFIED": "true", "KV_MAX_RESULT_BYTES": "1024",  # hasil besar → stream (result_ref)
              "JOB_TIMEOUT": "120"}  # > timeout node 30 dtk, supaya timeout orkestrator yang duluan (FS-08)
    procs["worker"] = stack.start_worker("worker", **common, **login("aiq-worker"))
    assert await procs["worker"].wait_ready(), procs["worker"].log
    clients = {"orchestrator": {"key_sha256": sha(AI_KEY), "kinds": ["*"]}}  # kind lokal saja (D16 ADR)
    gw_env = {**common, "GATEWAY_CLIENTS_JSON": json.dumps(clients), **login("aiq-gateway")}
    procs["gateway"] = stack.start_gateway("gateway", **gw_env)
    assert await procs["gateway"].wait_ready(marker="gateway siap"), procs["gateway"].log
    procs["gateway"].env = gw_env  # type: ignore[attr-defined]  # untuk start ulang (E-4)

    (w / "nats-password").write_text(NATS_PASSWORDS["NATS_ORCHESTRATOR_PASSWORD"])
    (w / "ai-key").write_text(AI_KEY)
    orch_port = free_port()
    orch_clients = {"studio": {"key_sha256": sha(KEYS["studio"]),
                               "scopes": ["runs:read", "runs:write", "runs:approve", "flows:write"]},
                    "n8n": {"key_sha256": sha(KEYS["n8n"]), "scopes": ["runs:write"]},
                    "approve": {"key_sha256": sha(KEYS["approve"]), "scopes": ["runs:approve"]}}
    orch_env = {**env, "NATS_URL": stack.nats_url, "NATS_USER": "aiq-orchestrator",
                "NATS_PASSWORD_FILE": str(w / "nats-password"), "ORCH_CLIENTS_JSON": json.dumps(orch_clients),
                "AI_GATEWAY_URL": f"http://127.0.0.1:{stack.gateway_port}", "AI_GATEWAY_KEY_FILE": str(w / "ai-key"),
                "HTTP_HOST": "127.0.0.1",
                "HTTP_PORT": str(orch_port), "METRICS_PORT": "0", "SCAN_INTERVAL_S": "1", "CANCEL_GRACE_S": "10",
                "RETRY_BASE_S": "1", "RETRY_MAX_S": "2", "INSTANCE_ID": "orch-e2e"}
    procs["orchestrator"] = await start_orch(stack, orch_env, "orchestrator.log")
    for a in AGENTS:
        code, out = await asyncio.to_thread(api, orch_port, "POST", "/v1/agents", a, "studio")
        assert code == 201, out
    for flow_id, graph in FLOWS.items():
        code, out = await asyncio.to_thread(api, orch_port, "POST", "/v1/flows",
                                            {"flow_id": flow_id, "name": flow_id, **graph}, "studio")
        assert code == 201 and not out["problems"], out
    return procs


# --- helper ----------------------------------------------------------------------------------------------------


async def start_orch(stack: ContractStack, env: dict, log_name: str) -> WorkerProc:
    p = WorkerProc(stack._spawn([sys.executable, "-m", "ai_orchestrator"], log_name, env=env),
                   stack.workdir / log_name)
    assert await p.wait_ready(marker="orkestrator siap"), p.log
    p.port, p.env = int(env["HTTP_PORT"]), env  # type: ignore[attr-defined]
    return p


def api(port: int, method: str, path: str, body: dict | None = None, who: str = "studio") -> tuple[int, dict]:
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


async def create(svc: dict, run_id: str, flow: str, text: str) -> dict:
    code, run = await asyncio.to_thread(api, svc["orchestrator"].port, "POST", f"/v1/flows/{flow}/runs",
                                        {"run_id": run_id, "input": {"text": text}}, "n8n")
    assert code == 201, run
    return run


# --- skenario --------------------------------------------------------------------------------------------------


async def test_parallel_condition_approval_flow(stack, svc) -> None:
    """Paralel (riset ‖ kritik) → gabung menerima keduanya → kondisi memilih cabang ya → approval → selesai."""
    await create(svc, "studio1", "studio", "topik kopi")
    run = await wait_status(svc, "studio1", {"awaiting_approval", "failed", "needs_attention"}, 120)
    assert run["status"] == "awaiting_approval", run
    assert run["nodes"]["tolak"]["status"] == "skipped" and run["nodes"]["cek"]["branch"] == "yes"
    (gab,) = stack.llm_calls("gabung")
    assert "riset: ok" in gab["user"] and "kritik: ok" in gab["user"], gab["user"]
    port = svc["orchestrator"].port
    code, run = await asyncio.to_thread(api, port, "POST", "/v1/runs/studio1/nodes/izin/approve",
                                        {"comment": "telegram:1"}, "approve")
    assert code == 200 and run["status"] == "succeeded", run
    code, out = await asyncio.to_thread(api, port, "GET", "/v1/runs/studio1/nodes/out/output")
    assert code == 200 and out["text"] == "gabung: ok", out


async def test_duplicate_dispatch_runs_once(stack, svc) -> None:
    """child_id sama dikirim 3x → 1 inference."""
    gw = ad.AiGateway(f"http://127.0.0.1:{stack.gateway_port}", AI_KEY)
    prompt = "## input\nFS04 sekali saja"
    spec = ad.ChildSpec("ai", "fs04-ai", {"schema_version": 3, "job_id": "fs04-ai", "kind": "general",
                                          "prompt": prompt, "data_class": "sensitive", "system_prompt": "ROLE:fs04",
                                          "metadata": {"step": "fs04"}})
    for _ in range(3):
        assert isinstance(await gw.dispatch(spec), ad.Accepted)
    st = await wait_child(gw, "fs04-ai", 30)
    assert isinstance(st, ad.Succeeded) and st.worker, st
    assert len([c for c in stack.llm_calls("fs04") if c["key"] == sha(prompt)]) == 1
    await gw.aclose()


async def test_timeout_cancel_confirmed_before_retry(stack, svc) -> None:
    """FS-08 + FS-10: attempt 2 baru di-POST setelah gateway mengonfirmasi attempt 1 `cancelled`, walau LLM-nya
    (fake mengabaikan putus koneksi) masih berjalan."""
    await create(svc, "fs08", "slow", "SLOWONCE:45 lambat sekali")
    run = await wait_status(svc, "fs08", {"succeeded", "failed", "needs_attention"}, 180)
    assert run["status"] == "succeeded", run
    first, _second = child_ids(run)
    _, job = await asyncio.to_thread(stack.gateway, "GET", f"/v1/jobs/{first}", None, "gw-e2e")
    assert job["status"] == "cancelled", job
    left_stopping = min(h["at"] for h in run["history"]
                        if h.get("child_id") == first and h["event"] == "child_cancelled")
    calls = stack.llm_calls("lambat")
    assert len(calls) == 2, calls
    assert calls[1]["t"] >= left_stopping, (calls, run["history"])
    assert calls[1]["t"] < calls[0]["t"] + 45, "attempt 2 seharusnya tidak menunggu LLM attempt 1 selesai"


async def test_submit_idempotent_and_conflict(svc) -> None:
    """FS-16: 20 create bersamaan → 1 record; isi beda → 409."""
    port = svc["orchestrator"].port
    body = {"run_id": "fs16", "input": {"text": "FS16"}}
    results = await asyncio.gather(*[asyncio.to_thread(api, port, "POST", "/v1/flows/plain/runs", body)
                                     for _ in range(20)])
    codes = sorted(code for code, _ in results)
    assert codes.count(201) == 1 and set(codes) <= {200, 201}, codes
    assert len({r["run_id"] for _, r in results}) == 1
    code, out = await asyncio.to_thread(api, port, "POST", "/v1/flows/plain/runs", {**body, "input": {"text": "lain"}})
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
        gen = run["nodes"]["gen"]["output"]
        assert gen["text"] is None and gen["ref"] and gen["size"] == 40_000, gen
    code, _ = await asyncio.to_thread(api, port, "POST", "/v1/runs/big-ok/nodes/tahan/approve", {}, "approve")
    assert code == 200
    run = await wait_status(svc, "big-ok", {"succeeded", "failed"}, 60)
    assert run["status"] == "succeeded", run
    (pakai,) = stack.llm_calls("pakai")
    assert "x" * 1000 in pakai["user"]

    nc = await nats.connect(stack.nats_url, user="aiq-admin", password=NATS_PASSWORDS["NATS_ADMIN_PASSWORD"])
    await nc.jetstream().purge_stream("AI_JOBS")
    await nc.close()
    code, _ = await asyncio.to_thread(api, port, "POST", "/v1/runs/big-gone/nodes/tahan/approve", {}, "approve")
    assert code == 200
    run = await wait_status(svc, "big-gone", {"succeeded", "failed"}, 60)
    assert run["status"] == "failed" and run["error"]["code"] == "input_unavailable", run
    assert len(stack.llm_calls("pakai")) == 1  # langkah `pakai` run kedua tidak pernah di-dispatch


async def test_cancel_while_processing(stack, svc) -> None:
    """E-3: cancel run saat node agen `processing` → `cancelled`, job pelaksana `cancelled`, kapasitas dilepas."""
    await create(svc, "e3", "plain", "E3 SLOWONCE:30 proses")
    for _ in range(40):
        if any("E3" in c["user"] for c in stack.llm_calls("biasa")):
            break
        await asyncio.sleep(0.5)
    else:
        raise AssertionError("node e3 tidak pernah sampai ke LLM")
    code, run = await asyncio.to_thread(api, svc["orchestrator"].port, "POST", "/v1/runs/e3/cancel", {}, "n8n")
    assert code == 202 and run["status"] == "cancelling", run
    run = await wait_status(svc, "e3", {"cancelled", "succeeded", "failed", "needs_attention"}, 30)
    assert run["status"] == "cancelled", run
    (child,) = child_ids(run)
    _, job = await asyncio.to_thread(stack.gateway, "GET", f"/v1/jobs/{child}", None, "gw-e2e")
    assert job["status"] == "cancelled", job
    # stack ini tanpa slot pool KV: buktinya kapasitas worker kosong lagi → run berikut selesai walau panggilan LLM
    # e3 (fake mengabaikan putus koneksi) masih tidur ±30 dtk
    await create(svc, "e3-next", "plain", "E3 sesudah cancel")
    run = await wait_status(svc, "e3-next", {"succeeded", "failed", "needs_attention"}, 15)
    assert run["status"] == "succeeded", run


async def test_cancel_while_dispatching_tombstone(stack, svc) -> None:
    """E-4: gateway mati → child tertahan `dispatching`; cancel; gateway hidup → DELETE menulis tombstone,
    run `cancelled`, child tidak pernah dijalankan."""
    gw = svc["gateway"]
    gw.terminate()
    await gw.wait_exit()
    await create(svc, "e4", "plain", "E4 tidak boleh jalan")
    await asyncio.sleep(3)  # beberapa scan: POST child ditolak koneksi, tetap dispatching
    code, run = await asyncio.to_thread(api, svc["orchestrator"].port, "POST", "/v1/runs/e4/cancel", {}, "n8n")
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
    """E-6: kill -9 orkestrator 20 kali pada titik acak (dispatching/waiting/approval) → semua run `succeeded`,
    satu child per node agen, satu panggilan LLM per node."""
    rng = random.Random(6)
    runs = [f"e6-{i}" for i in range(4)]

    async def approve_waiting(ids) -> None:
        for run_id in ids:
            code, run = await asyncio.to_thread(api, svc["orchestrator"].port, "GET", f"/v1/runs/{run_id}")
            if code == 200 and run["status"] == "awaiting_approval":
                await asyncio.to_thread(api, svc["orchestrator"].port, "POST",
                                        f"/v1/runs/{run_id}/nodes/tahan/approve", {}, "approve")

    for k in range(20):
        if k % 5 == 0:
            await create(svc, runs[k // 5], "e6", f"{runs[k // 5]} SLOWONCE:2")
        await asyncio.sleep(rng.uniform(0.2, 2.5))
        old = svc["orchestrator"]
        old.kill()
        await old.wait_exit()
        svc["orchestrator"] = await start_orch(stack, old.env, f"orchestrator-k{k}.log")
        await approve_waiting(runs[: k // 5 + 1])
    for run_id in runs:
        run = await wait_status(svc, run_id, {"awaiting_approval", "succeeded", "failed", "needs_attention"}, 60)
        await approve_waiting([run_id])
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
    code, out = await asyncio.to_thread(api, port, "POST", "/v1/flows/plain/runs",
                                        {"run_id": "fs11-b", "input": {"text": "x"}})
    assert code == 503 and out["error"] == "store_unavailable", out
    await stop
    run = await wait_status(svc, "fs11", {"succeeded", "failed", "needs_attention"}, 120)
    assert run["status"] == "succeeded", run
