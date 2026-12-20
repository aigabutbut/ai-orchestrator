"""API HTTP (CONTRACTS §2) dengan fake KV + fake pelaksana, dan perilaku start `__main__`."""

from __future__ import annotations

import json
import random

import pytest
from aiohttp.test_utils import TestClient, TestServer
from conftest import EXAMPLE, LIMITS, NOW
from fakes import FakeExecutor, FakeKV

from ai_orchestrator import __main__ as main_mod
from ai_orchestrator import adapters as ad
from ai_orchestrator.api import Api
from ai_orchestrator.config import Clients, key_hash
from ai_orchestrator.engine import Engine
from ai_orchestrator.pipelines import load_pipelines
from ai_orchestrator.store import RunStore

KEYS = {"n8n": "k-n8n", "n8n-approve": "k-approve", "owner": "k-owner", "dash": "k-dash"}
CLIENTS_JSON = json.dumps({
    "n8n": {"key_sha256": key_hash(KEYS["n8n"]), "scopes": ["runs:write"]},
    "n8n-approve": {"key_sha256": key_hash(KEYS["n8n-approve"]), "scopes": ["runs:approve"]},
    "owner": {"key_sha256": key_hash(KEYS["owner"]), "scopes": ["runs:write", "runs:approve"]},
    "dash": {"key_sha256": key_hash(KEYS["dash"]), "scopes": ["runs:read"]},
})
BODY = {"run_id": "issue-42", "pipeline": "coffeetip-factory",
        "input": {"text": "issue #42: tombol sawer", "repo": "aigabutbut/coffeetip"}}


class Env:
    def __init__(self) -> None:
        self.kv, self.ex, self.now = FakeKV(), FakeExecutor(), [NOW]
        self.store = RunStore(self.kv)
        self.engine = Engine(self.store, {"ai": self.ex, "agent": self.ex}, clock=lambda: self.now[0],
                             rng=random.Random(0))
        self.api = Api(self.store, self.engine, load_pipelines(EXAMPLE, **LIMITS), Clients.parse(CLIENTS_JSON))


@pytest.fixture
async def env():
    e = Env()
    client = TestClient(TestServer(e.api.app()))
    await client.start_server()
    e.client = client
    yield e
    await client.close()


async def call(env, method: str, path: str, who: str | None = "n8n", body=None):
    headers = {"Authorization": f"Bearer {KEYS[who]}"} if who else {}
    resp = await env.client.request(method, path, json=body, headers=headers)
    return resp.status, await resp.json()


# --- auth ------------------------------------------------------------------------------------------------


async def test_healthz_without_auth(env):
    status, body = await call(env, "GET", "/healthz", who=None)
    assert status == 200 and body["store"] is True and body["leader"] is True
    assert body["counts"] == {"running": 0, "awaiting_approval": 0, "cancelling": 0, "needs_attention": 0}


async def test_missing_or_wrong_key_is_401(env):
    assert (await call(env, "GET", "/v1/runs/x", who=None))[0] == 401
    resp = await env.client.get("/v1/runs/x", headers={"Authorization": "Bearer salah"})
    assert resp.status == 401 and (await resp.json())["error"] == "unauthorized"


async def test_scope_enforced(env):
    assert (await call(env, "POST", "/v1/runs", who="n8n-approve", body=BODY))[1]["error"] == "forbidden"
    await call(env, "POST", "/v1/runs", body=BODY)
    assert (await call(env, "POST", "/v1/runs/issue-42/approve", who="n8n"))[0] == 403
    assert (await call(env, "POST", "/v1/runs/issue-42/cancel", who="n8n-approve"))[0] == 403
    assert (await call(env, "GET", "/v1/runs/issue-42", who="n8n-approve"))[0] == 200


# --- create ----------------------------------------------------------------------------------------------


async def test_create_then_idempotent_then_conflict(env):
    status, run = await call(env, "POST", "/v1/runs", body=BODY)
    assert status == 201 and run["run_id"] == "issue-42" and run["label"] == "running/dispatching"
    assert run["data_class"] == "sensitive" and run["history"][0]["from"] == "-"
    status, again = await call(env, "POST", "/v1/runs", body=BODY)
    assert status == 200 and again == run
    other = {**BODY, "input": {**BODY["input"], "text": "isi lain"}}
    status, body = await call(env, "POST", "/v1/runs", body=other)
    assert status == 409 and body["error"] == "run_id_conflict"
    assert len(env.kv.data) == 1


@pytest.mark.parametrize("body", [
    {**BODY, "extra": 1},
    {**BODY, "data_class": "rahasia"},
    {**BODY, "input": {"text": ""}},
    {**BODY, "input": {"text": "x"}},  # pipeline punya langkah agent → repo wajib
    {**BODY, "run_id": "bad id!"},
    "bukan objek",
])
async def test_create_invalid_is_400(env, body):
    status, out = await call(env, "POST", "/v1/runs", body=body)
    assert status == 400 and out["error"] == "invalid_request"


async def test_create_unknown_pipeline_is_404(env):
    status, out = await call(env, "POST", "/v1/runs", body={**BODY, "pipeline": "tidak-ada"})
    assert status == 404 and out["error"] == "pipeline_not_found"


async def test_create_without_run_id_gets_uuid(env):
    body = {k: v for k, v in BODY.items() if k != "run_id"}
    status, run = await call(env, "POST", "/v1/runs", body=body)
    assert status == 201 and len(run["run_id"]) == 32


async def test_store_down_is_503(env):
    def down(op, key):
        raise TimeoutError("nats: timeout")

    env.kv.before_write = down
    resp = await env.client.post("/v1/runs", json=BODY, headers={"Authorization": f"Bearer {KEYS['n8n']}"})
    assert resp.status == 503 and resp.headers["Retry-After"] == "5"
    assert (await resp.json())["error"] == "store_unavailable"


# --- get / cancel / approve / reject ---------------------------------------------------------------------


async def test_get_unknown_is_404(env):
    status, out = await call(env, "GET", "/v1/runs/tidak-ada")
    assert status == 404 and out["error"] == "not_found"
    assert (await call(env, "POST", "/v1/runs/tidak-ada/cancel"))[0] == 404


async def test_cancel_while_dispatching_then_cancelled(env):
    await call(env, "POST", "/v1/runs", body=BODY)
    status, run = await call(env, "POST", "/v1/runs/issue-42/cancel", body={"reason": "salah issue"})
    assert status == 202 and run["status"] == "cancelling"
    assert run["history"][-1]["by"] == "n8n" and run["history"][-1]["detail"] == "salah issue"
    await env.engine.scan()  # cancel_child (tombstone) lalu status cancelled terbaca
    await env.engine.scan()
    status, run = await call(env, "GET", "/v1/runs/issue-42")
    assert run["status"] == "cancelled"
    status, _ = await call(env, "POST", "/v1/runs/issue-42/cancel")
    assert status == 200  # cancel ulang pada run cancelled = idempoten


async def test_approve_reject_wrong_status_is_409(env):
    await call(env, "POST", "/v1/runs", body=BODY)
    status, out = await call(env, "POST", "/v1/runs/issue-42/approve", who="n8n-approve", body={"comment": "ok"})
    assert status == 409 and out["error"] == "invalid_transition"
    assert (await call(env, "POST", "/v1/runs/issue-42/reject", who="n8n-approve"))[0] == 409


async def drive_to_review(env) -> None:
    await call(env, "POST", "/v1/runs", body=BODY)
    await env.engine.scan()
    for text in ("rencana", "DIFF", json.dumps({"passed": True}), "aman"):
        (cid,) = env.ex.active()
        env.ex.finish(cid, ad.Succeeded(text))
        await env.engine.scan()


async def test_approve_from_telegram_flow(env):
    await drive_to_review(env)
    status, run = await call(env, "GET", "/v1/runs/issue-42", who="n8n-approve")
    assert run["status"] == "awaiting_approval"
    status, run = await call(env, "POST", "/v1/runs/issue-42/approve", who="n8n-approve",
                             body={"comment": "telegram:12345"})
    assert status == 200 and run["status"] == "succeeded"
    assert run["decision"]["by"] == "n8n-approve" and run["decision"]["comment"] == "telegram:12345"
    assert (await call(env, "POST", "/v1/runs/issue-42/cancel"))[0] == 409  # sudah succeeded


async def test_reject(env):
    await drive_to_review(env)
    status, run = await call(env, "POST", "/v1/runs/issue-42/reject", who="owner", body={"comment": "kurang tes"})
    assert status == 200 and run["status"] == "failed" and run["error"]["code"] == "rejected_by_reviewer"


async def test_healthz_counts(env):
    await drive_to_review(env)
    _, body = await call(env, "GET", "/healthz", who=None)
    assert body["counts"]["awaiting_approval"] == 1


async def test_list_runs_summary_and_read_scope(env):
    await drive_to_review(env)
    second = {**BODY, "run_id": "issue-43", "input": {**BODY["input"], "text": "x" * 500}}
    env.now[0] += 10
    await call(env, "POST", "/v1/runs", body=second)
    status, body = await call(env, "GET", "/v1/runs", who="dash")
    assert status == 200 and body["total"] == 2
    newest, older = body["runs"]
    assert newest["run_id"] == "issue-43" and len(newest["input_preview"]) == 120  # terbaru dulu, input dipotong
    assert older["status"] == "awaiting_approval"
    assert [s["state"] for s in older["steps"]] == ["done", "done", "done", "done", "active"]
    assert "outputs" not in older and "history" not in older  # tanpa diff/output
    status, body = await call(env, "GET", "/v1/runs?status=awaiting_approval&limit=5", who="dash")
    assert [r["run_id"] for r in body["runs"]] == ["issue-42"]
    assert (await call(env, "GET", "/v1/runs/issue-42", who="dash"))[0] == 200


async def test_read_scope_cannot_write(env):
    assert (await call(env, "POST", "/v1/runs", who="dash", body=BODY))[0] == 403
    await call(env, "POST", "/v1/runs", body=BODY)
    assert (await call(env, "POST", "/v1/runs/issue-42/cancel", who="dash", body={}))[0] == 403
    assert (await call(env, "POST", "/v1/runs/issue-42/approve", who="dash", body={}))[0] == 403


@pytest.mark.parametrize("query", ["limit=abc", "status=bogus"])
async def test_list_runs_bad_query_is_400(env, query):
    assert (await call(env, "GET", "/v1/runs?" + query, who="dash"))[0] == 400


# --- start proses ----------------------------------------------------------------------------------------


def test_main_refuses_without_clients(monkeypatch):
    monkeypatch.delenv("ORCH_CLIENTS_JSON", raising=False)
    assert main_mod.main() == 2


@pytest.mark.parametrize("raw", ["{}", "[]", '{"Bad": {"key_sha256": "x", "scopes": ["runs:write"]}}',
                                 '{"a": {"key_sha256": "' + "0" * 64 + '", "scopes": ["runs:admin"]}}'])
def test_main_refuses_invalid_clients(monkeypatch, raw):
    monkeypatch.setenv("ORCH_CLIENTS_JSON", raw)
    assert main_mod.main() == 2


def test_main_refuses_invalid_pipelines(monkeypatch, tmp_path):
    bad = tmp_path / "p.json"
    bad.write_text('{"schema_version": 1, "pipelines": {"x": {"steps": []}}}')
    monkeypatch.setenv("ORCH_CLIENTS_JSON", CLIENTS_JSON)
    monkeypatch.setenv("PIPELINES_FILE", str(bad))
    assert main_mod.main() == 2


def test_main_nats_unreachable_exits_1(monkeypatch):
    monkeypatch.setenv("ORCH_CLIENTS_JSON", CLIENTS_JSON)
    monkeypatch.setenv("PIPELINES_FILE", str(EXAMPLE))
    monkeypatch.setenv("NATS_URL", "nats://127.0.0.1:1")
    monkeypatch.setenv("NATS_CONNECT_TIMEOUT", "1")
    monkeypatch.setenv("METRICS_PORT", "0")
    assert main_mod.main() == 1
