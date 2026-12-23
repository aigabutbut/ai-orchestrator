"""API HTTP v2 dengan fake KV + fake pelaksana: CRUD agen/flow, revisi, run, approval per node, scope, start proses."""

from __future__ import annotations

import json
import random

import pytest
from aiohttp.test_utils import TestClient, TestServer
from conftest import AGENTS, BRANCH, LINEAR, NOW
from fakes import FakeExecutor, FakeKV

from ai_orchestrator import __main__ as main_mod
from ai_orchestrator import adapters as ad
from ai_orchestrator.api import Api
from ai_orchestrator.config import Clients, key_hash
from ai_orchestrator.engine import Engine
from ai_orchestrator.store import Stores

KEYS = {"n8n": "k-n8n", "approve": "k-approve", "dash": "k-dash", "studio": "k-studio"}
CLIENTS_JSON = json.dumps({
    "n8n": {"key_sha256": key_hash(KEYS["n8n"]), "scopes": ["runs:write"]},
    "approve": {"key_sha256": key_hash(KEYS["approve"]), "scopes": ["runs:approve"]},
    "dash": {"key_sha256": key_hash(KEYS["dash"]), "scopes": ["runs:read"]},
    "studio": {"key_sha256": key_hash(KEYS["studio"]),
               "scopes": ["runs:read", "runs:write", "runs:approve", "flows:write"]},
})


class Env:
    def __init__(self) -> None:
        self.kv, self.ex, self.now = FakeKV(), FakeExecutor(), [NOW]
        self.stores = Stores(self.kv)
        self.engine = Engine(self.stores, self.ex, clock=lambda: self.now[0], rng=random.Random(0))
        self.api = Api(self.stores, self.engine, Clients.parse(CLIENTS_JSON))


@pytest.fixture
async def env():
    e = Env()
    client = TestClient(TestServer(e.api.app()))
    await client.start_server()
    e.client = client
    yield e
    await client.close()


async def call(env, method: str, path: str, who: str | None = "studio", body=None):
    headers = {"Authorization": f"Bearer {KEYS[who]}"} if who else {}
    resp = await env.client.request(method, path, json=body, headers=headers)
    return resp.status, await resp.json()


async def seed(env, graph=None, flow_id="f1", data_class="sensitive"):
    for a in AGENTS.values():
        await call(env, "POST", "/v1/agents", body=a.model_dump(mode="json", exclude={"updated_at"}))
    status, body = await call(env, "POST", "/v1/flows", body={"flow_id": flow_id, "name": "Uji",
                                                               "data_class": data_class, **(graph or LINEAR)})
    assert status == 201, body
    return body


# --- auth ----------------------------------------------------------------------------------------------------


async def test_healthz_without_auth(env):
    status, body = await call(env, "GET", "/healthz", who=None)
    assert status == 200 and body["version"] == 2 and body["counts"]["running"] == 0


async def test_missing_key_is_401_and_scopes_enforced(env):
    assert (await call(env, "GET", "/v1/flows", who=None))[0] == 401
    await seed(env)
    for who in ("dash", "n8n", "approve"):
        assert (await call(env, "GET", "/v1/flows", who=who))[0] == 200
        assert (await call(env, "POST", "/v1/agents", who=who, body={"name": "x"}))[0] == 403
    assert (await call(env, "POST", "/v1/flows/f1/runs", who="dash", body={"input": {"text": "a"}}))[0] == 403
    assert (await call(env, "POST", "/v1/flows/f1/runs", who="n8n", body={"input": {"text": "a"}}))[0] == 201


# --- agen ------------------------------------------------------------------------------------------------------


async def test_agent_crud_with_revision(env):
    status, a = await call(env, "POST", "/v1/agents", body={"name": "Penerjemah", "kind": "general"})
    assert status == 201 and a["agent_id"].startswith("a-") and a["revision"] >= 1
    aid = a["agent_id"]
    stale = a["revision"]
    status, a2 = await call(env, "PUT", f"/v1/agents/{aid}", body={**a, "role": "EN→ID"})
    assert status == 200 and a2["role"] == "EN→ID" and a2["revision"] > stale
    status, body = await call(env, "PUT", f"/v1/agents/{aid}", body={**a, "role": "basi"})
    assert status == 409 and body["error"] == "revision_conflict" and body["detail"]["current"] == a2["revision"]
    assert (await call(env, "POST", "/v1/agents", body={"agent_id": aid, "name": "dobel"}))[0] == 409
    assert (await call(env, "PUT", f"/v1/agents/{aid}", body={**a2, "kind": "BAD KIND"}))[0] == 400
    _, lst = await call(env, "GET", "/v1/agents")
    assert [x["name"] for x in lst["agents"]] == ["Penerjemah"]
    assert (await call(env, "DELETE", f"/v1/agents/{aid}"))[0] == 200
    assert (await call(env, "GET", f"/v1/agents/{aid}"))[0] == 404


async def test_agent_in_use_cannot_be_deleted(env):
    await seed(env)
    status, body = await call(env, "DELETE", "/v1/agents/riset")
    assert status == 409 and body["detail"]["flows"] == ["Uji"]


# --- flow ------------------------------------------------------------------------------------------------------


async def test_flow_draft_saved_with_problems_and_versions(env):
    status, f = await call(env, "POST", "/v1/flows", body={"name": "Draf", "nodes": [{"id": "in", "type": "input"}]})
    assert status == 201 and f["flow_id"].startswith("f-")
    assert "flow butuh minimal satu node output" in [p["message"] for p in f["problems"]]
    fid, rev = f["flow_id"], f["revision"]
    _, lst = await call(env, "GET", "/v1/flows")
    assert lst["flows"][0]["problems"] == len(f["problems"])
    status, f2 = await call(env, "PUT", f"/v1/flows/{fid}", body={**f, "name": "Draf 2"})
    assert status == 200 and f2["name"] == "Draf 2"
    assert (await call(env, "PUT", f"/v1/flows/{fid}", body={**f, "name": "basi"}))[0] == 409
    _, vers = await call(env, "GET", f"/v1/flows/{fid}/versions")
    assert [v["revision"] for v in vers["versions"]] == [rev]
    status, old = await call(env, "GET", f"/v1/flows/{fid}/versions/{rev}")
    assert status == 200 and old["name"] == "Draf"
    assert (await call(env, "PUT", f"/v1/flows/{fid}", body={"name": "tanpa revisi"}))[0] == 409
    assert (await call(env, "DELETE", f"/v1/flows/{fid}"))[0] == 200
    assert (await call(env, "GET", f"/v1/flows/{fid}"))[0] == 404


# --- run -------------------------------------------------------------------------------------------------------


async def test_run_invalid_flow_400_and_missing_404(env):
    await call(env, "POST", "/v1/flows", body={"flow_id": "kosong", "name": "x"})
    status, body = await call(env, "POST", "/v1/flows/kosong/runs", body={"input": {"text": "a"}})
    assert status == 400 and body["error"] == "flow_invalid" and body["detail"]
    assert (await call(env, "POST", "/v1/flows/tidakada/runs", body={"input": {"text": "a"}}))[0] == 404
    assert (await call(env, "POST", "/v1/flows/kosong/runs", body={"input": {"text": ""}}))[0] == 400


async def test_shared_prompt_reaches_every_agent_and_is_frozen(env):
    await seed(env)
    body = {"run_id": "aturan-1", "input": {"text": "topik"}, "shared_prompt": " ATURAN \n"}
    status, run = await call(env, "POST", "/v1/flows/f1/runs", body=body)
    prompts = [a["system_prompt"] for a in run["flow"]["agents"].values()]
    assert status == 201 and prompts and all(p.startswith("ATURAN\n\nROLE:") for p in prompts)
    assert (await call(env, "POST", "/v1/flows/f1/runs", body=body))[0] == 200
    assert (await call(env, "POST", "/v1/flows/f1/runs", body={**body, "shared_prompt": "LAIN"}))[0] == 409
    assert (await call(env, "GET", "/v1/runs/aturan-1"))[1]["flow"]["agents"] == run["flow"]["agents"]
    agents = (await call(env, "GET", "/v1/agents"))[1]["agents"]
    assert not any("ATURAN" in a["system_prompt"] for a in agents)  # profil asli tidak ikut berubah
    assert (await call(env, "POST", "/v1/flows/f1/runs", body={**body, "shared_prompt": "x" * 8001}))[0] == 400


async def test_run_idempotent_and_conflict(env):
    await seed(env)
    body = {"run_id": "issue-1", "input": {"text": "topik"}}
    assert (await call(env, "POST", "/v1/flows/f1/runs", body=body))[0] == 201
    assert (await call(env, "POST", "/v1/flows/f1/runs", body=body))[0] == 200
    status, err = await call(env, "POST", "/v1/flows/f1/runs", body={**body, "input": {"text": "lain"}})
    assert status == 409 and err["error"] == "run_id_conflict"


async def test_run_to_completion_list_and_node_output(env):
    await seed(env)
    _, run = await call(env, "POST", "/v1/flows/f1/runs", body={"run_id": "r1", "input": {"text": "kopi"}})
    assert run["nodes"]["riset"]["phase"] == "dispatching"
    await env.engine.scan()
    assert (await call(env, "GET", "/v1/runs/r1/nodes/riset/output"))[0] == 409  # belum selesai
    env.ex.finish("o-r1-riset-1", ad.Succeeded("fakta", "ai-heavy-worker-pc"))
    await env.engine.scan()
    env.ex.finish("o-r1-tulis-1", ad.Succeeded("artikel"))
    await env.engine.scan()
    status, out = await call(env, "GET", "/v1/runs/r1/nodes/out/output", who="dash")
    assert status == 200 and out["text"] == "artikel"
    _, run = await call(env, "GET", "/v1/runs/r1", who="dash")
    assert [h["by"] for h in run["history"] if h["event"] == "child_succeeded"] == ["ai-heavy-worker-pc", None]
    status, lst = await call(env, "GET", "/v1/runs?flow=f1&status=succeeded", who="dash")
    (s,) = lst["runs"]
    assert s["status"] == "succeeded" and s["nodes"]["tulis"]["status"] == "done" and s["flow_name"] == "Uji"
    assert "history" not in s and "flow" not in s
    assert (await call(env, "GET", "/v1/runs?status=bogus"))[0] == 400


async def test_approval_per_node_and_cancel(env):
    await seed(env, BRANCH)
    await call(env, "POST", "/v1/flows/f1/runs", body={"run_id": "r1", "input": {"text": "URGENT"}})
    await env.engine.scan()
    _, run = await call(env, "GET", "/v1/runs/r1")
    assert run["status"] == "awaiting_approval"
    assert (await call(env, "POST", "/v1/runs/r1/nodes/izin/approve", who="dash", body={}))[0] == 403
    assert (await call(env, "POST", "/v1/runs/r1/nodes/tulis/approve", body={}))[0] == 409
    status, run = await call(env, "POST", "/v1/runs/r1/nodes/izin/approve", who="approve", body={"comment": "ok"})
    assert status == 200 and run["status"] == "succeeded" and run["nodes"]["izin"]["decision"]["by"] == "approve"
    await call(env, "POST", "/v1/flows/f1/runs", body={"run_id": "r2", "input": {"text": "santai"}})
    await env.engine.scan()
    status, run = await call(env, "POST", "/v1/runs/r2/cancel", who="n8n", body={})
    assert status == 202 and run["status"] == "cancelling"
    assert (await call(env, "POST", "/v1/runs/tidakada/cancel", body={}))[0] == 404


# --- start proses ----------------------------------------------------------------------------------------


def test_main_refuses_without_clients(monkeypatch):
    monkeypatch.delenv("ORCH_CLIENTS_JSON", raising=False)
    assert main_mod.main() == 2


@pytest.mark.parametrize("raw", ["{}", "[]", '{"Bad": {"key_sha256": "x", "scopes": ["runs:write"]}}',
                                 '{"a": {"key_sha256": "' + "0" * 64 + '", "scopes": ["runs:admin"]}}'])
def test_main_refuses_invalid_clients(monkeypatch, raw):
    monkeypatch.setenv("ORCH_CLIENTS_JSON", raw)
    assert main_mod.main() == 2


def test_main_nats_unreachable_exits_1(monkeypatch):
    monkeypatch.setenv("ORCH_CLIENTS_JSON", CLIENTS_JSON)
    monkeypatch.setenv("PIPELINES_FILE", "/tidak/ada.json")  # env lama dari compose diabaikan
    monkeypatch.setenv("NATS_URL", "nats://127.0.0.1:1")
    monkeypatch.setenv("NATS_CONNECT_TIMEOUT", "1")
    monkeypatch.setenv("METRICS_PORT", "0")
    assert main_mod.main() == 1
