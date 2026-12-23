"""Adapter HTTP gateway dengan transport palsu (ACCEPTANCE §5 A-1..A-6).

Respons disalin dari bentuk `job_view`/`run_view` gateway ai-queue-worker @ eedd8aa. Ini BUKAN bukti
kompatibilitas: bukti ada di E2E langkah 6.
"""

from __future__ import annotations

import json

import httpx
import pytest

from ai_orchestrator import adapters as ad

KEY = "k-uji"


def job_view(status: str, *, output: str | None = None, error: str | None = None) -> dict:
    """Bentuk `ai_worker.gateway.job_view`."""
    result = None if output is None else {
        "schema_version": 1, "job_id": "o-r1-0-1", "status": "completed", "output": output, "output_type": "text",
        "attempt": 1, "llm_attempts": 1, "duration_ms": 10, "worker_id": "w", "completed_at": "2026-12-10T00:00:00Z",
        "metadata": {}}
    return {"job_id": "o-r1-0-1", "status": status, "attempts": 1, "error": error, "result": result,
            "result_stored": True if status == "completed" else None, "updated_at": "2026-12-10T00:00:00+00:00"}


def run_view(status: str, *, passed: bool | None = None, error: str | None = None) -> dict:
    """Bentuk `agent_runner.gateway.run_view`."""
    result = None if passed is None else {
        "schema_version": 1, "job_id": "o-r1-2-1", "repo": "aigabutbut/coffeetip", "ref": "main", "commit": "abc123",
        "task": "test", "passed": passed, "summary": "12 lulus" if passed else "2 tes merah", "steps": [],
        "patch_applied": True, "duration_ms": 10, "attempt": 1, "runner_id": "r", "metadata": {},
        "completed_at": "2026-12-10T00:00:00Z"}
    return {"job_id": "o-r1-2-1", "status": status, "attempts": 1, "error": error, "result": result,
            "updated_at": "2026-12-10T00:00:00+00:00"}


class Server:
    """Transport palsu: antrean respons + rekaman request."""

    def __init__(self, *replies) -> None:
        self.replies = list(replies)
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        reply = self.replies.pop(0)
        if isinstance(reply, Exception):
            raise reply
        code, body = reply
        return httpx.Response(code, json=body)


def gw(cls, server: Server):
    return cls("http://gw:8091/", KEY, client=httpx.AsyncClient(transport=httpx.MockTransport(server)))


AI_SPEC = ad.ChildSpec("ai", "o-r1-0-1", {"schema_version": 3, "job_id": "o-r1-0-1", "kind": "analysis",
                                          "prompt": "## input\nx", "data_class": "sensitive", "metadata": {}})
AGENT_SPEC = ad.ChildSpec("agent", "o-r1-2-1", {"schema_version": 1, "job_id": "o-r1-2-1",
                                                "repo": "aigabutbut/coffeetip", "ref": "main", "task": "test",
                                                "patch": "DIFF", "metadata": {}})


# --- dispatch (A-1, A-2, A-6) ----------------------------------------------------------------------------


@pytest.mark.parametrize(("cls", "spec", "path"), [(ad.AiGateway, AI_SPEC, "/v1/jobs"),
                                                   (ad.AgentGateway, AGENT_SPEC, "/v1/runs")])
async def test_dispatch_posts_body_as_is_with_bearer(cls, spec, path):
    srv = Server((202, {"status": "queued"}))
    assert await gw(cls, srv).dispatch(spec) == ad.Accepted()
    req = srv.requests[0]
    assert req.method == "POST" and req.url.path == path and req.url.host == "gw"
    assert req.headers["Authorization"] == f"Bearer {KEY}"
    assert json.loads(req.content) == spec.body


@pytest.mark.parametrize(("code", "expected"), [
    (200, ad.Accepted), (202, ad.Accepted),
    (400, ad.Rejected), (401, ad.Rejected), (403, ad.Rejected), (404, ad.Rejected), (409, ad.Rejected),
    (408, ad.Transient), (429, ad.Transient), (500, ad.Transient), (503, ad.Transient),
])
async def test_dispatch_status_codes(code, expected):
    srv = Server((code, {"error": "alasan"}))
    out = await gw(ad.AiGateway, srv).dispatch(AI_SPEC)
    assert isinstance(out, expected)
    if expected is ad.Rejected:
        assert out.error == f"HTTP {code}: alasan"


@pytest.mark.parametrize("exc", [httpx.ConnectError("refused"), httpx.ReadTimeout("lambat")])
async def test_dispatch_network_error_is_transient(exc):
    assert isinstance(await gw(ad.AiGateway, Server(exc)).dispatch(AI_SPEC), ad.Transient)


# --- status (A-3) -----------------------------------------------------------------------------------------


@pytest.mark.parametrize(("code", "view", "expected"), [
    (202, job_view("queued"), ad.Pending()),
    (202, job_view("processing"), ad.Pending()),
    (202, job_view("retry_wait"), ad.Pending()),
    (200, job_view("completed", output="rencana"), ad.Succeeded("rencana", "w")),
    (200, job_view("completed"), ad.Failed("completed tanpa hasil terbaca (result_ref hilang)")),
    (200, job_view("failed", error="dlq: llm 500"), ad.Failed("dlq: llm 500")),
    (200, job_view("cancelled"), ad.Cancelled()),
    (404, job_view("unknown"), ad.Missing()),
])
async def test_ai_status_mapping(code, view, expected):
    srv = Server((code, view))
    assert await gw(ad.AiGateway, srv).status("o-r1-0-1") == expected
    assert srv.requests[0].method == "GET" and srv.requests[0].url.path == "/v1/jobs/o-r1-0-1"


@pytest.mark.parametrize(("code", "view", "expected"), [
    (202, run_view("queued"), ad.Pending()),
    (202, run_view("running"), ad.Pending()),
    (202, run_view("retry_wait"), ad.Pending()),
    (200, run_view("completed", passed=False), ad.ChecksFailed("2 tes merah")),
    (200, run_view("failed", error="docker gagal"), ad.Failed("docker gagal")),
    (200, run_view("cancelled"), ad.Cancelled()),
    (404, run_view("unknown"), ad.Missing()),
])
async def test_agent_status_mapping(code, view, expected):
    assert await gw(ad.AgentGateway, Server((code, view))).status("o-r1-2-1") == expected


async def test_agent_passed_output_is_json_summary():
    out = await gw(ad.AgentGateway, Server((200, run_view("completed", passed=True)))).status("o-r1-2-1")
    assert isinstance(out, ad.Succeeded)
    assert json.loads(out.text) == {"passed": True, "summary": "12 lulus", "commit": "abc123"}


@pytest.mark.parametrize("reply", [(200, job_view("aneh")), (503, {"status": "unavailable"}),
                                   (401, {"error": "unauthorized"}), (500, {"error": "x"}),
                                   httpx.ConnectError("putus")])
async def test_status_unknown_or_error_is_transient(reply):
    assert isinstance(await gw(ad.AiGateway, Server(reply)).status("o-r1-0-1"), ad.Transient)


# --- cancel (A-4) -----------------------------------------------------------------------------------------


@pytest.mark.parametrize(("code", "expected"), [(200, ad.Cancelled()), (202, ad.Cancelling()),
                                                (409, ad.AlreadyTerminal())])
async def test_cancel_mapping(code, expected):
    srv = Server((code, job_view("cancelled")))
    assert await gw(ad.AiGateway, srv).cancel("o-r1-0-1", "timeout langkah") == expected
    req = srv.requests[0]
    assert req.method == "DELETE" and req.url.path == "/v1/jobs/o-r1-0-1"
    assert req.url.params["reason"] == "timeout langkah"


@pytest.mark.parametrize("reply", [(403, {"reason": "cancel_disabled"}), (503, {}), httpx.ReadTimeout("x")])
async def test_cancel_other_is_transient(reply):
    assert isinstance(await gw(ad.AgentGateway, Server(reply)).cancel("o-r1-2-1", "x"), ad.Transient)


# --- fetch_output (A-5) -----------------------------------------------------------------------------------


@pytest.mark.parametrize(("reply", "expected"), [
    ((200, job_view("completed", output="besar")), "besar"),
    ((404, job_view("unknown")), ad.Missing()),
    ((200, job_view("completed")), ad.Missing()),  # result_ref hilang dari stream
    ((200, job_view("failed", error="x")), ad.Missing()),
])
async def test_fetch_output(reply, expected):
    assert await gw(ad.AiGateway, Server(reply)).fetch_output("o-r1-0-1") == expected


async def test_fetch_output_transient():
    assert isinstance(await gw(ad.AiGateway, Server((503, {}))).fetch_output("o-r1-0-1"), ad.Transient)


# --- key dari file ----------------------------------------------------------------------------------------


async def test_key_from_file_strips_newline(tmp_path):
    f = tmp_path / "key"
    f.write_text(KEY + "\n")
    srv = Server((202, {}))
    g = ad.AiGateway.from_key_file("http://gw:8091", f,
                                   client=httpx.AsyncClient(transport=httpx.MockTransport(srv)))
    await g.dispatch(AI_SPEC)
    assert srv.requests[0].headers["Authorization"] == f"Bearer {KEY}"
    await g.aclose()


async def test_engine_spec_body_is_accepted_by_adapter():
    """Body yang dibangun engine lewat adapter apa adanya, tanpa `routing` (run sensitive)."""
    from conftest import start
    from fakes import FakeKV

    from ai_orchestrator.engine import Engine
    from ai_orchestrator.store import Stores

    run = start().run
    spec = await Engine(Stores(FakeKV()), None).child_spec(run, "riset")
    srv = Server((202, {}))
    await gw(ad.AiGateway, srv).dispatch(spec)
    body = json.loads(srv.requests[0].content)
    assert body["schema_version"] == 3 and body["job_id"] == "o-r1-riset-1" and body["kind"] == "analysis"
    assert body["data_class"] == "sensitive" and "routing" not in body and "model" not in body


@pytest.mark.parametrize("reply,expected", [
    ((200, {"status": "failed", "partial": "setengah"}), "setengah"),
    ((200, {"status": "failed", "partial": None}), None),
    ((200, {"status": "failed"}), None), ((404, {"status": "unknown"}), None)])
async def test_fetch_partial(reply, expected):
    assert await gw(ad.AiGateway, Server(reply)).fetch_partial("o-r1-0-1") == expected
