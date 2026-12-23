"""HTTP API v2 (docs/v2.md): aiohttp, Bearer per klien + scope; pola gateway ai-queue-worker.

Profil agen & flow = dokumen KV dengan revisi (PUT wajib membawa `revision` terakhir: dua editor tidak saling menimpa).
Run ditulis lewat `Engine.apply` (decide + CAS), jadi API dan pemindai memakai jalur yang sama. Setiap aksi tulis
dicatat di log audit (`client`, `action`, `id`, `outcome`).
"""

from __future__ import annotations

import logging
import secrets
import uuid
from collections import Counter
from typing import Any

import nats.errors
from aiohttp import web
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from .config import Clients
from .engine import Engine, Unavailable
from .graph import fingerprint, problems, snapshot
from .machine import Event, new_run
from .models import RUN_ID_PATTERN, TERMINAL, AgentProfile, Flow, Run, RunInput, RunStatus
from .store import Conflict, Stores

log = logging.getLogger(__name__)

CLIENT: web.RequestKey[str] = web.RequestKey("orch_client", str)
STORE_ERRORS = (TimeoutError, nats.errors.Error, Conflict)  # Conflict di sini = CAS menyerah setelah 5x
READ = ("runs:read", "runs:write", "runs:approve", "flows:write")
LIST_MAX = 100
PREVIEW_CHARS = 120


class CreateRun(BaseModel):
    model_config = ConfigDict(extra="forbid")
    run_id: str | None = Field(default=None, pattern=RUN_ID_PATTERN)
    input: RunInput
    shared_prompt: str = Field(default="", max_length=8000)  # aturan bersama, ditaruh sebelum prompt tiap agen


class Decide(BaseModel):
    model_config = ConfigDict(extra="forbid")
    comment: str | None = Field(default=None, max_length=1000)
    reason: str | None = Field(default=None, max_length=1000)


def err(status: int, code: str, detail: Any = "", **headers: str) -> web.Response:
    return web.json_response({"error": code, "detail": detail}, status=status, headers=headers or None)


def view(run: Run) -> dict[str, Any]:
    return {**run.model_dump(mode="json", by_alias=True), "label": run.label}


def summary(run: Run) -> dict[str, Any]:
    """Ringkasan daftar run: tanpa output/riwayat/salinan flow; input dipotong."""
    return {
        "run_id": run.run_id, "flow_id": run.flow.flow.flow_id, "flow_name": run.flow.flow.name,
        "status": str(run.status), "data_class": run.data_class, "input_preview": run.input.text[:PREVIEW_CHARS],
        "nodes": {nid: {"status": st.status, "phase": st.phase and str(st.phase), "attempt": st.attempt,
                        "branch": st.branch} for nid, st in run.nodes.items()},
        "awaiting": [nid for nid, st in run.nodes.items() if st.status == "awaiting"],
        "error": run.error.model_dump(mode="json") if run.error else None,
        "created_at": run.created_at, "updated_at": run.updated_at, "finished_at": run.finished_at,
    }


def _new_id(prefix: str) -> str:
    return f"{prefix}-{secrets.token_hex(4)}"


class Api:
    def __init__(self, stores: Stores, engine: Engine, clients: Clients) -> None:
        self.stores = stores
        self.engine = engine
        self.clients = clients

    def app(self) -> web.Application:
        app = web.Application(middlewares=[self._auth, self._errors], client_max_size=512 * 1024)
        r = app.router
        r.add_get("/healthz", self.healthz)
        r.add_get("/v1/agents", self.agents_list)
        r.add_post("/v1/agents", self.agent_create)
        r.add_get("/v1/agents/{id}", self.agent_get)
        r.add_put("/v1/agents/{id}", self.agent_put)
        r.add_delete("/v1/agents/{id}", self.agent_delete)
        r.add_get("/v1/flows", self.flows_list)
        r.add_post("/v1/flows", self.flow_create)
        r.add_get("/v1/flows/{id}", self.flow_get)
        r.add_put("/v1/flows/{id}", self.flow_put)
        r.add_delete("/v1/flows/{id}", self.flow_delete)
        r.add_get("/v1/flows/{id}/versions", self.flow_versions)
        r.add_get("/v1/flows/{id}/versions/{rev}", self.flow_version)
        r.add_post("/v1/flows/{id}/runs", self.run_create)
        r.add_get("/v1/runs", self.runs_list)
        r.add_get("/v1/runs/{run_id}", self.run_get)
        r.add_get("/v1/runs/{run_id}/nodes/{node}/output", self.node_output)
        r.add_post("/v1/runs/{run_id}/cancel", self.cancel)
        r.add_post("/v1/runs/{run_id}/nodes/{node}/approve", self.approve)
        r.add_post("/v1/runs/{run_id}/nodes/{node}/reject", self.reject)
        return app

    # --- middleware ------------------------------------------------------------------------------------------

    @web.middleware
    async def _auth(self, request: web.Request, handler):
        if request.path == "/healthz":
            return await handler(request)
        auth = request.headers.get("Authorization", "")
        name = self.clients.identify(auth[7:].strip()) if auth.lower().startswith("bearer ") else None
        if name is None:
            return err(401, "unauthorized")
        request[CLIENT] = name
        return await handler(request)

    @web.middleware
    async def _errors(self, request: web.Request, handler):
        try:
            return await handler(request)
        except STORE_ERRORS as exc:
            log.warning("store tidak tersedia", extra={"path": request.path, "error": repr(exc)})
            return err(503, "store_unavailable", "NATS/KV sementara tidak tersedia", **{"Retry-After": "5"})

    def _scope(self, request: web.Request, *scopes: str) -> web.Response | None:
        if not any(self.clients.allows(request[CLIENT], s) for s in scopes):
            return err(403, "forbidden", f"butuh scope {' / '.join(scopes)}")
        return None

    @staticmethod
    def _invalid(exc: ValidationError) -> web.Response:
        detail = "; ".join(f"{'.'.join(map(str, e['loc'])) or '<root>'}: {e['msg']}" for e in exc.errors()[:5])
        return err(400, "invalid_request", detail)

    async def _json(self, request: web.Request) -> dict | web.Response:
        try:
            data = await request.json() if await request.read() else {}
        except ValueError:
            return err(400, "invalid_request", "body bukan JSON")
        return data if isinstance(data, dict) else err(400, "invalid_request", "body harus objek JSON")

    async def _body(self, request: web.Request, model: type[BaseModel]) -> BaseModel | web.Response:
        data = await self._json(request)
        if isinstance(data, web.Response):
            return data
        try:
            return model.model_validate(data)
        except ValidationError as exc:
            return self._invalid(exc)

    def _audit(self, request: web.Request, action: str, doc_id: str, outcome: str) -> None:
        log.info("audit", extra={"client": request[CLIENT], "action": action, "id": doc_id, "outcome": outcome})

    # --- health ----------------------------------------------------------------------------------------------

    async def healthz(self, request: web.Request) -> web.Response:
        try:
            counts = Counter(str(run.status) for run, _ in await self.stores.runs.all() if run.status not in TERMINAL)
        except STORE_ERRORS as exc:
            return web.json_response({"status": "store_unavailable", "store": False, "error": repr(exc)}, status=503)
        return web.json_response({
            "status": "ok", "store": True, "leader": self.engine.is_leader, "version": 2,
            "counts": {s: counts.get(s, 0) for s in ("running", "awaiting_approval", "cancelling",
                                                       "needs_attention")}})

    # --- dokumen (agen & flow) ---------------------------------------------------------------------------------

    async def _agents(self, flow: Flow | None = None) -> dict[str, AgentProfile]:
        """Dengan flow: ambil langsung profil yang dipakai (get per id), tanpa membaca semua key."""
        if flow is None:
            return {a.agent_id: a for a, _ in await self.stores.agents.all()}
        used = sorted({getattr(n, "agent_id", None) for n in flow.nodes} - {None})
        got = [await self.stores.agents.get(a) for a in used]
        return {g[0].agent_id: g[0] for g in got if g is not None}

    async def _put_doc(self, request: web.Request, store, model, key: str, create: bool):
        """Validasi + tulis CAS. create: id dari body atau dibuat; update: `revision` wajib cocok."""
        if (denied := self._scope(request, "flows:write")) is not None:
            return denied
        data = await self._json(request)
        if isinstance(data, web.Response):
            return data
        revision = data.pop("revision", None)
        data.pop("problems", None)
        if create:
            data[key] = data.get(key) or _new_id("a" if key == "agent_id" else "f")
        else:
            data[key] = request.match_info["id"]
        data["updated_at"] = self.engine.clock()
        try:
            doc = model.model_validate(data)
        except ValidationError as exc:
            return self._invalid(exc)
        doc_id = getattr(doc, key)
        if create:
            try:
                rev = await store.create(doc_id, doc)
            except Conflict:
                return err(409, "id_conflict", f"{doc_id} sudah ada")
            self._audit(request, f"{key[:-3]}.create", doc_id, "created")
            return doc, rev, 201
        got = await store.get(doc_id)
        if got is None:
            return err(404, "not_found")
        if not isinstance(revision, int) or revision != got[1]:
            return err(409, "revision_conflict", {"current": got[1]})
        try:
            rev = await store.update(doc_id, doc, got[1])
        except Conflict:
            return err(409, "revision_conflict", {"current": None})
        if model is Flow:
            await self.stores.save_version(got[0], got[1])
        self._audit(request, f"{key[:-3]}.update", doc_id, "updated")
        return doc, rev, 200

    async def agents_list(self, request: web.Request) -> web.Response:
        if (denied := self._scope(request, *READ)) is not None:
            return denied
        rows = sorted(await self.stores.agents.all(), key=lambda x: x[0].name.lower())
        return web.json_response({"agents": [{**a.model_dump(mode="json"), "revision": rev} for a, rev in rows]})

    async def agent_get(self, request: web.Request) -> web.Response:
        if (denied := self._scope(request, *READ)) is not None:
            return denied
        got = await self.stores.agents.get(request.match_info["id"])
        if got is None:
            return err(404, "not_found")
        return web.json_response({**got[0].model_dump(mode="json"), "revision": got[1]})

    async def agent_create(self, request: web.Request) -> web.Response:
        return await self._agent_write(request, True)

    async def agent_put(self, request: web.Request) -> web.Response:
        return await self._agent_write(request, False)

    async def _agent_write(self, request: web.Request, create: bool) -> web.Response:
        out = await self._put_doc(request, self.stores.agents, AgentProfile, "agent_id", create)
        if isinstance(out, web.Response):
            return out
        doc, rev, status = out
        return web.json_response({**doc.model_dump(mode="json"), "revision": rev}, status=status)

    async def agent_delete(self, request: web.Request) -> web.Response:
        if (denied := self._scope(request, "flows:write")) is not None:
            return denied
        agent_id = request.match_info["id"]
        if await self.stores.agents.get(agent_id) is None:
            return err(404, "not_found")
        used = sorted(f.name for f, _ in await self.stores.flows.all()
                      if any(getattr(n, "agent_id", None) == agent_id for n in f.nodes))
        if used:
            return err(409, "agent_in_use", {"flows": used})
        await self.stores.agents.delete(agent_id)
        self._audit(request, "agent.delete", agent_id, "deleted")
        return web.json_response({"deleted": agent_id})

    def _flow_view(self, flow: Flow, rev: int, agents: dict[str, AgentProfile]) -> dict[str, Any]:
        return {**flow.model_dump(mode="json"), "revision": rev, "problems": problems(flow, agents)}

    async def flows_list(self, request: web.Request) -> web.Response:
        if (denied := self._scope(request, *READ)) is not None:
            return denied
        agents = await self._agents()
        rows = sorted(await self.stores.flows.all(), key=lambda x: -x[0].updated_at)
        return web.json_response({"flows": [
            {"flow_id": f.flow_id, "name": f.name, "description": f.description, "data_class": f.data_class,
             "allow_cloud": f.allow_cloud,
             "nodes": len(f.nodes), "updated_at": f.updated_at, "revision": rev,
             "problems": len(problems(f, agents))} for f, rev in rows]})

    async def flow_get(self, request: web.Request) -> web.Response:
        if (denied := self._scope(request, *READ)) is not None:
            return denied
        got = await self.stores.flows.get(request.match_info["id"])
        if got is None:
            return err(404, "not_found")
        return web.json_response(self._flow_view(got[0], got[1], await self._agents(got[0])))

    async def flow_create(self, request: web.Request) -> web.Response:
        return await self._flow_write(request, True)

    async def flow_put(self, request: web.Request) -> web.Response:
        return await self._flow_write(request, False)

    async def _flow_write(self, request: web.Request, create: bool) -> web.Response:
        out = await self._put_doc(request, self.stores.flows, Flow, "flow_id", create)
        if isinstance(out, web.Response):
            return out
        doc, rev, status = out
        return web.json_response(self._flow_view(doc, rev, await self._agents(doc)), status=status)

    async def flow_delete(self, request: web.Request) -> web.Response:
        if (denied := self._scope(request, "flows:write")) is not None:
            return denied
        flow_id = request.match_info["id"]
        if await self.stores.flows.get(flow_id) is None:
            return err(404, "not_found")
        await self.stores.flows.delete(flow_id)  # run lama tetap: membawa salinan flow-nya sendiri
        self._audit(request, "flow.delete", flow_id, "deleted")
        return web.json_response({"deleted": flow_id})

    async def flow_versions(self, request: web.Request) -> web.Response:
        if (denied := self._scope(request, *READ)) is not None:
            return denied
        flow_id = request.match_info["id"]
        out = []
        for rev in await self.stores.version_revisions(flow_id):
            got = await self.stores.versions.get(f"{flow_id}.{rev}")
            if got is not None:
                out.append({"revision": rev, "name": got[0].name, "updated_at": got[0].updated_at,
                            "nodes": len(got[0].nodes)})
        return web.json_response({"versions": out})

    async def flow_version(self, request: web.Request) -> web.Response:
        if (denied := self._scope(request, *READ)) is not None:
            return denied
        rev = request.match_info["rev"]
        if not rev.isdigit():
            return err(400, "invalid_request", "revisi harus angka")
        got = await self.stores.versions.get(f"{request.match_info['id']}.{rev}")
        if got is None:
            return err(404, "not_found")
        return web.json_response(got[0].model_dump(mode="json"))

    # --- run -------------------------------------------------------------------------------------------------

    async def run_create(self, request: web.Request) -> web.Response:
        if (denied := self._scope(request, "runs:write")) is not None:
            return denied
        body = await self._body(request, CreateRun)
        if isinstance(body, web.Response):
            return body
        got = await self.stores.flows.get(request.match_info["id"])
        if got is None:
            return err(404, "flow_not_found")
        flow, agents = got[0], await self._agents(got[0])
        if probs := problems(flow, agents):
            return err(400, "flow_invalid", probs)
        if shared := body.shared_prompt.strip():
            # digabung ke salinan profil milik run: ikut beku dan ikut fingerprint, bentuk data run tidak berubah
            try:
                agents = {k: AgentProfile.model_validate(
                    {**a.model_dump(), "system_prompt": f"{shared}\n\n{a.system_prompt}".strip()})
                    for k, a in agents.items()}
            except ValidationError:
                return err(400, "shared_prompt_too_long", "aturan bersama + prompt agen melebihi batas")
        snap = snapshot(flow, agents)
        run_id = body.run_id or uuid.uuid4().hex
        fp = fingerprint(snap, body.input.model_dump(), flow.data_class)
        res = new_run(run_id=run_id, snap=snap, input_=body.input, data_class=flow.data_class, fingerprint=fp,
                      now=self.engine.clock(), cfg=self.engine.cfg)
        try:
            await self.stores.runs.create(res.run)
        except Conflict:
            got = await self.stores.runs.get(run_id)
            if got is not None and got[0].fingerprint == fp:
                self._audit(request, "run.create", run_id, "exists")
                return web.json_response(view(got[0]), status=200)  # idempoten: tanpa tulis
            self._audit(request, "run.create", run_id, "conflict")
            return err(409, "run_id_conflict", "run_id sudah dipakai dengan isi berbeda")
        self._audit(request, "run.create", run_id, "created")
        return web.json_response(view(res.run), status=201)  # dispatch oleh pemindai leader (≤ SCAN_INTERVAL_S)

    async def runs_list(self, request: web.Request) -> web.Response:
        if (denied := self._scope(request, *READ)) is not None:
            return denied
        try:
            limit = min(LIST_MAX, max(1, int(request.query.get("limit", "20"))))
        except ValueError:
            return err(400, "invalid_request", "limit harus angka")
        status, flow_id = request.query.get("status"), request.query.get("flow")
        if status is not None and status not in {s.value for s in RunStatus}:
            return err(400, "invalid_request", f"status tidak dikenal: {status}")
        runs = [r for r, _ in await self.stores.runs.all()
                if (status is None or r.status == status) and (flow_id is None or r.flow.flow.flow_id == flow_id)]
        runs.sort(key=lambda r: r.created_at, reverse=True)
        return web.json_response({"runs": [summary(r) for r in runs[:limit]], "total": len(runs)})

    async def run_get(self, request: web.Request) -> web.Response:
        if (denied := self._scope(request, *READ)) is not None:
            return denied
        got = await self.stores.runs.get(request.match_info["run_id"])
        if got is None:
            return err(404, "not_found")
        return web.json_response(view(got[0]))

    async def node_output(self, request: web.Request) -> web.Response:
        if (denied := self._scope(request, *READ)) is not None:
            return denied
        got = await self.stores.runs.get(request.match_info["run_id"])
        nid = request.match_info["node"]
        if got is None or nid not in got[0].nodes:
            return err(404, "not_found")
        run = got[0]
        if run.nodes[nid].status != "done" and run.flow.flow.node(nid).type != "input":
            return err(409, "not_ready", f"node {nid} belum selesai")
        try:
            text = await self.engine.text(run, nid)
        except Unavailable as exc:
            return err(503, "executor_unavailable", str(exc), **{"Retry-After": "5"})
        except LookupError as exc:
            return err(410, "output_gone", str(exc))
        return web.json_response({"node": nid, "text": text})

    async def cancel(self, request: web.Request) -> web.Response:
        return await self._decide(request, "runs:write", "cancel_request")

    async def approve(self, request: web.Request) -> web.Response:
        return await self._decide(request, "runs:approve", "approve")

    async def reject(self, request: web.Request) -> web.Response:
        return await self._decide(request, "runs:approve", "reject")

    async def _decide(self, request: web.Request, scope: str, event: str) -> web.Response:
        if (denied := self._scope(request, scope)) is not None:
            return denied
        body = await self._body(request, Decide)
        if isinstance(body, web.Response):
            return body
        run_id, node = request.match_info["run_id"], request.match_info.get("node")
        if await self.stores.runs.get(run_id) is None:
            return err(404, "not_found")
        res = await self.engine.apply(run_id, Event(event, node, by=request[CLIENT],
                                                    comment=body.comment or body.reason))
        self._audit(request, f"run.{event}", f"{run_id}/{node}" if node else run_id, res.outcome)
        if res.outcome == "invalid":
            return err(409, "invalid_transition", f"{event} tidak sah untuk status run/node saat ini")
        got = await self.stores.runs.get(run_id)
        if got is None:
            return err(404, "not_found")
        run = got[0]
        return web.json_response(view(run), status=202 if run.status == RunStatus.CANCELLING else 200)


