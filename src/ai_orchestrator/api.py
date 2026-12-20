"""HTTP API (CONTRACTS §2): aiohttp, Bearer per klien + scope; pola gateway ai-queue-worker.

Tulis lewat `Engine.apply` (decide + CAS), jadi API dan pemindai memakai jalur yang sama. Setiap aksi tulis dicatat
di log audit (`client`, `action`, `run_id`, `outcome`).
"""

from __future__ import annotations

import logging
import uuid
from collections import Counter
from typing import Any, Literal

import nats.errors
from aiohttp import web
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from .config import Clients
from .engine import Engine
from .machine import Event, new_run
from .models import RUN_ID_PATTERN, TERMINAL, AgentStep, PipelineSnapshot, Run, RunInput, RunStatus
from .pipelines import fingerprint
from .store import Conflict, RunStore

log = logging.getLogger(__name__)

CLIENT: web.RequestKey[str] = web.RequestKey("orch_client", str)
STORE_ERRORS = (TimeoutError, nats.errors.Error, Conflict)  # Conflict di sini = CAS menyerah setelah 5x


class CreateRun(BaseModel):
    model_config = ConfigDict(extra="forbid")
    run_id: str | None = Field(default=None, pattern=RUN_ID_PATTERN)
    pipeline: str
    input: RunInput
    data_class: Literal["sensitive", "normal"] = "sensitive"


class Decide(BaseModel):
    model_config = ConfigDict(extra="forbid")
    comment: str | None = Field(default=None, max_length=1000)
    reason: str | None = Field(default=None, max_length=1000)


def err(status: int, code: str, detail: str = "", **headers: str) -> web.Response:
    return web.json_response({"error": code, "detail": detail}, status=status, headers=headers or None)


def view(run: Run) -> dict[str, Any]:
    return {**run.model_dump(mode="json", by_alias=True), "label": run.label}


LIST_MAX = 100
PREVIEW_CHARS = 120


def summary(run: Run) -> dict[str, Any]:
    """Ringkasan untuk daftar run: tanpa output/diff/riwayat; input dipotong (dasbor tidak butuh isi penuh)."""
    done_all = run.status == RunStatus.SUCCEEDED
    steps = []
    for i, step in enumerate(run.pipeline.steps):
        if done_all or i < run.step_index:
            state = "done"
        elif i > run.step_index:
            state = "pending"
        elif run.status in (RunStatus.FAILED, RunStatus.CANCELLED):
            state = "failed"
        elif run.status == RunStatus.NEEDS_ATTENTION:
            state = "attention"
        else:
            state = "active"
        item = {"name": step.name, "state": state}
        repair = getattr(step, "repair", None)
        if repair is not None:
            # putaran perbaikan hanya tercatat untuk langkah yang sedang jalan
            here = i == run.step_index
            on = state == "active" and run.current.role == "repair"
            item["repair"] = {"name": repair.name, "state": "active" if on else "idle",
                              "round": run.current.round if here else 0}
        steps.append(item)
    return {
        "run_id": run.run_id, "pipeline": run.pipeline.name, "status": str(run.status), "label": run.label,
        "data_class": run.data_class, "repo": run.input.repo,
        "input_preview": run.input.text[:PREVIEW_CHARS], "step_index": run.step_index, "steps": steps,
        "attempt": run.current.attempt, "error": run.error.model_dump(mode="json") if run.error else None,
        "decision": {"action": run.decision.action, "by": run.decision.by} if run.decision else None,
        "created_at": run.created_at, "updated_at": run.updated_at, "finished_at": run.finished_at,
    }


class Api:
    def __init__(self, store: RunStore, engine: Engine, pipelines: dict[str, PipelineSnapshot],
                 clients: Clients) -> None:
        self.store = store
        self.engine = engine
        self.pipelines = pipelines
        self.clients = clients

    def app(self) -> web.Application:
        app = web.Application(middlewares=[self._auth, self._errors], client_max_size=256 * 1024)
        app.router.add_get("/healthz", self.healthz)
        app.router.add_get("/v1/runs", self.list)
        app.router.add_post("/v1/runs", self.create)
        app.router.add_get("/v1/runs/{run_id}", self.get)
        app.router.add_post("/v1/runs/{run_id}/cancel", self.cancel)
        app.router.add_post("/v1/runs/{run_id}/approve", self.approve)
        app.router.add_post("/v1/runs/{run_id}/reject", self.reject)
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
    async def _body(request: web.Request, model: type[BaseModel]) -> BaseModel | web.Response:
        try:
            raw = await request.read()
            return model.model_validate_json(raw or b"{}")
        except ValidationError as exc:
            detail = "; ".join(f"{'.'.join(map(str, e['loc'])) or '<root>'}: {e['msg']}" for e in exc.errors()[:5])
            return err(400, "invalid_request", detail)

    def _audit(self, request: web.Request, action: str, run_id: str, outcome: str) -> None:
        log.info("audit", extra={"client": request[CLIENT], "action": action, "run_id": run_id, "outcome": outcome})

    # --- handler ---------------------------------------------------------------------------------------------

    async def healthz(self, request: web.Request) -> web.Response:
        try:
            counts = Counter()
            for run_id in await self.store.keys():
                got = await self.store.get(run_id)
                if got is not None and got[0].status not in TERMINAL:
                    counts[str(got[0].status)] += 1
        except STORE_ERRORS as exc:
            return web.json_response({"status": "store_unavailable", "store": False, "error": repr(exc)}, status=503)
        return web.json_response({
            "status": "ok", "store": True, "leader": self.engine.is_leader,
            "counts": {s: counts.get(s, 0) for s in ("running", "awaiting_approval", "cancelling",
                                                       "needs_attention")}})

    async def create(self, request: web.Request) -> web.Response:
        if (denied := self._scope(request, "runs:write")) is not None:
            return denied
        body = await self._body(request, CreateRun)
        if isinstance(body, web.Response):
            return body
        snap = self.pipelines.get(body.pipeline)
        if snap is None:
            return err(404, "pipeline_not_found", body.pipeline)
        if body.input.repo is None and any(isinstance(s, AgentStep) for s in snap.steps):
            return err(400, "invalid_request", "input.repo wajib untuk pipeline dengan langkah agent")
        run_id = body.run_id or uuid.uuid4().hex
        fp = fingerprint(snap, body.input.model_dump(exclude_none=True), body.data_class)
        res = new_run(run_id=run_id, pipeline=snap, input_=body.input, data_class=body.data_class, fingerprint=fp,
                      now=self.engine.clock(), cfg=self.engine.cfg)
        try:
            await self.store.create(res.run)
        except Conflict:
            got = await self.store.get(run_id)
            if got is not None and got[0].fingerprint == fp:
                self._audit(request, "create", run_id, "exists")
                return web.json_response(view(got[0]), status=200)  # idempoten: tanpa tulis
            self._audit(request, "create", run_id, "conflict")
            return err(409, "run_id_conflict", "run_id sudah dipakai dengan isi berbeda")
        self._audit(request, "create", run_id, "created")
        return web.json_response(view(res.run), status=201)  # dispatch oleh pemindai leader (≤ SCAN_INTERVAL_S)

    async def list(self, request: web.Request) -> web.Response:
        if (denied := self._scope(request, "runs:read", "runs:write", "runs:approve")) is not None:
            return denied
        try:
            limit = min(LIST_MAX, max(1, int(request.query.get("limit", "20"))))
        except ValueError:
            return err(400, "invalid_request", "limit harus angka")
        status = request.query.get("status")
        if status is not None and status not in {s.value for s in RunStatus}:
            return err(400, "invalid_request", f"status tidak dikenal: {status}")
        runs = []
        for run_id in await self.store.keys():
            got = await self.store.get(run_id)
            if got is not None and (status is None or got[0].status == status):
                runs.append(got[0])
        runs.sort(key=lambda r: r.created_at, reverse=True)
        return web.json_response({"runs": [summary(r) for r in runs[:limit]], "total": len(runs)})

    async def get(self, request: web.Request) -> web.Response:
        if (denied := self._scope(request, "runs:read", "runs:write", "runs:approve")) is not None:
            return denied
        got = await self.store.get(request.match_info["run_id"])
        if got is None:
            return err(404, "not_found")
        return web.json_response(view(got[0]))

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
        run_id = request.match_info["run_id"]
        if await self.store.get(run_id) is None:
            return err(404, "not_found")
        res = await self.engine.apply(run_id, Event(event, by=request[CLIENT], comment=body.comment or body.reason))
        self._audit(request, event, run_id, res.outcome)
        if res.outcome == "invalid":
            return err(409, "invalid_transition", f"{event} tidak sah untuk status run saat ini")
        got = await self.store.get(run_id)
        if got is None:
            return err(404, "not_found")
        run = got[0]
        return web.json_response(view(run), status=202 if run.status == RunStatus.CANCELLING else 200)
