"""Proses utama: config → pipeline → NATS (bucket milik admin) → API + metrik + pemindai leader; SIGTERM rapi.

Kode keluar (pola ai-queue-worker): 2 = konfigurasi / PIPELINES_FILE tidak valid; 1 = NATS tak terjangkau; 0 = normal.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import signal
import sys
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import nats
from aiohttp import web
from nats.js.errors import BucketNotFoundError
from prometheus_client import start_http_server
from pydantic import ValidationError

from .adapters import AgentGateway, AiGateway
from .api import Api
from .config import Settings
from .engine import Engine, lease_codec
from .lease import KvLease
from .pipelines import PipelineError, load_pipelines
from .store import LEADER_BUCKET, RUNS_BUCKET, RunStore

log = logging.getLogger("ai_orchestrator")
_RESERVED = set(vars(logging.LogRecord("x", 0, "x", 0, "x", None, None))) | {"message", "asctime", "taskName"}


class JsonFormatter(logging.Formatter):
    """JSON satu baris (pola `ai_worker.log`)."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "ts": datetime.fromtimestamp(record.created, tz=UTC).isoformat(timespec="milliseconds"),
            "level": record.levelname, "logger": record.name, "msg": record.getMessage(),
            **{k: v for k, v in record.__dict__.items() if k not in _RESERVED and not k.startswith("_")}}
        if record.exc_info:
            payload["exc"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str, ensure_ascii=False)


def setup_logging(level: str) -> None:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(level)
    for noisy in ("httpx", "httpcore", "nats", "aiohttp.access"):
        logging.getLogger(noisy).setLevel(logging.WARNING)


async def _buckets(js, stop: asyncio.Event):
    """Bucket dibuat admin (CONTRACTS §7); tunggu sampai ada."""
    while not stop.is_set():
        try:
            return await js.key_value(RUNS_BUCKET), await js.key_value(LEADER_BUCKET)
        except BucketNotFoundError:
            log.info("menunggu bucket KV dibuat admin", extra={"buckets": [RUNS_BUCKET, LEADER_BUCKET]})
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(stop.wait(), 3)
    return None


def nats_options(s: Settings) -> dict[str, Any]:
    opts: dict[str, Any] = {"servers": [u.strip() for u in s.nats_url.split(",")], "max_reconnect_attempts": -1,
                            "reconnect_time_wait": 2, "name": f"ai-orchestrator:{s.instance_id}"}
    if s.nats_user:  # sandi dari file (secret), tidak dari env berisi nilai
        opts["user"] = s.nats_user
        opts["password"] = Path(s.nats_password_file).read_text().strip() if s.nats_password_file else ""
    return opts


async def serve(s: Settings, pipelines, opts: dict[str, Any]) -> int:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, stop.set)

    nc = await asyncio.wait_for(nats.connect(**opts), s.nats_connect_timeout)
    buckets = await _buckets(nc.jetstream(), stop)
    if buckets is None:
        await nc.close()
        return 0
    runs_kv, leader_kv = buckets

    ai = AiGateway.from_key_file(s.ai_gateway_url, s.ai_gateway_key_file)
    agent = AgentGateway.from_key_file(s.agent_gateway_url, s.agent_gateway_key_file)
    store = RunStore(runs_kv)
    lease = KvLease(leader_kv, "leader", ttl=s.lease_ttl_s, **lease_codec(s.instance_id))
    engine = Engine(store, {"ai": ai, "agent": agent}, lease=lease, cfg=s.machine_config())
    runner = web.AppRunner(Api(store, engine, pipelines, s.clients).app(), access_log=None)
    await runner.setup()
    await web.TCPSite(runner, s.http_host, s.http_port).start()
    if s.metrics_port:
        start_http_server(s.metrics_port)
    log.info("orkestrator siap", extra={"port": s.http_port, "pipelines": sorted(pipelines),
                                        "ai_gateway": s.ai_gateway_url, "agent_gateway": s.agent_gateway_url})

    while not stop.is_set():
        try:
            await engine.scan()
        except Exception:  # NATS putus dsb.: coba lagi putaran berikut
            log.exception("putaran pemindai gagal")
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(stop.wait(), s.scan_interval_s)

    log.info("orkestrator berhenti")
    await runner.cleanup()
    with contextlib.suppress(Exception):
        await lease.release()
    await ai.aclose()
    await agent.aclose()
    with contextlib.suppress(Exception):
        await asyncio.wait_for(nc.drain(), 10)
    return 0


def main() -> int:
    try:
        settings = Settings()
    except ValidationError as exc:
        setup_logging("ERROR")
        log.error("konfigurasi tidak valid", extra={"errors": exc.errors(include_url=False, include_input=False)})
        return 2
    setup_logging(settings.log_level)
    try:
        pipelines = load_pipelines(settings.pipelines_file, **settings.pipeline_limits())
    except PipelineError as exc:
        log.error("PIPELINES_FILE tidak valid", extra={"error": str(exc)})
        return 2
    try:
        opts = nats_options(settings)
        return asyncio.run(serve(settings, pipelines, opts))
    except (TimeoutError, OSError) as exc:
        log.error("gagal start", extra={"error": repr(exc)})
        return 1


if __name__ == "__main__":
    sys.exit(main())
