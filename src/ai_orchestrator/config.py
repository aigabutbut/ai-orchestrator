"""Konfigurasi dari env (TECHNICAL_DESIGN §8) + tabel klien API (CONTRACTS §2).

Pola `GATEWAY_CLIENTS_JSON` ai-queue-worker: yang disimpan hanya sha256 key. Tanpa klien = service menolak start.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import re
import socket
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from .machine import Config

CLIENT_NAME_PATTERN = r"^[a-z][a-z0-9-]{0,31}$"
Scope = Literal["runs:read", "runs:write", "runs:approve"]  # runs:read = dasbor (daftar + detail saja)


class Client(BaseModel):
    model_config = ConfigDict(extra="forbid")
    key_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    scopes: tuple[Scope, ...] = Field(min_length=1)


def key_hash(key: str) -> str:
    return hashlib.sha256(key.encode()).hexdigest()


class Clients:
    def __init__(self, clients: dict[str, Client]) -> None:
        self.clients = clients

    @classmethod
    def parse(cls, raw: str) -> Clients:
        data = json.loads(raw)
        if not isinstance(data, dict) or not data:
            raise ValueError("ORCH_CLIENTS_JSON harus objek {nama: {key_sha256, scopes}} dan tidak kosong")
        clients = {}
        for name, spec in data.items():
            if not re.match(CLIENT_NAME_PATTERN, name):
                raise ValueError(f"nama klien {name!r} tidak valid")
            clients[name] = Client.model_validate(spec)
        hashes = [c.key_sha256 for c in clients.values()]
        if len(set(hashes)) != len(hashes):
            raise ValueError("dua klien memakai API key yang sama")
        return cls(clients)

    def identify(self, supplied: str) -> str | None:
        """Nama klien pemilik key, atau None. Semua hash dibandingkan (waktu konstan)."""
        digest, found = key_hash(supplied), None
        for name, client in self.clients.items():
            if hmac.compare_digest(digest, client.key_sha256):
                found = name
        return found

    def allows(self, name: str, scope: str) -> bool:
        return scope in self.clients[name].scopes


class Settings(BaseSettings):
    model_config = SettingsConfigDict(extra="ignore")

    nats_url: str = "nats://127.0.0.1:4222"
    nats_user: str | None = None
    nats_password_file: str | None = None
    nats_connect_timeout: float = Field(default=10, gt=0)
    pipelines_file: str = "/etc/ai-orchestrator/pipelines.json"
    orch_clients_json: str  # wajib: tanpa ini service menolak start
    ai_gateway_url: str = "http://192.168.18.175:8091"  # heavy: LLM_MAX_TOKENS_CAP 16384 (CONTRACTS §5.1)
    ai_gateway_key_file: str = "/run/secrets/ai-gateway-key"
    agent_gateway_url: str = "http://192.168.18.176:8089"
    agent_gateway_key_file: str = "/run/secrets/agent-gateway-key"
    http_host: str = "0.0.0.0"  # di dalam container; port dibatasi di compose
    http_port: int = Field(default=8093, ge=1, le=65535)
    metrics_port: int = Field(default=9121, ge=0, le=65535)  # 0 = mati
    scan_interval_s: float = Field(default=5, ge=1, le=60)
    cancel_grace_s: float = Field(default=180, ge=10)
    retry_base_s: float = Field(default=30, ge=1)
    retry_max_s: float = Field(default=600, ge=1)
    dispatch_giveup_s: float = Field(default=86400, ge=60)
    max_run_budget_s: float = Field(default=86400, ge=60)
    retention_days: float = Field(default=30, gt=0)
    instance_id: str = Field(default_factory=socket.gethostname)
    log_level: str = "INFO"

    @field_validator("orch_clients_json")
    @classmethod
    def _clients(cls, v: str) -> str:
        Clients.parse(v)  # gagal = ValidationError saat start
        return v

    @property
    def clients(self) -> Clients:
        return Clients.parse(self.orch_clients_json)

    @property
    def lease_ttl_s(self) -> float:
        return 3 * self.scan_interval_s

    def machine_config(self) -> Config:
        return Config(cancel_grace_s=self.cancel_grace_s, retry_base_s=self.retry_base_s,
                      retry_max_s=self.retry_max_s, dispatch_giveup_s=self.dispatch_giveup_s,
                      retention_s=self.retention_days * 86400)

    def pipeline_limits(self) -> dict[str, float]:
        return {"cancel_grace_s": self.cancel_grace_s, "retry_max_s": self.retry_max_s,
                "max_run_budget_s": self.max_run_budget_s}
