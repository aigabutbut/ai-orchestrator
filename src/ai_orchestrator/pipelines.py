"""Muat dan validasi `PIPELINES_FILE`; hash kanonik untuk snapshot run dan fingerprint request.

Gagal validasi = `PipelineError` → service tidak start (CONTRACTS §4). Anggaran waktu run divalidasi statis di sini
(pengganti run deadline dinamis, STATE_MACHINE §7).
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Any

from pydantic import ValidationError

from .models import AgentStep, AiStep, Pipeline, PipelineFile, PipelineSnapshot, Repair


class PipelineError(ValueError):
    pass


def canonical_hash(obj: Any) -> str:
    return hashlib.sha256(json.dumps(obj, sort_keys=True, separators=(",", ":"),
                                     ensure_ascii=False).encode()).hexdigest()


def run_budget_s(pipeline: Pipeline, *, cancel_grace_s: float, retry_max_s: float) -> float:
    """Waktu terburuk langkah otomatis (tanpa waktu tunggu gerbang manusia)."""
    def worst(s: AiStep | AgentStep | Repair) -> float:
        return (s.timeout_s + cancel_grace_s) * (s.retries + 1) + s.retries * retry_max_s

    total = 0.0
    for s in pipeline.steps:
        if isinstance(s, AiStep | AgentStep):
            rounds = s.repair.max_rounds if isinstance(s, AgentStep) and s.repair else 0
            total += worst(s) * (rounds + 1) + (worst(s.repair) * rounds if rounds else 0)
    return total


def parse_pipelines(data: dict[str, Any], *, cancel_grace_s: float, retry_max_s: float,
                    max_run_budget_s: float) -> dict[str, PipelineSnapshot]:
    try:
        parsed = PipelineFile.model_validate(data)
    except ValidationError as exc:
        raise PipelineError(str(exc)) from exc
    out: dict[str, PipelineSnapshot] = {}
    for name, pipeline in parsed.pipelines.items():
        budget = run_budget_s(pipeline, cancel_grace_s=cancel_grace_s, retry_max_s=retry_max_s)
        if budget > max_run_budget_s:
            raise PipelineError(f"pipeline {name}: anggaran {budget:.0f} dtk melebihi MAX_RUN_BUDGET_S "
                                f"{max_run_budget_s:.0f}")
        raw = data["pipelines"][name]
        out[name] = PipelineSnapshot(name=name, hash=canonical_hash(raw), steps=pipeline.steps)
    return out


def load_pipelines(path: str | Path, **limits: float) -> dict[str, PipelineSnapshot]:
    try:
        data = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise PipelineError(f"PIPELINES_FILE tidak terbaca: {exc}") from exc
    if not isinstance(data, dict):
        raise PipelineError("PIPELINES_FILE harus objek JSON")
    return parse_pipelines(data, **limits)


def fingerprint(snapshot: PipelineSnapshot, input_: dict[str, Any], data_class: str) -> str:
    """Fingerprint request create (idempotensi `run_id`, CONTRACTS §2)."""
    return canonical_hash({"pipeline": snapshot.name, "pipeline_hash": snapshot.hash, "input": input_,
                           "data_class": data_class})
