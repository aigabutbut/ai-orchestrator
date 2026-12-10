from __future__ import annotations

import json
from pathlib import Path

from ai_orchestrator.machine import Config, new_run
from ai_orchestrator.models import Output, RunInput
from ai_orchestrator.pipelines import fingerprint, parse_pipelines

EXAMPLE = Path(__file__).parents[1] / "examples" / "pipelines.json"
NOW = 1_000_000.0
LIMITS = {"cancel_grace_s": 180, "retry_max_s": 600, "max_run_budget_s": 86400}
OUT = Output(text="ok", size=2, sha256="0" * 64)


def example_data() -> dict:
    return json.loads(EXAMPLE.read_text())


def snapshot(steps: list[dict] | None = None, name: str = "p"):
    if steps is None:
        return parse_pipelines(example_data(), **LIMITS)["coffeetip-factory"]
    return parse_pipelines({"schema_version": 1, "pipelines": {name: {"steps": steps}}}, **LIMITS)[name]


def start(steps: list[dict] | None = None, run_id: str = "r1", cfg: Config | None = None,
          data_class: str = "sensitive"):
    snap = snapshot(steps)
    inp = RunInput(text="issue #1: tambah tombol", repo="aigabutbut/coffeetip", ref="main")
    fp = fingerprint(snap, inp.model_dump(exclude_none=True), data_class)
    return new_run(run_id=run_id, pipeline=snap, input_=inp, data_class=data_class, fingerprint=fp, now=NOW,
                   cfg=cfg or Config())
