from __future__ import annotations

import copy
import json
import re

import pytest
from conftest import EXAMPLE, LIMITS, example_data, start

from ai_orchestrator.models import JOB_ID_PATTERN, AgentStep, AiStep, HumanGate, RunInput, child_id
from ai_orchestrator.pipelines import PipelineError, canonical_hash, fingerprint, load_pipelines, parse_pipelines

AI = {"name": "a", "target": "ai", "kind": "general", "timeout_s": 60}


def parse(steps):
    return parse_pipelines({"schema_version": 1, "pipelines": {"p": {"steps": steps}}}, **LIMITS)["p"]


def test_example_factory_loads():
    snap = load_pipelines(EXAMPLE, **LIMITS)["coffeetip-factory"]
    kinds = [type(s) for s in snap.steps]
    assert kinds == [AiStep, AiStep, AgentStep, AiStep, HumanGate]
    assert re.fullmatch(r"[0-9a-f]{64}", snap.hash)
    assert snap.steps[1].input_from == ["run", "architect"] and snap.steps[2].patch_from == "builder"


def test_hash_stable_across_key_order_and_changes_on_value():
    data = example_data()
    raw = data["pipelines"]["coffeetip-factory"]
    reordered = json.loads(json.dumps(raw, sort_keys=True))
    assert canonical_hash(raw) == canonical_hash(reordered)
    changed = copy.deepcopy(data)
    changed["pipelines"]["coffeetip-factory"]["steps"][0]["timeout_s"] = 901
    assert parse_pipelines(changed, **LIMITS)["coffeetip-factory"].hash != \
        parse_pipelines(data, **LIMITS)["coffeetip-factory"].hash


@pytest.mark.parametrize("steps", [
    [{**AI, "extra": 1}],                                                     # field asing
    [AI, AI],                                                                 # nama ganda
    [{**AI, "name": "run"}],                                                  # nama cadangan
    [{**AI, "name": "Bad"}],                                                  # pola nama
    [{**AI, "kind": "X"}],                                                    # pola kind
    [{**AI, "input_from": ["later"]}, {**AI, "name": "later"}],               # input_from ke langkah sesudahnya
    [{"name": "g", "gate": "human"}, {**AI, "input_from": ["g"]}],            # input_from ke gate
    [{**AI, "input_from": []}],                                               # input_from kosong
    [{"name": "t", "target": "agent", "task": "test", "timeout_s": 60},
     {"name": "u", "target": "agent", "task": "test", "patch_from": "t", "timeout_s": 60}],  # patch_from non-ai
    [{**AI, "retries": 3}],
    [{**AI, "timeout_s": 5}],
    [{**AI, "timeout_s": 60, "params": {"seed": 1}}],                         # param tak diizinkan
    [{"name": "t", "target": "agent", "task": "deploy", "timeout_s": 60}],    # task tak dikenal
    [{"name": "g", "gate": "human"}],                                         # hanya gate
    [{"name": "g", "gate": "human", "timeout_s": 5}],                         # gate dengan field lain
    [{**AI, "name": f"s{i}"} for i in range(11)],                             # > 10 langkah
    [],
])
def test_invalid_pipeline_rejected(steps):
    with pytest.raises(PipelineError):
        parse(steps)


def test_budget_exceeded_rejected():
    with pytest.raises(PipelineError, match="anggaran"):
        parse([{**AI, "timeout_s": 86400}])
    assert parse([{**AI, "timeout_s": 3600, "retries": 2}])  # (3600+180)*3 + 2*600 = 12540 ≤ 86400


def test_file_errors(tmp_path):
    bad = tmp_path / "p.json"
    bad.write_text("{nope")
    with pytest.raises(PipelineError):
        load_pipelines(bad, **LIMITS)
    with pytest.raises(PipelineError):
        load_pipelines(tmp_path / "missing.json", **LIMITS)
    bad.write_text(json.dumps({"schema_version": 2, "pipelines": {}}))
    with pytest.raises(PipelineError):
        load_pipelines(bad, **LIMITS)


def test_child_id_fits_executor_job_id():
    cid = child_id("A" * 80, 9, 3)
    assert len(cid) <= 128 and re.fullmatch(JOB_ID_PATTERN, cid)


def test_fingerprint_sensitive_to_every_part():
    snap = start().run.pipeline
    base = fingerprint(snap, {"text": "x"}, "sensitive")
    assert base == fingerprint(snap, {"text": "x"}, "sensitive")
    assert base != fingerprint(snap, {"text": "y"}, "sensitive")
    assert base != fingerprint(snap, {"text": "x"}, "normal")
    assert base != fingerprint(snap.model_copy(update={"hash": "1" * 64}), {"text": "x"}, "sensitive")


def test_run_input_limits():
    with pytest.raises(ValueError):
        RunInput(text="x" * 65537)
    with pytest.raises(ValueError):
        RunInput(text="x", repo="no-slash")
    with pytest.raises(ValueError):
        RunInput(text="x", ref="-rf")
