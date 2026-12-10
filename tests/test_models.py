from __future__ import annotations

import pytest
from conftest import start
from pydantic import ValidationError

from ai_orchestrator.models import Output, OutputRef, Run


def test_run_json_roundtrip_keeps_history_alias():
    run = start().run
    raw = run.model_dump_json()
    assert '"from":"-"' in raw
    assert Run.model_validate_json(raw) == run


def test_newer_run_schema_rejected():
    data = start().run.model_dump(mode="json")
    data["schema_version"] = 2
    with pytest.raises(ValidationError):
        Run.model_validate(data)


def test_output_text_xor_ref():
    with pytest.raises(ValidationError):
        Output(size=1, sha256="0" * 64)
    with pytest.raises(ValidationError):
        Output(text="x", ref=OutputRef(target="ai", child_id="o-r-0-1"), size=1, sha256="0" * 64)
    assert Output(ref=OutputRef(target="agent", child_id="o-r-2-1"), size=40000, sha256="0" * 64)


def test_data_class_only_known_values():
    data = start().run.model_dump(mode="json")
    data["data_class"] = "public"
    with pytest.raises(ValidationError):
        Run.model_validate(data)


def test_fallback_kind_needs_retry_and_other_kind():
    import pytest as _pt

    from ai_orchestrator.models import AiStep
    base = {"name": "a", "target": "ai", "kind": "analysis", "timeout_s": 60}
    assert AiStep(**base, retries=1, fallback_kind="cloud-analysis").fallback_kind == "cloud-analysis"
    with _pt.raises(ValueError, match="retries"):
        AiStep(**base, fallback_kind="cloud-analysis")
    with _pt.raises(ValueError, match="beda"):
        AiStep(**base, retries=1, fallback_kind="analysis")
