"""Konfigurasi live homelab (deploy/pipelines.homelab.json) harus lolos validasi dan aman untuk cloud."""

import json
from pathlib import Path

from conftest import LIMITS

from ai_orchestrator.models import AiStep
from ai_orchestrator.pipelines import parse_pipelines

HOMELAB = Path(__file__).parents[1] / "deploy" / "pipelines.homelab.json"


def _ai_specs(snap):
    for s in snap.steps:
        if isinstance(s, AiStep):
            yield s
        elif getattr(s, "repair", None) is not None:
            yield s.repair


def test_homelab_pipelines_parse_and_route():
    p = parse_pipelines(json.loads(HOMELAB.read_text()), **LIMITS)
    local, cloud = p["coffeetip-factory"], p["coffeetip-factory-cloud"]
    assert [s.name for s in local.steps] == [s.name for s in cloud.steps]
    # lokal: tiap langkah AI punya fallback ke cloud (PC mati di tengah run)
    assert all(s.fallback_kind == "cloud-analysis" and s.retries >= 1 for s in _ai_specs(local))
    # cloud (PC mati saat run dibuat): langsung rute cloud, tanpa rantai fallback
    assert all(s.kind == "cloud-analysis" and s.fallback_kind is None for s in _ai_specs(cloud))
