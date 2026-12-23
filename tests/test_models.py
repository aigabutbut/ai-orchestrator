"""Validasi graf flow: draf boleh disimpan, `problems` menjelaskan apa yang kurang (ditampilkan di kanvas)."""

from __future__ import annotations

import pytest
from conftest import AGENTS, BRANCH, LINEAR, PARALLEL, e, flow, n
from pydantic import ValidationError

from ai_orchestrator.graph import problems, snapshot
from ai_orchestrator.models import AgentProfile, Flow, child_id


@pytest.mark.parametrize("graph", [LINEAR, PARALLEL, BRANCH])
def test_example_graphs_are_valid(graph):
    assert problems(flow(graph), AGENTS) == []


def msgs(graph, data_class="sensitive", agents=AGENTS) -> list[str]:
    return [p["message"] for p in problems(flow(graph, data_class=data_class), agents)]


def test_empty_flow_lists_missing_input_and_output():
    assert msgs({"nodes": [], "edges": []}) == ["flow butuh minimal satu node input",
                                                "flow butuh minimal satu node output"]


def test_draft_agent_without_profile_and_unknown_profile():
    g = {"nodes": [n("in", "input"), n("x", "agent"), n("y", "agent", agent_id="hilang"), n("out", "output")],
         "edges": [e("in", "x"), e("x", "y"), e("y", "out")]}
    assert msgs(g) == ["pilih profil agen", "profil agen 'hilang' tidak ada"]


def test_cycle_and_dangling_edges():
    g = {"nodes": [n("in", "input"), n("a", "agent", agent_id="juri"), n("b", "agent", agent_id="juri"),
                   n("out", "output")],
         "edges": [e("in", "a"), e("a", "b"), e("b", "a"), e("b", "out"), e("b", "tidakada")]}
    m = msgs(g)
    assert "edge menunjuk node yang tidak ada" in m
    assert "flow punya putaran (siklus); sambungan harus searah" in m


def test_branch_rules():
    g = {"nodes": [n("in", "input"), n("cek", "condition"), n("out", "output")],
         "edges": [e("in", "cek", "yes"), e("cek", "out")]}
    m = msgs(g)
    assert "cabang ya/tidak hanya dari node kondisi" in m
    assert "sambungan dari kondisi harus cabang ya/tidak" in m
    assert "isi minimal satu kata kunci" in m


def test_cloud_agent_needs_normal_flow():
    g = {"nodes": [n("in", "input"), n("a", "agent", agent_id="awan"), n("out", "output")],
         "edges": [e("in", "a"), e("a", "out")]}
    assert msgs(g) == ["agen memakai rute cloud tapi flow bertanda sensitif"]
    assert msgs(g, data_class="normal") == []
    assert msgs({**g, "allow_cloud": True}) == []


def test_note_and_input_output_edge_rules():
    g = {"nodes": [n("in", "input"), n("c", "note"), n("out", "output")],
         "edges": [e("in", "out"), e("c", "out"), e("out", "in")]}
    m = msgs(g)
    assert "catatan tidak bisa disambung" in m
    assert "node input tidak menerima sambungan masuk" in m and "node output tidak punya sambungan keluar" in m


def test_model_name_allows_openrouter_latest_alias():
    AgentProfile(agent_id="a", name="A", model="openrouter/~deepseek/deepseek-flash-latest")
    with pytest.raises(ValidationError):
        AgentProfile(agent_id="a", name="A", model="dua kata")


def test_schema_rejects_unknown_type_and_bad_id():
    with pytest.raises(ValidationError):
        Flow.model_validate({"flow_id": "f", "name": "x", "nodes": [n("in", "gambar")]})
    with pytest.raises(ValidationError):
        Flow.model_validate({"flow_id": "F_besar", "name": "x"})


def test_snapshot_only_used_agents_and_hash_ignores_updated_at():
    a = snapshot(flow(LINEAR), AGENTS)
    assert sorted(a.agents) == ["penulis", "riset"]
    f2 = flow(LINEAR).model_copy(update={"updated_at": 123.0})
    assert snapshot(f2, AGENTS).hash == a.hash
    moved = flow({**LINEAR, "nodes": [{**LINEAR["nodes"][0], "x": 50}, *LINEAR["nodes"][1:]]})
    assert snapshot(moved, AGENTS).hash != a.hash


def test_child_id_fits_job_id_pattern():
    import re

    from ai_orchestrator.models import JOB_ID_PATTERN
    cid = child_id("R" * 80, "n" * 32, 3)
    assert re.match(JOB_ID_PATTERN, cid)
