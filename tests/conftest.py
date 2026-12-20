from __future__ import annotations

from ai_orchestrator.graph import fingerprint, snapshot
from ai_orchestrator.machine import Config, new_run
from ai_orchestrator.models import AgentProfile, Flow, RunInput

NOW = 1_000_000.0

AGENTS = {
    "riset": AgentProfile(agent_id="riset", name="Periset", system_prompt="ROLE:riset", kind="analysis"),
    "penulis": AgentProfile(agent_id="penulis", name="Penulis", system_prompt="ROLE:penulis",
                            fallback_kind="cloud-analysis"),
    "juri": AgentProfile(agent_id="juri", name="Juri", system_prompt="ROLE:juri"),
    "awan": AgentProfile(agent_id="awan", name="Awan", kind="cloud-analysis"),
}


def n(id_: str, type_: str, **kw) -> dict:
    return {"id": id_, "type": type_, **kw}


def e(src: str, dst: str, branch: str | None = None) -> dict:
    return {"id": f"{src}-{dst}" + (f"-{branch}" if branch else ""), "source": src, "target": dst, "branch": branch}


# input → riset → penulis → output (linear)
LINEAR = {"nodes": [n("in", "input"), n("riset", "agent", agent_id="riset", task="cari fakta"),
                    n("tulis", "agent", agent_id="penulis"), n("out", "output")],
          "edges": [e("in", "riset"), e("riset", "tulis"), e("tulis", "out")]}

# input → (a, b paralel) → gabung → output
PARALLEL = {"nodes": [n("in", "input"), n("a", "agent", agent_id="riset", retries=0),
                      n("b", "agent", agent_id="juri", retries=0), n("gabung", "agent", agent_id="penulis"),
                      n("out", "output")],
            "edges": [e("in", "a"), e("in", "b"), e("a", "gabung"), e("b", "gabung"), e("gabung", "out")]}

# input → kondisi(kata "urgent") → ya: approval → output ; tidak: penulis → output
BRANCH = {"nodes": [n("in", "input"), n("cek", "condition", keywords=["urgent"]),
                    n("izin", "approval"), n("tulis", "agent", agent_id="penulis"), n("out", "output"),
                    n("catat", "note", text="hanya catatan")],
          "edges": [e("in", "cek"), e("cek", "izin", "yes"), e("cek", "tulis", "no"), e("izin", "out"),
                    e("tulis", "out")]}


def flow(graph: dict | None = None, flow_id: str = "f1", data_class: str = "sensitive") -> Flow:
    return Flow.model_validate({"flow_id": flow_id, "name": "Uji", "data_class": data_class,
                                **(graph or LINEAR)})


def start(graph: dict | None = None, run_id: str = "r1", text: str = "topik: kopi", cfg: Config | None = None,
          data_class: str = "sensitive"):
    snap = snapshot(flow(graph, data_class=data_class), AGENTS)
    inp = RunInput(text=text)
    fp = fingerprint(snap, inp.model_dump(), data_class)
    return new_run(run_id=run_id, snap=snap, input_=inp, data_class=data_class, fingerprint=fp, now=NOW,
                   cfg=cfg or Config())
