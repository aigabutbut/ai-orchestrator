"""Validasi graf flow (daftar `problems`, bukan exception: kanvas boleh menyimpan draf), snapshot, fingerprint.

Flow boleh disimpan walau belum lengkap; run hanya dibuat bila `problems` kosong (pola OpenBot/n8n: editor
menunjukkan node bermasalah, eksekusi menolak).
"""

from __future__ import annotations

import hashlib
import json
from collections import defaultdict
from typing import Any

from .models import AgentProfile, Flow, FlowSnapshot

PASSIVE = ("note",)  # tidak ikut graf eksekusi


def canonical_hash(obj: Any) -> str:
    return hashlib.sha256(json.dumps(obj, sort_keys=True, separators=(",", ":"),
                                     ensure_ascii=False).encode()).hexdigest()


def problems(flow: Flow, agents: dict[str, AgentProfile]) -> list[dict[str, str]]:
    """Semua masalah graf: `{node?, edge?, message}`. Kosong = siap dijalankan."""
    out: list[dict[str, str]] = []
    ids = [n.id for n in flow.nodes]
    nodes = {n.id: n for n in flow.nodes}
    for dup in {i for i in ids if ids.count(i) > 1}:
        out.append({"node": dup, "message": "id node dipakai dua kali"})
    eids = [e.id for e in flow.edges]
    for dup in {i for i in eids if eids.count(i) > 1}:
        out.append({"edge": dup, "message": "id edge dipakai dua kali"})

    incoming: dict[str, list] = defaultdict(list)
    outgoing: dict[str, list] = defaultdict(list)
    seen_pairs = set()
    for e in flow.edges:
        src, dst = nodes.get(e.source), nodes.get(e.target)
        if src is None or dst is None:
            out.append({"edge": e.id, "message": "edge menunjuk node yang tidak ada"})
            continue
        if e.source == e.target:
            out.append({"edge": e.id, "message": "edge ke dirinya sendiri"})
            continue
        if src.type in PASSIVE or dst.type in PASSIVE:
            out.append({"edge": e.id, "message": "catatan tidak bisa disambung"})
            continue
        if dst.type == "input":
            out.append({"edge": e.id, "message": "node input tidak menerima sambungan masuk"})
        if src.type == "output":
            out.append({"edge": e.id, "message": "node output tidak punya sambungan keluar"})
        if src.type == "condition" and e.branch is None:
            out.append({"edge": e.id, "message": "sambungan dari kondisi harus cabang ya/tidak"})
        if src.type != "condition" and e.branch is not None:
            out.append({"edge": e.id, "message": "cabang ya/tidak hanya dari node kondisi"})
        if (e.source, e.target, e.branch) in seen_pairs:
            out.append({"edge": e.id, "message": "sambungan ganda"})
        seen_pairs.add((e.source, e.target, e.branch))
        incoming[e.target].append(e)
        outgoing[e.source].append(e)

    runnable = [n for n in flow.nodes if n.type not in PASSIVE]
    if not any(n.type == "input" for n in runnable):
        out.append({"message": "flow butuh minimal satu node input"})
    if not any(n.type == "output" for n in runnable):
        out.append({"message": "flow butuh minimal satu node output"})
    for n in runnable:
        if n.type != "input" and not incoming[n.id]:
            out.append({"node": n.id, "message": "belum ada sambungan masuk"})
        if n.type != "output" and not outgoing[n.id]:
            out.append({"node": n.id, "message": "belum ada sambungan keluar"})
        agent_id = getattr(n, "agent_id", None)
        needs_agent = n.type == "agent" or (n.type == "condition" and n.mode == "ai")
        if needs_agent:
            if agent_id is None:
                out.append({"node": n.id, "message": "pilih profil agen"})
            elif agent_id not in agents:
                out.append({"node": n.id, "message": f"profil agen {agent_id!r} tidak ada"})
            elif flow.data_class == "sensitive" and agents[agent_id].kind.startswith("cloud"):
                out.append({"node": n.id, "message": "agen memakai rute cloud tapi flow bertanda sensitif"})
        if n.type == "condition":
            if n.mode == "contains" and not n.keywords:
                out.append({"node": n.id, "message": "isi minimal satu kata kunci"})
            if n.mode == "ai" and not n.question.strip():
                out.append({"node": n.id, "message": "isi pertanyaan ya/tidak"})

    # siklus (Kahn)
    indeg = {n.id: len(incoming[n.id]) for n in runnable}
    queue = [i for i, d in indeg.items() if d == 0]
    done = 0
    while queue:
        i = queue.pop()
        done += 1
        for e in outgoing[i]:
            if e.target in indeg:
                indeg[e.target] -= 1
                if indeg[e.target] == 0:
                    queue.append(e.target)
    if done < len(indeg):
        out.append({"message": "flow punya putaran (siklus); sambungan harus searah"})
    return out


def snapshot(flow: Flow, agents: dict[str, AgentProfile]) -> FlowSnapshot:
    used = {getattr(n, "agent_id", None) for n in flow.nodes} - {None}
    picked = {a: agents[a] for a in sorted(used) if a in agents}
    body = {"flow": flow.model_dump(mode="json", exclude={"updated_at"}),
            "agents": {k: v.model_dump(mode="json", exclude={"updated_at"}) for k, v in picked.items()}}
    return FlowSnapshot(flow=flow, agents=picked, hash=canonical_hash(body))


def fingerprint(snap: FlowSnapshot, input_: dict[str, Any], data_class: str) -> str:
    """Idempotensi create run: run_id sama + isi sama = run yang sama."""
    return canonical_hash({"flow_hash": snap.hash, "input": input_, "data_class": data_class})
