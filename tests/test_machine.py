"""State machine v2 (fungsi murni): alur linear, paralel, cabang, approval, retry, timeout, cancel, event basi."""

from __future__ import annotations

import random

from conftest import BRANCH, LINEAR, NOW, PARALLEL, e, n, start

from ai_orchestrator.machine import Config, Event, decide, text_output
from ai_orchestrator.models import Phase, RunStatus

CFG = Config()


def step(run, ev, now=NOW, **kw):
    res = decide(run, ev, now, CFG, random.Random(0), **kw)
    return res, (res.run or run)


def accept_and_finish(run, nid, text="ok", now=NOW):
    cid = run.nodes[nid].child_id
    _, run = step(run, Event("dispatch_accepted", nid, cid), now)
    res, run = step(run, Event("child_succeeded", nid, cid, output=text_output(text)), now)
    return res, run


def test_linear_flow_runs_in_order_and_succeeds():
    res = start(LINEAR)
    run = res.run
    assert [(a.type, a.node, a.child_id) for a in res.actions] == [("dispatch", "riset", "o-r1-riset-1")]
    assert run.nodes["in"].status == "done" and run.nodes["tulis"].status == "pending"
    res, run = accept_and_finish(run, "riset", "fakta")
    assert [a.node for a in res.actions] == ["tulis"] and run.nodes["tulis"].sources == ["riset"]
    res, run = accept_and_finish(run, "tulis", "artikel")
    assert run.status == RunStatus.SUCCEEDED and run.nodes["out"].status == "done"
    assert run.nodes["out"].sources == ["tulis"] and run.finished_at == NOW
    assert run.nodes["tulis"].output.text == "artikel"


def test_parallel_branches_start_together_and_join_waits_for_both():
    res = start(PARALLEL)
    assert sorted(a.node for a in res.actions) == ["a", "b"]
    res, run = accept_and_finish(res.run, "a")
    assert res.actions == () and run.nodes["gabung"].status == "pending"
    res, run = accept_and_finish(run, "b")
    assert [a.node for a in res.actions] == ["gabung"] and run.nodes["gabung"].sources == ["a", "b"]


def test_parallel_failure_fails_run_and_cancels_other_branch():
    run = start(PARALLEL).run
    cid = run.nodes["a"].child_id
    _, run = step(run, Event("dispatch_accepted", "a", cid))
    res, run = step(run, Event("child_failed", "a", cid, error="meledak"))  # retries=0
    assert run.status == RunStatus.FAILED and run.error.code == "executor_failed" and run.error.node == "a"
    assert [(a.type, a.node) for a in res.actions] == [("cancel_child", "b")]
    assert run.nodes["b"].status == "cancelled" and run.nodes["gabung"].status == "cancelled"


def test_condition_contains_yes_goes_to_approval_and_skips_other_branch():
    res = start(BRANCH, text="ini URGENT")
    run = res.run
    assert "catat" not in run.nodes  # catatan tidak dijalankan
    assert [(a.type, a.node) for a in res.actions] == [("evaluate", "cek")]
    assert run.nodes["cek"].phase == Phase.EVALUATING
    res, run = step(run, Event("evaluated", "cek", branch="yes"))
    assert run.status == RunStatus.AWAITING_APPROVAL and run.nodes["izin"].status == "awaiting"
    assert run.nodes["tulis"].status == "skipped" and res.actions == ()
    res, run = step(run, Event("approve", "izin", by="owner", comment="oke"))
    assert run.status == RunStatus.SUCCEEDED and run.nodes["out"].sources == ["izin"]
    assert run.nodes["izin"].decision.by == "owner"


def test_condition_no_branch_runs_agent_and_skips_approval():
    run = start(BRANCH).run
    res, run = step(run, Event("evaluated", "cek", branch="no"))
    assert [a.node for a in res.actions] == ["tulis"] and run.nodes["izin"].status == "skipped"
    _, run = accept_and_finish(run, "tulis")
    assert run.status == RunStatus.SUCCEEDED and run.nodes["out"].sources == ["tulis"]


def test_reject_fails_run_and_wrong_node_is_invalid():
    run = start(BRANCH).run
    _, run = step(run, Event("evaluated", "cek", branch="yes"))
    assert step(run, Event("approve", "tulis"))[0].outcome == "invalid"
    assert step(run, Event("approve", "tidakada"))[0].outcome == "invalid"
    _, run = step(run, Event("reject", "izin", by="owner", comment="kurang"))
    assert run.status == RunStatus.FAILED and run.error.code == "rejected_by_reviewer"
    assert step(run, Event("approve", "izin"))[0].outcome == "invalid"


AI_COND = {"nodes": [n("in", "input"), n("cek", "condition", mode="ai", question="Perlu revisi?", agent_id="juri"),
                     n("ya", "output"), n("tidak", "output")],
           "edges": [e("in", "cek"), e("cek", "ya", "yes"), e("cek", "tidak", "no")]}


def test_condition_ai_parses_yes_and_keeps_passthrough_output():
    for answer, taken, skipped in (("Ya, perlu.", "ya", "tidak"), ("TIDAK", "tidak", "ya"), ("", "tidak", "ya")):
        run = start(AI_COND).run
        _, run = accept_and_finish(run, "cek", answer)
        assert run.nodes[taken].status == "done" and run.nodes[skipped].status == "skipped", answer
        assert run.nodes["cek"].output is None and run.status == RunStatus.SUCCEEDED


def test_retry_then_fail_after_retries():
    run = start(LINEAR).run  # riset retries=1 (bawaan)
    cid = run.nodes["riset"].child_id
    _, run = step(run, Event("dispatch_accepted", "riset", cid))
    _, run = step(run, Event("child_failed", "riset", cid, error="sibuk"))
    st = run.nodes["riset"]
    assert st.phase == Phase.BACKOFF and st.last_error == "sibuk" and run.status == RunStatus.RUNNING
    assert step(run, Event("tick"), NOW + 1)[0].outcome == "noop"  # belum waktunya
    res, run = step(run, Event("tick"), NOW + CFG.retry_max_s)
    assert [(a.type, a.child_id) for a in res.actions] == [("dispatch", "o-r1-riset-2")]
    cid2 = run.nodes["riset"].child_id
    _, run = step(run, Event("dispatch_accepted", "riset", cid2))
    _, run = step(run, Event("child_failed", "riset", cid2, error="sibuk lagi"))
    assert run.status == RunStatus.FAILED and run.nodes["riset"].status == "failed"


def test_timeout_stops_child_then_retries():
    run = start(LINEAR).run
    cid = run.nodes["riset"].child_id
    _, run = step(run, Event("dispatch_accepted", "riset", cid))
    deadline = run.nodes["riset"].deadline
    res, run = step(run, Event("tick"), deadline)
    assert run.nodes["riset"].phase == Phase.STOPPING and [a.type for a in res.actions] == ["cancel_child"]
    _, run = step(run, Event("child_cancelled", "riset", cid), deadline + 1)
    assert run.nodes["riset"].phase == Phase.BACKOFF


def test_late_success_while_stopping_is_kept():
    run = start(LINEAR).run
    cid = run.nodes["riset"].child_id
    _, run = step(run, Event("dispatch_accepted", "riset", cid))
    _, run = step(run, Event("tick"), run.nodes["riset"].deadline)
    _, run = step(run, Event("child_succeeded", "riset", cid, output=text_output("telat")))
    assert run.nodes["riset"].status == "done" and run.nodes["tulis"].phase == Phase.DISPATCHING


def test_child_lost_needs_attention_then_cancel():
    run = start(LINEAR).run
    cid = run.nodes["riset"].child_id
    _, run = step(run, Event("dispatch_accepted", "riset", cid))
    res, run = step(run, Event("child_missing", "riset", cid))
    assert run.status == RunStatus.NEEDS_ATTENTION and run.error.code == "child_lost"
    assert [a.type for a in res.actions] == ["alert"]
    res, run = step(run, Event("cancel_request", by="owner"))
    assert run.status == RunStatus.CANCELLED and [a.type for a in res.actions] == ["cancel_child"]


def test_cancel_waits_for_children_then_attention_after_grace():
    run = start(PARALLEL).run
    res, run = step(run, Event("cancel_request"))
    assert run.status == RunStatus.CANCELLING and sorted(a.node for a in res.actions) == ["a", "b"]
    _, run = step(run, Event("child_cancelled", "a", run.nodes["a"].child_id))
    assert run.status == RunStatus.CANCELLING
    res, run2 = step(run, Event("tick"), NOW + 1)
    assert res.outcome == "noop" and [a.node for a in res.actions] == ["b"]  # kirim ulang cancel
    _, run2 = step(run, Event("child_cancelled", "b", run.nodes["b"].child_id))
    assert run2.status == RunStatus.CANCELLED
    _, run3 = step(run, Event("tick"), NOW + CFG.cancel_grace_s)
    assert run3.status == RunStatus.NEEDS_ATTENTION and run3.error.code == "cancel_unconfirmed"


def test_cancel_awaiting_approval_is_immediate():
    run = start(BRANCH).run
    _, run = step(run, Event("evaluated", "cek", branch="yes"))
    res, run = step(run, Event("cancel_request"))
    assert run.status == RunStatus.CANCELLED and res.actions == ()
    assert step(run, Event("cancel_request"))[0].outcome == "noop"


def test_stale_child_event_and_tick_resend_are_noop():
    run = start(LINEAR).run
    assert step(run, Event("dispatch_accepted", "riset", "o-r1-riset-9"))[0].outcome == "noop"
    res, _ = step(run, Event("tick"), NOW + 5)
    assert res.outcome == "noop" and [(a.type, a.node) for a in res.actions] == [("dispatch", "riset")]


def test_dispatch_rejected_fails_without_retry():
    run = start(LINEAR).run
    _, run = step(run, Event("dispatch_rejected", "riset", run.nodes["riset"].child_id, error="HTTP 403"))
    assert run.status == RunStatus.FAILED and run.error.code == "executor_rejected"


def test_sweep_deletes_old_terminal_only():
    run = start(BRANCH).run
    _, run = step(run, Event("cancel_request"))
    assert step(run, Event("sweep"), NOW + 10)[0].outcome == "noop"
    res, _ = step(run, Event("sweep"), NOW + CFG.retention_s)
    assert res.outcome == "applied" and res.run is None
    active = start(LINEAR).run
    assert step(active, Event("sweep"), NOW + CFG.retention_s * 2)[0].outcome == "noop"
