"""Satu tes per baris tabel transisi (docs/planning/STATE_MACHINE.md §4) + transisi tidak sah + properti."""

from __future__ import annotations

import random

import pytest
from conftest import NOW, OUT, start

from ai_orchestrator.machine import CHILD_EVENTS, Config, Event, decide
from ai_orchestrator.models import TERMINAL, Phase, RunStatus

CFG = Config()
GATE_FIRST = [{"name": "ok", "gate": "human"}, {"name": "a", "target": "ai", "kind": "general", "timeout_s": 60}]


def ev(run, t, **kw):
    if t in CHILD_EVENTS:
        kw.setdefault("child_id", run.current.child_id)
    if t == "child_succeeded":
        kw.setdefault("output", OUT)
    return Event(t, **kw)


def go(run, t, now=NOW, **kw):
    res = decide(run, ev(run, t, **kw), now, CFG, random.Random(1))
    assert res.outcome == "applied", (run.label, t, res)
    return res.run


def dispatching(step=0):
    run = start().run
    for _ in range(step):
        run = go(go(run, "dispatch_accepted"), "child_succeeded")
    assert run.label == "running/dispatching" and run.step_index == step
    return run


def waiting(step=0):
    return go(dispatching(step), "dispatch_accepted")


def stopping(step=0):
    run = waiting(step)
    return go(run, "deadline_passed", now=run.current.deadline)


def backoff():  # qa (indeks 2) punya retries=1
    return go(waiting(2), "child_failed", error="infra")


def awaiting():
    run = waiting(3)
    run = go(run, "child_succeeded")
    assert run.status == RunStatus.AWAITING_APPROVAL
    return run


def cancelling():
    return go(waiting(), "cancel_request", by="n8n")


def attention():
    return go(waiting(), "child_missing")


def assert_failed(run, code):
    assert run.status == RunStatus.FAILED and run.error.code == code and run.finished_at is not None


# --- R1-R5 -----------------------------------------------------------------------------------------------


def test_r1_create_dispatches_step0():
    res = start()
    assert res.outcome == "applied" and res.run.label == "running/dispatching"
    assert res.run.current.child_id == "o-r1-0-1" and res.run.current.attempt == 1
    assert [(a.type, a.child_id) for a in res.actions] == [("dispatch", "o-r1-0-1")]
    assert res.run.history[0].event == "create"


def test_r1_create_gate_first():
    res = start(GATE_FIRST)
    assert res.run.status == RunStatus.AWAITING_APPROVAL and res.actions == ()


def test_r2_accepted_sets_deadline():
    run = go(dispatching(), "dispatch_accepted", now=NOW + 5)
    assert run.label == "running/waiting" and run.current.deadline == NOW + 5 + 900


def test_r3_transient_and_tick_resend_same_child():
    run = dispatching()
    assert decide(run, ev(run, "dispatch_transient"), NOW).outcome == "noop"
    res = decide(run, ev(run, "tick"), NOW)
    assert res.outcome == "noop" and [(a.type, a.child_id) for a in res.actions] == [("dispatch", "o-r1-0-1")]


def test_r4_rejected():
    assert_failed(go(dispatching(), "dispatch_rejected", error="403"), "executor_rejected")


def test_r5_dispatch_giveup_only_when_due():
    run = dispatching()
    assert decide(run, ev(run, "dispatch_giveup"), NOW + 10).outcome == "noop"
    res = decide(run, ev(run, "dispatch_giveup"), NOW + CFG.dispatch_giveup_s)
    assert res.run.status == RunStatus.NEEDS_ATTENTION and res.run.error.code == "dispatch_stuck"
    assert res.actions[0].type == "alert"


# --- R6-R11 (waiting) ------------------------------------------------------------------------------------


def test_r6_success_advances_with_output():
    run = go(waiting(), "child_succeeded")
    assert run.outputs["architect"] == OUT
    assert run.step_index == 1 and run.current.child_id == "o-r1-1-1" and run.label == "running/dispatching"


def test_r6_last_step_succeeds():
    run = start([{"name": "a", "target": "ai", "kind": "general", "timeout_s": 60}]).run
    run = go(go(run, "dispatch_accepted"), "child_succeeded")
    assert run.status == RunStatus.SUCCEEDED and run.finished_at == NOW


def test_r7_failed_without_retries():
    assert_failed(go(waiting(), "child_failed", error="dlq"), "executor_failed")


def test_r7_failed_with_retry_goes_backoff():
    run = backoff()
    assert run.label == "running/backoff" and run.current.attempt == 1
    assert NOW + 15 <= run.current.not_before <= NOW + 30  # equal jitter d/2..d, d=30


def test_r8_checks_failed_never_retried():
    assert_failed(go(waiting(2), "child_checks_failed", error="2 tes merah"), "checks_failed")


def test_r9_deadline_only_when_due():
    run = waiting()
    assert decide(run, ev(run, "deadline_passed"), NOW + 1).outcome == "noop"
    res = decide(run, ev(run, "deadline_passed"), run.current.deadline)
    assert res.run.label == "running/stopping"
    assert res.run.current.cancel_deadline == run.current.deadline + CFG.cancel_grace_s
    assert [(a.type, a.child_id) for a in res.actions] == [("cancel_child", "o-r1-0-1")]


def test_r10_cancelled_externally():
    assert_failed(go(waiting(), "child_cancelled"), "child_cancelled_externally")


def test_r11_child_missing_needs_attention():
    run = go(waiting(), "child_missing")
    assert run.status == RunStatus.NEEDS_ATTENTION and run.error.code == "child_lost"


# --- R12-R18 (stopping, backoff) -------------------------------------------------------------------------


def test_r12_stopped_without_retries_fails_timeout():
    assert_failed(go(stopping(), "child_cancelled"), "step_timeout")


def test_r12_stopped_with_retries_backoff():
    assert go(stopping(2), "child_cancelled").label == "running/backoff"


def test_r13_late_success_accepted():
    run = go(stopping(), "child_succeeded")
    assert run.outputs["architect"] == OUT and run.step_index == 1


def test_r14_stopping_failed():
    assert_failed(go(stopping(), "child_failed"), "executor_failed")


def test_r15_stopping_checks_failed():
    assert_failed(go(stopping(2), "child_checks_failed"), "checks_failed")


@pytest.mark.parametrize("t", ["grace_passed", "child_missing"])
def test_r16_cancel_unconfirmed(t):
    run = stopping()
    if t == "grace_passed":
        assert decide(run, ev(run, t), run.current.cancel_deadline - 1).outcome == "noop"
    res = decide(run, ev(run, t), run.current.cancel_deadline)
    assert res.run.status == RunStatus.NEEDS_ATTENTION and res.run.error.code == "cancel_unconfirmed"


def test_r17_stopping_tick_resends_cancel():
    run = stopping()
    res = decide(run, ev(run, "tick"), NOW)
    assert res.outcome == "noop" and res.actions[0].type == "cancel_child"


def test_r18_backoff_elapsed_new_attempt():
    run = backoff()
    assert decide(run, ev(run, "backoff_elapsed"), run.current.not_before - 1).outcome == "noop"
    res = decide(run, ev(run, "backoff_elapsed"), run.current.not_before)
    assert res.run.current.attempt == 2 and res.run.current.child_id == "o-r1-2-2"
    assert res.run.label == "running/dispatching" and res.actions[0].type == "dispatch"


# --- R19-R23 (cancel) ------------------------------------------------------------------------------------


@pytest.mark.parametrize("make", [dispatching, waiting, stopping])
def test_r19_cancel_active_child(make):
    run = make()
    res = decide(run, ev(run, "cancel_request", by="n8n"), NOW + 1)
    assert res.run.status == RunStatus.CANCELLING and res.run.current.cancel_deadline == NOW + 1 + 180
    assert [(a.type, a.child_id) for a in res.actions] == [("cancel_child", run.current.child_id)]
    assert res.run.history[-1].by == "n8n"


def test_r20_cancel_in_backoff_immediate():
    run = go(backoff(), "cancel_request")
    assert run.status == RunStatus.CANCELLED


@pytest.mark.parametrize("t", ["child_cancelled", "child_succeeded", "child_failed", "child_checks_failed"])
def test_r21_cancelling_child_terminal(t):
    run = go(cancelling(), t)
    assert run.status == RunStatus.CANCELLED and run.history[-1].event == t


def test_r22_cancelling_grace():
    run = cancelling()
    res = decide(run, ev(run, "grace_passed"), run.current.cancel_deadline)
    assert res.run.status == RunStatus.NEEDS_ATTENTION and res.run.error.code == "cancel_unconfirmed"


def test_r23_cancelling_tick_resends_cancel():
    run = cancelling()
    res = decide(run, ev(run, "tick"), NOW)
    assert res.outcome == "noop" and res.actions[0].type == "cancel_child"


# --- R24-R30 ---------------------------------------------------------------------------------------------


def test_r24_approve():
    run = go(awaiting(), "approve", by="n8n-telegram", comment="ok")
    assert run.status == RunStatus.SUCCEEDED
    assert run.decision.action == "approve" and run.decision.by == "n8n-telegram"


def test_r24_approve_continues_to_next_step():
    run = go(start(GATE_FIRST).run, "approve", by="owner")
    assert run.label == "running/dispatching" and run.step_index == 1


def test_r25_reject():
    run = go(awaiting(), "reject", by="owner", comment="patch salah")
    assert_failed(run, "rejected_by_reviewer")
    assert run.decision.action == "reject" and run.error.message == "patch salah"


def test_r26_cancel_awaiting():
    assert go(awaiting(), "cancel_request").status == RunStatus.CANCELLED


def test_r27_cancel_needs_attention():
    run = attention()
    res = decide(run, ev(run, "cancel_request", by="owner"), NOW)
    assert res.run.status == RunStatus.CANCELLED and res.actions[0].type == "cancel_child"


def test_r28_sweep_terminal_after_retention():
    run = go(awaiting(), "cancel_request")
    assert decide(run, Event("sweep"), NOW + CFG.retention_s - 1).outcome == "noop"
    res = decide(run, Event("sweep"), NOW + CFG.retention_s)
    assert res.outcome == "applied" and res.run is None and res.actions[0].type == "delete"


@pytest.mark.parametrize("make", [dispatching, awaiting, attention, cancelling])
def test_r29_sweep_never_deletes_active(make):
    assert decide(make(), Event("sweep"), NOW + 10**9).outcome == "noop"


def test_r30_input_unavailable():
    assert_failed(go(dispatching(1), "input_unavailable", error="ref kedaluwarsa"), "input_unavailable")


# --- transisi tidak sah ----------------------------------------------------------------------------------


@pytest.mark.parametrize("make", [dispatching, waiting, attention, cancelling])
@pytest.mark.parametrize("t", ["approve", "reject"])
def test_inv_approve_outside_gate(make, t):
    assert decide(make(), Event(t, by="x"), NOW).outcome == "invalid"


def test_inv_cancel_terminal():
    assert decide(go(awaiting(), "cancel_request"), Event("cancel_request"), NOW).outcome == "noop"
    assert decide(go(awaiting(), "approve"), Event("cancel_request"), NOW).outcome == "invalid"
    assert decide(go(waiting(), "child_failed"), Event("cancel_request"), NOW).outcome == "invalid"


def test_inv_cancel_while_cancelling_noop():
    assert decide(cancelling(), Event("cancel_request"), NOW).outcome == "noop"


@pytest.mark.parametrize("make", [dispatching, waiting, stopping, cancelling])
@pytest.mark.parametrize("t", sorted(CHILD_EVENTS))
def test_inv_stale_child_event_ignored(make, t):
    assert decide(make(), Event(t, child_id="o-r1-9-9", output=OUT), NOW + 10**6).outcome == "noop"


@pytest.mark.parametrize("t", sorted(CHILD_EVENTS | {"tick", "deadline_passed", "grace_passed"}))
def test_inv_needs_attention_ignores_automation(t):
    run = attention()
    assert decide(run, ev(run, t), NOW + 10**6).outcome == "noop"


# --- properti & riwayat ----------------------------------------------------------------------------------

EVENTS = sorted(CHILD_EVENTS | {"tick", "deadline_passed", "grace_passed", "backoff_elapsed", "dispatch_giveup",
                                "cancel_request", "approve", "reject", "sweep"})


def test_property_no_overlapping_attempts():
    rng = random.Random(42)
    for _ in range(2000):
        run, now = start().run, NOW
        for _ in range(25):
            now += rng.choice([1, 60, 600, 2000, 90000])
            t = rng.choice(EVENTS)
            cid = run.current.child_id if rng.random() < 0.8 else "o-r1-0-9"
            res = decide(run, Event(t, child_id=cid, output=OUT, by="p"), now, CFG, rng)
            if res.outcome != "applied" or res.run is None:
                continue
            new = res.run
            if run.status in TERMINAL:
                pytest.fail(f"run terminal berubah: {run.label} → {new.label}")
            if new.step_index == run.step_index and new.current.attempt > run.current.attempt:
                assert run.current.phase == Phase.BACKOFF, (run.label, t)
            assert new.history[-1].event == t
            run = new


def test_history_trim_keeps_protected():
    cfg = Config(history_max=3)
    run = start([{"name": "a", "target": "ai", "kind": "general", "timeout_s": 60, "retries": 2}], cfg=cfg).run
    for i in range(2):
        run = decide(run, ev(run, "dispatch_accepted"), NOW, cfg).run
        run = decide(run, ev(run, "child_failed"), NOW, cfg, random.Random(i)).run
        run = decide(run, ev(run, "backoff_elapsed"), run.current.not_before, cfg).run
    assert len(run.history) == 3 and run.history[0].event == "create"
