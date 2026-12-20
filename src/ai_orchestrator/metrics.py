"""Metrik Prometheus. Diisi engine; diekspos `__main__` di `METRICS_PORT`."""

from __future__ import annotations

from collections import Counter as Count

from prometheus_client import Counter, Gauge, Histogram

from .models import TERMINAL, Phase, Run, RunStatus

RUNS = Gauge("orch_runs", "Run aktif per status", ["status"])
PENDING_DISPATCH = Gauge("orch_pending_dispatch", "Node di fase dispatching")
PENDING_DISPATCH_AGE = Gauge("orch_pending_dispatch_age_seconds", "Umur dispatch tertua")
CANCEL_PENDING_AGE = Gauge("orch_cancel_pending_age_seconds", "Umur stopping/cancelling tertua")
APPROVAL_WAIT = Gauge("orch_approval_wait_seconds", "Tunggu approval tertua")
LEADER = Gauge("orch_leader", "1 = instance ini leader")
RUN_DURATION = Histogram("orch_run_duration_seconds", "Durasi run sampai terminal", ["flow", "status"],
                         buckets=(60, 300, 900, 1800, 3600, 7200, 14400, 43200, 86400, 259200))
FINISHED = Counter("orch_runs_finished_total", "Run selesai", ["flow", "status", "error_code"])
RETRIES = Counter("orch_step_retries_total", "Retry node", ["flow", "node"])
TIMEOUTS = Counter("orch_step_timeouts_total", "Timeout node", ["flow", "node"])
EXECUTOR_ERRORS = Counter("orch_executor_errors_total", "Error pelaksana", ["target", "kind"])
CAS_CONFLICTS = Counter("orch_cas_conflicts_total", "Konflik CAS")

ACTIVE = [s for s in RunStatus if s not in TERMINAL]


def transition(before: Run, after: Run | None, now: float) -> None:
    """Dipanggil setelah CAS sukses."""
    if after is None:
        return  # sweep
    flow = after.flow.flow.flow_id
    if after.status in TERMINAL and before.status not in TERMINAL:
        FINISHED.labels(flow, after.status, after.error.code if after.error else "").inc()
        RUN_DURATION.labels(flow, after.status).observe(now - after.created_at)
    for nid, st in after.nodes.items():
        old = before.nodes.get(nid)
        if old is None:
            continue
        if st.phase == Phase.BACKOFF and old.phase != Phase.BACKOFF:
            RETRIES.labels(flow, nid).inc()
        if st.phase == Phase.STOPPING and old.phase == Phase.WAITING:
            TIMEOUTS.labels(flow, nid).inc()


def snapshot(runs: list[Run], now: float, leader: bool, cancel_grace_s: float) -> None:
    """Gauge dari state tersimpan, sekali per putaran pemindai."""
    counts = Count(r.status for r in runs)
    for s in ACTIVE:
        RUNS.labels(s).set(counts.get(s, 0))

    def oldest(ts: list[float]) -> float:
        return max((now - t for t in ts), default=0)

    nodes = [st for r in runs if r.status not in TERMINAL for st in r.nodes.values()]
    dispatching = [st.dispatch_first_at or now for st in nodes if st.phase == Phase.DISPATCHING]
    PENDING_DISPATCH.set(len(dispatching))
    PENDING_DISPATCH_AGE.set(oldest(dispatching))
    stopping = [st.cancel_deadline - cancel_grace_s for st in nodes
                if st.phase == Phase.STOPPING and st.cancel_deadline]
    stopping += [r.cancel_deadline - cancel_grace_s for r in runs
                 if r.status == RunStatus.CANCELLING and r.cancel_deadline]
    CANCEL_PENDING_AGE.set(oldest(stopping))
    APPROVAL_WAIT.set(oldest([st.started_at or now for st in nodes if st.status == "awaiting"]))
    LEADER.set(1 if leader else 0)
