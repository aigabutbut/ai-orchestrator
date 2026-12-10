"""Metrik Prometheus (RELIABILITY_AND_SECURITY §5). Diisi engine; diekspos `__main__` di `METRICS_PORT`."""

from __future__ import annotations

from collections import Counter as Count

from prometheus_client import Counter, Gauge, Histogram

from .models import TERMINAL, Phase, Run, RunStatus

RUNS = Gauge("orch_runs", "Run aktif per status", ["status"])
PENDING_DISPATCH = Gauge("orch_pending_dispatch", "Run di fase dispatching")
PENDING_DISPATCH_AGE = Gauge("orch_pending_dispatch_age_seconds", "Umur dispatch tertua")
CANCEL_PENDING_AGE = Gauge("orch_cancel_pending_age_seconds", "Umur stopping/cancelling tertua")
APPROVAL_WAIT = Gauge("orch_approval_wait_seconds", "Tunggu approval tertua")
LEADER = Gauge("orch_leader", "1 = instance ini leader")
RUN_DURATION = Histogram("orch_run_duration_seconds", "Durasi run sampai terminal", ["pipeline", "status"],
                         buckets=(60, 300, 900, 1800, 3600, 7200, 14400, 43200, 86400, 259200))
FINISHED = Counter("orch_runs_finished_total", "Run selesai", ["pipeline", "status", "error_code"])
RETRIES = Counter("orch_step_retries_total", "Retry langkah", ["pipeline", "step"])
TIMEOUTS = Counter("orch_step_timeouts_total", "Timeout langkah", ["pipeline", "step"])
EXECUTOR_ERRORS = Counter("orch_executor_errors_total", "Error pelaksana", ["target", "kind"])
CAS_CONFLICTS = Counter("orch_cas_conflicts_total", "Konflik CAS")

ACTIVE = [s for s in RunStatus if s not in TERMINAL]


def transition(before: Run, after: Run | None, now: float) -> None:
    """Dipanggil setelah CAS sukses."""
    if after is None:
        return  # sweep
    step = after.pipeline.steps[after.step_index].name
    if after.status in TERMINAL and before.status not in TERMINAL:
        FINISHED.labels(after.pipeline.name, after.status, after.error.code if after.error else "").inc()
        RUN_DURATION.labels(after.pipeline.name, after.status).observe(now - after.created_at)
    if after.current.phase == Phase.BACKOFF and before.current.phase != Phase.BACKOFF:
        RETRIES.labels(after.pipeline.name, step).inc()
    if after.current.phase == Phase.STOPPING and before.current.phase == Phase.WAITING:
        TIMEOUTS.labels(after.pipeline.name, step).inc()


def snapshot(runs: list[Run], now: float, leader: bool, cancel_grace_s: float) -> None:
    """Gauge dari state tersimpan, sekali per putaran pemindai."""
    counts = Count(r.status for r in runs)
    for s in ACTIVE:
        RUNS.labels(s).set(counts.get(s, 0))

    def oldest(rs: list[float]) -> float:
        return max((now - t for t in rs), default=0)

    running = [r for r in runs if r.status == RunStatus.RUNNING]
    dispatching = [r.current.dispatch_first_at or now for r in running if r.current.phase == Phase.DISPATCHING]
    PENDING_DISPATCH.set(len(dispatching))
    PENDING_DISPATCH_AGE.set(oldest(dispatching))
    # cancel_deadline = mulai cancel + grace
    stopping = [r.current.cancel_deadline - cancel_grace_s for r in runs if r.current.cancel_deadline is not None
                and (r.status == RunStatus.CANCELLING or r.current.phase == Phase.STOPPING)]
    CANCEL_PENDING_AGE.set(oldest(stopping))
    APPROVAL_WAIT.set(oldest([r.updated_at for r in runs if r.status == RunStatus.AWAITING_APPROVAL]))
    LEADER.set(1 if leader else 0)
