"""运行结果与交付证据合并。队列库存不足以证明历史失败已解决。"""

import time
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Dict, List, Optional, Protocol, Tuple, runtime_checkable

from strider.queue.base import QueueState, QueueStats
from strider.utils.log import log
from strider.utils.redact import redact_exception, redact_value

if TYPE_CHECKING:
    from strider.core.runtime_context import RuntimeContext


@dataclass(frozen=True)
class RunResult:
    """
    Structured execution and data-delivery summary for a RuntimeExecutor run.

    Separates process/executor completion (`execution_status`) from crawl/data
    completeness (`delivery_status`) so downstream schedulers can distinguish
    clean completion from dead letters, uncertain sink writes, or failed events.
    """

    execution_status: str  # "succeeded" | "failed" | "stopped"
    delivery_status: str  # "complete" | "partial_failure" | "failed" | "uncertain" | "incomplete" | "unknown"
    succeeded: int = 0
    dead: int = 0
    uncertain: int = 0
    pending_events: int = 0
    failed_events: int = 0
    shutdown_incomplete: bool = False
    missing_evidence: Tuple[str, ...] = ()
    source_succeeded: int = 0
    source_failed: int = 0

    @property
    def is_complete(self) -> bool:
        return (
            self.execution_status == "succeeded"
            and self.delivery_status == "complete"
            and not self.missing_evidence
        )

    def to_dict(self) -> Dict[str, Any]:
        out: Dict[str, Any] = {
            "execution_status": self.execution_status,
            "delivery_status": self.delivery_status,
            "succeeded": int(self.succeeded),
            "dead": int(self.dead),
            "uncertain": int(self.uncertain),
            "pending_events": int(self.pending_events),
            "failed_events": int(self.failed_events),
            "shutdown_incomplete": bool(self.shutdown_incomplete),
        }
        if self.source_succeeded or self.source_failed:
            out.update(source_succeeded=self.source_succeeded, source_failed=self.source_failed)
        if self.missing_evidence:
            out["missing_evidence"] = list(self.missing_evidence)
        return out


@dataclass(frozen=True)
class RuntimeStats:
    """Public snapshot of RuntimeExecutor worker, seeding, and queue state."""

    status: str
    worker_count: int
    alive_workers: int
    idle_workers: int
    seeding_done: bool
    seeded_count: int
    succeeded: int
    failed: int
    stale: int
    uncertain: int
    queue: QueueStats
    enqueue_attempted: int = 0
    enqueue_inserted: int = 0
    enqueue_duplicate: int = 0


@runtime_checkable
class RuntimeLifecycle(Protocol):
    """Public lifecycle contract for RuntimeExecutor consumers (e.g. TaskBatchRunner)."""

    def wait_started(self, timeout: float = 5.0) -> bool: ...

    def is_idle(self) -> bool: ...

    def stats(self) -> RuntimeStats: ...

    def stop(self, *, graceful: bool = True) -> None: ...


@dataclass(frozen=True)
class HookEvent:
    """Structured, JSON-safe audit event for callback / error-hook executions."""

    event_id: str
    run_id: str
    request_id: str
    parser_name: str
    hook_type: str
    status: str
    timestamp: float
    error: Optional[str] = None
    details: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "event_id": self.event_id,
            "run_id": self.run_id,
            "request_id": self.request_id,
            "parser_name": self.parser_name,
            "hook_type": self.hook_type,
            "status": self.status,
            "timestamp": self.timestamp,
            "error": self.error,
            "details": redact_value(self.details),
        }


def compute_run_result(
    context: "RuntimeContext",
    execution_status: str,
    *,
    shutdown_incomplete: bool,
    ignore_active_tasks: bool = False,
) -> Tuple[RunResult, str]:
    dead = 0
    uncertain = 0
    active_tasks = 0
    queue_stats_ok = False
    last_q_err: Optional[Exception] = None
    for attempt in range(3):
        try:
            q_stats = context.queue.stats()
            dead = int(getattr(q_stats, "dead", 0) or 0)
            uncertain = int(getattr(q_stats, "uncertain", 0) or 0)
            active_tasks = int(getattr(q_stats, "active", 0) or 0)
            if not active_tasks and context.has_unfinished_publications():
                active_tasks = 1
            queue_stats_ok = True
            break
        except Exception as exc:
            last_q_err = exc
            if attempt < 2:
                time.sleep(0.02)
    if not queue_stats_ok and last_q_err is not None:
        log.warning(
            "RuntimeExecutor unable to read final queue.stats() for run_id=%s: %s",
            context.run_id,
            redact_exception(last_q_err),
        )

    pending_events = 0
    failed_events = 0
    event_stats_ok = False
    last_ev_err: Optional[Exception] = None
    for attempt in range(3):
        try:
            ev_stats = context.event_outbox.stats()
            pending_events = int(ev_stats.get("pending", 0) or 0) + int(
                ev_stats.get("leased", 0) or 0
            )
            failed_events = int(ev_stats.get("dead", 0) or 0)
            event_stats_ok = True
            break
        except Exception as exc:
            last_ev_err = exc
            if attempt < 2:
                time.sleep(0.02)
    if not event_stats_ok and last_ev_err is not None:
        log.warning(
            "RuntimeExecutor unable to read final event_outbox.stats() for run_id=%s: %s",
            context.run_id,
            redact_exception(last_ev_err),
        )

    inventory_dead = dead
    # Merge live queue/outbox inventory with run-scoped delivery evidence so
    # TTL dead-letter expiry or final stats disconnects never hide observed failures.
    ev_fn = getattr(context, "get_delivery_evidence", None)
    if callable(ev_fn):
        rec_dead, rec_uncertain, rec_failed_events = ev_fn()
        dead = max(dead, int(rec_dead))
        uncertain = max(uncertain, int(rec_uncertain))
        failed_events = max(failed_events, int(rec_failed_events))

    missing_list: List[str] = []
    if context.has_unconfirmed_nacks():
        missing_list.append("nack_confirmation")
    if not queue_stats_ok:
        missing_list.append("queue_stats")
    if not event_stats_ok:
        missing_list.append("event_outbox_stats")
    if context.missing_batch_settlement:
        missing_list.append("batch_settlement")
    if context.missing_source_settlement:
        missing_list.append("source_settlement")
    succeeded = int(getattr(context, "succeeded_count", 0) or 0)
    read = getattr(context.queue, "get_run_outcomes", None)
    if callable(read) and not context.uses_task_source:
        try:
            history = read(context.run_id)
            if history is not None:
                if history.incomplete:
                    missing_list.append("queue_run_results")
                else:
                    # Inventory may include other runs. A durable conclusion
                    # supersedes only the corresponding local notification.
                    dead, uncertain = context.unmatched_failures(history.states)
                states = list(history.states.values())
                succeeded = max(succeeded, states.count(QueueState.SUCCEEDED))
                if history.incomplete:
                    # 缺证时仍保留无法归属的库存，但同代回放失败只算未确认。
                    unresolved_dead, _ = context.unmatched_failures(history.states)
                    dead = max(
                        inventory_dead - len(getattr(history, "uncertain_dead", ())),
                        unresolved_dead + states.count(QueueState.DEAD),
                    )
                    uncertain = max(uncertain, states.count(QueueState.UNCERTAIN))
                else:
                    dead += states.count(QueueState.DEAD)
                    uncertain += states.count(QueueState.UNCERTAIN)
        except Exception as exc:
            missing_list.append("queue_run_results")
            log.warning("Run outcomes unavailable: %s", redact_exception(exc))
    missing_evidence = tuple(missing_list)

    source_succeeded = context.source_succeeded
    source_failed = context.source_failed

    if execution_status == "failed":
        delivery_status = "failed"
    elif execution_status == "stopped" or shutdown_incomplete:
        delivery_status = "incomplete"
    elif not ignore_active_tasks and queue_stats_ok and active_tasks > 0:
        delivery_status = "incomplete"
    elif uncertain > 0:
        delivery_status = "uncertain"
    elif pending_events or context.missing_batch_settlement or context.missing_source_settlement:
        # A retryable or leased event is not a final delivery outcome.
        delivery_status = "incomplete"
    elif source_failed:
        # A successful parent request is not a successful source task.
        delivery_status = "partial_failure" if source_succeeded else "failed"
    elif dead > 0 or failed_events > 0:
        delivery_status = "partial_failure" if succeeded > 0 else "failed"
    elif missing_evidence:
        delivery_status = "unknown"
    else:
        delivery_status = "complete"

    res = RunResult(
        execution_status=execution_status,
        delivery_status=delivery_status,
        succeeded=succeeded,
        dead=dead,
        uncertain=uncertain,
        pending_events=pending_events,
        failed_events=failed_events,
        shutdown_incomplete=shutdown_incomplete,
        missing_evidence=missing_evidence,
        source_succeeded=source_succeeded,
        source_failed=source_failed,
    )

    return res, resolve_run_status(res, allow_partial_success=context.config.allow_partial_success)


def resolve_run_status(result: RunResult, *, allow_partial_success: bool) -> str:
    """由同一份执行及交付结果推导公开状态，包含关闭阶段的结果修正。"""
    if result.execution_status in ("failed", "stopped"):
        return result.execution_status
    if result.delivery_status == "complete":
        return "succeeded"
    if result.delivery_status == "partial_failure" and not result.missing_evidence and allow_partial_success:
        return "partial_success"
    return result.delivery_status
