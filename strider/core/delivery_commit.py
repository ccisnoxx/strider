"""按子请求、目标、事件和父请求确认的固定顺序交付。"""

from enum import Enum
import hashlib
from typing import Any, Callable, Dict, List, Optional, Set

from strider.core.delivery import CommitOutcome, LoadedLeaseTask, PreparedLeaseOutput
from strider.core.event_identity import deferred_child_identity
from strider.core.serialization import safe_dumps
from strider.core.task_dispatch import ChildAdmission, get_task_execution_context
from strider.core.events import DEFERRED_CHILD_PUBLISH_HANDLER, RuntimeEvent
from strider.queue.base import (
    Lease,
    QueueBackend,
    QueueCapabilityError,
    QueueDuplicateError,
    QueueFullError,
    QueueLimitError,
    QueueState,
)
from strider.queue.root_ack import enqueue_bound_child
from strider.utils.log import log
from strider.utils.redact import redact_exception


_DETERMINISTIC_CHILD_REJECT_ERRORS = (
    QueueFullError,
    QueueLimitError,
    QueueDuplicateError,
    QueueCapabilityError,
    ValueError,
    TypeError,
)


class ChildPublishStatus(str, Enum):
    COMMITTED = "committed"
    ALREADY_EXISTS = "already_exists"
    STALE = "stale"
    SELF_SKIPPED = "self_skipped"
    DEFERRED = "deferred"


class ChildRequestPublisher:
    """
    Coordinates child & compensation request enqueueing with TaskDispatchStore
    tree tracking, fail-closed deterministic-reject cleanup, and terminal sync.
    """

    def __init__(self, context: Any):
        self.context = context

    @staticmethod
    def child_confirmed_absent_from_queue(
        queue: QueueBackend, child_id: str
    ) -> bool:
        """
        Return True ONLY when the queue backend confirms `child_id` is absent.
        Fail-closed (returns False) on inspection errors so unknown states never
        delete a live child from TaskDispatchStore.
        """
        if not (
            queue.capabilities.request_state_inspection
            or hasattr(queue, "get_request_state")
        ):
            return False
        try:
            return queue.get_request_state(child_id) is None
        except Exception:
            return False

    def sync_existing_child_terminal_state(
        self, queue: QueueBackend, child_id: str
    ) -> None:
        """
        If an already-enqueued child reached a terminal queue state before the parent
        re-verified/registered it in TaskDispatchStore, deliver that terminal outcome.
        """
        if not (
            queue.capabilities.request_state_inspection
            or hasattr(queue, "get_request_state")
        ):
            return
        try:
            q_state = queue.get_request_state(child_id)
        except Exception:
            return
        if q_state == QueueState.DEAD:
            self.context.notify_task_finished(
                child_id,
                "dead",
                "Child request already dead-lettered prior to parent retry",
            )
        elif q_state == QueueState.UNCERTAIN:
            self.context.notify_task_finished(
                child_id,
                "uncertain",
                "Request parked in sink commit uncertainty",
            )
        elif q_state == QueueState.SUCCEEDED:
            self.context.notify_task_finished(child_id, "succeeded")

    def publish_child(
        self,
        lease: Lease,
        child_id: str,
        payload_json: str,
        *,
        priority: int,
        max_retries: int,
        enqueued_children: Optional[Set[str]] = None,
        use_non_atomic_fallback: bool = False,
        compensation_mode: bool = False,
        defer_on_full: bool = False,
        scoped_filter: bool = False,
    ) -> ChildPublishStatus:
        queue = self.context.queue
        if child_id == lease.request_id:
            # Never pollute enqueued_children with parent's own ID (would consume max_children_per_task quota).
            self.context.record_enqueue(inserted=False)
            return ChildPublishStatus.SELF_SKIPPED

        def needs_publish() -> bool:
            lookup = getattr(self.context, "task_child_binding", None)
            if not lookup or not get_task_execution_context():
                return False
            binding = lookup(self.context.run_id, child_id)
            if not binding or not binding[2] or binding[1] != "PENDING":
                return False
            observed = queue.inspect_task_root(child_id)
            if observed[1] == binding[2]:
                return False
            if not defer_on_full:
                raise QueueDuplicateError(f"Unverified publication for child {child_id!r}")
            return True

        identity = ""
        ctx = get_task_execution_context()
        if ctx and ctx.request_id == lease.request_id and getattr(self.context, "task_child_binding", None):
            if callable(getattr(queue, "inspect_task_root", None)):
                # 只有自动产生的任务范围指纹允许跨父引用。显式 ID 和旧快照
                # 仍核对父代与正文，不能根据 fp_ 前缀推断自动过滤。
                scope = [ctx.run_id, ctx.task_id, ctx.batch_id, ctx.batch_epoch, ctx.requeue_epoch]
                if scoped_filter:
                    raw = safe_dumps([*scope, "filtered", ctx.task_stable_key or ctx.task_id, child_id])
                else:
                    raw = safe_dumps([*scope, lease.request_id, lease.generation, child_id, payload_json])
                identity = "child1:" + hashlib.sha256(raw.encode()).hexdigest()
        options = {"_root_identity": identity} if identity else {}

        def enqueue_with_progress() -> int:
            return enqueue_bound_child(
                queue, lease.request_id, child_id, payload_json, identity,
                lease_token=lease.lease_token, priority=priority, max_retries=max_retries,
            )

        if identity or enqueued_children is None or child_id not in enqueued_children:
            admission = self.context.notify_child_enqueuing(
                lease.request_id, child_id, **({"child_identity": identity} if identity else {})
            )
            if isinstance(admission, ChildAdmission):
                if admission in (ChildAdmission.ACTIVE, ChildAdmission.DEFERRED):
                    # 首发可能在队列或 Outbox 已提交后丢答。本次持租复核补记确认。
                    self.context.notify_child_enqueued(lease.request_id, child_id)
                if admission in (ChildAdmission.REFERENCE, ChildAdmission.SUCCEEDED, ChildAdmission.DEAD,
                                 ChildAdmission.DEFERRED, ChildAdmission.ACTIVE):
                    self.context.record_enqueue(inserted=False)
                    return ChildPublishStatus.ALREADY_EXISTS
                if admission == ChildAdmission.RETRY and defer_on_full:
                    # 队列和树的读取可能跨过一次核销。复用同一事件及其带版本的
                    # 准入，避免在父重试中根据已经过时的空结果再次直接入队。
                    return ChildPublishStatus.DEFERRED
        if enqueued_children is not None and child_id in enqueued_children:
            if needs_publish():
                return ChildPublishStatus.DEFERRED
            # Re-verify child tracking in TaskDispatchStore on parent retry
            # (handles prior lost reply / crash / transient store failure)
            # without resurrecting already-terminal nodes.
            self.context.notify_child_enqueued(lease.request_id, child_id)
            self.sync_existing_child_terminal_state(queue, child_id)
            return ChildPublishStatus.ALREADY_EXISTS

        try:
            if compensation_mode:
                if (
                    queue.capabilities.atomic_child_enqueue
                    or queue.capabilities.coordinated_child_enqueue
                ):
                    enqueue_status = enqueue_with_progress()
                else:
                    comp_inserted = queue.enqueue(
                        child_id,
                        payload_json,
                        priority=priority,
                        max_retries=max_retries,
                        **options,
                    )
                    if queue.capabilities.durable_progress:
                        queue.record_child_enqueued(
                            lease.request_id,
                            child_id,
                            lease_token=lease.lease_token,
                        )
                    enqueue_status = 1 if comp_inserted else 2
            elif use_non_atomic_fallback:
                if queue.capabilities.fencing and not queue.verify_lease(
                    lease.request_id, lease.lease_token
                ):
                    enqueue_status = 0
                else:
                    child_inserted = queue.enqueue(
                        child_id,
                        payload_json,
                        priority=priority,
                        max_retries=max_retries,
                        **options,
                    )
                    rec_ok = queue.record_child_enqueued(
                        lease.request_id,
                        child_id,
                        lease_token=lease.lease_token,
                    )
                    enqueue_status = (1 if child_inserted else 2) if rec_ok else 0
            else:
                enqueue_status = enqueue_with_progress()
        except QueueFullError:
            if defer_on_full:
                # R1: Keep TaskDispatchStore child node PENDING so parent ACK never
                # settles the task prematurely; caller will durably stage deferred publish
                # in EventOutbox before releasing the parent slot.
                return ChildPublishStatus.DEFERRED
            if self.child_confirmed_absent_from_queue(queue, child_id):
                self.context.notify_child_enqueue_aborted(lease.request_id, child_id)
            raise
        except _DETERMINISTIC_CHILD_REJECT_ERRORS:
            if self.child_confirmed_absent_from_queue(queue, child_id):
                self.context.notify_child_enqueue_aborted(lease.request_id, child_id)
            raise
        except Exception:
            # Unknown outcome (e.g. lost reply / connection reset after server commit):
            # keep the pre-registered TaskDispatchStore node intact so parent retry
            # or orphan reconciliation can verify safely without premature task ACK.
            raise

        if enqueue_status == 0:
            # Stale lease: never delete shared TaskDispatchStore nodes because
            # a newer lease owner may already rely on or have enqueued `child_id`.
            lease.is_stale = True
            return ChildPublishStatus.STALE

        if enqueue_status == 2 and needs_publish():
            return ChildPublishStatus.DEFERRED
        if enqueued_children is not None:
            enqueued_children.add(child_id)
        self.context.record_enqueue(inserted=(enqueue_status == 1))
        self.context.notify_child_enqueued(lease.request_id, child_id)
        if enqueue_status != 1:
            self.sync_existing_child_terminal_state(queue, child_id)
            return ChildPublishStatus.ALREADY_EXISTS
        return ChildPublishStatus.COMMITTED


class CommitCoordinator:
    """
    Executes the fixed commit protocol for a prepared lease output:
    1. Child request enqueue + parent progress + TaskDispatchStore sync
    2. Chunk/result-digest tracked per-item pipeline commit
    3. Durable Event Outbox staging (idempotent by idempotency_key)
    4. Parent ACK (+ completed tombstone) & post-commit callbacks
    """

    def __init__(
        self,
        context: Any,
        child_publisher: ChildRequestPublisher,
        commit_items_fn: Callable[..., bool],
    ):
        self.context = context
        self.child_publisher = child_publisher
        self._commit_items = commit_items_fn

    def commit(
        self, task: LoadedLeaseTask, prepared: PreparedLeaseOutput
    ) -> CommitOutcome:
        if task.lease.is_stale:
            self.context.record_stale()
            return CommitOutcome(status="stale")
        if prepared.buckets:
            with self.context._sink_router.reserve_output(
                prepared.buckets, task.lease.request_id, self.context.run_id, prepared.result_digest,
                self.context.config.pipeline.batch_max_size, prepared.committed_pipelines,
            ) as buckets:
                return self._commit_bound(task, prepared, buckets)
        return self._commit_bound(task, prepared, prepared.buckets)

    def _commit_bound(
        self, task: LoadedLeaseTask, prepared: PreparedLeaseOutput, buckets: List[Dict[str, Any]],
    ) -> CommitOutcome:
        cfg = self.context.config
        queue = self.context.queue
        lease = task.lease

        if getattr(queue, "tracks_output", False):
            counts: Dict[str, int] = {}
            for bucket in buckets:
                targets = bucket["_targets"]
                if targets.custom or (bucket["rows"] and not targets.static):
                    raise ValueError("无法冻结非静态输出目标")
                for target in targets.static:
                    counts[target.pid] = counts.get(target.pid, 0) + len(bucket["rows"])
            if not queue.freeze_output(lease, self.context.run_id, "routed" if counts else "empty",
                                       prepared.result_digest, counts):
                lease.is_stale = True
                self.context.record_stale()
                return CommitOutcome(status="stale")

        use_non_atomic_child_fallback = (
            not queue.capabilities.atomic_child_enqueue
            and cfg.require_atomic_child_enqueue is False
            and not queue.capabilities.coordinated_child_enqueue
        )
        has_dispatcher_fn = getattr(self.context, "has_active_event_dispatcher", None)
        can_defer_children = bool(
            callable(getattr(self.context, "stage_deferred_children", None))
            and callable(has_dispatcher_fn)
            and has_dispatcher_fn()
        )
        deferred_children: List[Dict[str, Any]] = []
        raw_max_children = getattr(
            getattr(queue, "governance", None), "max_children_per_task", None
        )
        max_children_limit = (
            int(raw_max_children)
            if raw_max_children is not None and int(raw_max_children) > 0
            else 0
        )

        def _abort_unstaged_deferred_if_lease_valid() -> None:
            # P0: Never delete shared TaskDispatchStore nodes once this lease is stale or
            # unverified — a newer lease owner may have already staged the same deferred child.
            if not deferred_children or lease.is_stale:
                return
            if queue.capabilities.fencing:
                try:
                    if not queue.verify_lease(lease.request_id, lease.lease_token):
                        lease.is_stale = True
                        return
                except Exception:
                    return
            for item in deferred_children:
                cid = str(item["child_id"])
                if self.context.is_deferred_child_pending(cid):
                    continue
                if self.child_publisher.child_confirmed_absent_from_queue(queue, cid):
                    self.context.notify_child_enqueue_aborted(lease.request_id, cid)

        initial_enqueued_children = frozenset(prepared.enqueued_children)
        accounted_children = set(prepared.enqueued_children)
        seen_in_commit: Set[str] = set()
        for child_entry in prepared.child_entries:
            if lease.is_stale:
                self.context.record_stale()
                return CommitOutcome(status="stale")
            cid = str(child_entry["child_id"])
            if cid in seen_in_commit:
                if cid not in initial_enqueued_children:
                    self.context.record_enqueue(inserted=False)
                continue
            seen_in_commit.add(cid)
            if (
                max_children_limit > 0
                and cid != lease.request_id
                and cid not in accounted_children
                and len(accounted_children) >= max_children_limit
            ):
                _abort_unstaged_deferred_if_lease_valid()
                raise QueueLimitError(
                    f"Parent task {lease.request_id!r} exceeded "
                    f"max_children_per_task={max_children_limit}"
                )
            try:
                pub_status = self.child_publisher.publish_child(
                    lease,
                    cid,
                    child_entry["payload_json"],
                    priority=int(child_entry.get("priority", 300)),
                    max_retries=cfg.retry.max_retries,
                    enqueued_children=prepared.enqueued_children,
                    use_non_atomic_fallback=use_non_atomic_child_fallback,
                    compensation_mode=False,
                    defer_on_full=can_defer_children,
                    scoped_filter=child_entry.get("scoped_filter") is True,
                )
            except Exception:
                _abort_unstaged_deferred_if_lease_valid()
                raise
            if pub_status == ChildPublishStatus.STALE:
                self.context.record_stale()
                return CommitOutcome(status="stale")
            if pub_status == ChildPublishStatus.DEFERRED:
                deferred_children.append(child_entry)
            if pub_status != ChildPublishStatus.SELF_SKIPPED:
                accounted_children.add(cid)

        if lease.is_stale:
            self.context.record_stale()
            return CommitOutcome(status="stale")

        try:
            committed = self._commit_items(
                [],
                request_id=lease.request_id,
                lease_token=lease.lease_token,
                committed_pipelines=prepared.committed_pipelines,
                lease=lease,
                buckets=buckets,
                result_digest=prepared.result_digest,
                invoke_pre_to_db=False,
            )
        except Exception:
            _abort_unstaged_deferred_if_lease_valid()
            raise
        if lease.is_stale:
            self.context.record_stale()
            return CommitOutcome(status="stale")
        if not committed:
            _abort_unstaged_deferred_if_lease_valid()
            raise RuntimeError("Pipeline commit returned False")

        if prepared.bound_events or deferred_children:
            if lease.is_stale or (
                queue.capabilities.fencing
                and not queue.verify_lease(lease.request_id, lease.lease_token)
            ):
                lease.is_stale = True
                self.context.record_stale()
                return CommitOutcome(status="stale")
            if prepared.bound_events:
                try:
                    self.context.stage_runtime_events(prepared.bound_events)
                except Exception:
                    _abort_unstaged_deferred_if_lease_valid()
                    raise
            if deferred_children:
                deferred_events = []
                for entry in deferred_children:
                    c_id = str(entry["child_id"])
                    binding_fn = getattr(self.context, "task_child_binding", None)
                    parent = get_task_execution_context()
                    binding = binding_fn(self.context.run_id, c_id) if binding_fn and parent else None
                    if parent and binding_fn and callable(getattr(queue, "inspect_task_root", None)):
                        if not binding or binding[0] != parent.dispatch_id or not binding[2]:
                            raise QueueDuplicateError(f"Unverified deferred publication for child {c_id!r}")
                        if binding[1] in ("DEAD", "SUCCEEDED"):
                            continue
                    idem_key, ev_id = deferred_child_identity(self.context.run_id, c_id, binding[2] if binding else "")
                    deferred_events.append(
                        RuntimeEvent(
                            event_id=ev_id,
                            event_type="deferred_child",
                            handler_name=DEFERRED_CHILD_PUBLISH_HANDLER,
                            payload={
                                "parent_request_id": lease.request_id,
                                "child_id": c_id,
                                **({"child_identity": binding[2]} if binding and binding[2] else {}),
                                "payload_json": str(entry["payload_json"]),
                                "priority": int(entry.get("priority", 300)),
                                "max_retries": int(cfg.retry.max_retries),
                            },
                            idempotency_key=idem_key,
                            max_attempts=max(3, int(cfg.retry.max_retries) + 1),
                            run_id=self.context.run_id,
                            request_id=lease.request_id,
                            parser_name=task.parser_name,
                        )
                    )
                try:
                    self.context.stage_deferred_children(deferred_events)
                    if get_task_execution_context() and getattr(self.context, "task_child_binding", None):
                        for pending in deferred_events:
                            self.context.notify_child_enqueued(lease.request_id, pending.payload["child_id"])
                except Exception:
                    _abort_unstaged_deferred_if_lease_valid()
                    raise

        acked = queue.ack(lease.request_id, lease.lease_token)
        if not acked:
            lease.is_stale = True
            self.context.record_stale()
            return CommitOutcome(status="stale")
        wake_fn = getattr(self.context, "wake_event_outbox", None)
        if callable(wake_fn):
            wake_fn()

        for cb in prepared.callbacks:
            cb_name = getattr(cb, "__name__", type(cb).__name__)
            try:
                cb()
                self.context.record_hook_event(
                    request_id=lease.request_id,
                    parser_name=task.parser_name,
                    hook_type="post_commit_callback",
                    status="succeeded",
                    details={"callback": cb_name},
                )
            except Exception as cb_exc:
                redacted_cb = redact_exception(cb_exc)
                log.error(
                    "Post-commit callback %s failed for request_id=%s: %s",
                    cb_name,
                    lease.request_id,
                    redacted_cb,
                )
                self.context.record_hook_event(
                    request_id=lease.request_id,
                    parser_name=task.parser_name,
                    hook_type="post_commit_callback",
                    status="failed",
                    error=redacted_cb,
                    details={"callback": cb_name},
                )
        self.context.record_success()
        self.context.notify_task_finished(lease.request_id, "succeeded", lease_token=lease.lease_token)
        return CommitOutcome(status="acked")
