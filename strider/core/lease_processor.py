"""请求租约加载、失败分类和 NACK。原有交付入口继续可用。"""

import inspect
import threading
import time
import warnings
from contextlib import nullcontext
from typing import Any, Callable, List, Optional, Tuple

from strider.core.delivery import (
    CommitOutcome as CommitOutcome,
    LoadedLeaseTask,
    PreparedLeaseOutput as PreparedLeaseOutput,
    ResponseTracker,
    TaskResultManager as TaskResultManager,
)
from strider.core.delivery_commit import (
    ChildPublishStatus,
    ChildRequestPublisher,
    CommitCoordinator as CommitCoordinator,
    _DETERMINISTIC_CHILD_REJECT_ERRORS as _DETERMINISTIC_CHILD_REJECT_ERRORS,
)
from strider.core.delivery_snapshot import (
    TaskResult as TaskResult,
    compute_children_digest as _compute_children_digest,  # noqa: F401
    compute_result_digest as _compute_result_digest,  # noqa: F401
)
from strider.core.events import (
    DEFERRED_CHILD_PUBLISH_HANDLER as DEFERRED_CHILD_PUBLISH_HANDLER,
    RuntimeEvent,
    bind_runtime_event_with_task_context,
)
from strider.core.exceptions import (
    MigrationError,
    RequestExecutionError,
    RunIdMismatchError,
    TaskResultConflictError,
)
from strider.core.serialization import (
    DeserializationError,
    SerializationError,
    compute_deterministic_compensation_request_id,
    compute_deterministic_child_request_id as compute_deterministic_child_request_id,
    safe_dumps as safe_dumps,
    safe_loads as safe_loads,
    deserialize_request_v2,
    serialize_request_v2,
)
from strider.core.task_dispatch import TaskDispatchDuplicateConflictError
from strider.core.task_identity import (
    compute_scoped_filtered_child_request_id as compute_scoped_filtered_child_request_id,
)
from strider.network.downloader.errors import InvalidRequestError
from strider.network.item import Item
from strider.network.request import Request
from strider.pipelines import DELIVERY_GUARANTEE_NATIVE_IDEMPOTENT, DELIVERY_GUARANTEE_TRANSACTIONAL
from strider.pipelines.delivery import SinkCommitUncertaintyError
from strider.pipelines.delivery_plan import (
    ItemDedupPlan as ItemDedupPlan,
    buckets_from_item_events as _buckets_from_item_events,  # noqa: F401
    normalize_items_into_buckets as _normalize_items_into_buckets,  # noqa: F401
)
from strider.pipelines.receipt import StaleFencingTokenError
from strider.queue.base import (
    Lease,
    QueueBackend as QueueBackend,
    QueueCapabilityError as QueueCapabilityError,
    QueueDuplicateError as QueueDuplicateError,
    QueueFullError as QueueFullError,
    QueueLimitError as QueueLimitError,
    QueueResetConflictError,
    QueueState,
    UncertaintyRecord,
)
from strider.utils.log import log
from strider.utils.redact import redact_exception


_NON_RETRYABLE_ERRORS = (
    InvalidRequestError,
    SerializationError,
    DeserializationError,
    TaskResultConflictError,
    TaskDispatchDuplicateConflictError,
    RunIdMismatchError,
    MigrationError,
    QueueResetConflictError,
)


def _invoke_error_hook(
    parser: Any, hook_name: str, request: Request, response: Any, exc: Exception
):
    hook = getattr(parser, hook_name, None)
    if not callable(hook):
        return None
    try:
        sig = inspect.signature(hook)
        params = [
            p
            for p in sig.parameters.values()
            if p.kind in (p.POSITIONAL_ONLY, p.POSITIONAL_OR_KEYWORD)
        ]
        has_varargs = any(p.kind == p.VAR_POSITIONAL for p in sig.parameters.values())
        if not has_varargs and len(params) == 2:
            return hook(request, response)
    except (TypeError, ValueError):
        pass
    return hook(request, response, exc)


def _materialize_hook_results(raw: Any) -> List[Any]:
    if raw is None:
        return []
    if isinstance(raw, (Request, Item, RuntimeEvent)) or callable(raw):
        return [raw]
    return list(raw)


def _nack_request(
    context: Any, lease: Lease, error: str, *, force_dead: bool, delay_seconds: float = 0.0,
    before_notify: Optional[Callable[[], None]] = None, foreign_run: bool = False,
) -> bool:
    """Return True only for confirmed DEAD. A missing reply is not a rejection."""
    context.record_pending_nack(lease.request_id, lease.lease_token)
    try:
        code = context.queue.nack(
            lease.request_id, lease.lease_token, delay_seconds=delay_seconds,
            error=error, force_dead=force_dead,
        )
    except Exception as exc:
        log.warning("NACK response unknown for %s: %s", lease.request_id, redact_exception(exc))
        code = None
    if type(code) is int and code == 0:
        context.confirm_nack(lease.request_id, lease.lease_token)
        context.record_stale()
        return False
    if type(code) is not int or code not in (1, 2):
        try:
            receipt = context.get_queue_delivery_receipt(lease.request_id)
        except Exception as exc:
            log.warning("Cannot reconcile NACK for %s: %s", lease.request_id, redact_exception(exc))
            receipt = None
        if not (receipt and receipt.tree_pending and receipt.state == QueueState.DEAD
                and receipt.lease_token == lease.lease_token and receipt.generation == lease.generation):
            return False
        code = 2
    context.record_failure()
    if code == 2 and before_notify:
        before_notify()
    context.confirm_nack(lease.request_id, lease.lease_token)
    if code == 2:
        # Keep the rejection diagnostic here. Only the payload owner can
        # charge this delivery to its run or settle its request tree.
        if foreign_run:
            return True
        context.notify_task_finished(
            lease.request_id, "dead", error, lease_token=lease.lease_token, generation=lease.generation
        )
        return True
    return False


class LeaseRequestLoader:
    """Deserializes Request V2 payloads, enforces strict_run_id, and resolves parser_name."""

    def __init__(self, worker_id: str, context: Any):
        self.worker_id = worker_id
        self.context = context

    def load(self, lease: Lease) -> Optional[LoadedLeaseTask]:
        cfg = self.context.config
        registry = self.context.parser_registry

        try:
            request = deserialize_request_v2(
                lease.payload,
                parser_registry=registry,
                field_encryptor=self.context.field_encryptor,
            )
        except (DeserializationError, ValueError, TypeError) as exc:
            redacted_err = redact_exception(exc)
            log.error("Invalid Request V2 payload %s: %s", lease.request_id, redacted_err)
            _nack_request(self.context, lease, redacted_err, force_dead=True)
            return None

        # Enforce strict Run ownership on every claimed task so different Runs never
        # consume each other's tasks or misattribute children/receipts/stats.
        if cfg.strict_run_id:
            payload_run_id = getattr(request, "run_id", None)
            if payload_run_id != self.context.run_id:
                err_msg = (
                    f"RunIdMismatchError: task request_id={lease.request_id} belongs to "
                    f"run_id={payload_run_id!r}, rejected by run_id={self.context.run_id!r}"
                )
                log.error("Worker %s %s", self.worker_id, err_msg)
                _nack_request(self.context, lease, err_msg, force_dead=True,
                              foreign_run=bool(payload_run_id))
                return None

        parser_name = request.parser_name
        if not parser_name:
            names = registry.names()
            if len(names) == 1:
                parser_name = names[0]
                request.parser_name = parser_name
            else:
                _nack_request(self.context, lease, "Missing parser_name", force_dead=True)
                return None

        return LoadedLeaseTask(lease=lease, request=request, parser_name=parser_name)


class LeaseFailureHandler:
    """Handles stale fencing, sink commit uncertainty, error hooks, NACK, and dead letters."""

    def __init__(
        self,
        *,
        worker_id: str,
        context: Any,
        stop_event: threading.Event,
        child_publisher: ChildRequestPublisher,
        get_parser_fn: Callable[[str], Tuple[Any, Optional[threading.Lock]]],
        commit_items_fn: Callable[..., bool],
    ):
        self.worker_id = worker_id
        self.context = context
        self._stop_event = stop_event
        self.child_publisher = child_publisher
        self._get_parser = get_parser_fn
        self._commit_items = commit_items_fn

    def handle_stale_fencing(
        self, lease: Lease, stale_exc: StaleFencingTokenError
    ) -> None:
        lease.is_stale = True
        log.warning(
            "Worker %s aborted stale sink write request_id=%s: %s",
            self.worker_id,
            lease.request_id,
            redact_exception(stale_exc),
        )
        self.context.record_stale()

    def handle_uncertainty(
        self, task: LoadedLeaseTask, u_exc: SinkCommitUncertaintyError
    ) -> None:
        cfg = self.context.config
        queue = self.context.queue
        lease = task.lease
        u_res = u_exc.result
        redacted_u = redact_exception(u_exc)
        if lease.is_stale:
            self.context.record_stale()
            return
        self.context.record_hook_event(
            request_id=lease.request_id,
            parser_name=task.parser_name,
            hook_type="sink_commit_uncertainty",
            status="uncertain",
            error=redacted_u,
            details={
                "pipeline_id": u_res.pipeline_id,
                "progress_key": u_res.progress_key,
                "delivery_guarantee": u_res.delivery_guarantee,
                "in_flight_timeout": u_res.in_flight_timeout,
                "table": u_res.table,
                "chunk_digest": u_res.chunk_digest,
            },
        )
        if u_res.delivery_guarantee in (
            DELIVERY_GUARANTEE_TRANSACTIONAL,
            DELIVERY_GUARANTEE_NATIVE_IDEMPOTENT,
        ):
            log.warning(
                "Worker %s NACKing idempotent sink uncertainty request_id=%s pipeline=%s guarantee=%s: %s",
                self.worker_id,
                lease.request_id,
                u_res.pipeline_id,
                u_res.delivery_guarantee,
                redacted_u,
            )
            _nack_request(
                self.context, lease, redacted_u, force_dead=False,
                delay_seconds=cfg.retry.retry_delay_seconds,
            )
            return

        log.error(
            "Worker %s parking non-idempotent sink uncertainty request_id=%s pipeline=%s (auto-retry paused): %s",
            self.worker_id,
            lease.request_id,
            u_res.pipeline_id,
            redacted_u,
        )
        u_record = UncertaintyRecord(
            run_id=self.context.run_id,
            request_id=lease.request_id,
            pipeline_id=u_res.pipeline_id,
            progress_key=u_res.progress_key,
            table=u_res.table,
            chunk_digest=u_res.chunk_digest,
            reason=redacted_u,
            delivery_guarantee=u_res.delivery_guarantee,
            in_flight_timeout=u_res.in_flight_timeout,
            created_at=time.time(),
        )
        parked = False
        park_error: Optional[Exception] = None
        park_attempts = 1 + max(0, int(cfg.pipeline.progress_persist_retries))
        park_backoff = max(
            0.0, float(cfg.pipeline.progress_persist_backoff_seconds)
        )
        for p_idx in range(park_attempts):
            if lease.is_stale:
                break
            try:
                parked = queue.record_uncertainty(
                    lease.request_id, lease.lease_token, u_record
                )
                park_error = None
                break
            except Exception as park_exc:
                park_error = park_exc
                if p_idx + 1 < park_attempts and not lease.is_stale:
                    delay = min(0.5, park_backoff * (3 ** p_idx))
                    if delay > 0:
                        self._stop_event.wait(timeout=delay)
        if parked:
            self.context.record_uncertain(request_id=lease.request_id, generation=lease.generation)
            self.context.notify_task_finished(
                lease.request_id,
                "uncertain",
                f"sink_commit_uncertainty: {redacted_u}",
                lease_token=lease.lease_token,
            )
        elif park_error is not None:
            log.error(
                "Worker %s FAILED persisting uncertainty record after %s attempts "
                "request_id=%s record=%s error=%s",
                self.worker_id,
                park_attempts,
                lease.request_id,
                u_record.to_dict(),
                redact_exception(park_error),
            )
            self.context.record_uncertain(request_id=lease.request_id, generation=lease.generation)
        else:
            self.context.record_stale()

    def handle_exception(
        self,
        task: LoadedLeaseTask,
        exc: Exception,
        *,
        task_ctx: Any,
        response_tracker: ResponseTracker,
    ) -> None:
        cfg = self.context.config
        lease = task.lease
        request = task.request
        parser_name = task.parser_name

        # D15: Unwrap structured RequestExecutionError to attribute sync sub-request
        # failures to the exact failing child Request, Parser, Response, and cause.
        if isinstance(exc, RequestExecutionError):
            failed_request = exc.request if exc.request is not None else request
            failed_parser_name = exc.parser_name or parser_name
            response = (
                exc.response if exc.response is not None else response_tracker.response
            )
            response_tracker.response = response
            response_tracker.downloader = exc.downloader
            root_cause: Exception = exc.cause
            fail_stage = exc.stage
            fail_sync_depth = exc.sync_depth
        else:
            failed_request = request
            failed_parser_name = parser_name
            response = getattr(exc, "_strider_response", response_tracker.response)
            response_tracker.response = response
            response_tracker.downloader = getattr(exc, "_strider_downloader", None)
            root_cause = exc
            fail_stage = "runtime"
            fail_sync_depth = 0
        redacted_exc = redact_exception(root_cause)
        if lease.is_stale:
            log.warning(
                "Worker %s suppressed error handling for stale lease request_id=%s: %s",
                self.worker_id,
                lease.request_id,
                redacted_exc,
            )
            self.context.record_stale()
            return

        log.error(
            "Worker %s failed request_id=%s parser=%s stage=%s sync_depth=%s attempt=%s: %s",
            self.worker_id,
            lease.request_id,
            failed_parser_name,
            fail_stage,
            fail_sync_depth,
            lease.attempt,
            redacted_exc,
        )

        parser_obj, lock_ctx, abandoned = self._run_exception_request_hook(
            task=task,
            failed_request=failed_request,
            failed_parser_name=failed_parser_name,
            response=response,
            root_cause=root_cause,
            redacted_exc=redacted_exc,
            fail_stage=fail_stage,
            fail_sync_depth=fail_sync_depth,
            task_ctx=task_ctx,
        )

        force_dead = (
            abandoned
            or fail_stage == "sync_depth"
            or isinstance(exc, _NON_RETRYABLE_ERRORS)
            or isinstance(root_cause, _NON_RETRYABLE_ERRORS)
        )
        if lease.is_stale:
            self.context.record_stale()
            return

        def stage_failure_intent() -> None:
            self._run_failed_request_hook(
                task=task,
                parser_obj=parser_obj,
                lock_ctx=lock_ctx,
                failed_request=failed_request,
                failed_parser_name=failed_parser_name,
                response=response,
                root_cause=root_cause,
                redacted_exc=redacted_exc,
                fail_stage=fail_stage,
                fail_sync_depth=fail_sync_depth,
                task_ctx=task_ctx,
            )

        # An explicit TaskStateEvent from failed_request must be staged before
        # the tree can apply its default source decision.
        _nack_request(
            self.context, lease, redacted_exc, force_dead=force_dead,
            delay_seconds=cfg.retry.retry_delay_seconds,
            before_notify=stage_failure_intent if parser_obj is not None else None,
        )

    def _run_exception_request_hook(
        self,
        *,
        task: LoadedLeaseTask,
        failed_request: Request,
        failed_parser_name: str,
        response: Any,
        root_cause: Exception,
        redacted_exc: str,
        fail_stage: str,
        fail_sync_depth: int,
        task_ctx: Any,
    ) -> Tuple[Any, Any, bool]:
        cfg = self.context.config
        queue = self.context.queue
        lease = task.lease
        request = task.request
        parser_name = task.parser_name

        parser_obj = None
        lock_ctx: Any = nullcontext()
        abandoned = bool(
            getattr(request, "is_abandoned", False)
            or getattr(failed_request, "is_abandoned", False)
        )
        try:
            parser_obj, parser_lock = self._get_parser(failed_parser_name)
            lock_ctx = parser_lock if parser_lock is not None else nullcontext()
            with lock_ctx:
                exc_results = _materialize_hook_results(
                    _invoke_error_hook(
                        parser_obj,
                        "exception_request",
                        failed_request,
                        response,
                        root_cause,
                    )
                )
            comp_idx = 0
            exc_events: List[RuntimeEvent] = []
            now_ts = time.time()
            for res in exc_results:
                if isinstance(res, Request):
                    if getattr(res, "is_abandoned", False):
                        abandoned = True
                        continue
                    if res is not failed_request and res is not request:
                        if lease.is_stale or (
                            queue.capabilities.fencing
                            and not queue.verify_lease(
                                lease.request_id, lease.lease_token
                            )
                        ):
                            lease.is_stale = True
                            break
                        res.parser_name = res.parser_name or failed_parser_name
                        explicit_comp_id = getattr(res, "request_id", None)
                        if not explicit_comp_id or explicit_comp_id == lease.request_id:
                            comp_id = compute_deterministic_compensation_request_id(
                                self.context.run_id,
                                lease.request_id,
                                lease.attempt,
                                res,
                                comp_idx,
                            )
                            res.request_id = comp_id
                        else:
                            comp_id = str(explicit_comp_id)
                        comp_idx += 1
                        comp_payload = serialize_request_v2(
                            res,
                            request_id=comp_id,
                            run_id=self.context.run_id,
                            field_encryptor=self.context.field_encryptor,
                        )
                        comp_priority = queue._validate_priority(
                            getattr(res, "priority", 300)
                        )
                        pub_status = self.child_publisher.publish_child(
                            lease,
                            comp_id,
                            comp_payload,
                            priority=comp_priority,
                            max_retries=cfg.retry.max_retries,
                            compensation_mode=True,
                        )
                        if pub_status == ChildPublishStatus.STALE:
                            break
                elif isinstance(res, RuntimeEvent):
                    exc_events.append(
                        bind_runtime_event_with_task_context(
                            res,
                            run_id=self.context.run_id,
                            request_id=lease.request_id,
                            parser_name=failed_parser_name,
                            scope=f"exception_request:attempt:{lease.attempt}",
                            logical_index=len(exc_events),
                            task_ctx=task_ctx,
                            now=now_ts,
                        )
                    )
                elif callable(res):
                    if not cfg.allow_non_durable_callbacks:
                        raise MigrationError(
                            f"{failed_parser_name}.exception_request yielded a non-durable "
                            "callable. Yield a CompensationEvent / NotificationEvent / TaskStateEvent "
                            "instead, or pass allow_non_durable_callbacks=True temporarily during migration."
                        )
                    warnings.warn(
                        f"{failed_parser_name}.exception_request yielded a non-durable callable "
                        "under allow_non_durable_callbacks=True (best-effort only; planned for removal in 1.0.0).",
                        DeprecationWarning,
                        stacklevel=2,
                    )
                    res()
            if exc_events and not lease.is_stale:
                self.context.stage_runtime_events(exc_events)
            self.context.record_hook_event(
                request_id=lease.request_id,
                parser_name=failed_parser_name,
                hook_type="exception_request",
                status="succeeded",
                error=redacted_exc,
                details={
                    "abandoned": abandoned,
                    "yielded": len(exc_results),
                    "staged_events": len(exc_events),
                    "parent_parser_name": parser_name,
                    "stage": fail_stage,
                    "sync_depth": fail_sync_depth,
                },
            )
        except Exception as hook_exc:
            redacted_hook = redact_exception(hook_exc)
            log.warning("exception_request hook error: %s", redacted_hook)
            self.context.record_hook_event(
                request_id=lease.request_id,
                parser_name=failed_parser_name,
                hook_type="exception_request",
                status="failed",
                error=redacted_hook,
                details={
                    "parent_parser_name": parser_name,
                    "stage": fail_stage,
                    "sync_depth": fail_sync_depth,
                },
            )
        return parser_obj, lock_ctx, abandoned

    def _run_failed_request_hook(
        self,
        *,
        task: LoadedLeaseTask,
        parser_obj: Any,
        lock_ctx: Any,
        failed_request: Request,
        failed_parser_name: str,
        response: Any,
        root_cause: Exception,
        redacted_exc: str,
        fail_stage: str,
        fail_sync_depth: int,
        task_ctx: Any,
    ) -> None:
        cfg = self.context.config
        lease = task.lease
        parser_name = task.parser_name
        try:
            with lock_ctx:
                failed_results = _materialize_hook_results(
                    _invoke_error_hook(
                        parser_obj,
                        "failed_request",
                        failed_request,
                        response,
                        root_cause,
                    )
                )
            fallback_items: List[Item] = []
            fallback_cbs: List[Callable] = []
            fallback_events: List[RuntimeEvent] = []
            now_fb_ts = time.time()
            for res in failed_results:
                if isinstance(res, Item):
                    fallback_items.append(res)
                elif isinstance(res, RuntimeEvent):
                    fallback_events.append(
                        bind_runtime_event_with_task_context(
                            res,
                            run_id=self.context.run_id,
                            request_id=lease.request_id,
                            parser_name=failed_parser_name,
                            scope="failed_request",
                            logical_index=len(fallback_events),
                            task_ctx=task_ctx,
                            now=now_fb_ts,
                        )
                    )
                elif callable(res):
                    if not cfg.allow_non_durable_callbacks:
                        raise MigrationError(
                            f"{failed_parser_name}.failed_request yielded a non-durable "
                            "callable. Yield a CompensationEvent / NotificationEvent / TaskStateEvent "
                            "instead, or pass allow_non_durable_callbacks=True temporarily during migration."
                        )
                    warnings.warn(
                        f"{failed_parser_name}.failed_request yielded a non-durable callable "
                        "under allow_non_durable_callbacks=True (best-effort only; planned for removal in 1.0.0).",
                        DeprecationWarning,
                        stacklevel=2,
                    )
                    fallback_cbs.append(res)
            if fallback_items:
                fb_ok = self._commit_items(
                    fallback_items,
                    request_id=f"{lease.request_id}:failed_hook",
                    lease_token="",
                    committed_pipelines=set(),
                    lease=None,
                )
                if not fb_ok:
                    raise RuntimeError(
                        f"failed_request fallback item commit returned False for request_id={lease.request_id}"
                    )
            if fallback_events:
                self.context.stage_runtime_events(fallback_events)
            for cb in fallback_cbs:
                cb()
            self.context.record_hook_event(
                request_id=lease.request_id,
                parser_name=failed_parser_name,
                hook_type="failed_request",
                status="succeeded",
                error=redacted_exc,
                details={
                    "fallback_items": len(fallback_items),
                    "fallback_callbacks": len(fallback_cbs),
                    "fallback_events": len(fallback_events),
                    "parent_parser_name": parser_name,
                    "stage": fail_stage,
                    "sync_depth": fail_sync_depth,
                },
            )
        except Exception as fhook_exc:
            redacted_fhook = redact_exception(fhook_exc)
            log.warning("failed_request hook error: %s", redacted_fhook)
            self.context.record_hook_event(
                request_id=lease.request_id,
                parser_name=failed_parser_name,
                hook_type="failed_request",
                status="failed",
                error=redacted_fhook,
                details={
                    "parent_parser_name": parser_name,
                    "stage": fail_stage,
                    "sync_depth": fail_sync_depth,
                },
            )
