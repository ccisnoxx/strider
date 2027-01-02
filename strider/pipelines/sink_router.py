"""Sink 路由和执行调度。保留原导入，分段、进度和提交规则由交付模块维护。"""

import hashlib
import threading
import time
import warnings
from weakref import WeakValueDictionary
from collections import Counter, OrderedDict, deque
from copy import deepcopy
from contextlib import contextmanager, nullcontext
from concurrent.futures import (
    Future,
    InvalidStateError as FutureInvalidStateError,
    TimeoutError as FutureTimeoutError,
)
from typing import Any, Callable, Dict, Iterator, List, Mapping, NamedTuple, Optional, Sequence, Set, Tuple

from strider.core.delivery_snapshot import (
    _canonical_payload_digest as _canonical_payload_digest,
    compute_children_digest as compute_children_digest,
    compute_result_digest as compute_result_digest,
)
from strider.core.exceptions import MigrationError
from strider.core.schema_limits import (
    MAX_PIPELINE_ID_LENGTH as MAX_PIPELINE_ID_LENGTH,
    validate_bounded_identifier as validate_bounded_identifier,
)
from strider.network.item import Item, UpdateItem as UpdateItem
from strider.pipelines import BasePipeline, DELIVERY_GUARANTEE_AT_LEAST_ONCE, resolve_delivery_guarantee
from strider.pipelines.delivery import (
    SinkCircuitOpenError,
    SinkCommitResult,
    SinkCommitStatus,
    SinkCommitUncertaintyError,
    SinkInFlightTimeoutError,
    SinkTimeoutError,
    _invoke_pipeline_chunk,
    _ReceiptBindings,
    _check_native_replay,
    _check_operation,
    _versioned_bucket,
    execute_buckets_for_pipelines as execute_buckets_for_pipelines,
    execute_pipelines_for_items as execute_pipelines_for_items,
    register_fingerprints,
)
from strider.pipelines.delivery_plan import (
    ItemDedupPlan as ItemDedupPlan,
    SeedTargetUnavailable,
    _PendingRow as _PendingRow,
    buckets_from_item_events as buckets_from_item_events,
    normalize_items_into_buckets as normalize_items_into_buckets,
    prepare_delivery,
)
from strider.pipelines.identity import (
    LegacyNativeKeyError,
    _route_label as _route_label,
    compute_chunk_digest as compute_chunk_digest,
    compute_pipeline_config_version,
    compute_scoped_item_dedup_key as compute_scoped_item_dedup_key,
    default_item_key as default_item_key,
    has_explicit_pipeline_id,
    item_operation_key as item_operation_key,
    native_idempotency_key as native_idempotency_key,
    resolve_pipeline_id,
)
from strider.pipelines.progress import (
    _DeliveryOrder,
    _persist_pipeline_progress_with_retry,
    chunk_rows as chunk_rows,
)
from strider.pipelines.receipt import (
    IdempotentPipelineWrapper,
    ReceiptWriteUnconfirmed,
    SinkReceiptStore,
    StaleFencingTokenError,
    TransactionalPipeline,
    sink_execution_context,
)
from strider.queue.base import Lease, QueueBackend, UncertaintyRecord as UncertaintyRecord
from strider.utils.item_serialization import dumps_item_payload as dumps_item_payload
from strider.utils.log import log
from strider.utils.redact import redact_exception, redact_text
from strider.utils.tail_thread import thread_launched


__all__ = [
    "SinkTimeoutError",
    "SinkCircuitOpenError",
    "SinkCommitStatus",
    "SinkCommitResult",
    "SinkCommitUncertaintyError",
    "SinkInFlightTimeoutError",
    "UncertaintyRecord",
    "has_explicit_pipeline_id",
    "resolve_pipeline_id",
    "compute_pipeline_config_version",
    "chunk_rows",
    "compute_chunk_digest",
    "compute_result_digest",
    "normalize_items_into_buckets",
    "buckets_from_item_events",
    "execute_buckets_for_pipelines",
    "execute_pipelines_for_items",
    "_SinkCircuitBreaker",
    "_PerSinkWorker",
    "_SinkRouter",
    "_SinkDispatcher",
]


class _SinkCircuitBreaker:
    """Per-sink closed/open/half-open circuit breaker isolating failing downstream sinks."""

    def __init__(
        self,
        sink_id: str,
        *,
        failure_threshold: int = 5,
        recovery_seconds: float = 30.0,
        clock: Callable[[], float] = time.monotonic,
    ):
        self.sink_id = sink_id
        self._failure_threshold = max(0, int(failure_threshold))
        self._recovery_seconds = max(0.05, float(recovery_seconds))
        self._clock = clock
        self._lock = threading.Lock()
        self._state = "closed"  # "closed" | "open" | "half_open"
        self._consecutive_failures = 0
        self._opened_at: float = 0.0
        self._half_open_in_flight = False
        self._total_succeeded = 0
        self._total_failed = 0
        self._last_error: Optional[str] = None

    def allow_request(self) -> Tuple[bool, Optional[str], bool]:
        """Return (allowed, error_reason, is_half_open_probe)."""
        if self._failure_threshold <= 0:
            return True, None, False
        now = self._clock()
        with self._lock:
            if self._state == "closed":
                return True, None, False
            if self._state == "open":
                if (now - self._opened_at) >= self._recovery_seconds:
                    self._state = "half_open"
                    self._half_open_in_flight = True
                    return True, None, True
                retry_after = max(0.0, self._recovery_seconds - (now - self._opened_at))
                return (
                    False,
                    f"Sink {self.sink_id} circuit breaker OPEN (retry_after={retry_after:.2f}s, last_error={self._last_error})",
                    False,
                )
            # half_open: allow only one probe at a time
            if not self._half_open_in_flight:
                self._half_open_in_flight = True
                return True, None, True
            return (
                False,
                f"Sink {self.sink_id} circuit breaker HALF_OPEN probe already in flight",
                False,
            )

    def release_probe(self) -> None:
        """Release half-open probe slot without tripping breaker (e.g. stale lease / shutdown)."""
        with self._lock:
            if self._state == "half_open":
                self._half_open_in_flight = False

    def record_success(self) -> None:
        with self._lock:
            self._state = "closed"
            self._consecutive_failures = 0
            self._half_open_in_flight = False
            self._total_succeeded += 1
            self._last_error = None

    def record_failure(self, error: str = "") -> None:
        cleaned = redact_text(error, max_len=256) if error else None
        now = self._clock()
        with self._lock:
            self._consecutive_failures += 1
            self._total_failed += 1
            if cleaned:
                self._last_error = cleaned
            if self._failure_threshold <= 0:
                if self._state == "half_open":
                    self._half_open_in_flight = False
                return
            if self._state == "half_open":
                self._state = "open"
                self._opened_at = now
                self._half_open_in_flight = False
                return
            if self._consecutive_failures >= self._failure_threshold:
                self._state = "open"
                self._opened_at = now

    def snapshot(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "sink_id": self.sink_id,
                "state": self._state,
                "consecutive_failures": self._consecutive_failures,
                "total_succeeded": self._total_succeeded,
                "total_failed": self._total_failed,
                "last_error": self._last_error,
            }


class _PerSinkWorker:
    """
    Dedicated single-threaded executor for ONE Sink worker slot.

    Guarantees:
    - All `save_items`, `update_items`, `write_with_idempotency_keys`, and `close` calls
      execute on one dedicated thread (preserving single-threaded DB connection affinity).
    - Bounded queue + cooperative deadline/cancel propagation + queued vs in-flight timeout
      separation + circuit breaker + bounded progress persistence retries.
    - Supports FIFO retirement of evicted legacy pipelines on the same worker thread.
    - Signals `on_exit` once the worker thread has truly exited so Queue.close() is never
      invoked underneath a live sink thread.
    """

    def __init__(
        self,
        pipeline: BasePipeline,
        *,
        sink_id: str,
        thread_name: str,
        delivery_guarantee: str = DELIVERY_GUARANTEE_AT_LEAST_ONCE,
        owns_pipeline: bool = True,
        maxsize: int = 256,
        timeout_seconds: float = 30.0,
        failure_threshold: int = 5,
        recovery_seconds: float = 30.0,
        retry_attempts: int = 0,
        retry_backoff_seconds: float = 0.2,
        progress_persist_retries: int = 2,
        progress_persist_backoff_seconds: float = 0.05,
        on_exit: Optional[Callable[["_PerSinkWorker"], None]] = None,
    ):
        self.pipeline = pipeline
        self.sink_id = sink_id
        self.delivery_guarantee = delivery_guarantee
        self._thread_name = thread_name
        self._owns_pipeline = owns_pipeline
        self._maxsize = max(1, int(maxsize))
        self._timeout_seconds = max(0.05, float(timeout_seconds))
        self._retry_attempts = max(0, int(retry_attempts))
        self._retry_backoff_seconds = max(0.0, float(retry_backoff_seconds))
        self._progress_persist_retries = max(0, int(progress_persist_retries))
        self._progress_persist_backoff_seconds = max(
            0.0, float(progress_persist_backoff_seconds)
        )
        self._on_exit = on_exit
        self._breaker = _SinkCircuitBreaker(
            sink_id,
            failure_threshold=failure_threshold,
            recovery_seconds=recovery_seconds,
        )
        self._cond = threading.Condition()
        self._pending: deque = deque()
        self._thread: Optional[threading.Thread] = None
        self._closed = False
        self._draining = False
        self._output_refs = 0
        self._exited = threading.Event()
        self._active_pipeline_closed = False
        self._overrides: Dict[int, BasePipeline] = {}
        self.close_failed = False

    def _ensure_started_locked(self) -> None:
        if self._closed:
            raise RuntimeError(f"SinkWorker {self.sink_id} is closed")
        if self._thread is None:
            self._thread = threading.Thread(
                target=self._run,
                name=self._thread_name,
                daemon=False,
            )
            try:
                self._thread.start()
            except BaseException:
                if not thread_launched(self._thread):
                    self._thread = None
                raise

    def _close_single_pipeline(self, pipe: Optional[BasePipeline]) -> None:
        if pipe is None:
            return
        try:
            inner = _physical_pipeline(pipe)
            # 淘汰与退出都要等已经进入的事务能力探测结束。
            with inner._binding_lock if isinstance(inner, TransactionalPipeline) else nullcontext():
                pipe.close()
        except Exception as exc:
            self.close_failed = True
            log.warning("Sink %s close failed: %s", self.sink_id, redact_exception(exc))

    def _close_pipeline_once(self) -> None:
        if not self._owns_pipeline:
            return
        with self._cond:
            if self._active_pipeline_closed:
                return
            self._active_pipeline_closed = True
            pipe = self.pipeline
            overrides = list(self._overrides.values())
            self._overrides.clear()
        for other in overrides:
            self._close_single_pipeline(other)
        self._close_single_pipeline(pipe)

    def replace_active_pipeline(
        self, new_pipeline: BasePipeline, *, delivery_guarantee: str
    ) -> None:
        """
        Atomically transfer ownership of the current active pipeline into a FIFO
        close sentinel on this worker thread and install `new_pipeline` as the active
        pipeline. Guarantees every evicted pipeline is closed exactly once without
        relying on GC-reusable `id()` caches.
        """
        with self._cond:
            self._ensure_started_locked()
            old_pipe = self.pipeline
            self.pipeline = new_pipeline
            self.delivery_guarantee = delivery_guarantee
            if old_pipe is not None and old_pipe is not new_pipeline:
                self._pending.append((None, {"_retire_pipeline": old_pipe}))
                self._cond.notify()

    def _own_override(self, pipe: BasePipeline) -> None:
        # 从接收到淘汰或退出，实例始终归执行线程负责，异常退出也走同一清理路径。
        with self._cond:
            if self._closed:
                raise RuntimeError(f"SinkWorker {self.sink_id} is closed")
            self._overrides[id(pipe)] = pipe

    def schedule_retire_override_pipeline(self, old_pipeline: BasePipeline) -> None:
        with self._cond:
            if self._closed:
                return  # 退出清理已经接管全部剩余实例。
            self._ensure_started_locked()
            pipe = self._overrides.pop(id(old_pipeline))
            self._pending.append((None, {"_retire_pipeline": pipe}))
            self._cond.notify()

    def _settle_breaker(self, job: Dict[str, Any], outcome: str, reason: str = "") -> None:
        """Atomically settle circuit-breaker state for a job at most once across caller & worker."""
        lock: threading.Lock = job["settle_lock"]
        with lock:
            if job["settled"]:
                return
            job["settled"] = True
        breaker: _SinkCircuitBreaker = job.get("breaker") or self._breaker
        if outcome == "success":
            breaker.record_success()
        elif outcome == "failure":
            breaker.record_failure(reason)
        elif job.get("is_probe"):
            breaker.release_probe()

    def _run_chunk_job(self, job: Dict[str, Any]) -> SinkCommitResult:
        abandoned: threading.Event = job["abandoned"]
        cancel_event: threading.Event = job["cancel_event"]
        state_lock: threading.Lock = job["state_lock"]
        lease: Optional[Lease] = job["lease"]
        effective_pid: str = job["logical_pipeline_id"]
        effective_guarantee: str = job["delivery_guarantee"]
        pipeline: BasePipeline = job["pipeline"]
        op: str = job["op"]
        table: str = job["table"]
        chunk: List[Dict[str, Any]] = job["chunk"]
        chunk_digest: str = job["chunk_digest"]
        update_keys: Tuple[str, ...] = job["update_keys"]
        request_id: str = job["request_id"]
        lease_token: str = job["lease_token"]
        progress_key: str = job["progress_key"]
        queue: QueueBackend = job["queue"]
        run_id: str = job["run_id"]
        fencing_token: int = job["fencing_token"]
        deadline: float = job["deadline"]

        def _mk_result(
            status: SinkCommitStatus,
            *,
            error: Optional[str] = None,
            in_flight_timeout: bool = False,
        ) -> SinkCommitResult:
            return SinkCommitResult(
                status=status,
                pipeline_id=effective_pid,
                progress_key=progress_key,
                delivery_guarantee=effective_guarantee,
                table=table,
                chunk_digest=chunk_digest,
                error=error,
                in_flight_timeout=in_flight_timeout,
            )

        if abandoned.is_set() or (lease is not None and lease.is_stale):
            self._settle_breaker(job, "release")
            return _mk_result(
                SinkCommitStatus.STALE
                if (lease is not None and lease.is_stale)
                else SinkCommitStatus.FAILED
            )

        attempts_total = 1 + self._retry_attempts
        last_exc: Optional[Exception] = None
        ok = False

        for attempt_idx in range(attempts_total):
            if job["before_write"] is not None:
                job["before_write"]()
            with state_lock:
                if (
                    abandoned.is_set()
                    or cancel_event.is_set()
                    or (lease is not None and lease.is_stale)
                ):
                    self._settle_breaker(job, "release")
                    return _mk_result(
                        SinkCommitStatus.STALE
                        if (lease is not None and lease.is_stale)
                        else SinkCommitStatus.FAILED
                    )
                if time.monotonic() >= deadline:
                    if attempt_idx == 0:
                        msg = f"Sink {effective_pid} timed out while queued before entering writer"
                        self._settle_breaker(job, "failure", msg)
                        raise SinkTimeoutError(msg)
                    break
                job["writing_started"] = True

            try:
                with sink_execution_context(
                    run_id=run_id,
                    request_id=request_id,
                    fencing_token=fencing_token,
                    deadline=deadline,
                    cancel_event=cancel_event,
                    ordered_keys=job["ordered_keys"],
                    seed_item_keys=job["seed_item_keys"],
                    legacy_native_keys=job["legacy_native_keys"],
                    before_write=job["before_write"],
                    target="" if job["single_default_target"] or job["legacy_native_keys"] else effective_pid,
                ) as exec_ctx:
                    ok = _invoke_pipeline_chunk(
                        pipeline,
                        op=op,
                        table=table,
                        chunk=chunk,
                        update_keys=update_keys,
                        execution_context=exec_ctx,
                    )
                last_exc = None
                if ok:
                    break
            except ReceiptWriteUnconfirmed as exc:
                error = redact_exception(exc)
                self._settle_breaker(job, "failure", error)
                return _mk_result(SinkCommitStatus.COMMITTED_BUT_PROGRESS_UNKNOWN, error=error)
            except StaleFencingTokenError:
                self._settle_breaker(job, "release")
                raise
            except Exception as exc:
                last_exc = exc
                ok = False

            if attempt_idx + 1 < attempts_total:
                if (
                    abandoned.is_set()
                    or cancel_event.is_set()
                    or (lease is not None and lease.is_stale)
                ):
                    self._settle_breaker(job, "release")
                    return _mk_result(
                        SinkCommitStatus.STALE
                        if (lease is not None and lease.is_stale)
                        else SinkCommitStatus.FAILED
                    )
                sleep_for = self._retry_backoff_seconds * (2 ** attempt_idx)
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                if sleep_for > 0:
                    abandoned.wait(timeout=min(sleep_for, remaining))

        if abandoned.is_set():
            # Caller already timed out while write was in flight. If the external write
            # actually succeeded and lease is still valid, attempt best-effort progress
            # recording to aid subsequent reconciliation / idempotent replay.
            if ok and lease_token and not (lease is not None and lease.is_stale):
                try:
                    queue.record_pipeline_committed(
                        request_id, progress_key, lease_token=lease_token
                    )
                except Exception:
                    pass
            self._settle_breaker(job, "release")
            return _mk_result(
                SinkCommitStatus.COMMITTED_BUT_PROGRESS_UNKNOWN
                if ok
                else SinkCommitStatus.FAILED,
                error=redact_exception(last_exc) if last_exc is not None else None,
                in_flight_timeout=True,
            )

        if last_exc is not None:
            self._settle_breaker(job, "failure", redact_exception(last_exc))
            raise last_exc

        if not ok:
            reason = f"Sink {effective_pid} returned False for table={table}"
            self._settle_breaker(job, "failure", reason)
            return _mk_result(SinkCommitStatus.FAILED, error=reason)

        self._settle_breaker(job, "success")

        if lease is not None and lease.is_stale:
            return _mk_result(SinkCommitStatus.STALE)

        if lease_token:
            p_status, p_exc = _persist_pipeline_progress_with_retry(
                queue,
                request_id,
                progress_key,
                lease_token=lease_token,
                lease=lease,
                retries=self._progress_persist_retries,
                backoff_seconds=self._progress_persist_backoff_seconds,
                cancel_event=cancel_event,
            )
            if p_status == "stale":
                return _mk_result(SinkCommitStatus.STALE)
            if p_status == "unknown":
                err_msg = (
                    f"Failed to persist pipeline commit progress after retries "
                    f"request_id={request_id} progress_key={progress_key}: "
                    f"{redact_exception(p_exc) if p_exc else 'unknown error'}"
                )
                log.error(err_msg)
                return _mk_result(
                    SinkCommitStatus.COMMITTED_BUT_PROGRESS_UNKNOWN,
                    error=err_msg,
                    in_flight_timeout=False,
                )

        return _mk_result(SinkCommitStatus.COMMITTED_AND_RECORDED)

    def _run(self) -> None:
        try:
            while True:
                with self._cond:
                    while not self._pending and not self._closed:
                        self._cond.wait(timeout=0.5)
                    if not self._pending and self._closed:
                        break
                    future, job = self._pending.popleft()
                    self._cond.notify_all()
                if "_retire_pipeline" in job:
                    self._close_single_pipeline(job["_retire_pipeline"])
                    continue
                if future is None or future.cancelled() or job["abandoned"].is_set():
                    self._settle_breaker(job, "release")
                    continue
                if not future.set_running_or_notify_cancel():
                    self._settle_breaker(job, "release")
                    continue
                try:
                    res = self._run_chunk_job(job)
                    if not future.done():
                        try:
                            future.set_result(res)
                        except FutureInvalidStateError:
                            pass
                except Exception as exc:
                    self._settle_breaker(job, "release")
                    if not future.done():
                        try:
                            future.set_exception(exc)
                        except FutureInvalidStateError:
                            pass
                except BaseException as exc:
                    self._settle_breaker(job, "release")
                    if not future.done():
                        try:
                            future.set_exception(exc)
                        except FutureInvalidStateError:
                            pass
                    return  # 原始异常已通过 future 传给调用方。
        finally:
            with self._cond:
                self._closed = True
                leftovers = list(self._pending)
                self._pending.clear()
                self._cond.notify_all()
            for future, job in leftovers:
                if "_retire_pipeline" in job:
                    self._close_single_pipeline(job["_retire_pipeline"])
                    continue
                self._settle_breaker(job, "release")
                if future is not None and not future.done():
                    try:
                        future.set_exception(
                            RuntimeError(f"SinkWorker {self.sink_id} closed")
                        )
                    except FutureInvalidStateError:
                        pass
            # 未捕获异常时先唤醒所有排队调用者，再等已经保留的输出释放。
            # 这些调用会收到已关闭错误，不能在资源已关闭后继续提交。
            with self._cond:
                self._cond.wait_for(lambda: self._output_refs == 0)
            try:
                self._close_pipeline_once()
                if self._on_exit is not None:
                    try:
                        self._on_exit(self)
                    except Exception as exc:
                        log.warning("Sink %s 退出回调失败: %s", self.sink_id, redact_exception(exc))
            finally:
                self._exited.set()

    def execute_chunk_result(
        self,
        *,
        op: str,
        table: str,
        chunk: List[Dict[str, Any]],
        update_keys: Tuple[str, ...],
        request_id: str,
        lease_token: str,
        progress_key: str,
        queue: QueueBackend,
        lease: Optional[Lease] = None,
        run_id: str = "",
        fencing_token: int = 0,
        stop_event: Optional[threading.Event] = None,
        timeout_seconds: Optional[float] = None,
        chunk_digest: str = "",
        ordered_keys: Tuple[str, ...] = (),
        seed_item_keys: Tuple[str, ...] = (),
        single_default_target: bool = False,
        legacy_native_keys: bool = False,
        before_write: Optional[Callable[[], None]] = None,
        logical_pipeline_id: Optional[str] = None,
        pipeline_override: Optional[BasePipeline] = None,
        delivery_guarantee_override: Optional[str] = None,
        breaker_override: Optional[_SinkCircuitBreaker] = None,
    ) -> SinkCommitResult:
        if threading.current_thread() is self._thread:
            raise RuntimeError(f"Recursive submission to SinkWorker {self.sink_id}")
        breaker = breaker_override or self._breaker
        allowed, reason, is_probe = breaker.allow_request()
        if not allowed:
            raise SinkCircuitOpenError(
                reason or f"Sink {logical_pipeline_id or self.sink_id} circuit open"
            )

        effective_timeout = (
            max(0.05, float(timeout_seconds))
            if timeout_seconds is not None
            else self._timeout_seconds
        )
        effective_pid = logical_pipeline_id or self.sink_id
        effective_guarantee = delivery_guarantee_override or self.delivery_guarantee
        effective_pipeline = (
            pipeline_override if pipeline_override is not None else self.pipeline
        )
        deadline = time.monotonic() + effective_timeout
        abandoned = threading.Event()
        cancel_event = threading.Event()
        state_lock = threading.Lock()
        future: Future = Future()
        job = {
            "op": op,
            "table": table,
            "chunk": chunk,
            "chunk_digest": chunk_digest,
            "ordered_keys": ordered_keys,
            "seed_item_keys": seed_item_keys,
            "single_default_target": single_default_target,
            "before_write": before_write,
            "legacy_native_keys": legacy_native_keys,
            "update_keys": update_keys,
            "request_id": request_id,
            "lease_token": lease_token,
            "progress_key": progress_key,
            "queue": queue,
            "lease": lease,
            "run_id": run_id,
            "fencing_token": fencing_token,
            "deadline": deadline,
            "abandoned": abandoned,
            "cancel_event": cancel_event,
            "state_lock": state_lock,
            "writing_started": False,
            "is_probe": is_probe,
            "breaker": breaker,
            "settle_lock": threading.Lock(),
            "settled": False,
            "logical_pipeline_id": effective_pid,
            "delivery_guarantee": effective_guarantee,
            "pipeline": effective_pipeline,
        }

        enqueued = False
        try:
            with self._cond:
                self._ensure_started_locked()
                while sum(1 for f, _ in self._pending if f is not None) >= self._maxsize:
                    if self._closed:
                        raise RuntimeError(
                            f"SinkWorker {self.sink_id} closed while submitting chunk"
                        )
                    if stop_event is not None and stop_event.is_set():
                        raise RuntimeError("Sink commit interrupted by shutdown")
                    if lease is not None and lease.is_stale:
                        return SinkCommitResult(
                            status=SinkCommitStatus.STALE,
                            pipeline_id=effective_pid,
                            progress_key=progress_key,
                            delivery_guarantee=effective_guarantee,
                            table=table,
                            chunk_digest=chunk_digest,
                        )
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        self._settle_breaker(
                            job,
                            "failure",
                            f"Sink {self.sink_id} queue saturated for {effective_timeout:.2f}s",
                        )
                        raise SinkTimeoutError(
                            f"Sink {self.sink_id} queue saturated past deadline ({effective_timeout:.2f}s)"
                        )
                    self._cond.wait(timeout=min(0.05, remaining))
                if self._closed:
                    raise RuntimeError(
                        f"SinkWorker {self.sink_id} closed while submitting chunk"
                    )
                if stop_event is not None and stop_event.is_set():
                    raise RuntimeError("Sink commit interrupted by shutdown")
                if lease is not None and lease.is_stale:
                    return SinkCommitResult(
                        status=SinkCommitStatus.STALE,
                        pipeline_id=effective_pid,
                        progress_key=progress_key,
                        delivery_guarantee=effective_guarantee,
                        table=table,
                        chunk_digest=chunk_digest,
                    )
                self._pending.append((future, job))
                enqueued = True
                self._cond.notify()

            while True:
                if future.done():
                    return future.result()
                if stop_event is not None and stop_event.is_set():
                    with state_lock:
                        cancel_event.set()
                        abandoned.set()
                        in_flight = bool(job["writing_started"])
                    future.cancel()
                    self._settle_breaker(job, "release")
                    if in_flight:
                        return SinkCommitResult(
                            status=SinkCommitStatus.COMMITTED_BUT_PROGRESS_UNKNOWN,
                            pipeline_id=effective_pid,
                            progress_key=progress_key,
                            delivery_guarantee=effective_guarantee,
                            table=table,
                            chunk_digest=chunk_digest,
                            error=(
                                f"Sink {effective_pid} interrupted by shutdown while write was in flight "
                                "(external write may still commit)"
                            ),
                            in_flight_timeout=True,
                        )
                    raise RuntimeError("Sink commit interrupted by shutdown")
                if lease is not None and lease.is_stale:
                    with state_lock:
                        cancel_event.set()
                        abandoned.set()
                    future.cancel()
                    self._settle_breaker(job, "release")
                    return SinkCommitResult(
                        status=SinkCommitStatus.STALE,
                        pipeline_id=effective_pid,
                        progress_key=progress_key,
                        delivery_guarantee=effective_guarantee,
                        table=table,
                        chunk_digest=chunk_digest,
                    )
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    with state_lock:
                        cancel_event.set()
                        abandoned.set()
                        in_flight = bool(job["writing_started"])
                    future.cancel()
                    self._settle_breaker(
                        job,
                        "failure",
                        f"Sink {self.sink_id} timed out after {effective_timeout:.2f}s",
                    )
                    if in_flight:
                        return SinkCommitResult(
                            status=SinkCommitStatus.COMMITTED_BUT_PROGRESS_UNKNOWN,
                            pipeline_id=effective_pid,
                            progress_key=progress_key,
                            delivery_guarantee=effective_guarantee,
                            table=table,
                            chunk_digest=chunk_digest,
                            error=(
                                f"Sink {effective_pid} timed out while write was in flight "
                                f"after {effective_timeout:.2f}s (external write may still commit)"
                            ),
                            in_flight_timeout=True,
                        )
                    raise SinkTimeoutError(
                        f"Sink {self.sink_id} timed out while queued after {effective_timeout:.2f}s"
                    )
                try:
                    return future.result(timeout=min(0.05, remaining))
                except FutureTimeoutError:
                    continue
        finally:
            if not enqueued:
                self._settle_breaker(job, "release")

    def execute_chunk(
        self,
        *,
        op: str,
        table: str,
        chunk: List[Dict[str, Any]],
        update_keys: Tuple[str, ...],
        request_id: str,
        lease_token: str,
        progress_key: str,
        queue: QueueBackend,
        lease: Optional[Lease] = None,
        run_id: str = "",
        fencing_token: int = 0,
        stop_event: Optional[threading.Event] = None,
        timeout_seconds: Optional[float] = None,
        chunk_digest: str = "",
        ordered_keys: Tuple[str, ...] = (),
        logical_pipeline_id: Optional[str] = None,
        pipeline_override: Optional[BasePipeline] = None,
        delivery_guarantee_override: Optional[str] = None,
    ) -> bool:
        res = self.execute_chunk_result(
            op=op,
            table=table,
            chunk=chunk,
            update_keys=update_keys,
            request_id=request_id,
            lease_token=lease_token,
            progress_key=progress_key,
            queue=queue,
            lease=lease,
            run_id=run_id,
            fencing_token=fencing_token,
            stop_event=stop_event,
            timeout_seconds=timeout_seconds,
            chunk_digest=chunk_digest,
            ordered_keys=ordered_keys,
            logical_pipeline_id=logical_pipeline_id,
            pipeline_override=pipeline_override,
            delivery_guarantee_override=delivery_guarantee_override,
        )
        if res.status == SinkCommitStatus.COMMITTED_AND_RECORDED:
            return True
        if res.status == SinkCommitStatus.COMMITTED_BUT_PROGRESS_UNKNOWN:
            if res.in_flight_timeout:
                raise SinkInFlightTimeoutError(res)
            raise SinkCommitUncertaintyError(res)
        return False

    def retain_output(self) -> None:
        with self._cond:
            if self._closed or self._draining:
                raise RuntimeError(f"SinkWorker {self.sink_id} is closed")
            self._output_refs += 1

    def release_output(self) -> None:
        with self._cond:
            self._output_refs -= 1
            if not self._output_refs:
                if self._draining:
                    self._closed = True
                self._cond.notify_all()

    def begin_close(self, *, bounded: bool = False) -> Optional[threading.Thread]:
        with self._cond:
            # A never-used pipeline can block in close() just like an active one.
            if bounded and not self._closed and self._thread is None:
                self._ensure_started_locked()
            # 关闭时拒绝新输出。已在子发布前取得的保留权覆盖后续分段提交。
            self._draining = True
            if not self._output_refs:
                self._closed = True
            thread = self._thread
            pending_retire = [
                job["_retire_pipeline"]
                for _, job in self._pending
                if "_retire_pipeline" in job
            ]
            if thread is None:
                self._pending.clear()
            self._cond.notify_all()
        if thread is None:
            for old_p in pending_retire:
                self._close_single_pipeline(old_p)
            self._close_pipeline_once()
            self._exited.set()
        return thread

    def is_live_thread(self) -> bool:
        return self._thread is not None and not self._exited.is_set()

    def health(self) -> Dict[str, Any]:
        snap = self._breaker.snapshot()
        with self._cond:
            snap["queue_depth"] = sum(1 for f, _ in self._pending if f is not None)
            snap["closed"] = self._closed
            snap["thread_alive"] = self._thread is not None and self._thread.is_alive()
            snap["delivery_guarantee"] = self.delivery_guarantee
        return snap


def _physical_pipeline(pipe: BasePipeline) -> BasePipeline:
    while isinstance(pipe, IdempotentPipelineWrapper):
        pipe = pipe._inner
    return pipe


class _CustomTarget(NamedTuple):
    pid: str
    pipe: BasePipeline
    guarantee: str

    @property
    def instance(self) -> int:
        return id(_physical_pipeline(self.pipe))


class _StaticTarget(NamedTuple):
    """逻辑目标保留自身包装和熔断状态，物理写入与关闭由同一线程持有。"""
    pid: str
    worker: _PerSinkWorker
    pipe: BasePipeline
    guarantee: str
    breaker: _SinkCircuitBreaker


class _SegmentTargets(NamedTuple):
    static: List[_StaticTarget]
    custom: List[_CustomTarget]


class _SinkRouter:
    """
    Unified isolated per-sink executor router.

    Unifies ALL sink execution paths under `_PerSinkWorker`:
    1. Default `pipelines` list OR `pipeline_factory` (pooled into `sink_concurrency` slots).
    2. Static named `pipeline_routes` (selected via `item.pipeline_routes`).
    3. Legacy `item.pipelines` (disabled by default with `MigrationError`; when
       `allow_legacy_item_pipelines=True`, bounded to `max_legacy_custom_workers`
       threads with FIFO LRU pipeline retirement and close-on-exit).
    """

    def __init__(
        self,
        pipelines: Optional[Sequence[BasePipeline]] = None,
        *,
        spider_name: str,
        pipeline_config: Optional[Any] = None,
        pipeline_factory: Optional[Callable[[], Sequence[BasePipeline]]] = None,
        pipeline_routes: Optional[Mapping[str, Any]] = None,
        receipt_store: Optional[SinkReceiptStore] = None,
        require_idempotent_sinks: bool = False,
        maxsize: Optional[int] = None,
    ):
        self._spider_name = spider_name
        self._cfg = pipeline_config
        self._receipt_store = receipt_store
        self._require_idempotent_sinks = bool(require_idempotent_sinks)

        self._maxsize = max(
            1,
            int(
                maxsize
                if maxsize is not None
                else getattr(pipeline_config, "sink_queue_maxsize", 256)
            ),
        )
        self._timeout_seconds = max(
            0.05, float(getattr(pipeline_config, "sink_timeout_seconds", 30.0))
        )
        self._failure_threshold = max(
            0, int(getattr(pipeline_config, "circuit_breaker_failure_threshold", 5))
        )
        self._recovery_seconds = max(
            0.05,
            float(getattr(pipeline_config, "circuit_breaker_recovery_seconds", 30.0)),
        )
        self._retry_attempts = max(
            0, int(getattr(pipeline_config, "sink_retry_attempts", 0))
        )
        self._retry_backoff_seconds = max(
            0.0, float(getattr(pipeline_config, "sink_retry_backoff_seconds", 0.2))
        )
        self._close_timeout_seconds = max(
            0.05, float(getattr(pipeline_config, "sink_close_timeout_seconds", 5.0))
        )
        self._sink_concurrency = max(
            1, int(getattr(pipeline_config, "sink_concurrency", 1))
        )
        self._max_pipeline_routes = max(
            1, int(getattr(pipeline_config, "max_pipeline_routes", 32))
        )
        self._max_sink_workers = max(
            1, int(getattr(pipeline_config, "max_sink_workers", 64))
        )
        self._allow_legacy_item_pipelines = bool(
            getattr(pipeline_config, "allow_legacy_item_pipelines", False)
        )
        self._max_legacy_custom_workers = max(
            1,
            min(
                int(getattr(pipeline_config, "max_legacy_custom_workers", 16)),
                self._max_sink_workers,
            ),
        )
        self._progress_persist_retries = max(
            0, int(getattr(pipeline_config, "progress_persist_retries", 2))
        )
        self._progress_persist_backoff_seconds = max(
            0.0,
            float(getattr(pipeline_config, "progress_persist_backoff_seconds", 0.05)),
        )

        self._lock = threading.Lock()
        self._closing = False
        self._legacy_warned = False

        self._static_workers: Dict[int, _PerSinkWorker] = {}
        self._default_slots: List[List[_StaticTarget]] = []
        self._named_route_slots: Dict[str, List[List[_StaticTarget]]] = {}
        self._custom_workers: "OrderedDict[int, _PerSinkWorker]" = OrderedDict()
        self._custom_overflow: Dict[int, Tuple[_PerSinkWorker, BasePipeline]] = {}
        self._idle_overflow: OrderedDict[int, None] = OrderedDict()
        self._retired: WeakValueDictionary[int, BasePipeline] = WeakValueDictionary()
        self._custom_pins: Dict[int, int] = {}
        self._legacy_breakers: "OrderedDict[str, _SinkCircuitBreaker]" = OrderedDict()

        created_workers: List[_PerSinkWorker] = []
        owned_factory_pipes: List[BasePipeline] = []
        at_least_once_sinks: List[str] = []
        route_pid_map: Dict[str, List[str]] = {}

        try:
            # 1. Build default route slots (either pipeline_factory or explicit pipelines)
            if pipeline_factory is not None:
                slot_count = self._sink_concurrency
                for slot_idx in range(slot_count):
                    raw_created = pipeline_factory()
                    self._track_factory_pipes(raw_created, owned_factory_pipes)
                    raw_slot = self._coerce_pipeline_list(
                        raw_created, label="pipeline_factory"
                    )
                    slot_entries = self._build_route_slot(
                        raw_slot,
                        route_name="default",
                        slot_idx=slot_idx,
                        total_slots=slot_count,
                        created_workers=created_workers,
                        at_least_once_sinks=at_least_once_sinks,
                    )
                    self._default_slots.append(slot_entries)
                if self._default_slots:
                    route_pid_map["default"] = [t.pid for t in self._default_slots[0]]
            elif pipelines:
                slot_entries = self._build_route_slot(
                    list(pipelines),
                    route_name="default",
                    slot_idx=0,
                    total_slots=1,
                    created_workers=created_workers,
                    at_least_once_sinks=at_least_once_sinks,
                )
                self._default_slots.append(slot_entries)
                route_pid_map["default"] = [t.pid for t in slot_entries]

            # 2. Build static named pipeline_routes
            if pipeline_routes:
                if len(pipeline_routes) > self._max_pipeline_routes:
                    raise ValueError(
                        f"Number of static pipeline_routes ({len(pipeline_routes)}) exceeds "
                        f"max_pipeline_routes={self._max_pipeline_routes}"
                    )
                for raw_rname, spec in pipeline_routes.items():
                    if not isinstance(raw_rname, str) or not raw_rname.strip():
                        raise ValueError(
                            f"pipeline_routes key must be a non-empty string, got {raw_rname!r}"
                        )
                    rname = raw_rname.strip()
                    if rname == "default" and self._default_slots:
                        raise ValueError(
                            "pipeline_routes cannot redefine 'default' when default pipelines "
                            "or pipeline_factory are also configured."
                        )
                    if rname in self._named_route_slots:
                        raise ValueError(f"Duplicate normalized pipeline route {rname!r}")
                    slots: List[List[_StaticTarget]] = []
                    if callable(spec) and not isinstance(spec, BasePipeline):
                        slot_count = self._sink_concurrency
                        for slot_idx in range(slot_count):
                            raw_created = spec()
                            self._track_factory_pipes(raw_created, owned_factory_pipes)
                            raw_slot = self._coerce_pipeline_list(
                                raw_created, label=f"pipeline_routes[{rname!r}]"
                            )
                            slot_entries = self._build_route_slot(
                                raw_slot,
                                route_name=rname,
                                slot_idx=slot_idx,
                                total_slots=slot_count,
                                created_workers=created_workers,
                                at_least_once_sinks=at_least_once_sinks,
                            )
                            slots.append(slot_entries)
                    else:
                        raw_slot = self._coerce_pipeline_list(
                            spec, label=f"pipeline_routes[{rname!r}]"
                        )
                        slot_entries = self._build_route_slot(
                            raw_slot,
                            route_name=rname,
                            slot_idx=0,
                            total_slots=1,
                            created_workers=created_workers,
                            at_least_once_sinks=at_least_once_sinks,
                        )
                        slots.append(slot_entries)

                    if rname == "default":
                        self._default_slots = slots
                    else:
                        self._named_route_slots[rname] = slots
                    if slots:
                        route_pid_map[rname] = [t.pid for t in slots[0]]
            self._validate_targets()
        except Exception:
            worker_owned_ids: Set[int] = set()
            for w in created_workers:
                worker_owned_ids.add(id(_physical_pipeline(w.pipeline)))
                w.begin_close()
            for pipe in owned_factory_pipes:
                physical = id(_physical_pipeline(pipe))
                if physical not in worker_owned_ids:
                    worker_owned_ids.add(physical)
                    try:
                        pipe.close()
                    except Exception:
                        pass
            raise

        self._default_workers: List[_StaticTarget] = (
            list(self._default_slots[0]) if self._default_slots else []
        )
        self._single_default = self._default_workers[0].pid if len(self._default_workers) == 1 else None
        self.pipeline_config_version: str = compute_pipeline_config_version(route_pid_map)

        if at_least_once_sinks:
            unique_sinks = sorted(set(at_least_once_sinks))
            log.warning(
                "Runtime %s configured non-idempotent (at_least_once) sink(s): %s. "
                "These sinks cannot guarantee exactly-once delivery across crashes/timeouts; "
                "set require_idempotent_sinks=True to enforce transactional or native-idempotent sinks.",
                spider_name,
                unique_sinks,
            )

    @staticmethod
    def _track_factory_pipes(raw: Any, out: List[BasePipeline]) -> None:
        if isinstance(raw, BasePipeline):
            out.append(raw)
        elif isinstance(raw, Sequence) and not isinstance(raw, (str, bytes)):
            for item in raw:
                if isinstance(item, BasePipeline):
                    out.append(item)

    @staticmethod
    def _coerce_pipeline_list(spec: Any, *, label: str) -> List[BasePipeline]:
        if isinstance(spec, BasePipeline):
            return [spec]
        if isinstance(spec, Sequence) and not isinstance(spec, (str, bytes)):
            out = list(spec)
            for item in out:
                if not isinstance(item, BasePipeline):
                    raise ValueError(
                        f"{label} must yield BasePipeline instances, got {type(item).__name__}"
                    )
            return out
        raise ValueError(
            f"{label} must be a BasePipeline, Sequence[BasePipeline], or factory callable, "
            f"got {type(spec).__name__}"
        )

    def _validate_targets(self) -> None:
        """Replicas must describe exactly the same targets before any worker starts."""
        owners: Dict[str, str] = {}
        receipt_owners: Dict[str, str] = {}
        for route, slots in [("default", self._default_slots), *self._named_route_slots.items()]:
            expected = None
            for slot in slots:
                current = {}
                for target in slot:
                    pid, pipe = target.pid, target.pipe
                    if owners.setdefault(pid, route) != route:
                        raise ValueError(f"Conflicting pipeline_id {pid!r} in route {route!r}")
                    receipt = pipe._pipeline_name if isinstance(pipe, IdempotentPipelineWrapper) else None
                    if receipt and receipt_owners.setdefault(receipt, pid) != pid:
                        raise ValueError(f"Conflicting receipt pipeline_name {receipt!r} in route {route!r}")
                    current[pid] = (receipt, target.guarantee)
                if expected is not None and current != expected:
                    raise ValueError(f"Inconsistent pipeline identities across slots of route {route!r}")
                expected = current
        self._static_ids = set(owners)
        self._receipt_owners = receipt_owners

    def _validate_and_wrap_pipeline(
        self,
        pipe: BasePipeline,
        *,
        route_name: str,
    ) -> Tuple[str, BasePipeline, str]:
        if isinstance(pipe, IdempotentPipelineWrapper) and isinstance(pipe._inner, IdempotentPipelineWrapper):
            raise MigrationError(f"Unsupported nested receipt wrappers for route={route_name!r}")
        pid = resolve_pipeline_id(pipe, route_name)
        wrapper_store = (
            getattr(pipe, "_store", None)
            if isinstance(pipe, IdempotentPipelineWrapper)
            else None
        )
        if (
            wrapper_store is not None
            and self._receipt_store is not None
            and wrapper_store is not self._receipt_store
        ):
            raise ValueError(
                f"Pre-wrapped IdempotentPipelineWrapper {pid!r} uses a different receipt_store "
                "than RuntimeContext.receipt_store."
            )
        effective_store = wrapper_store if wrapper_store is not None else self._receipt_store
        if effective_store is not None and not has_explicit_pipeline_id(pipe):
            if self._require_idempotent_sinks:
                raise ValueError(
                    f"Sink {pid!r} must declare an explicit stable `pipeline_id` when "
                    "receipt_store and require_idempotent_sinks=True are enabled."
                )
            warnings.warn(
                f"Sink {pid!r} has no explicit `pipeline_id` with receipt_store enabled; "
                "set a stable `pipeline_id` attribute to keep receipts immutable across refactors "
                "(planned enforcement in 1.0.0).",
                DeprecationWarning,
                stacklevel=4,
            )

        effective: BasePipeline
        if self._receipt_store is not None and not isinstance(
            pipe, IdempotentPipelineWrapper
        ):
            effective = IdempotentPipelineWrapper(
                pipe, self._receipt_store, pipeline_name=pid
            )
        else:
            effective = pipe

        guarantee = resolve_delivery_guarantee(effective, effective_store)
        if self._require_idempotent_sinks and guarantee == DELIVERY_GUARANTEE_AT_LEAST_ONCE:
            raise ValueError(
                f"Sink {pid!r} has delivery_guarantee='at_least_once', rejected by "
                "require_idempotent_sinks=True. Use a TransactionalPipeline paired with a "
                "matching receipt_store or implement write_with_idempotency_keys(...)."
            )
        return pid, effective, guarantee

    def _build_route_slot(
        self,
        raw_pipelines: Sequence[BasePipeline],
        *,
        route_name: str,
        slot_idx: int,
        total_slots: int,
        created_workers: List[_PerSinkWorker],
        at_least_once_sinks: List[str],
    ) -> List[_StaticTarget]:
        slot_entries: List[_StaticTarget] = []
        seen_pids: Set[str] = set()
        for pipe_idx, raw_pipe in enumerate(raw_pipelines):
            pid, effective, guarantee = self._validate_and_wrap_pipeline(
                raw_pipe, route_name=route_name
            )
            if pid in seen_pids:
                raise ValueError(
                    f"Duplicate pipeline_id {pid!r} in route {route_name!r}; "
                    "assign distinct explicit `pipeline_id` values to multiple pipelines of the same class."
                )
            seen_pids.add(pid)
            if guarantee == DELIVERY_GUARANTEE_AT_LEAST_ONCE:
                at_least_once_sinks.append(pid)
            worker_sink_id = f"{pid}#slot{slot_idx}" if total_slots > 1 else pid
            instance = id(_physical_pipeline(effective))
            worker = self._static_workers.get(instance)
            if worker is None:
                if len(created_workers) >= self._max_sink_workers:
                    raise ValueError(
                        f"Total Sink workers would exceed max_sink_workers={self._max_sink_workers} "
                        f"while registering {pid!r}"
                    )
                thread_name = (
                    f"{self._spider_name}-sink-{route_name}-s{slot_idx}-{pipe_idx}"
                    if total_slots > 1 or route_name != "default"
                    else f"{self._spider_name}-sink-{pipe_idx}"
                )
                worker = self._make_worker(
                    effective, sink_id=worker_sink_id, thread_name=thread_name,
                    delivery_guarantee=guarantee, owns_pipeline=True,
                )
                self._static_workers[instance] = worker
                created_workers.append(worker)
                breaker = worker._breaker
            else:
                breaker = _SinkCircuitBreaker(
                    worker_sink_id, failure_threshold=self._failure_threshold, recovery_seconds=self._recovery_seconds
                )
            slot_entries.append(_StaticTarget(pid, worker, effective, guarantee, breaker))
        return slot_entries

    def _make_worker(
        self,
        pipeline: BasePipeline,
        *,
        sink_id: str,
        thread_name: str,
        delivery_guarantee: str,
        owns_pipeline: bool,
    ) -> _PerSinkWorker:
        return _PerSinkWorker(
            pipeline,
            sink_id=sink_id,
            thread_name=thread_name,
            delivery_guarantee=delivery_guarantee,
            owns_pipeline=owns_pipeline,
            maxsize=self._maxsize,
            timeout_seconds=self._timeout_seconds,
            failure_threshold=self._failure_threshold,
            recovery_seconds=self._recovery_seconds,
            retry_attempts=self._retry_attempts,
            retry_backoff_seconds=self._retry_backoff_seconds,
            progress_persist_retries=self._progress_persist_retries,
            progress_persist_backoff_seconds=self._progress_persist_backoff_seconds,
        )

    @property
    def registered_routes(self) -> Tuple[str, ...]:
        return tuple(sorted(self._named_route_slots.keys()))

    @property
    def default_pipelines(self) -> List[BasePipeline]:
        """Public read-only snapshot of default-route pipeline instances."""
        return [t.pipe for t in self._default_workers]

    def seed_targets(self, bucket: Dict[str, Any], *, request_id: str, order: _DeliveryOrder) -> List[Dict[str, str]]:
        """固化实际目标及交付保证。任务接管时在第一笔写入之前核对全部分段。"""
        targets = []
        size = bucket["_sink_batch_size"]
        prepared = bucket.setdefault("_seed_item_keys", {})

        def add(name: str, pid: str, pipe: BasePipeline, guarantee: str) -> None:
            wrapper = pipe if isinstance(pipe, IdempotentPipelineWrapper) else None
            store = wrapper._store if wrapper else self._receipt_store
            custom = wrapper is not None and wrapper._item_key_fn is not default_item_key
            chunks = []
            for i, (rows, _, _, ordered) in enumerate(order.chunks(bucket, pid, "", size)):
                if pid in prepared:
                    chunks.append(prepared[pid][i])
                    continue
                raw = ordered
                if wrapper and custom:
                    raw = tuple(str(wrapper._item_key_fn(bucket["table"], deepcopy(row), j))
                                for j, row in enumerate(rows))
                chunks.append(tuple(item_operation_key(k, bucket["operation"], bucket["update_keys"]) for k in raw))
            prepared[pid] = tuple(chunks)
            # 仅持久化分块键的摘要。实际键只在本次交付内复用，避免二次调用业务函数。
            evidence = [pid, bucket["table"], bucket["operation"], bucket["update_keys"], size,
                        store.receipt_scope if store is not None else "", custom, chunks]
            targets.append(dict(name=name, target=pid, receipt=getattr(pipe, "_pipeline_name", pid),
                                guarantee=guarantee, key_evidence=hashlib.sha256(
                                    dumps_item_payload(evidence).encode()).hexdigest()))

        if bucket["is_custom"]:
            for pipe in bucket["custom_pipelines"]:
                inner = _physical_pipeline(pipe)
                explicit = getattr(pipe, "pipeline_id", None) or getattr(inner, "pipeline_id", None)
                pid = resolve_pipeline_id(pipe, bucket["route_label"])
                store = pipe._store if isinstance(pipe, IdempotentPipelineWrapper) else self._receipt_store
                add(explicit.strip() if isinstance(explicit, str) else "", pid, pipe,
                    self._dynamic_guarantee(pipe, store))
        else:
            for route in bucket["route_names"] or ("default",):
                slots = self._default_slots if route == "default" else self._named_route_slots.get(route)
                for t in self._select_slot(slots or [], request_id):
                    add(route, t.pid, t.pipe, t.guarantee)
        return targets

    def has_route(self, route_name: str) -> bool:
        if route_name == "default":
            return True
        return route_name in self._named_route_slots

    @staticmethod
    def _select_slot(
        slots: List[List[_StaticTarget]],
        request_id: str,
    ) -> List[_StaticTarget]:
        if not slots:
            return []
        if len(slots) == 1:
            return slots[0]
        digest = hashlib.blake2b(
            str(request_id or "").encode("utf-8"), digest_size=4
        ).digest()
        idx = int.from_bytes(digest, "big") % len(slots)
        return slots[idx]

    def _get_legacy_breaker_locked(self, pid: str) -> _SinkCircuitBreaker:
        breaker = self._legacy_breakers.get(pid)
        if breaker is not None:
            self._legacy_breakers.move_to_end(pid)
            return breaker
        breaker = _SinkCircuitBreaker(
            pid,
            failure_threshold=self._failure_threshold,
            recovery_seconds=self._recovery_seconds,
        )
        self._legacy_breakers[pid] = breaker
        while len(self._legacy_breakers) > 256:
            self._legacy_breakers.popitem(last=False)
        return breaker

    def _dynamic_guarantee(self, pipe: BasePipeline, store: Optional[SinkReceiptStore]) -> str:
        inner = _physical_pipeline(pipe)
        if store is None or not isinstance(inner, TransactionalPipeline):
            return resolve_delivery_guarantee(pipe, store)
        key = id(inner)

        def check_live() -> None:
            with self._lock:
                if self._closing:
                    raise RuntimeError("SinkRouter is closed")
                if key in self._retired:
                    raise MigrationError("Legacy pipeline already retired. Supply a fresh instance.")
                worker = self._static_workers.get(key) or self._custom_workers.get(key)
                if key in self._custom_overflow:
                    worker = self._custom_overflow[key][0]
                if worker and worker._closed:
                    raise RuntimeError(f"SinkWorker {worker.sink_id} is closed")

        # 不等待已知正在关闭的实例。排队取得实例锁后再核对一次，
        # 用户探针只占实例锁，不能阻塞 Router 停止接收新输出。
        check_live()
        with inner._binding_lock:
            check_live()
            return resolve_delivery_guarantee(pipe, store)

    def _bind_custom_target(
        self, raw_pipe: BasePipeline, route_label: str, receipt_store: Optional[SinkReceiptStore],
    ) -> _CustomTarget:
        if not self._allow_legacy_item_pipelines:
            raise MigrationError(
                "Dynamic item.pipelines is disabled by default in Runtime V2 to prevent "
                "unbounded Sink thread and connection leaks. Register static routes via "
                "RuntimeContext(pipeline_routes=...) and set item.pipeline_routes, or pass "
                "PipelineConfig(allow_legacy_item_pipelines=True) temporarily during migration."
            )
        pid = resolve_pipeline_id(raw_pipe, route_label)
        wrapper_store = (
            getattr(raw_pipe, "_store", None)
            if isinstance(raw_pipe, IdempotentPipelineWrapper)
            else None
        )
        caller_store = receipt_store if receipt_store is not None else self._receipt_store
        if (
            wrapper_store is not None
            and caller_store is not None
            and wrapper_store is not caller_store
        ):
            raise ValueError(
                f"Pre-wrapped legacy IdempotentPipelineWrapper {pid!r} uses a different "
                "receipt_store than RuntimeContext.receipt_store."
            )
        effective_store = wrapper_store if wrapper_store is not None else caller_store
        if effective_store is not None and not has_explicit_pipeline_id(raw_pipe):
            if self._require_idempotent_sinks:
                raise ValueError(
                    f"Legacy custom Sink {pid!r} must declare an explicit stable `pipeline_id` "
                    "when receipt_store and require_idempotent_sinks=True are enabled."
                )

        effective_pipe = (
            raw_pipe
            if (
                effective_store is None
                or isinstance(raw_pipe, IdempotentPipelineWrapper)
            )
            else IdempotentPipelineWrapper(
                raw_pipe, effective_store, pipeline_name=pid
            )
        )
        guarantee = self._dynamic_guarantee(effective_pipe, effective_store)
        if (
            self._require_idempotent_sinks
            and guarantee == DELIVERY_GUARANTEE_AT_LEAST_ONCE
        ):
            raise ValueError(
                f"Legacy custom Sink {pid!r} has delivery_guarantee='at_least_once', "
                "rejected by require_idempotent_sinks=True."
            )

        return _CustomTarget(pid, effective_pipe, guarantee)

    @contextmanager
    def _reserve_workers(
        self, buckets: List[Dict[str, Any]],
    ) -> Iterator[Dict[int, _PerSinkWorker]]:
        # 一个输出内即使交叠路由超过槽数，也要保留同一实例的线程和所有权。
        # 先固定已缓存的实例，防止前面的新目标淘汰稍后才用到的实例。
        reserved: Dict[int, _PerSinkWorker] = {}
        retained = []
        try:
            targets = {t.instance: t for b in buckets for t in b["_targets"].custom}
            static = {t.worker for b in buckets for t in b["_targets"].static}
            with self._lock:
                if self._closing:
                    raise RuntimeError("SinkRouter is closed")
                if any(key in self._retired for key in targets):
                    raise MigrationError("Legacy pipeline already retired. Supply a fresh instance.")
                for key in targets:
                    if key in self._static_workers:
                        reserved[key] = self._static_workers[key]
                    elif key in self._custom_workers:
                        reserved[key] = self._custom_workers[key]
                        self._custom_workers.move_to_end(key)
                    elif key in self._custom_overflow:
                        self._idle_overflow.pop(key, None)
                        reserved[key] = self._custom_overflow[key][0]
                    else:
                        continue
                    self._custom_pins[key] = self._custom_pins.get(key, 0) + 1
                for key, target in targets.items():
                    if key not in reserved:
                        reserved[key] = self._new_custom_slot_locked(key, target)
                        self._custom_pins[key] = 1
                for worker in static.union(reserved.values()):
                    worker.retain_output()
                    retained.append(worker)
            yield reserved
        finally:
            for worker in retained:
                worker.release_output()
            for key in reserved:
                self._release_custom_worker(key)

    def _new_custom_slot_locked(self, cache_key: int, target: _CustomTarget) -> _PerSinkWorker:
        pid, effective_pipe, guarantee = target
        if not self._legacy_warned:
            self._legacy_warned = True
            warnings.warn(
                "Legacy dynamic item.pipelines is deprecated and scheduled for removal in 1.0.0; "
                "migrate to static RuntimeContext(pipeline_routes=...) + item.pipeline_routes.",
                DeprecationWarning,
                stacklevel=3,
            )
        if (len(self._custom_workers) < self._max_legacy_custom_workers
                and len(self._custom_workers) + len(self._static_workers) < self._max_sink_workers):
            worker = self._make_worker(
                effective_pipe,
                sink_id=pid,
                thread_name=f"{self._spider_name}-custom-sink-{len(self._custom_workers)}",
                delivery_guarantee=guarantee,
                owns_pipeline=True,
            )
            self._custom_workers[cache_key] = worker
            return worker

        # Bounded LRU pool full: evict ONLY an unpinned LRU slot so no concurrent
        # caller can experience use-after-close on an in-flight/unsubmitted pipeline!
        evict_key: Optional[int] = None
        for cand_key in list(self._custom_workers.keys()):
            if self._custom_pins.get(cand_key, 0) == 0:
                evict_key = cand_key
                break

        if evict_key is not None:
            worker = self._custom_workers[evict_key]
            self._retired[evict_key] = _physical_pipeline(worker.pipeline)
            worker.replace_active_pipeline(
                effective_pipe, delivery_guarantee=guarantee
            )
            del self._custom_workers[evict_key]
            self._custom_workers[cache_key] = worker
            return worker

        # 溢出实例仍归已有线程串行执行。
        worker = min((self._custom_workers or self._static_workers).values(), key=lambda w: len(w._pending))
        worker._own_override(effective_pipe)
        self._custom_overflow[cache_key] = (worker, effective_pipe)
        return worker

    def _release_custom_worker(self, key: int) -> None:
        with self._lock:
            self._custom_pins[key] -= 1
            if self._custom_pins[key]:
                return
            del self._custom_pins[key]
            if key not in self._custom_overflow:
                return
            # 允许单槽的 [a,b] 在同一上下文重试。空闲溢出实例最多每线程一份。
            self._idle_overflow[key] = None
            if len(self._idle_overflow) <= self._max_legacy_custom_workers:
                return
            retired, _ = self._idle_overflow.popitem(last=False)
            worker, pipe = self._custom_overflow[retired]
            self._retired[retired] = _physical_pipeline(pipe)
            del self._custom_overflow[retired]
            worker.schedule_retire_override_pipeline(pipe)

    def _all_workers_locked(self) -> List[_PerSinkWorker]:
        return [*self._static_workers.values(), *self._custom_workers.values()]

    def sink_health(self) -> List[Dict[str, Any]]:
        with self._lock:
            custom = list(self._custom_workers.values())
        states = []
        for slots in [self._default_slots, *self._named_route_slots.values()]:
            for slot in slots:
                for target in slot:
                    state = target.worker.health()
                    if target.breaker is not target.worker._breaker:
                        state.update(target.breaker.snapshot())
                        state["delivery_guarantee"] = target.guarantee
                    states.append(state)
        return states + [w.health() for w in custom]

    @contextmanager
    def reserve_output(
        self, buckets: List[Dict[str, Any]], request_id: str, run_id: str,
        result_digest: str, batch_max_size: int, committed: Set[str],
    ) -> Iterator[List[Dict[str, Any]]]:
        bound = self._bind_output(buckets, request_id, run_id, result_digest, batch_max_size, committed)
        with self._reserve_workers(bound) as workers:
            for bucket in bound:
                bucket["_reserved_workers"] = workers
            yield bound

    def _bind_output(
        self, buckets: List[Dict[str, Any]], request_id: str, run_id: str,
        result_digest: str, batch_max_size: int, committed: Set[str],
        receipt_store: Optional[SinkReceiptStore] = None,
    ) -> List[Dict[str, Any]]:
        """在发布子请求前解析所有分段。线程和包装器只随本次调用传递，不写入快照。"""
        bound = []
        bindings = _ReceiptBindings()
        for index, bucket in enumerate(buckets, 1):
            location = f"request_id={request_id!r}, segment={index}"
            segment = _versioned_bucket(bucket)
            targets = _SegmentTargets([], [])
            if bucket["rows"] and bucket["is_custom"]:
                label = bucket["route_label"]
                if not bucket["custom_pipelines"] or bucket.get("route_names"):
                    raise MigrationError(f"{location}: unresolved custom route {label!r}")
                for pipe in bucket["custom_pipelines"]:
                    try:
                        target = self._bind_custom_target(pipe, label, receipt_store)
                    except (MigrationError, ValueError) as exc:
                        raise type(exc)(f"{location}, route={label!r}: {exc}") from exc
                    receipt = getattr(target.pipe, "_pipeline_name", target.pid)
                    if target.pid in self._static_ids or receipt in self._receipt_owners:
                        raise ValueError(f"{location}: custom target {target.pid!r} conflicts with a static route")
                    _check_operation(target.pipe, target.pid, segment, location)
                    bindings.check(target.pid, target.pipe, location)
                    targets.custom.append(target)
            elif bucket["rows"]:
                names = bucket.get("route_names") or ()
                for name in names or ("default",):
                    slots = self._default_slots if name == "default" else self._named_route_slots.get(name)
                    selected = self._select_slot(slots or [], request_id)
                    if names and not selected:
                        if segment["legacy_native_keys"]:
                            raise LegacyNativeKeyError(f"{location}: unresolved legacy native key target {name!r}")
                        raise KeyError(f"{location}: Unknown pipeline route {name!r}")
                    for t in selected:
                        _check_operation(t.pipe, t.pid, segment, location)
                    targets.static.extend(selected)
            segment["_targets"] = targets
            bound.append(segment)
        if any(b["legacy_native_keys"] for b in bound):
            _check_native_replay([
                (b, [(t.pid, t.pipe) for t in b["_targets"].static]
                    + [(t.pid, t.pipe) for t in b["_targets"].custom])
                for b in bound
            ], run_id, request_id, result_digest, batch_max_size, committed)
        return bound

    def commit_result(
        self,
        items: List[Item],
        *,
        request_id: str,
        lease_token: str,
        committed_pipelines: Set[str],
        queue: QueueBackend,
        batch_max_size: int,
        lease: Optional[Lease] = None,
        run_id: str = "",
        item_dedup: Optional[Any] = None,
        receipt_store: Optional[SinkReceiptStore] = None,
        stop_event: Optional[threading.Event] = None,
        buckets: Optional[List[Dict[str, Any]]] = None,
        result_digest: Optional[str] = None,
        before_write: Optional[Callable[[], None]] = None,
        invoke_pre_to_db: bool = True,
    ) -> SinkCommitResult:
        buckets, effective_digest = prepare_delivery(
            items, buckets, result_digest, invoke_pre_to_db=invoke_pre_to_db,
            item_dedup=item_dedup, allow_legacy_item_pipelines=self._allow_legacy_item_pipelines,
        )
        if not buckets:
            return SinkCommitResult(
                status=SinkCommitStatus.COMMITTED_AND_RECORDED,
                pipeline_id="", progress_key="",
            )

        fencing_token = (
            int(getattr(lease, "fencing_token", 0) or 0) if lease is not None else 0
        )

        if not all(isinstance(b.get("_targets"), _SegmentTargets) for b in buckets):
            try:
                buckets = self._bind_output(
                    buckets, request_id, run_id, effective_digest, batch_max_size, committed_pipelines, receipt_store,
                )
            except (ValueError, KeyError) as exc:
                # 接管时找不到兼容入口须保留原派发。只转换预检错误，
                # 真实写入异常仍按原有重试和业务失败流程处理。
                if buckets[0].get("_restored_seed"):
                    raise SeedTargetUnavailable(str(exc)) from exc
                raise
        custom = [b["_targets"].custom for b in buckets]
        order = _DeliveryOrder(lease)
        remaining = Counter(t.instance for group in custom for t in group)
        reserved = buckets[0].get("_reserved_workers")
        with (nullcontext(reserved) if reserved is not None else self._reserve_workers(buckets)) as workers:
            for bucket, group in zip(buckets, custom):
                rows: List[Dict[str, Any]] = bucket["rows"]
                if not rows:
                    continue
                op: str = bucket["operation"]
                table: str = bucket["table"]
                update_keys: Tuple[str, ...] = bucket["update_keys"]

                def _run_target_chunks(
                    pipeline_id: str,
                    worker: _PerSinkWorker,
                    pipe_override: Optional[BasePipeline],
                    guarantee_override: Optional[str],
                    breaker_override: Optional[_SinkCircuitBreaker],
                ) -> Optional[SinkCommitResult]:
                    if lease is not None and lease.is_stale:
                        return SinkCommitResult(
                            status=SinkCommitStatus.STALE,
                            pipeline_id=pipeline_id,
                            progress_key="",
                            delivery_guarantee=guarantee_override or worker.delivery_guarantee,
                            table=table,
                        )
                    planned = bucket.get("_seed_item_keys", {}).get(pipeline_id)
                    for index, (chunk, progress_key, chunk_digest, ordered_keys) in enumerate(order.chunks(
                        bucket, pipeline_id, effective_digest, batch_max_size
                    )):
                        if lease is not None and lease.is_stale:
                            return SinkCommitResult(
                                status=SinkCommitStatus.STALE,
                                pipeline_id=pipeline_id,
                                progress_key="",
                                delivery_guarantee=guarantee_override
                                or worker.delivery_guarantee,
                                table=table,
                            )
                        seed = bucket.get("_seed_progress")
                        if seed and seed.advance():
                            continue
                        if progress_key in committed_pipelines:
                            continue
                        res = worker.execute_chunk_result(
                            op=op,
                            table=table,
                            chunk=chunk,
                            update_keys=update_keys,
                            request_id=request_id,
                            lease_token=lease_token,
                            progress_key=progress_key,
                            queue=queue,
                            lease=lease,
                            run_id=run_id,
                            fencing_token=fencing_token,
                            stop_event=stop_event,
                            chunk_digest=chunk_digest,
                            ordered_keys=ordered_keys,
                            seed_item_keys=planned[index] if planned else (),
                            single_default_target=pipeline_id == self._single_default,
                            legacy_native_keys=bucket.get("legacy_native_keys", False),
                            before_write=before_write,
                            logical_pipeline_id=pipeline_id,
                            pipeline_override=pipe_override,
                            delivery_guarantee_override=guarantee_override,
                            breaker_override=breaker_override,
                        )
                        if res.status != SinkCommitStatus.COMMITTED_AND_RECORDED:
                            return res
                        if seed:
                            seed.confirm()
                        committed_pipelines.add(progress_key)
                    return None

                if bucket["is_custom"]:
                    for target in group:
                        with self._lock:
                            breaker = self._get_legacy_breaker_locked(target.pid)
                        non_ok = _run_target_chunks(
                            target.pid, workers[target.instance], target.pipe, target.guarantee, breaker
                        )
                        remaining[target.instance] -= 1
                        if not remaining[target.instance]:
                            del workers[target.instance]
                            self._release_custom_worker(target.instance)
                        if non_ok is not None:
                            return non_ok
                else:
                    for t in bucket["_targets"].static:
                        non_ok = _run_target_chunks(t.pid, t.worker, t.pipe, t.guarantee, t.breaker)
                        if non_ok is not None:
                            return non_ok

        register_fingerprints(buckets, item_dedup)

        return SinkCommitResult(
            status=SinkCommitStatus.COMMITTED_AND_RECORDED,
            pipeline_id="",
            progress_key="",
        )

    def commit(
        self,
        items: List[Item],
        *,
        request_id: str,
        lease_token: str,
        committed_pipelines: Set[str],
        queue: QueueBackend,
        batch_max_size: int,
        lease: Optional[Lease] = None,
        run_id: str = "",
        item_dedup: Optional[Any] = None,
        receipt_store: Optional[SinkReceiptStore] = None,
        stop_event: Optional[threading.Event] = None,
        buckets: Optional[List[Dict[str, Any]]] = None,
        result_digest: Optional[str] = None,
        before_write: Optional[Callable[[], None]] = None,
        invoke_pre_to_db: bool = True,
    ) -> bool:
        res = self.commit_result(
            items,
            request_id=request_id,
            lease_token=lease_token,
            committed_pipelines=committed_pipelines,
            queue=queue,
            batch_max_size=batch_max_size,
            lease=lease,
            run_id=run_id,
            item_dedup=item_dedup,
            receipt_store=receipt_store,
            stop_event=stop_event,
            buckets=buckets,
            result_digest=result_digest,
            before_write=before_write,
            invoke_pre_to_db=invoke_pre_to_db,
        )
        if res.status == SinkCommitStatus.COMMITTED_AND_RECORDED:
            return True
        if res.status == SinkCommitStatus.COMMITTED_BUT_PROGRESS_UNKNOWN:
            if res.in_flight_timeout:
                raise SinkInFlightTimeoutError(res)
            raise SinkCommitUncertaintyError(res)
        return False

    @property
    def close_failed(self) -> bool:
        with self._lock:
            return any(w.close_failed for w in self._all_workers_locked())

    def close(self, timeout: Optional[float] = None) -> bool:
        """Stop admission and join all workers against a single shared deadline."""
        budget = max(0.05, float(timeout)) if timeout is not None else self._close_timeout_seconds
        deadline = time.monotonic() + budget
        with self._lock:
            self._closing = True
            workers = self._all_workers_locked()
            self._custom_overflow.clear()
            self._idle_overflow.clear()
        threads = [w.begin_close(bounded=True) for w in workers]
        for thread in threads:
            if thread is not None and thread is not threading.current_thread():
                thread.join(timeout=max(0.0, deadline - time.monotonic()))
        return not any(thread and thread.is_alive() for thread in threads)

    def wait_closed(self) -> None:
        # 首次 close 可能被中断，补发关闭请求，并以管线退出信号确认资源已交还。
        with self._lock:
            self._closing = True
            workers = self._all_workers_locked()
        threads = [worker.begin_close() for worker in workers]
        for worker, thread in zip(workers, threads):
            if thread is not None:
                worker._exited.wait()
                thread.join()


_SinkDispatcher = _SinkRouter
