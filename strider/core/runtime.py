"""RuntimeExecutor 编排启动、运行和结果发布。保留原运行时导入入口。"""

import copy
import inspect
import threading
import time
import warnings
from collections.abc import Iterable
from contextlib import nullcontext
from typing import TYPE_CHECKING, Any, Callable, Dict, List, Optional, Set, Tuple

if TYPE_CHECKING:
    from strider.control.recovery import RunContext
    from strider.control.seed_stream import RecoverySeedStream

from strider.core.base_parser import RunParser as RunParser, WorkerParser as WorkerParser
from strider.core.delivery import (
    CommitOutcome as CommitOutcome,
    LoadedLeaseTask as LoadedLeaseTask,
    PreparedLeaseOutput as PreparedLeaseOutput,
    ResponseTracker as ResponseTracker,
    TaskResultManager as TaskResultManager,
)
from strider.core.delivery_commit import (
    ChildPublishStatus as ChildPublishStatus,
    ChildRequestPublisher as ChildRequestPublisher,
    CommitCoordinator as CommitCoordinator,
    _DETERMINISTIC_CHILD_REJECT_ERRORS as _DETERMINISTIC_CHILD_REJECT_ERRORS,  # noqa: F401
)
from strider.core.delivery_snapshot import TaskResult as TaskResult
from strider.core.event_identity import deferred_child_identity as deferred_child_identity
from strider.core.events import (
    CompensationEvent as CompensationEvent,
    DEFERRED_CHILD_PUBLISH_HANDLER as DEFERRED_CHILD_PUBLISH_HANDLER,
    EventBackpressureRetryError as EventBackpressureRetryError,
    EventHandlerRegistry as EventHandlerRegistry,
    EventOutboxDispatcher,
    EventOutboxStore as EventOutboxStore,
    EventStatus as EventStatus,
    InMemoryEventOutboxStore as InMemoryEventOutboxStore,
    NotificationEvent as NotificationEvent,
    PostCommitEvent as PostCommitEvent,
    RedisEventOutboxStore as RedisEventOutboxStore,
    RuntimeEvent,
    TaskStateEvent as TaskStateEvent,
)
from strider.core.exceptions import (
    MigrationError,
    RequestExecutionError as RequestExecutionError,
    RunIdMismatchError as RunIdMismatchError,
    TaskResultConflictError as TaskResultConflictError,
)
from strider.core.lease_processor import (
    LeaseFailureHandler as LeaseFailureHandler,
    LeaseRequestLoader as LeaseRequestLoader,
    _invoke_error_hook as _invoke_error_hook,  # noqa: F401
    _materialize_hook_results as _materialize_hook_results,  # noqa: F401
)
from strider.core.runtime_config import (
    MysqlConfig as MysqlConfig,
    PipelineConfig as PipelineConfig,
    QueueBackendType as QueueBackendType,
    RedisConfig as RedisConfig,
    RetryConfig as RetryConfig,
    RuntimeConfig as RuntimeConfig,
    TransportConfig as TransportConfig,
    _DEFAULT_RENDER_DOWNLOADER as _DEFAULT_RENDER_DOWNLOADER,  # noqa: F401
    _DEFAULT_USERAGENT as _DEFAULT_USERAGENT,  # noqa: F401
    _parse_redis_host_port as _parse_redis_host_port,  # noqa: F401
)
from strider.core.runtime_context import RuntimeContext, _InMemoryItemDedup as _InMemoryItemDedup
from strider.core.runtime_results import (
    HookEvent as HookEvent,
    RunResult,
    RuntimeLifecycle as RuntimeLifecycle,
    RuntimeStats,
    compute_run_result,
)
from strider.core.runtime_shutdown import _ExecutorShutdown
from strider.core.runtime_worker import ParserWorker, _MAX_REQUEST_SYNC_DEPTH as _MAX_REQUEST_SYNC_DEPTH
from strider.core.schema_limits import (
    MAX_RUN_ID_LENGTH as MAX_RUN_ID_LENGTH,
    validate_bounded_identifier as validate_bounded_identifier,
)
from strider.core.serialization import ParserRegistry as ParserRegistry
from strider.dedup.redis_item_dedup import (
    RedisItemDedup as RedisItemDedup,
    is_distributed_item_dedup as is_distributed_item_dedup,
)
from strider.network.downloader import (
    CurlCffiDownloader as CurlCffiDownloader,
    CurlCffiSessionDownloader as CurlCffiSessionDownloader,
)
from strider.network.downloader._curl_cffi import (
    SUPPORTED_CURL_CFFI_CONFIG_KEYS as SUPPORTED_CURL_CFFI_CONFIG_KEYS,
)
from strider.network.downloader.base import Downloader as Downloader, RenderDownloader as RenderDownloader
from strider.network.downloader.errors import UnsupportedTransportOption as UnsupportedTransportOption
from strider.network.item import Item
from strider.network.request import Request
from strider.pipelines import (
    BasePipeline as BasePipeline,
    DELIVERY_GUARANTEE_NATIVE_IDEMPOTENT as DELIVERY_GUARANTEE_NATIVE_IDEMPOTENT,
    DELIVERY_GUARANTEE_TRANSACTIONAL as DELIVERY_GUARANTEE_TRANSACTIONAL,
)
from strider.pipelines.delivery import (
    SinkCircuitOpenError as SinkCircuitOpenError,
    SinkCommitResult as SinkCommitResult,
    SinkCommitStatus as SinkCommitStatus,
    SinkCommitUncertaintyError as SinkCommitUncertaintyError,
    SinkInFlightTimeoutError as SinkInFlightTimeoutError,
    SinkTimeoutError as SinkTimeoutError,
)
from strider.pipelines.identity import (
    compute_pipeline_config_version as compute_pipeline_config_version,
    resolve_pipeline_id,
)
from strider.pipelines.receipt import (
    IdempotentPipelineWrapper as IdempotentPipelineWrapper,
    SinkReceiptStore as SinkReceiptStore,
    StaleFencingTokenError as StaleFencingTokenError,
)
from strider.pipelines.sink_router import (
    _PerSinkWorker as _PerSinkWorker,  # noqa: F401
    _SinkCircuitBreaker as _SinkCircuitBreaker,  # noqa: F401
    _SinkDispatcher as _SinkDispatcher,  # noqa: F401
    _SinkRouter as _SinkRouter,  # noqa: F401
    buckets_from_item_events as _buckets_from_item_events,  # noqa: F401
    chunk_rows as _chunk_rows,  # noqa: F401
    compute_children_digest as _compute_children_digest,  # noqa: F401
    compute_chunk_digest as _compute_chunk_digest,  # noqa: F401
    compute_result_digest as _compute_result_digest,  # noqa: F401
    execute_buckets_for_pipelines as _execute_buckets_for_pipelines,  # noqa: F401
    execute_pipelines_for_items as _execute_pipelines_for_items,  # noqa: F401
    normalize_items_into_buckets as _normalize_items_into_buckets,  # noqa: F401
)
from strider.queue.base import (
    InMemoryLeaseQueue as InMemoryLeaseQueue,
    Lease as Lease,
    LeaseRenewer as LeaseRenewer,
    QueueBackend as QueueBackend,
    QueueCapabilities as QueueCapabilities,
    QueueCapabilityError as QueueCapabilityError,
    QueueConnectionError,
    QueueDeliveryReceipt as QueueDeliveryReceipt,
    QueueFullError,
    QueueGovernanceConfig as QueueGovernanceConfig,
    QueueState as QueueState,
    QueueStats as QueueStats,
    UncertaintyRecord as UncertaintyRecord,
)
from strider.utils.log import log
from strider.utils.redact import (
    QueueFieldEncryptor as QueueFieldEncryptor,
    redact_exception,
    redact_text as redact_text,
    redact_url as redact_url,
    redact_value as redact_value,
)


_pipeline_stable_id = resolve_pipeline_id


_SINK_STOP_SENTINEL = object()


class RuntimeExecutor(_ExecutorShutdown):
    """Runs a RuntimeContext with owned ParserWorker + Reaper threads and clean shutdown."""

    def __init__(
        self, context: RuntimeContext, *, close_seed_parsers: Optional[Callable[[], None]] = None,
        run_context: Optional["RunContext"] = None,
    ):
        self.context = context
        self.run_context = run_context
        self.recovery_stream: Optional["RecoverySeedStream"] = None
        self._close_seed_parsers = close_seed_parsers
        self._stop_event = threading.Event()
        self._state_lock = threading.Lock()
        self._workers: List[ParserWorker] = []
        self._reaper_thread: Optional[threading.Thread] = None
        self._seed_thread: Optional[threading.Thread] = None
        self._main_thread: Optional[threading.Thread] = None
        self._seeding_done = threading.Event()
        self._seed_error: Optional[BaseException] = None
        self._seeded_count: int = 0
        self._started_event = threading.Event()
        self._status = "created"
        self._execution_status = "created"
        self._result: Optional[RunResult] = None
        self._graceful_stop = True
        self._stop_requested = False
        self._input_finished = False
        self._init_shutdown()
        self._result_finalized = False
        self._started_parsers: List[str] = []
        self._run_primary_parsers: Dict[str, Any] = {}
        self._parsers_started = False
        self._parsers_start_error: Optional[BaseException] = None
        self._parsers_started_event = threading.Event()
        self._event_dispatcher: Optional[EventOutboxDispatcher] = None
        self.error: Optional[Exception] = None


    def wait_parsers_started(self, timeout: float = 5.0) -> bool:
        """Block until run-level `_start_parsers()` finishes populating `run_state`."""
        return self._parsers_started_event.wait(timeout=timeout)

    def wait_started(self, timeout: float = 5.0) -> bool:
        """Block until parsers, workers, and seeder have finished starting."""
        return self._started_event.wait(timeout=timeout)

    @property
    def worker_count(self) -> int:
        return len(self._workers)

    def is_idle(self) -> bool:
        """Return True iff at least one worker exists and all workers are currently idle."""
        workers = list(self._workers)
        return bool(workers) and all(w.is_idle for w in workers)

    def stats(self) -> RuntimeStats:
        """Return a consistent public snapshot of runtime workers, counters, and queue backlog."""
        workers = list(self._workers)
        alive = sum(1 for w in workers if w.is_alive())
        idle = sum(1 for w in workers if w.is_idle)
        q_stats = self.context.queue.stats()
        return RuntimeStats(
            status=self.status,
            worker_count=len(workers),
            alive_workers=alive,
            idle_workers=idle,
            seeding_done=self._seeding_done.is_set(),
            seeded_count=int(self._seeded_count),
            succeeded=int(self.context.succeeded_count),
            failed=int(self.context.failed_count),
            stale=int(self.context.stale_count),
            uncertain=int(self.context.uncertain_count),
            queue=q_stats,
            enqueue_attempted=int(self.context.enqueue_attempted),
            enqueue_inserted=int(self.context.enqueue_inserted),
            enqueue_duplicate=int(self.context.enqueue_duplicate),
        )

    def ensure_parsers_started(self) -> None:
        """Idempotently invoke run-level `_start_parsers()` once; concurrent callers wait until ready."""
        with self._state_lock:
            if self._parsers_started:
                should_run = False
            else:
                self._parsers_started = True
                should_run = True
        if not should_run:
            self._parsers_started_event.wait()
            if self._parsers_start_error is not None:
                raise self._parsers_start_error
            return
        try:
            self._start_parsers()
        except BaseException as exc:
            self._parsers_start_error = exc
            raise

    @property
    def status(self) -> str:
        with self._state_lock:
            if self._stop_requested and self._status in ("created", "running"):
                return "stopping"
            return self._status

    @property
    def result(self) -> Optional[RunResult]:
        with self._state_lock:
            return self._result

    def _compute_run_result(
        self,
        execution_status: str,
        *,
        ignore_active_tasks: bool = False,
    ) -> Tuple[RunResult, str]:
        return compute_run_result(
            self.context, execution_status,
            shutdown_incomplete=bool(self.shutdown_incomplete),
            ignore_active_tasks=ignore_active_tasks,
        )

    def _capture_run_result(
        self,
        *,
        finalized: bool = False,
        ignore_active_tasks: bool = False,
    ) -> RunResult:
        with self._state_lock:
            if not finalized and self._result_finalized and self._result is not None:
                return self._result
            exec_st = self._execution_status
            if exec_st not in ("succeeded", "failed", "stopped"):
                exec_st = "stopped" if self._stop_requested else "failed"
        run_res, resolved_status = self._compute_run_result(
            exec_st, ignore_active_tasks=ignore_active_tasks
        )
        with self._state_lock:
            if not finalized and self._result_finalized and self._result is not None:
                return self._result
            self._result = run_res
            self._status = resolved_status
            if finalized:
                self._result_finalized = True
        return run_res

    @staticmethod
    def _invoke_optional_arg_hook(hook: Callable, run_state: Any) -> Any:
        try:
            sig = inspect.signature(hook)
            params = [
                p
                for p in sig.parameters.values()
                if p.kind
                in (
                    inspect.Parameter.POSITIONAL_ONLY,
                    inspect.Parameter.POSITIONAL_OR_KEYWORD,
                    inspect.Parameter.VAR_POSITIONAL,
                )
            ]
        except (TypeError, ValueError):
            params = []
        if params:
            return hook(run_state)
        return hook()

    @staticmethod
    def _capture_attr_snapshots(attrs: Dict[str, Any]) -> Dict[str, Tuple[bool, Any]]:
        snaps: Dict[str, Tuple[bool, Any]] = {}
        for k, v in attrs.items():
            if k.startswith("__") and k.endswith("__"):
                continue
            try:
                snaps[k] = (True, copy.deepcopy(v))
            except Exception:
                snaps[k] = (False, None)
        return snaps

    @staticmethod
    def _snapshot_factory_run_state(
        before_dict: Dict[str, Any],
        after_dict: Dict[str, Any],
        before_snapshots: Optional[Dict[str, Tuple[bool, Any]]] = None,
    ) -> Dict[str, Any]:
        diff: Dict[str, Any] = {}
        snaps = before_snapshots or {}
        for k, v in after_dict.items():
            if k.startswith("__") and k.endswith("__"):
                continue
            if k not in before_dict or before_dict[k] is not v:
                diff[k] = v
                continue
            has_snap, snap_val = snaps.get(k, (False, None))
            if has_snap:
                try:
                    changed = bool(snap_val != v)
                except Exception:
                    changed = False
                if changed:
                    diff[k] = v
        return diff

    def _start_parsers(self) -> None:
        """
        Execute run-level startup hooks (`RunParser.start()` or `BaseParser.start_callback()`).
        - For factory parsers, runs `start_callback()` on a single run-scoped primary instance
          and snapshots mutated attributes into `run_state` so all worker instances inherit them.
        - Fails the Run by default when `fail_on_start_callback_error=True`.
        """
        cfg = self.context.config
        registry = self.context.parser_registry
        try:
            for parser_name in registry.names():
                try:
                    if registry.is_run_parser(parser_name):
                        rp = registry.get_run_parser(parser_name)
                        run_state = rp.start()
                        self.context.set_run_state(parser_name, run_state)
                    elif registry.has_factory(parser_name):
                        primary, _ = registry.create_worker_instance(
                            parser_name, worker_id=f"{cfg.spider_name}-run-primary"
                        )
                        v2_bindings = self.context.get_v2_parser_bindings()
                        if v2_bindings:
                            for bk, bv in v2_bindings.items():
                                try:
                                    setattr(primary, bk, bv)
                                except Exception:
                                    pass
                        open_fn = getattr(primary, "open", None)
                        if callable(open_fn):
                            try:
                                open_fn()
                            except Exception:
                                if hasattr(primary, "close") and callable(primary.close):
                                    try:
                                        primary.close()
                                    except Exception:
                                        pass
                                raise
                        self._run_primary_parsers[parser_name] = primary
                        before_dict = dict(getattr(primary, "__dict__", {}))
                        before_snaps = self._capture_attr_snapshots(before_dict)
                        hook = getattr(primary, "start_callback", None)
                        if callable(hook):
                            hook()
                        after_dict = dict(getattr(primary, "__dict__", {}))
                        run_state = self._snapshot_factory_run_state(
                            before_dict, after_dict, before_snapshots=before_snaps
                        )
                        self.context.set_run_state(parser_name, run_state)
                    else:
                        parser = registry.get(parser_name)
                        hook = getattr(parser, "start_callback", None)
                        if callable(hook):
                            hook()
                    self._started_parsers.append(parser_name)
                except Exception as exc:
                    redacted = redact_exception(exc)
                    if cfg.fail_on_start_callback_error:
                        log.error("Parser %s start failed (aborting run): %s", parser_name, redacted)
                        raise
                    log.warning("Parser %s start error (continuing per config): %s", parser_name, redacted)
        finally:
            self._parsers_started_event.set()


    def seed_start_requests(
        self,
        *,
        wait_on_full: bool = False,
        backpressure_interval: float = 0.01,
    ) -> int:
        stream = self.recovery_stream
        if self.run_context is not None and stream is None:
            raise RuntimeError("恢复投种必须绑定已激活的控制执行")
        if stream is not None and not stream.context.should_seed:
            return 0
        seeded = 0
        cfg = self.context.config
        registry = self.context.parser_registry
        item_flush_size = max(1, int(cfg.pipeline.batch_max_size or 100))

        def _flush_seed_items(
            p_name: str, items_buf: List[Item], batch_idx: int
        ) -> None:
            if not items_buf:
                return
            seed_req_id = (
                f"{self.context.run_id}:seed:{p_name}"
                if batch_idx == 0
                else f"{self.context.run_id}:seed:{p_name}:{batch_idx}"
            )
            ok = self.context.commit_items(
                items_buf,
                request_id=seed_req_id,
                lease_token="",
                committed_pipelines=set(),
                stop_event=self._stop_event,
            )
            if not ok:
                raise RuntimeError(
                    f"Failed to commit seed items from {p_name}.start_requests"
                )
            items_buf.clear()

        for parser_name in registry.names():
            if self._stop_event.is_set():
                break
            owned_temp = False
            parser: Any = None
            seed_items: List[Item] = []
            seed_item_batch_idx = 0
            seed_item_flush_size: Optional[int] = None
            seed_callbacks: List[Callable] = []
            seed_events: List[RuntimeEvent] = []
            results_iter: Any = None
            lock_ctx: Any = nullcontext()
            try:
                if registry.is_run_parser(parser_name):
                    rp = registry.get_run_parser(parser_name)
                    results = self._invoke_optional_arg_hook(
                        rp.seed, self.context.get_run_state(parser_name)
                    )
                elif parser_name in self._run_primary_parsers:
                    parser = self._run_primary_parsers[parser_name]
                    results = parser.start_requests()
                else:
                    parser, owned_temp, shared_lock = registry.create_seed_parser(
                        parser_name,
                        worker_id=f"{cfg.spider_name}-seed",
                        run_state=self.context.get_run_state(parser_name),
                        v2_bindings=self.context.get_v2_parser_bindings(),
                    )
                    lock_ctx = shared_lock if shared_lock is not None else nullcontext()
                    with lock_ctx:
                        results = parser.start_requests()

                if stream is not None and results is None:
                    raise ValueError("恢复投种须返回可观测耗尽的请求序列")
                if results is not None and not isinstance(results, Iterable):
                    raise TypeError(
                        f"{parser_name}.start_requests/seed must return an iterable"
                    )

                now_seed_ts = time.time()
                if results is not None:
                    results_iter = iter(results)
                    while not self._stop_event.is_set():
                        with lock_ctx:
                            try:
                                res = next(results_iter)
                            except StopIteration:
                                break
                        if stream is not None and not isinstance(res, Request):
                            raise ValueError("冻结种子序列只接受 Request")
                        if isinstance(res, Request):
                            res.parser_name = res.parser_name or parser_name
                            explicit_seed_id = getattr(res, "request_id", None)
                            dedup_filtered = (
                                not explicit_seed_id
                                and cfg.enable_request_filter
                                and bool(getattr(res, "filter_repeat", True))
                            )
                            seed_req_id = (
                                f"fp_{res.compute_fingerprint()}"
                                if dedup_filtered
                                else explicit_seed_id
                            )
                            backoff = max(0.002, float(backpressure_interval))
                            while not self._stop_event.is_set():
                                try:
                                    enqueue_with_status = getattr(
                                        self.context.queue,
                                        "enqueue_request_with_status",
                                        None,
                                    )
                                    if stream is not None:
                                        inserted = stream.enqueue(res, cfg.retry.max_retries)
                                    elif callable(enqueue_with_status):
                                        _, inserted = enqueue_with_status(
                                            res,
                                            request_id=seed_req_id,
                                            run_id=self.context.run_id,
                                            max_retries=cfg.retry.max_retries,
                                            log_duplicate=not dedup_filtered,
                                        )
                                    else:
                                        self.context.queue.enqueue_request(
                                            res,
                                            request_id=seed_req_id,
                                            run_id=self.context.run_id,
                                            max_retries=cfg.retry.max_retries,
                                            log_duplicate=not dedup_filtered,
                                        )
                                        inserted = True
                                    self.context.record_enqueue(inserted=bool(inserted))
                                    if inserted:
                                        seeded += 1
                                        self._seeded_count += 1
                                    break
                                except QueueFullError:
                                    if not wait_on_full:
                                        raise
                                    if self._stop_event.wait(backoff):
                                        break
                                    backoff = min(0.05, backoff * 1.5)
                        elif isinstance(res, Item):
                            if seed_item_flush_size is None:
                                store = self.context.receipt_store
                                layout_fn = getattr(store, "get_or_create_seed_batch_size", None)
                                seed_item_flush_size = (
                                    layout_fn(
                                        self.context.run_id,
                                        f"{self.context.run_id}:seed:{parser_name}",
                                        item_flush_size,
                                    ) if callable(layout_fn) else item_flush_size
                                )
                            seed_items.append(res)
                            if len(seed_items) >= seed_item_flush_size:
                                _flush_seed_items(
                                    parser_name, seed_items, seed_item_batch_idx
                                )
                                seed_item_batch_idx += 1
                        elif isinstance(res, RuntimeEvent):
                            seed_events.append(
                                res.bind_context(
                                    run_id=self.context.run_id,
                                    request_id=f"{self.context.run_id}:seed:{parser_name}",
                                    parser_name=parser_name,
                                    scope="seed",
                                    logical_index=len(seed_events),
                                    now=now_seed_ts,
                                )
                            )
                        elif callable(res):
                            if not cfg.allow_non_durable_callbacks:
                                raise MigrationError(
                                    f"{parser_name}.start_requests/seed yielded a non-durable callable. "
                                    "Yield a durable RuntimeEvent (PostCommitEvent, NotificationEvent, TaskStateEvent) "
                                    "instead, or pass allow_non_durable_callbacks=True temporarily during migration."
                                )
                            warnings.warn(
                                f"{parser_name}.start_requests/seed yielded a non-durable callable "
                                "under allow_non_durable_callbacks=True (best-effort only; planned for removal in 1.0.0).",
                                DeprecationWarning,
                                stacklevel=2,
                            )
                            seed_callbacks.append(res)
                        elif res is not None:
                            raise TypeError(
                                f"start_requests must yield Request, Item, RuntimeEvent, or callable, got {type(res).__name__}"
                            )

                if not self._stop_event.is_set():
                    if seed_items:
                        _flush_seed_items(parser_name, seed_items, seed_item_batch_idx)
                        seed_item_batch_idx += 1

                    if seed_events:
                        self.context.stage_runtime_events(seed_events)

                    for cb in seed_callbacks:
                        if self._stop_event.is_set():
                            break
                        cb_name = getattr(cb, "__name__", type(cb).__name__)
                        try:
                            cb()
                            self.context.record_hook_event(
                                request_id=f"{self.context.run_id}:seed:{parser_name}",
                                parser_name=parser_name,
                                hook_type="seed_callback",
                                status="succeeded",
                                details={"callback": cb_name},
                            )
                        except Exception as cb_exc:
                            redacted_cb = redact_exception(cb_exc)
                            self.context.record_hook_event(
                                request_id=f"{self.context.run_id}:seed:{parser_name}",
                                parser_name=parser_name,
                                hook_type="seed_callback",
                                status="failed",
                                error=redacted_cb,
                                details={"callback": cb_name},
                            )
                            raise
            finally:
                close_iter = getattr(results_iter, "close", None)
                if callable(close_iter):
                    try:
                        with lock_ctx:
                            close_iter()
                    except Exception:
                        pass
                registry.close_seed_parser(parser_name, parser, owned=owned_temp)
        if stream is not None and not self._stop_event.is_set():
            stream.finish()
        return seeded

    def _seed_producer_loop(self) -> None:
        try:
            self.seed_start_requests(wait_on_full=True)
        except BaseException as exc:
            with self._state_lock:
                self._seed_error = exc
            self._stop_event.set()
        finally:
            self._seeding_done.set()
            self._mark_owned_thread_exited("seed")

    def _reaper_loop(self) -> None:
        cfg = self.context.config
        try:
            while not self._stop_event.wait(cfg.retry.reap_interval_seconds):
                try:
                    detailed_reap = getattr(self.context.queue, "_reap_expired_detailed", None)
                    reaped_dead_ids: List[str] = []
                    if callable(detailed_reap):
                        _, dead_n, reaped_dead_ids = detailed_reap(
                            retry_delay_seconds=cfg.retry.retry_delay_seconds
                        )
                    else:
                        _, dead_n = self.context.queue.reap_expired(
                            retry_delay_seconds=cfg.retry.retry_delay_seconds
                        )
                    # The reaper may be serving a different run. Built-in queues
                    # already recorded the outcome for the payload's actual owner.
                    if dead_n > 0 and (self.context._on_task_finished is not None or
                                       not callable(getattr(self.context.queue, "get_run_outcomes", None))):
                        notified_ids: Set[str] = set()
                        if reaped_dead_ids:
                            for rid in reaped_dead_ids:
                                self.context.notify_task_finished(
                                    rid,
                                    "dead",
                                    "lease expired and max_retries exhausted",
                                )
                                notified_ids.add(rid)
                        # A full inventory also includes concurrent NACKs whose
                        # failed_request hooks may still be staging task intent.
                        if dead_n > len(notified_ids):
                            q_gov = getattr(self.context.queue, "governance", None)
                            max_lim = int(
                                getattr(q_gov, "max_reap_limit", None)
                                or cfg.queue_governance.max_reap_limit
                                or 1000
                            )
                            stats_now = self.context.queue.stats()
                            fetch_lim = min(max_lim, max(100, int(stats_now.dead or dead_n)))
                            for dl_entry in self.context.queue.get_dead_letters(limit=fetch_lim):
                                with self.context._stats_lock:
                                    if dl_entry.request_id in self.context._pending_nacks:
                                        continue
                                if dl_entry.request_id not in notified_ids:
                                    self.context.notify_task_finished(
                                        dl_entry.request_id,
                                        "dead",
                                        dl_entry.last_error
                                        or "lease expired and max_retries exhausted",
                                    )
                                    notified_ids.add(dl_entry.request_id)
                        if dead_n > len(notified_ids):
                            self.context.record_anonymous_dead(dead_n - len(notified_ids))
                    ttl = cfg.queue_governance.dead_letter_ttl_seconds
                    if ttl is None:
                        q_gov = getattr(self.context.queue, "governance", None)
                        ttl = getattr(q_gov, "dead_letter_ttl_seconds", None)
                    if ttl is not None:
                        self.context.queue.purge_expired_dead_letters(max_age_seconds=ttl)
                except Exception as exc:
                    log.warning("Queue V2 reaper transient error: %s", redact_exception(exc))
        finally:
            self._mark_owned_thread_exited("reaper")

    def finish_input(self) -> None:
        """
        Signal normal input exhaustion for a `keep_alive=True` executor so it drains
        remaining work cleanly and concludes with `execution_status='succeeded'` rather
        than `stopped`/`incomplete`.
        """
        self._input_finished = True

    def stop(self, *, graceful: bool = True) -> None:
        """Async-signal-safe stop (lock-free so signal handlers can never self-deadlock)."""
        if not graceful:
            self._graceful_stop = False
        self._stop_requested = True
        self._stop_event.set()


    def run_blocking(self, *, seed: bool = True) -> None:
        stream = self.recovery_stream
        if (self.run_context is not None and stream is None) or (stream and seed != stream.context.should_seed):
            raise RuntimeError("恢复执行未绑定控制身份或投种模式错误")
        cfg = self.context.config
        self.context._set_executor_owns_close(True)
        early_stop = False
        with self._state_lock:
            if self._stop_event.is_set() or self._stop_requested:
                self._status = "stopped"
                self._execution_status = "stopped"
                early_stop = True
            else:
                self._status = "running"
                self._execution_status = "running"
        if early_stop:
            self._seeding_done.set()
            self._started_event.set()
            self._finalize_run_resources()
            return

        all_workers_exited = True
        try:
            log.info(
                "Starting RuntimeExecutor run_id=%s config=%s",
                self.context.run_id,
                cfg.sanitized_dict(),
            )
            if stream and stream.group:
                while not self._stop_event.is_set() and not stream.arrive():
                    self._stop_event.wait(0.05)
                if self._stop_event.is_set():
                    self._started_event.set()
                    self._seeding_done.set()
                    with self._state_lock:
                        self._status = self._execution_status = "stopped"
                    return
            self.ensure_parsers_started()
            recover = getattr(self.context.queue, "recover_pending_publishes", None)
            if callable(recover):
                try:
                    recover()
                except QueueConnectionError as exc:
                    log.warning("Pending publish recovery will retry: %s", redact_exception(exc))
            min_idem_retention = max(
                float(cfg.queue_governance.completed_tombstone_ttl_seconds or 0.0),
                float(cfg.queue_governance.progress_ttl_seconds or 0.0),
            )
            self._event_dispatcher = EventOutboxDispatcher(
                self.context.event_outbox,
                self.context.event_handlers,
                worker_id=f"{cfg.spider_name}-event-outbox",
                poll_interval=cfg.event_outbox_poll_interval,
                lease_seconds=cfg.event_outbox_lease_seconds,
                retry_backoff_seconds=cfg.event_outbox_retry_backoff_seconds,
                record_hook_event=self.context.record_hook_event,
                succeeded_retention_seconds=cfg.event_outbox_succeeded_retention_seconds,
                dead_retention_seconds=cfg.event_outbox_dead_retention_seconds,
                min_idempotency_retention_seconds=min_idem_retention,
            )
            self.context._on_events_staged = self._event_dispatcher.wake
            # 超时返回后仍须等处理器及续租退出，由停止回调释放分片并通知调用方。
            self._event_dispatcher.start(daemon=False)

            worker_count = max(1, cfg.thread_count)
            with self._state_lock:
                self._remaining_workers = 0
            self._workers = [
                ParserWorker(
                    worker_id=f"{cfg.spider_name}-worker-{idx}",
                    context=self.context,
                    stop_event=self._stop_event,
                    on_exit=self._on_worker_exit,
                )
                for idx in range(worker_count)
            ]
            all_workers_exited = False
            for worker in self._workers:
                with self._state_lock:
                    self._remaining_workers += 1
                try:
                    worker.start()
                except BaseException:
                    with self._state_lock:
                        self._remaining_workers = max(0, self._remaining_workers - 1)
                    raise

            self._reaper_thread = threading.Thread(
                target=self._reaper_loop,
                name=f"{cfg.spider_name}-reaper",
                daemon=True,
            )
            with self._state_lock:
                self._reaper_thread_active = True
            try:
                self._reaper_thread.start()
            except BaseException:
                with self._state_lock:
                    self._reaper_thread_active = False
                raise

            self._seed_error = None
            if seed:
                self._seeding_done.clear()
                self._seed_thread = threading.Thread(
                    target=self._seed_producer_loop,
                    name=f"{cfg.spider_name}-seeder",
                    daemon=True,
                )
                with self._state_lock:
                    self._seed_thread_active = True
                try:
                    self._seed_thread.start()
                except BaseException:
                    with self._state_lock:
                        self._seed_thread_active = False
                    raise
            else:
                self._seeding_done.set()

            self._started_event.set()

            while not self._stop_event.is_set():
                if self._seed_error is not None:
                    raise self._seed_error
                if not cfg.keep_alive or self._input_finished:
                    seq_before = self.context.deferred_stage_seq()
                    seeding_done = self._seeding_done.is_set()
                    if stream and stream.group:
                        if seed:
                            stream.maintain_membership()
                        else:
                            seeding_done = stream.observed_exhaustion()
                    has_deferred = self.context.has_pending_deferred_children()
                    if (
                        has_deferred
                        and self._event_dispatcher is not None
                        and not self._event_dispatcher.is_in_backpressure_backoff()
                    ):
                        self._event_dispatcher.wake()
                    try:
                        stats = self.context.queue.stats()
                        recover = getattr(self.context.queue, "recover_pending_publishes", None)
                        if stats.active == 0 and callable(recover):
                            recover()
                            stats = self.context.queue.stats()
                    except QueueConnectionError as exc:
                        log.warning(
                            "RuntimeExecutor stats transient error: %s",
                            redact_exception(exc),
                        )
                        self._stop_event.wait(0.2)
                        continue
                    if (
                        seeding_done
                        and stats.active == 0
                        and not has_deferred
                        and self.is_idle()
                    ):
                        # P0/P2: Double-check deferred-child sequence, durable Outbox deferred_child
                        # events (crash recovery), and queue after observing idle so workers are
                        # never shut down while deferred children await publication.
                        outbox_pending, outbox_err = (
                            self.context._inspect_pending_deferred_children(
                                include_outbox=True
                            )
                        )
                        if outbox_err:
                            if self._workers and all(
                                not w.is_alive() for w in self._workers
                            ):
                                raise RuntimeError(
                                    f"All {len(self._workers)} ParserWorker threads exited while "
                                    "deferred-child outbox verification is unavailable"
                                )
                            # Fail-closed without waking dispatcher: back off like QueueConnectionError.
                            self._stop_event.wait(0.2)
                            continue
                        if (
                            outbox_pending
                            or self.context.deferred_stage_seq() != seq_before
                            or not self.is_idle()
                        ):
                            if (
                                self._event_dispatcher is not None
                                and not self._event_dispatcher.is_in_backpressure_backoff()
                            ):
                                self._event_dispatcher.wake()
                            if (
                                outbox_pending
                                and self._workers
                                and all(not w.is_alive() for w in self._workers)
                            ):
                                raise RuntimeError(
                                    f"All {len(self._workers)} ParserWorker threads exited while "
                                    "deferred child events remain pending"
                                )
                            self._stop_event.wait(0.01)
                            continue
                        try:
                            recheck_stats = self.context.queue.stats()
                            publications_pending = self.context.has_unfinished_publications()
                        except QueueConnectionError:
                            self._stop_event.wait(0.2)
                            continue
                        recheck_pending, recheck_outbox_err = (
                            self.context._inspect_pending_deferred_children(
                                include_outbox=True
                            )
                        )
                        if recheck_outbox_err:
                            if self._workers and all(
                                not w.is_alive() for w in self._workers
                            ):
                                raise RuntimeError(
                                    f"All {len(self._workers)} ParserWorker threads exited while "
                                    "deferred-child outbox verification is unavailable"
                                )
                            self._stop_event.wait(0.2)
                            continue
                        if (
                            recheck_stats.active > 0
                            or publications_pending
                            or recheck_pending
                            or self.context.deferred_stage_seq() != seq_before
                        ):
                            self._stop_event.wait(0.01)
                            continue
                        if self._seed_error is not None:
                            raise self._seed_error
                        break
                    if (
                        (stats.active > 0 or not seeding_done or has_deferred)
                        and self._workers
                        and all(not w.is_alive() for w in self._workers)
                    ):
                        raise RuntimeError(
                            f"All {len(self._workers)} ParserWorker threads exited while "
                            f"{stats.active} tasks remain active"
                        )
                self._stop_event.wait(0.05)

            if self._seed_error is not None:
                raise self._seed_error

            with self._state_lock:
                if self.error is not None:
                    final_status = "failed"
                elif self._stop_event.is_set() or self._stop_requested:
                    final_status = "stopped"
                else:
                    final_status = "succeeded"
                graceful = self._graceful_stop
                self._stop_event.set()
            join_timeout = (
                cfg.grace_period_seconds
                if graceful
                else min(0.1, max(0.01, cfg.grace_period_seconds))
            )
            all_workers_exited = self._join_owned_threads(timeout=join_timeout)
            with self._state_lock:
                self._execution_status = final_status
                self._status = final_status
        except BaseException as exc:
            self._started_event.set()
            if isinstance(exc, Exception):
                self.error = exc
            with self._state_lock:
                graceful = self._graceful_stop
                exec_st = "failed" if isinstance(exc, Exception) else "stopped"
                self._execution_status = exec_st
                self._status = exec_st
                self._stop_event.set()
            join_timeout = (
                cfg.grace_period_seconds
                if graceful
                else min(0.1, max(0.01, cfg.grace_period_seconds))
            )
            all_workers_exited = self._join_owned_threads(timeout=join_timeout)
            raise
        finally:
            self._finish_after_join(all_workers_exited)

    def start_run(self, *, seed: bool = True):
        from strider.control.models import RunHandle

        self._main_thread = threading.Thread(
            target=self.run_blocking,
            kwargs={"seed": seed},
            name=f"{self.context.config.spider_name}-runtime",
            daemon=False,
        )
        # 句柄交给调用方时，运行线程可能尚未执行 run_blocking 的第一行。
        self.context._set_executor_owns_close(True)
        try:
            self._main_thread.start()
        except BaseException:
            self.context._set_executor_owns_close(False)
            raise
        return RunHandle(self, self._main_thread)
