"""TaskBatchRunner 负责接线和运行批次。保留历史导入及可覆盖的回调方法。"""

import threading
import time
from collections.abc import Mapping
from contextlib import contextmanager, nullcontext
from dataclasses import replace
from typing import Any, Callable, Dict, List, Optional, Set, Tuple

from strider.core.event_identity import event_receipt_signature as event_receipt_signature
from strider.core.events import (
    EventBackpressureRetryError as EventBackpressureRetryError,
    EventHandlerRegistry,
    EventOutboxStore,
    EventStatus as EventStatus,
    RuntimeEvent,
    TASK_STATE_EVENT_HANDLER,
    bind_runtime_event_with_task_context as bind_runtime_event_with_task_context,
)
from strider.core.exceptions import MigrationError as MigrationError
from strider.core.runtime import RuntimeExecutor
from strider.core.runtime_config import MysqlConfig as MysqlConfig, RedisConfig as RedisConfig, RuntimeConfig
from strider.core.runtime_context import RuntimeContext
from strider.core.runtime_results import RunResult
from strider.core.schema_limits import (
    MAX_BATCH_NAME_LENGTH as MAX_BATCH_NAME_LENGTH,
    MAX_CLAIM_OWNER_LENGTH,
    MAX_CLAIM_TOKEN_LENGTH as MAX_CLAIM_TOKEN_LENGTH,
    MAX_ERROR_MESSAGE_LENGTH as MAX_ERROR_MESSAGE_LENGTH,
    MAX_REQUEST_ID_LENGTH as MAX_REQUEST_ID_LENGTH,
    MAX_TASK_ID_LENGTH as MAX_TASK_ID_LENGTH,
    validate_bounded_identifier,
)
from strider.core.serialization import (
    ParserRegistry,
    safe_dumps as safe_dumps,
    safe_loads as safe_loads,
    serialize_request_v2 as serialize_request_v2,
)
from strider.core.task_batches import (
    InMemoryBatchCoordinator as InMemoryBatchCoordinator,
    MysqlBatchCoordinator,
    _call_task_source_reset as _call_task_source_reset,
    _format_batch_date as _format_batch_date,
    _format_batch_date_value as _format_batch_date_value,
    _format_batch_datetime as _format_batch_datetime,
    _invoke_on_new_batch as _invoke_on_new_batch,
)
from strider.core.task_dispatch import (
    InMemoryTaskDispatchStore,
    MysqlTaskDispatchStore as MysqlTaskDispatchStore,
    RedisTaskDispatchStore as RedisTaskDispatchStore,
    TaskDispatchDuplicateConflictError as TaskDispatchDuplicateConflictError,
    TaskDispatchRecord as TaskDispatchRecord,
    TaskDispatchStatus as TaskDispatchStatus,
    TaskDispatchStore,
    TaskExecutionContext as TaskExecutionContext,
    TreeCompletionDecision as TreeCompletionDecision,
    TreeNodeStatus as TreeNodeStatus,
    _RECOVERY_PAGE as _RECOVERY_PAGE,
    _extract_redis_slot_prefix as _extract_redis_slot_prefix,
    get_task_execution_context as get_task_execution_context,
    task_execution_context as task_execution_context,
)
from strider.core.task_identity import (
    compute_deterministic_dispatch_id as compute_deterministic_dispatch_id,
    compute_deterministic_seed_request_id as compute_deterministic_seed_request_id,
    compute_deterministic_task_request_id as compute_deterministic_task_request_id,
    make_bounded_stable_key as make_bounded_stable_key,
    redis_task_key as redis_task_key,
    task_root_identity as task_root_identity,
)
from strider.core.task_leases import _TaskLeaseUnavailable as _TaskLeaseUnavailable, _TaskLeases
from strider.core.task_publish import _TaskPublisher
from strider.core.task_recovery import _TaskRecovery
from strider.core.task_settlement import _TaskSettlement
from strider.core.task_source import (
    BatchCoordinator,
    BatchInfo,
    BatchOpeningStage,
    TaskRecord,
    TaskSource,
    _RoundAdvance as _RoundAdvance,
    _supports_kwarg,
)
from strider.core.task_source_memory import InMemoryTaskSource
from strider.core.task_source_mysql import (
    MysqlTaskSource,
    _SQL_IDENT_RE as _SQL_IDENT_RE,
    _db_endpoint_identity as _db_endpoint_identity,
    _fetch_one_drained as _fetch_one_drained,
    _validate_sql_ident as _validate_sql_ident,
)
from strider.core.task_source_redis import (
    RedisTaskSource,
    _REDIS_RUN_RESULT_LUA as _REDIS_RUN_RESULT_LUA,
    _REDIS_TASK_ACK_LUA as _REDIS_TASK_ACK_LUA,
    _REDIS_TASK_ADD_LUA as _REDIS_TASK_ADD_LUA,
    _REDIS_TASK_CLAIM_LUA as _REDIS_TASK_CLAIM_LUA,
    _REDIS_TASK_NACK_LUA as _REDIS_TASK_NACK_LUA,
    _REDIS_TASK_REAP_LUA as _REDIS_TASK_REAP_LUA,
    _REDIS_TASK_RENEW_LUA as _REDIS_TASK_RENEW_LUA,
    _REDIS_TASK_RESET_BATCH_LUA as _REDIS_TASK_RESET_BATCH_LUA,
)
from strider.network.downloader.base import Downloader
from strider.network.item import Item as Item
from strider.network.request import Request as Request
from strider.pipelines import (
    BasePipeline,
    DELIVERY_GUARANTEE_AT_LEAST_ONCE as DELIVERY_GUARANTEE_AT_LEAST_ONCE,
)
from strider.pipelines.delivery import SinkCommitUncertaintyError as SinkCommitUncertaintyError
from strider.pipelines.delivery_plan import (
    buckets_from_item_events as _buckets_from_item_events,  # noqa: F401
    normalize_items_into_buckets as _normalize_items_into_buckets,  # noqa: F401
)
from strider.pipelines.receipt import SinkReceiptStore
from strider.queue.base import (
    QueueBackend,
    QueueConnectionError as QueueConnectionError,
    QueueFullError as QueueFullError,
    QueueState as QueueState,
)
from strider.utils.log import log
from strider.utils.perfect_dict import PerfectDict as PerfectDict
from strider.utils.redact import QueueFieldEncryptor, redact_exception, redact_text as redact_text


class TaskBatchRunner(_TaskLeases, _TaskPublisher, _TaskSettlement, _TaskRecovery):
    """
    Unified Runtime V2 runner for TaskSpider and BatchSpider.

    Drives durable-lease task claiming (`TaskSource`), optional batch coordination
    (`BatchCoordinator`), persistent `TaskDispatch` Outbox + Request-Tree completion
    tracking (`TaskDispatchStore`), background task lease renewal & expiry reaping,
    strictly on top of `RuntimeExecutor` + Queue V2.
    """

    def __init__(
        self,
        runtime_config: RuntimeConfig,
        *,
        parser_registry: ParserRegistry,
        task_source: TaskSource,
        batch_coordinator: Optional[BatchCoordinator] = None,
        dispatch_store: Optional[TaskDispatchStore] = None,
        min_task_count: int = 100,
        task_limit: int = 100,
        check_task_interval: float = 0.05,
        auto_start_next_batch: bool = True,
        max_batches: Optional[int] = None,
        max_dispatch_retries: int = 3,
        task_lease_seconds: float = 300.0,
        task_renew_interval_seconds: Optional[float] = None,
        task_reap_interval_seconds: float = 2.0,
        dispatch_retention_seconds: Optional[float] = None,
        allow_non_durable_callbacks: bool = False,
        allow_unguarded_task_state_update: bool = False,
        allow_in_memory_dispatch_fallback: bool = False,
        queue: Optional[QueueBackend] = None,
        queue_factory: Optional[Callable[[RuntimeConfig], QueueBackend]] = None,
        pipelines: Optional[List[BasePipeline]] = None,
        pipeline_factory: Optional[Callable[[], List[BasePipeline]]] = None,
        pipeline_routes: Optional[Mapping[str, Any]] = None,
        seed_pipeline_targets: Optional[Mapping[str, BasePipeline]] = None,
        downloader_factory: Optional[Callable[[bool], Downloader]] = None,
        render_downloader_factory: Optional[Callable[[], Downloader]] = None,
        receipt_store: Optional[SinkReceiptStore] = None,
        item_dedup: Optional[Any] = None,
        run_id: Optional[str] = None,
        field_encryptor: Optional[QueueFieldEncryptor] = None,
        hook_event_sink: Optional[Callable[[Any], None]] = None,
        event_outbox: Optional[EventOutboxStore] = None,
        event_handlers: Optional[Mapping[str, Callable[[RuntimeEvent], Any]]] = None,
        event_handler_registry: Optional[EventHandlerRegistry] = None,
        clock: Optional[Callable[[], float]] = None,
    ):
        self.config = runtime_config
        self.parser_registry = parser_registry
        self.task_source = task_source
        self._seed_pipeline_targets = dict(seed_pipeline_targets or {})
        self.batch_coordinator = batch_coordinator
        self._min_task_count = max(1, int(min_task_count))
        self._task_limit = max(1, int(task_limit))
        self._check_task_interval = max(0.01, float(check_task_interval))
        self._auto_start_next_batch = bool(auto_start_next_batch)
        self._max_batches = max_batches
        self._batch_decision_run: Optional[str] = None
        self._max_dispatch_retries = max(1, int(max_dispatch_retries))
        self._task_lease_seconds = max(0.05, float(task_lease_seconds))
        self._task_renew_interval_seconds = (
            max(0.02, float(task_renew_interval_seconds))
            if task_renew_interval_seconds is not None
            else max(0.05, min(60.0, self._task_lease_seconds / 3.0))
        )
        self._task_reap_interval_seconds = max(0.05, float(task_reap_interval_seconds))
        self._dispatch_retention_seconds: Optional[float] = (
            float(dispatch_retention_seconds)
            if dispatch_retention_seconds is not None and float(dispatch_retention_seconds) >= 0
            else None
        )
        self._allow_non_durable_callbacks = bool(
            allow_non_durable_callbacks or runtime_config.allow_non_durable_callbacks
        )
        self._allow_unguarded_task_state_update = bool(allow_unguarded_task_state_update)
        self._custom_clock = clock
        self._clock: Callable[[], float] = clock if clock is not None else time.time
        self._stop_event = threading.Event()
        self._bg_stop_event = threading.Event()

        if dispatch_store is not None:
            self.dispatch_store: TaskDispatchStore = dispatch_store
            self._owns_dispatch_store = False
            self.dispatch_store_degraded = False
        else:
            default_store = None
            try:
                default_store = task_source.create_default_dispatch_store()
            except Exception as exc:
                if not allow_in_memory_dispatch_fallback:
                    raise RuntimeError(
                        f"Failed to initialize durable default TaskDispatchStore for "
                        f"{type(task_source).__name__}: {redact_exception(exc)}. "
                        "Fix backend connectivity/schema, inject an explicit dispatch_store, "
                        "or pass allow_in_memory_dispatch_fallback=True for non-durable development only."
                    ) from exc
                log.warning(
                    "Falling back to InMemoryTaskDispatchStore because default store init failed "
                    "(allow_in_memory_dispatch_fallback=True): %s",
                    redact_exception(exc),
                )
            self.dispatch_store = (
                default_store
                if default_store is not None
                else InMemoryTaskDispatchStore(clock=self._clock)
            )
            self._owns_dispatch_store = True
            self.dispatch_store_degraded = bool(
                default_store is None
                and isinstance(task_source, (MysqlTaskSource, RedisTaskSource))
            )

        if isinstance(task_source, InMemoryTaskSource) and isinstance(self.dispatch_store, InMemoryTaskDispatchStore):
            self.dispatch_store._bind_source(task_source)

        # Local mirror for diagnostics & compatibility with low-level unit tests;
        # durable TaskDispatchStore is the authoritative source of truth.
        self._track_lock = threading.Lock()
        self._preparing: Set[Tuple[str, str, Optional[int]]] = set()
        self._req_to_task: Dict[str, str] = {}
        self._root_bindings: Dict[str, Tuple[str, str]] = {}
        self._local_publications: Dict[str, str] = {}
        self._finish_checks_owner = _supports_kwarg(
            self.dispatch_store.finish_node, "expected_dispatch_id"
        )
        self._task_pending_reqs: Dict[str, Set[str]] = {}
        self._task_tokens: Dict[str, str] = {}
        self._task_epochs: Dict[str, int] = {}
        self._task_had_failure: Dict[str, Optional[str]] = {}
        self._explicitly_updated_tasks: Set[str] = set()
        self._explicitly_batch_updated_tasks: Set[str] = set()
        self._explicit_staging_refs: Dict[str, int] = {}
        self._explicit_newly_marked_dispatches: Set[str] = set()
        self._explicit_committed_dispatches: Set[str] = set()
        self._explicit_dispatch_locks: Dict[str, List[Any]] = {}
        self._task_id_aliases: Dict[str, str] = {}
        self._task_failure_keys: Dict[str, str] = {}
        self._pre_enqueued_new: Set[Tuple[str, str]] = set()
        self._dispatch_failures: Dict[str, int] = {}
        self._active_batch_id: Optional[str] = None
        self._active_batch_epoch: Optional[int] = None
        self._ts_epoch_support: Dict[str, bool] = {}
        self._task_renewer_thread: Optional[threading.Thread] = None
        self._task_reaper_thread: Optional[threading.Thread] = None
        self._seed_parsers_lock = threading.Lock()
        self._seed_parsers: Dict[str, Tuple[Any, bool, Optional[threading.Lock]]] = {}

        # Executor runs with keep_alive=True internally while TaskBatchRunner controls
        # batch feeding and graceful completion/drain.
        # Use dataclasses.replace() so newly added RuntimeConfig governance/encryption/
        # partitioning fields are never dropped.
        exec_cfg = replace(
            runtime_config,
            keep_alive=True,
            allow_non_durable_callbacks=self._allow_non_durable_callbacks,
        )
        self.context = RuntimeContext(
            exec_cfg,
            queue=queue,
            queue_factory=queue_factory,
            parser_registry=parser_registry,
            pipelines=pipelines,
            pipeline_factory=pipeline_factory,
            pipeline_routes=pipeline_routes,
            downloader_factory=downloader_factory,
            render_downloader_factory=render_downloader_factory,
            receipt_store=receipt_store,
            item_dedup=item_dedup,
            run_id=run_id,
            field_encryptor=field_encryptor,
            hook_event_sink=hook_event_sink,
            event_outbox=event_outbox,
            event_handlers=event_handlers,
            event_handler_registry=event_handler_registry,
            on_child_enqueuing=self._on_child_enqueuing,
            on_child_enqueue_aborted=self._on_child_enqueue_aborted,
            on_child_enqueued=self._on_child_enqueued,
            on_task_finished=self._on_request_finished,
            resolve_task_context=self._resolve_task_context,
            on_task_state_intent=self._stage_task_intent,
            on_task_state_event_committed=self._on_task_state_event_committed,
            on_task_state_event_rollback=self._on_task_state_event_rollback,
        )
        self.context.uses_task_source = True
        self.context.task_child_binding = getattr(self.dispatch_store, "child_binding", None)
        self.context.confirm_deferred_child = getattr(self.dispatch_store, "confirm_deferred_child", None)
        if TASK_STATE_EVENT_HANDLER not in self.context.event_handlers:
            self.context.register_event_handler(
                TASK_STATE_EVENT_HANDLER, self._handle_task_state_event
            )
        self._owner_id = validate_bounded_identifier(
            f"{self.context.run_id}:runner", "claim_owner", MAX_CLAIM_OWNER_LENGTH
        )
        self._supports_intent = _supports_kwarg(
            self.dispatch_store.mark_explicit_updated, "state_intent"
        )
        self._legacy_intents_checked = False
        self._legacy_result_ids: Set[str] = set()
        self._atomic_requeue = self._can_advance_during_nack()
        self.executor = RuntimeExecutor(self.context, close_seed_parsers=self._close_seed_parsers)
        self._user_stop_requested = False
        self._early_result: Optional[RunResult] = None
        self.completed_batches: List[BatchInfo] = []
        self.batches_run = 0
        self.tasks_claimed = 0

    @property
    def result(self) -> Optional[RunResult]:
        if self.executor.result is not None:
            return self.executor.result
        return self._early_result


    @property
    def batch_runs_table(self) -> Optional[str]:
        coordinator = self.batch_coordinator
        if (isinstance(coordinator, MysqlBatchCoordinator) and self._max_batches == 1
                and not self.config.keep_alive and not coordinator._legacy_unscoped_batch_table
                and isinstance(self.task_source, MysqlTaskSource) and coordinator.shares_database(self.task_source)
                and not self.task_source._legacy_unleased_mode and not self.task_source._task_condition
                and self.task_source.task_state == "state"):
            return coordinator.batch_runs_table
        return None

    def _batch_now_arg(self) -> Optional[float]:
        """Return injected clock timestamp for tests, or None so MySQL uses server time."""
        return float(self._custom_clock()) if self._custom_clock is not None else None

    def _open_batch_atomic(self) -> Tuple[Optional[BatchInfo], bool]:
        """
        Open a batch passing `task_source` (for same-DB single-TX reset or cross-DB
        explicit `opening` -> `ready` staging) or falling back to `on_new_batch` for
        custom BatchCoordinator subclasses. Returns (batch_info, reset_already_executed).
        """
        assert self.batch_coordinator is not None
        now_arg = self._batch_now_arg()
        if isinstance(self.batch_coordinator, MysqlBatchCoordinator) and self.batch_runs_table:
            batch = self.batch_coordinator.open_batch(
                now=now_arg, task_source=self.task_source, runtime_run_id=self.context.run_id,
            )
            self._batch_decision_run = self.context.run_id if batch else None
            return batch, batch is not None
        if _supports_kwarg(self.batch_coordinator.open_batch, "task_source"):
            batch = self.batch_coordinator.open_batch(
                now=now_arg, task_source=self.task_source
            )
            return batch, bool(batch is not None)

        reset_ran = False

        def _do_reset(batch_epoch: Optional[int] = None) -> None:
            nonlocal reset_ran
            self.task_source.reset_for_new_batch(
                **self._ts_kwargs_with_epoch("reset_for_new_batch", batch_epoch)
            )
            reset_ran = True

        if _supports_kwarg(self.batch_coordinator.open_batch, "on_new_batch"):
            batch = self.batch_coordinator.open_batch(
                now=now_arg, on_new_batch=_do_reset
            )
            return batch, reset_ran
        # Backward compatibility with custom BatchCoordinator subclasses
        batch = self.batch_coordinator.open_batch(now=now_arg)
        return batch, False


    def _build_v2_parser_bindings(self, batch_date: Optional[str]) -> Dict[str, Any]:
        bindings: Dict[str, Any] = {
            "_v2_task_source": self.task_source,
            "_v2_task_explicit_ack": self._explicitly_updated_tasks,
            "_v2_mark_explicit_task": self._mark_explicit_task,
            "_v2_mark_explicit_batch_task": self._mark_explicit_batch_task,
            "_v2_bump_requeue_epoch": self._bump_requeue_epoch,
            "_v2_allow_unguarded_task_state_update": self._allow_unguarded_task_state_update,
        }
        if batch_date is not None:
            bindings["_v2_batch_date"] = batch_date
        else:
            existing = self.context.get_v2_parser_bindings()
            if "_v2_batch_date" in existing:
                bindings["_v2_batch_date"] = existing["_v2_batch_date"]
        return bindings

    def _bind_parsers_v2_state(self, batch_date: Optional[str]) -> None:
        bindings = self._build_v2_parser_bindings(batch_date)
        self.context.set_v2_parser_bindings(bindings)
        for _, parser in self.parser_registry.shared_parsers():
            for bk, bv in bindings.items():
                try:
                    setattr(parser, bk, bv)
                except Exception:
                    pass
        with self._seed_parsers_lock:
            for _, (seed_parser, _, _) in self._seed_parsers.items():
                for bk, bv in bindings.items():
                    try:
                        setattr(seed_parser, bk, bv)
                    except Exception:
                        pass
        for primary_parser in list(self.executor._run_primary_parsers.values()):
            for bk, bv in bindings.items():
                try:
                    setattr(primary_parser, bk, bv)
                except Exception:
                    pass

    def _get_or_create_seed_parser(
        self, parser_name: str
    ) -> Tuple[Any, Optional[threading.Lock]]:
        bindings = self.context.get_v2_parser_bindings()
        with self._seed_parsers_lock:
            cached = self._seed_parsers.get(parser_name)
            if cached is not None:
                inst, _, lock = cached
                for bk, bv in bindings.items():
                    if getattr(inst, bk, None) is not bv:
                        try:
                            setattr(inst, bk, bv)
                        except Exception:
                            pass
                return inst, lock
            inst, owned, lock = self.parser_registry.create_seed_parser(
                parser_name,
                run_state=self.context.get_run_state(parser_name),
                worker_id=f"{self.config.spider_name}-seed-{parser_name}",
                v2_bindings=bindings,
            )
            self._seed_parsers[parser_name] = (inst, owned, lock)
            return inst, lock

    def _close_seed_parsers(self) -> None:
        with self._seed_parsers_lock:
            items = list(self._seed_parsers.items())
            self._seed_parsers.clear()
        for pname, (inst, owned, _) in items:
            self.parser_registry.close_seed_parser(pname, inst, owned=owned)

    def _invoke_add_task_hooks(
        self, *, include_shared: bool = True, include_non_shared: bool = True
    ) -> None:
        for pname in self.parser_registry.names():
            is_rp = self.parser_registry.is_run_parser(pname)
            is_factory = self.parser_registry.has_factory(pname)
            is_shared = not is_rp and not is_factory
            if is_shared and not include_shared:
                continue
            if not is_shared and not include_non_shared:
                continue
            if is_rp:
                rp = self.parser_registry.get_run_parser(pname)
                add_fn = getattr(rp, "add_task", None)
                if callable(add_fn):
                    self.executor._invoke_optional_arg_hook(
                        add_fn, self.context.get_run_state(pname)
                    )
            else:
                parser, shared_lock = self._get_or_create_seed_parser(pname)
                add_fn = getattr(parser, "add_task", None)
                if callable(add_fn):
                    lock_ctx = shared_lock if shared_lock is not None else nullcontext()
                    with lock_ctx:
                        add_fn()


    def _workers_all_idle(self) -> bool:
        return self.executor.is_idle()

    def _prepare_run_settlement(self) -> Optional[Set[str]]:
        """Prepare the ledger or snapshot legacy dispatches before a resumed Outbox can settle them."""
        source = self.task_source
        if isinstance(source, MysqlTaskSource):
            source.prepare_run_results()
            if source._use_leased_sql:
                source.restore_run_results(self._owner_id)
                return None
        elif getattr(type(source), "run_counts", TaskSource.run_counts) is not TaskSource.run_counts:
            return None
        return {d.task_id for d in self._all_dispatches() if not d.batch_id}

    def _run_single_cycle(
        self, batch: Optional[BatchInfo], *, batch_reset_done: bool = False,
        claimed_ids: Optional[Set[str]] = None,
    ) -> None:
        if batch is not None and batch.opening_stage != BatchOpeningStage.READY.value:
            raise RuntimeError(
                f"Refusing to dispatch batch_id={batch.batch_id!r} while "
                f"opening_stage={batch.opening_stage!r} != {BatchOpeningStage.READY.value!r}"
            )
        batch_id = batch.batch_id if batch is not None else None
        batch_epoch = (
            int(batch.batch_epoch)
            if batch is not None and int(batch.batch_epoch) > 0
            else None
        )
        self._active_batch_id = batch_id
        self._active_batch_epoch = batch_epoch
        with self._track_lock:
            self._explicitly_updated_tasks.clear()
            self._explicitly_batch_updated_tasks.clear()
            self._explicit_staging_refs.clear()
            self._explicit_newly_marked_dispatches.clear()
            self._explicit_committed_dispatches.clear()
            self._task_id_aliases.clear()
            self._task_failure_keys.clear()
            self._task_epochs.clear()
        if batch is not None:
            self._bind_parsers_v2_state(batch.batch_date)
            if batch.is_new and not batch_reset_done:
                self.task_source.reset_for_new_batch(
                    **self._ts_kwargs_with_epoch("reset_for_new_batch", batch_epoch)
                )

        # Resume any unfinished STAGED/PUBLISHING dispatches or unsettled tail ACK/NACKs
        self.recover_unfinished_dispatches()

        while not self._stop_event.is_set():
            if self.executor.error is not None:
                raise self.executor.error

            stats = self.context.queue.stats()
            claimed: List[TaskRecord] = []
            attempted_claim = False
            if stats.active < self._min_task_count:
                attempted_claim = True
                claimed = self.task_source.claim_tasks(
                    **self._ts_kwargs_with_epoch(
                        "claim_tasks",
                        batch_epoch,
                        limit=self._task_limit,
                        batch_id=batch_id,
                        owner_id=self._owner_id,
                        lease_seconds=self._task_lease_seconds,
                    )
                )
                if claimed:
                    self.tasks_claimed += len(claimed)
                    if claimed_ids is not None:
                        claimed_ids.update(rec.task_id for rec in claimed)
                    self._publish_claimed_batch(claimed, batch_id=batch_id, batch_epoch=batch_epoch)

            if batch is not None and self.batch_coordinator is not None:
                tc = self.task_source.task_counts(
                    **self._ts_kwargs_with_epoch("task_counts", batch_epoch)
                )
                self.batch_coordinator.update_progress(
                    batch.batch_id,
                    total_count=tc.get("total", 0),
                    done_count=tc.get("done", 0),
                    fail_count=tc.get("failed", 0),
                )

            if attempted_claim and not claimed:
                has_deferred = self.context.has_pending_deferred_children(
                    include_outbox=True, fail_closed=True
                )
                if has_deferred:
                    self.context.wake_event_outbox()
                stats_after = self.context.queue.stats()
                if (
                    stats_after.active == 0
                    and not has_deferred
                    and self._workers_all_idle()
                ):
                    self._reconcile_orphaned_tracked_requests()
                    if self.context.missing_source_settlement:
                        self._stop_event.set()
                        break
                    # A recovery pass is bounded; other pages may still hold
                    # staged inputs even when the physical shards look empty.
                    if self.context.has_unfinished_publications():
                        self._stop_event.wait(self._check_task_interval)
                        continue
                try:
                    active_dispatches = self.dispatch_store.count_active_dispatches(
                        self.context.run_id, batch_epoch=batch_epoch
                    )
                except TypeError:
                    active_dispatches = self.dispatch_store.count_active_dispatches(
                        self.context.run_id
                    )
                if (
                    stats_after.active == 0
                    and not has_deferred
                    and not self.context.has_pending_deferred_children(
                        include_outbox=True, fail_closed=True
                    )
                    and active_dispatches == 0
                    and self._workers_all_idle()
                ):
                    tc_check = self.task_source.task_counts(
                        **self._ts_kwargs_with_epoch("task_counts", batch_epoch)
                    )
                    if int(tc_check.get("doing", 0)) > 0:
                        self._reap_source()
                        tc_check = self.task_source.task_counts(
                            **self._ts_kwargs_with_epoch("task_counts", batch_epoch)
                        )
                    if (
                        int(tc_check.get("todo", 0)) == 0
                        and int(tc_check.get("doing", 0)) == 0
                    ):
                        if batch is not None:
                            if self._finish_batch(batch, batch_epoch):
                                break
                        elif not self.config.keep_alive:
                            self._collect_run_results(claimed_ids)
                            break

            self._stop_event.wait(self._check_task_interval)

    def _collect_run_results(self, claimed_ids: Optional[Set[str]]) -> None:
        """An unknown result is not a zero count, even if all requests finished."""
        if claimed_ids is None:
            source = self.task_source
            counts = (source.finish_run_results(self._owner_id) if isinstance(source, MysqlTaskSource)
                      else source.run_counts(self._owner_id))
            if counts is not None:
                self._record_cycle_result(counts)
            if counts is None or (
                self._legacy_result_ids and isinstance(source, RedisTaskSource)
                and not source.has_run_receipts(self._owner_id, self._legacy_result_ids)
            ):
                self.context.missing_source_settlement = True
            return
        for task_id in claimed_ids:
            row = self.task_source.get_task_lease_state(task_id)
            if row and row[0] == 1:
                self.context.source_succeeded += 1
            elif row and row[0] == -1:
                self.context.source_failed += 1
            else:
                self.context.missing_source_settlement = True

    def _record_cycle_result(self, counts: Dict[str, int]) -> None:
        failed = int(counts.get("failed", 0))
        self.context.source_failed += failed
        # Older custom sources may exclude failures from "done".
        succeeded = counts.get("succeeded", max(0, int(counts.get("done", 0)) - failed))
        self.context.source_succeeded += int(succeeded)

    @contextmanager
    def _closing_snapshot(self, batch: BatchInfo, epoch: Optional[int]):
        source = self.task_source
        if epoch is not None and isinstance(source, MysqlTaskSource):
            source.ensure_batch_epoch_ready()
            conn, cursor = source.db.get_connection()
            try:
                coordinator = self.batch_coordinator
                if isinstance(coordinator, MysqlBatchCoordinator) and coordinator.shares_database(source):
                    conn.begin()
                    # All writers acquire the batch record before touching task rows.
                    if coordinator._lock_open_batch(cursor, batch.batch_id, epoch):
                        yield source.locked_batch_counts(cursor, epoch), cursor
                    else:
                        yield None, None
                else:
                    yield source.locked_batch_counts(cursor, epoch), None
                conn.commit()
            except BaseException:
                conn.rollback()
                raise
            finally:
                source.db.close_connection(conn, cursor)
        elif epoch is not None and hasattr(source, "seal_batch"):
            counts = source.seal_batch(epoch)
            if isinstance(source, (InMemoryTaskSource, RedisTaskSource)) and source.current_batch_epoch() != epoch:
                counts = None
            yield counts, None
        else:
            yield source.task_counts(**self._ts_kwargs_with_epoch("task_counts", epoch)), None

    def _finish_batch(self, batch: BatchInfo, epoch: Optional[int]) -> bool:
        """False means the input changed: drain it before trying to close again."""
        coordinator = self.batch_coordinator
        assert coordinator is not None
        if self._stop_event.is_set():
            return True
        final = None
        with self._closing_snapshot(batch, epoch) as (counts, cursor):
            if counts is not None:
                if counts.get("todo", 0) or counts.get("doing", 0):
                    return False
                counters = dict(total_count=counts.get("total", 0), done_count=counts.get("done", 0),
                                fail_count=counts.get("failed", 0))
                if cursor is not None:
                    assert isinstance(coordinator, MysqlBatchCoordinator)
                    closed = coordinator._close_on_cursor(
                        cursor, batch.batch_id, **counters, expected_batch_epoch=epoch,
                        runtime_run_id=self._batch_decision_run,
                    )
                else:
                    kwargs = dict(counters)
                    if epoch is not None and _supports_kwarg(coordinator.close_batch, "expected_batch_epoch"):
                        kwargs["expected_batch_epoch"] = epoch
                    closed = coordinator.close_batch(batch.batch_id, **kwargs)
                if closed:
                    final = replace(batch, is_done=True, is_new=False, **counters)
        if final is None:
            # Read outside the transaction: the task rows can already belong to
            # the next epoch and cannot prove anything about this close.
            lookup = getattr(coordinator, "closed_batch", None)
            final = lookup(batch) if lookup else None
            if final is None:
                self.context.missing_batch_settlement = True
                return True
            counts = {"done": final.done_count, "failed": final.fail_count}
        else:
            # This list records local closes, not a peer's work. Either outcome
            # consumes a cycle of max_batches and contributes to the run result.
            self.completed_batches.append(final)
        self.batches_run += 1
        self._record_cycle_result(counts)
        return True

    def _close_owned_dispatch_store(self) -> None:
        if self._owns_dispatch_store:
            try:
                self.dispatch_store.close()
            except Exception:
                pass

    def run_blocking(self) -> None:
        initial_batch: Optional[BatchInfo] = None
        initial_reset_done = False
        try:
            # Must precede add_task hooks, batch reset, Outbox delivery and all claims.
            self._prepare_legacy_intents()
            claimed_ids = self._prepare_run_settlement() if self.batch_coordinator is None else None
            self._bind_parsers_v2_state(None)
            # Invoke shared-parser add_task hooks before opening the initial batch
            # (preserves legacy contract where add_task() populates task_source first).
            self._invoke_add_task_hooks(include_shared=True, include_non_shared=False)

            if self.batch_coordinator is not None:
                initial_batch, initial_reset_done = self._open_batch_atomic()
                if initial_batch is None and not self.config.keep_alive:
                    self._early_result = RunResult(
                        execution_status=(
                            "stopped" if self._user_stop_requested else "succeeded"
                        ),
                        delivery_status=(
                            "incomplete" if self._user_stop_requested else "complete"
                        ),
                    )
                    self._close_seed_parsers()
                    self.context._close_after_sinks(finalized=self._close_owned_dispatch_store)
                    if self.context.sink_shutdown_incomplete or self.context.resource_close_failed:
                        self._early_result = replace(
                            self._early_result, delivery_status="incomplete", shutdown_incomplete=True,
                        )
                    return
                if initial_batch is not None:
                    self._bind_parsers_v2_state(initial_batch.batch_date)

            # Start run-level parsers (RunParser.start / factory start_callback / shared
            # start_callback) strictly AFTER batch_date is bound and BEFORE any seed/worker
            # parser executes so `run_state` and `_v2_batch_date` are both initialized.
            self.executor.ensure_parsers_started()
            self._invoke_add_task_hooks(include_shared=False, include_non_shared=True)
        except BaseException as exc:
            with self.executor._state_lock:
                if isinstance(exc, Exception):
                    if self.executor.error is None:
                        self.executor.error = exc
                    self.executor._execution_status = "failed"
                else:
                    self.executor._stop_requested = True
                    self.executor._execution_status = "stopped"
            try:
                self._close_seed_parsers()
            finally:
                try:
                    self.executor._finalize_run_resources()
                finally:
                    self._close_owned_dispatch_store()
            raise

        handle = None
        runner_failed = False
        try:
            handle = self.executor.start_run(seed=False)
            # Wait briefly until executor workers are up (or failed during start_callback)
            self.executor.wait_started(timeout=5.0)

            self._task_renewer_thread = threading.Thread(
                target=self._task_lease_renewer_loop,
                name=f"{self.config.spider_name}-task-lease-renewer",
                daemon=True,
            )
            self._task_reaper_thread = threading.Thread(
                target=self._task_source_reaper_loop,
                name=f"{self.config.spider_name}-task-source-reaper",
                daemon=True,
            )
            self._task_renewer_thread.start()
            self._task_reaper_thread.start()

            if self.executor.error is not None:
                raise self.executor.error

            if self.batch_coordinator is None:
                self._run_single_cycle(None, claimed_ids=claimed_ids)
            else:
                batch = initial_batch
                reset_done = initial_reset_done
                while not self._stop_event.is_set():
                    if batch is None:
                        batch, reset_done = self._open_batch_atomic()
                    if batch is None:
                        if not self.config.keep_alive:
                            break
                        next_at = self.batch_coordinator.next_batch_at(
                            now=self._batch_now_arg()
                        )
                        wait_s = (
                            min(
                                self._check_task_interval,
                                max(0.01, next_at - self._clock()),
                            )
                            if next_at is not None
                            else self._check_task_interval
                        )
                        self._stop_event.wait(wait_s)
                        continue

                    self._run_single_cycle(batch, batch_reset_done=reset_done)
                    if self.context.missing_batch_settlement:
                        break
                    batch = None
                    reset_done = False
                    if self._max_batches is not None and self.batches_run >= self._max_batches:
                        break
                    if not self._auto_start_next_batch and not self.config.keep_alive:
                        break
                    next_at = self.batch_coordinator.next_batch_at(
                        now=self._batch_now_arg()
                    )
                    if next_at is not None and not self.config.keep_alive:
                        break
        except BaseException as exc:
            runner_failed = True
            with self.executor._state_lock:
                if isinstance(exc, Exception):
                    if self.executor.error is None:
                        self.executor.error = exc
                    if handle is None:
                        self.executor._execution_status = "failed"
                else:
                    self.executor._stop_requested = True
                    if handle is None:
                        self.executor._execution_status = "stopped"
            raise
        finally:
            self._stop_event.set()
            try:
                # Keep _task_renewer_thread alive while executor gracefully drains in-flight requests!
                if handle is not None:
                    join_timeout = max(5.0, self.config.grace_period_seconds + 2.0)
                    if (
                        not self._user_stop_requested
                        and not runner_failed
                        and self.executor.error is None
                    ):
                        # C1: Signal normal input exhaustion rather than cancellation so
                        # clean TaskBatchRunner completion produces `succeeded`/`complete`.
                        self.executor.finish_input()
                        handle.join(timeout=join_timeout)
                        if handle.is_alive():
                            self.executor.stop(graceful=True)
                            handle.join(timeout=max(2.0, self.config.grace_period_seconds))
                    else:
                        self.executor.stop(graceful=True)
                        handle.join(timeout=join_timeout)
                else:
                    self.executor._finalize_run_resources()
            finally:
                if handle is not None and handle.is_alive():
                    try:
                        self.executor.stop(graceful=True)
                    except Exception:
                        pass
                self._bg_stop_event.set()
                try:
                    for t in (self._task_renewer_thread, self._task_reaper_thread):
                        if t is not None and t.is_alive():
                            t.join(timeout=2.0)
                finally:
                    # A joined executor can still have an in-flight Outbox callback.
                    self.executor.add_finalized_callback(self._close_owned_dispatch_store)

        if self.executor.error is not None:
            raise self.executor.error

    def stop(self, *, graceful: bool = True) -> None:
        self._user_stop_requested = True
        self._stop_event.set()
        self.executor.stop(graceful=graceful)
