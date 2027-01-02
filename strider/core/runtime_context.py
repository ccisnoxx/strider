"""运行实例的队列、事件、交付资源和本地证据。"""

import inspect
import threading
import time
import uuid
import warnings
from collections import OrderedDict, deque
from itertools import islice
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Set, Tuple

import strider.utils.tools as tools
from strider.core.event_identity import deferred_child_identity, event_receipt_signature
from strider.core.events import (
    DEFERRED_CHILD_PUBLISH_HANDLER,
    EventBackpressureRetryError,
    EventHandlerRegistry,
    EventOutboxStore,
    EventStatus,
    InMemoryEventOutboxStore,
    OutboxEventRecord,
    RedisEventOutboxStore,
    RuntimeEvent,
)
from strider.core.exceptions import MigrationError
from strider.core.runtime_config import QueueBackendType, RuntimeConfig
from strider.core.runtime_results import HookEvent
from strider.core.schema_limits import MAX_RUN_ID_LENGTH, validate_bounded_identifier
from strider.core.serialization import ParserRegistry
from strider.dedup.redis_item_dedup import RedisItemDedup, is_distributed_item_dedup
from strider.network.downloader import CurlCffiDownloader
from strider.network.downloader.base import Downloader
from strider.network.item import Item
from strider.pipelines import (
    BasePipeline,
    DELIVERY_GUARANTEE_NATIVE_IDEMPOTENT,
    DELIVERY_GUARANTEE_TRANSACTIONAL,
)
from strider.pipelines.delivery import SinkCommitResult, SinkCommitStatus
from strider.pipelines.identity import resolve_pipeline_id
from strider.pipelines.receipt import IdempotentPipelineWrapper, SinkReceiptStore
from strider.pipelines.sink_router import _SinkRouter
from strider.queue.base import (
    InMemoryLeaseQueue,
    Lease,
    QueueBackend,
    QueueCapabilityError,
    QueueDeliveryReceipt,
    QueueFullError,
    QueueState,
)
from strider.queue.root_ack import RootAckChanged
from strider.utils.log import log
from strider.utils.redact import QueueFieldEncryptor, redact_exception, redact_text
from strider.utils.tail_thread import thread_launched


class _InMemoryItemDedup:
    """Thread-safe in-memory item fingerprint deduplicator for RuntimeContext."""

    is_distributed: bool = False

    def __init__(self):
        self._lock = threading.Lock()
        self._seen: Set[str] = set()

    def get(self, keys):
        with self._lock:
            if isinstance(keys, list):
                return [1 if k in self._seen else 0 for k in keys]
            return 1 if keys in self._seen else 0

    def add(self, keys, skip_check: bool = False):
        with self._lock:
            if isinstance(keys, list):
                for k in keys:
                    if k is not None:
                        self._seen.add(k)
                return True
            if keys is not None:
                self._seen.add(keys)
            return True


class RuntimeContext:
    """Isolated runtime container holding per-run config, queue, registry, and sink/pipelines."""

    _DEFERRED_PAGE_SIZE = 64

    def __init__(
        self,
        config: RuntimeConfig,
        *,
        queue: Optional[QueueBackend] = None,
        queue_factory: Optional[Callable[[RuntimeConfig], QueueBackend]] = None,
        parser_registry: Optional[ParserRegistry] = None,
        pipelines: Optional[List[BasePipeline]] = None,
        pipeline_factory: Optional[Callable[[], List[BasePipeline]]] = None,
        pipeline_routes: Optional[Mapping[str, Any]] = None,
        downloader_factory: Optional[Callable[[bool], Downloader]] = None,
        render_downloader_factory: Optional[Callable[[], Downloader]] = None,
        receipt_store: Optional[SinkReceiptStore] = None,
        item_dedup: Optional[Any] = None,
        run_id: Optional[str] = None,
        sink_queue_maxsize: Optional[int] = None,
        field_encryptor: Optional[QueueFieldEncryptor] = None,
        hook_event_sink: Optional[Callable[[HookEvent], None]] = None,
        max_hook_events: int = 1000,
        event_outbox: Optional[EventOutboxStore] = None,
        event_handlers: Optional[Mapping[str, Callable[[RuntimeEvent], Any]]] = None,
        event_handler_registry: Optional[EventHandlerRegistry] = None,
        on_child_enqueuing: Optional[Callable[[str, str], object]] = None,
        on_child_enqueue_aborted: Optional[Callable[[str, str], None]] = None,
        on_child_enqueued: Optional[Callable[[str, str], None]] = None,
        on_task_finished: Optional[Callable[[str, str, Optional[str]], None]] = None,
        resolve_task_context: Optional[Callable[[str], Optional[Any]]] = None,
        on_task_state_event_staged: Optional[Callable[[str, str, int], Any]] = None,
        on_task_state_intent: Optional[
            Callable[[RuntimeEvent], bool | RuntimeEvent | Tuple[RuntimeEvent, str, bool]]
        ] = None,
        on_task_state_event_committed: Optional[Callable[[str, str], None]] = None,
        on_task_state_event_rollback: Optional[Callable[[str, str], None]] = None,
    ):
        self.config = config
        self.run_id = validate_bounded_identifier(
            run_id or f"run_{uuid.uuid4().hex}", "run_id", MAX_RUN_ID_LENGTH
        )
        self.queue_namespace = config.resolve_queue_namespace(self.run_id)
        owns_queue = queue is None
        self.queue: QueueBackend = self._init_queue(
            config,
            queue_namespace=self.queue_namespace,
            queue=queue,
            queue_factory=queue_factory,
            field_encryptor=field_encryptor,
        )
        loaded_default_pipes: List[BasePipeline] = []
        created_item_dedup: Optional[Any] = None
        owns_item_dedup = False
        created_outbox: Optional[EventOutboxStore] = None
        owns_outbox = False
        sink_router_ref: Optional[_SinkRouter] = None
        try:
            if receipt_store is not None:
                store_req_max = getattr(receipt_store, "max_request_id_length", None)
                q_max = getattr(getattr(self.queue, "governance", None), "max_id_length", None)
                if (
                    isinstance(store_req_max, int)
                    and store_req_max > 0
                    and isinstance(q_max, int)
                    and q_max > store_req_max
                ):
                    raise ValueError(
                        f"QueueGovernanceConfig.max_id_length={q_max} exceeds receipt_store "
                        f"max_request_id_length={store_req_max}; align Queue governance limit "
                        "to prevent runtime Data too long errors."
                    )
            if field_encryptor is not None and getattr(self.queue, "field_encryptor", None) is None:
                self.queue.field_encryptor = field_encryptor
            self.field_encryptor: Optional[QueueFieldEncryptor] = (
                field_encryptor or getattr(self.queue, "field_encryptor", None)
            )
            self.parser_registry: ParserRegistry = parser_registry or ParserRegistry()
            self._downloader_factory = downloader_factory
            self._render_downloader_factory = render_downloader_factory
            self._receipt_store = receipt_store

            # D18 & D24: Distributed queue encryption gate & distributed item dedup enforcement
            # Use the effective queue's `capabilities.distributed` (not unused config.queue_backend
            # when an explicit in-memory `queue` instance was injected).
            q_caps = self.queue.capabilities
            if bool(q_caps.distributed) and self.field_encryptor is None:
                if config.require_queue_encryption:
                    raise ValueError(
                        "require_queue_encryption=True requires a QueueFieldEncryptor when using "
                        "a distributed queue backend (headers/cookies/auth/body would otherwise be "
                        "persisted in plaintext)."
                    )
                log.warning(
                    "Distributed queue backend (%s) initialized without field_encryptor; request "
                    "headers, cookies, auth, and body are stored in plaintext. Configure "
                    "QueueFieldEncryptor (and require_queue_encryption=True) alongside Redis TLS/ACL "
                    "in production.",
                    type(self.queue).__name__,
                )
            is_distributed = bool(q_caps.distributed) or bool(config.worker_group_id)
            if item_dedup is not None:
                if is_distributed and not is_distributed_item_dedup(item_dedup):
                    if not config.pipeline.allow_in_memory_item_dedup:
                        raise MigrationError(
                            f"Process-local item_dedup ({type(item_dedup).__name__}) is not allowed "
                            "in distributed mode (Redis queue or worker_group_id). Inject a distributed "
                            "backend (e.g., RedisItemDedup or Dedup(filter_type=Dedup.BloomFilter)) or "
                            "pass allow_in_memory_item_dedup=True explicitly if single-process dedup is intended."
                        )
                    warnings.warn(
                        f"Using process-local item_dedup ({type(item_dedup).__name__}) in distributed "
                        "mode under allow_in_memory_item_dedup=True; deduplication is NOT shared across workers.",
                        DeprecationWarning,
                        stacklevel=2,
                    )
                self._item_dedup = item_dedup
            elif config.pipeline.enable_item_dedup:
                dedup_mode = config.pipeline.item_dedup_backend
                if dedup_mode == "redis":
                    created_item_dedup = self._create_redis_item_dedup(config)
                    owns_item_dedup = True
                    self._item_dedup = created_item_dedup
                elif is_distributed:
                    if not config.pipeline.allow_in_memory_item_dedup:
                        raise MigrationError(
                            "enable_item_dedup=True in distributed mode (Redis queue or worker_group_id) "
                            "requires a distributed item_dedup backend. Pass item_dedup=RedisItemDedup(...), "
                            "set PipelineConfig(item_dedup_backend='redis'), or pass "
                            "allow_in_memory_item_dedup=True explicitly if single-process dedup is intended."
                        )
                    warnings.warn(
                        "Falling back to process-local _InMemoryItemDedup in distributed mode under "
                        "allow_in_memory_item_dedup=True; deduplication is NOT shared across workers.",
                        DeprecationWarning,
                        stacklevel=2,
                    )
                    self._item_dedup = _InMemoryItemDedup()
                else:
                    self._item_dedup = _InMemoryItemDedup()
            else:
                self._item_dedup = None
            self._owns_item_dedup = owns_item_dedup

            self._pipeline_factory = pipeline_factory
            self._pipeline_routes = dict(pipeline_routes) if pipeline_routes is not None else None
            if pipeline_factory is not None:
                raw_pipelines: Optional[List[BasePipeline]] = None
            elif pipelines is not None:
                raw_pipelines = list(pipelines)
            else:
                loaded_default_pipes = self._load_pipelines()
                raw_pipelines = loaded_default_pipes
            self._sink_router: _SinkRouter = _SinkRouter(
                raw_pipelines,
                spider_name=config.spider_name,
                pipeline_config=config.pipeline,
                pipeline_factory=pipeline_factory,
                pipeline_routes=self._pipeline_routes,
                receipt_store=self._receipt_store,
                require_idempotent_sinks=config.require_idempotent_sinks,
                maxsize=sink_queue_maxsize,
            )
            sink_router_ref = self._sink_router
            loaded_default_pipes = []

            # D17: QueueBackend explicit capability negotiation (fail-fast)
            self._validate_queue_capabilities(config, self.queue, self._sink_router)

            # D16: Durable EventOutboxStore & EventHandlerRegistry
            # Copy caller-provided registry so binding per-context built-in handlers
            # (e.g. DEFERRED_CHILD_PUBLISH_HANDLER) never leaks across runs.
            self.event_handlers: EventHandlerRegistry = (
                event_handler_registry.copy()
                if event_handler_registry is not None
                else EventHandlerRegistry()
            )
            if event_handlers:
                for h_name, h_fn in event_handlers.items():
                    self.event_handlers.register(h_name, h_fn)
            if event_outbox is not None:
                self.event_outbox: EventOutboxStore = event_outbox
                owns_outbox = False
            else:
                created_outbox = self._init_event_outbox(config, self.queue)
                owns_outbox = True
                self.event_outbox = created_outbox
            bind = getattr(self.event_outbox, "for_run", None)
            if callable(bind):
                self.event_outbox = bind(self.run_id)
            elif getattr(self.event_outbox, "exclusive_run_id", None) != self.run_id:
                raise ValueError(
                    "Custom event_outbox must implement for_run(run_id) or declare a matching "
                    "exclusive_run_id for storage dedicated to this run"
                )
            self._owns_event_outbox = owns_outbox
        except BaseException:
            if sink_router_ref is not None:
                try:
                    sink_router_ref.close(timeout=1.0)
                except Exception:
                    pass
            for p in loaded_default_pipes:
                try:
                    p.close()
                except Exception:
                    pass
            if owns_item_dedup and created_item_dedup is not None:
                try:
                    created_item_dedup.close()
                except Exception:
                    pass
            if owns_outbox and created_outbox is not None:
                try:
                    created_outbox.close()
                except Exception:
                    pass
            if owns_queue:
                try:
                    self.queue.close()
                except Exception:
                    pass
            raise
        self._sink_dispatcher: _SinkRouter = self._sink_router
        self._pipelines: List[BasePipeline] = self._sink_router.default_pipelines
        self.pipeline_config_version: str = self._sink_router.pipeline_config_version
        self._closed = False
        self._executor_owns_close = False
        self._queue_closed = False
        self._stats_lock = threading.Lock()
        self._render_downloaders_lock = threading.Lock()
        self._created_render_downloaders: List[Downloader] = []
        self._run_states: Dict[str, Any] = {}
        self._v2_parser_bindings_lock = threading.Lock()
        self._v2_parser_bindings: Dict[str, Any] = {}
        self._on_events_staged: Optional[Callable[[], None]] = None
        self._hook_event_sink = hook_event_sink
        self._hook_events_lock = threading.Lock()
        self._hook_events: deque = deque(maxlen=max(1, int(max_hook_events)))
        self._on_child_enqueuing = on_child_enqueuing
        self._on_child_enqueue_aborted = on_child_enqueue_aborted
        self._on_child_enqueued = on_child_enqueued
        self._on_task_finished = on_task_finished
        self._resolve_task_context = resolve_task_context
        self._on_task_state_event_staged = on_task_state_event_staged
        self._on_task_state_intent = on_task_state_intent
        # TaskBatchRunner adds one final snapshot per drained cycle, not per claim.
        self.source_succeeded = 0
        self.source_failed = 0
        self.missing_batch_settlement = False
        self.missing_source_settlement = False
        self.uses_task_source = False
        self.confirm_deferred_child: Optional[Callable[[str, str, str, str], bool]] = None
        self.task_child_binding: Optional[Callable[[str, str], Optional[Tuple[str, str, str]]]] = None
        self._on_task_state_event_committed = on_task_state_event_committed
        self._on_task_state_event_rollback = on_task_state_event_rollback
        self.succeeded_count = 0
        self.failed_count = 0
        self.stale_count = 0
        self.uncertain_count = 0
        self.enqueue_attempted = 0
        self.enqueue_inserted = 0
        self.enqueue_duplicate = 0
        self.sink_shutdown_incomplete = False
        self.resource_close_failed = False
        # Run-scoped delivery evidence so TTL DLQ purge or transient stats disconnects
        # never mask unresolved failures observed during this run.
        self._unresolved_dead_ids: Set[str] = set()
        self._unresolved_generations: Dict[str, str] = {}
        self._pending_nacks: Dict[str, Set[str]] = {}
        self._unresolved_dead_anonymous: int = 0
        self._unresolved_uncertain_ids: Set[str] = set()
        self._unresolved_uncertain_anonymous: int = 0
        self._unresolved_failed_event_ids: Set[str] = set()
        self._pending_deferred_child_ids: Set[str] = set()
        self._deferred_event_to_child: OrderedDict[str, str] = OrderedDict()
        self._deferred_unchanged = 0
        self._deferred_retry_at = 0.0
        self._staging_deferred_child_counts: Dict[str, int] = {}
        self._deferred_stage_seq: int = 0
        if self.event_handlers.get(DEFERRED_CHILD_PUBLISH_HANDLER) is None:
            self.event_handlers.register(
                DEFERRED_CHILD_PUBLISH_HANDLER,
                self._handle_deferred_child_publish,
            )

    def _create_redis_item_dedup(self, config: RuntimeConfig) -> RedisItemDedup:
        shared_client = self._extract_queue_redis_client(self.queue)
        if shared_client is not None:
            return RedisItemDedup(
                namespace=self.queue_namespace,
                redis_client=shared_client,
                ttl_seconds=config.pipeline.item_dedup_ttl_seconds,
            )
        return RedisItemDedup(
            namespace=self.queue_namespace,
            url=config.redis.url,
            host=config.redis.host,
            port=config.redis.port,
            db=config.redis.db,
            password=config.redis.password,
            ttl_seconds=config.pipeline.item_dedup_ttl_seconds,
        )

    @staticmethod
    def _extract_queue_redis_client(queue: QueueBackend) -> Optional[Any]:
        return queue.get_shared_redis_client()

    def _init_event_outbox(
        self, config: RuntimeConfig, queue: QueueBackend
    ) -> EventOutboxStore:
        if queue.capabilities.distributed:
            shared_client = self._extract_queue_redis_client(queue)
            if shared_client is not None:
                return RedisEventOutboxStore(
                    self.queue_namespace,
                    redis_client=shared_client,
                )
            if config.queue_backend == QueueBackendType.REDIS:
                return RedisEventOutboxStore(
                    self.queue_namespace,
                    url=config.redis.url,
                    host=config.redis.host,
                    port=config.redis.port,
                    db=config.redis.db,
                    password=config.redis.password,
                )
            log.warning(
                "Distributed QueueBackend %s does not expose a Redis client and no "
                "event_outbox was injected; falling back to process-local InMemoryEventOutboxStore. "
                "Pass RuntimeContext(event_outbox=...) for durable cross-process event delivery.",
                type(queue).__name__,
            )
        return InMemoryEventOutboxStore()

    @staticmethod
    def _validate_queue_capabilities(
        config: RuntimeConfig,
        queue: QueueBackend,
        sink_router: _SinkRouter,
    ) -> None:
        caps = queue.capabilities
        required: List[str] = [
            "fencing",
            "durable_progress",
            "completed_tombstones",
            "request_state_inspection",
        ]
        if config.persist_task_result:
            required.append("durable_task_result")
        has_non_idempotent = any(
            h.get("delivery_guarantee")
            not in (
                DELIVERY_GUARANTEE_TRANSACTIONAL,
                DELIVERY_GUARANTEE_NATIVE_IDEMPOTENT,
            )
            for h in sink_router.sink_health()
        ) or (
            bool(config.pipeline.allow_legacy_item_pipelines)
            and not bool(config.require_idempotent_sinks)
        )
        if has_non_idempotent:
            required.append("uncertainty_parking")

        is_multi_shard = (
            getattr(queue, "num_partitions", 1) > 1
            or bool(getattr(queue, "enable_priority_fairness", False))
        )
        if config.require_atomic_child_enqueue is True:
            required.append("atomic_child_enqueue")
        elif config.require_atomic_child_enqueue is None:
            if is_multi_shard and not caps.atomic_child_enqueue:
                log.warning(
                    "Queue backend %s operates across multiple partitions/bands where "
                    "cross-shard child enqueue + parent progress is non-atomic "
                    "(atomic_child_enqueue=False). Set require_atomic_child_enqueue=True "
                    "to enforce fail-fast or use single-shard Queue V2 for atomic child trees.",
                    type(queue).__name__,
                )
            else:
                required.append("atomic_child_enqueue")

        missing = caps.missing_for(required)
        if missing:
            if config.allow_degraded_queue_capabilities:
                queue._allow_degraded_fallback = True
                log.warning(
                    "QueueBackend %s is missing required capabilities %s; continuing in "
                    "degraded mode under allow_degraded_queue_capabilities=True.",
                    type(queue).__name__,
                    list(missing),
                )
            else:
                raise QueueCapabilityError(
                    f"QueueBackend {type(queue).__name__} lacks required capabilities "
                    f"{list(missing)} for the active RuntimeConfig. Implement and declare "
                    "these capabilities via `QueueBackend.capabilities`, or pass "
                    "allow_degraded_queue_capabilities=True explicitly for legacy backends."
                )

    def _wrap_pipelines_with_receipts(
        self, pipelines: List[BasePipeline]
    ) -> List[BasePipeline]:
        if self._receipt_store is None:
            return pipelines
        wrapped: List[BasePipeline] = []
        for pipe in pipelines:
            if isinstance(pipe, IdempotentPipelineWrapper):
                wrapped.append(pipe)
            else:
                name = resolve_pipeline_id(pipe, "default")
                wrapped.append(
                    IdempotentPipelineWrapper(
                        pipe, self._receipt_store, pipeline_name=name
                    )
                )
        return wrapped

    @staticmethod
    def _init_queue(
        config: RuntimeConfig,
        *,
        queue_namespace: Optional[str] = None,
        queue: Optional[QueueBackend],
        queue_factory: Optional[Callable[[RuntimeConfig], QueueBackend]],
        field_encryptor: Optional[QueueFieldEncryptor] = None,
    ) -> QueueBackend:
        if queue is not None:
            return queue
        if queue_factory is not None:
            return queue_factory(config)
        if config.queue_partitions > 1 or config.enable_priority_fairness:
            from strider.queue.partitioned import PartitionedQueueBackend

            if config.queue_backend == QueueBackendType.REDIS:
                ns = queue_namespace or config.effective_queue_id
                return PartitionedQueueBackend.redis(
                    ns,
                    num_partitions=config.queue_partitions,
                    url=config.redis.url,
                    host=config.redis.host,
                    port=config.redis.port,
                    db=config.redis.db,
                    password=config.redis.password,
                    governance=config.queue_governance,
                    field_encryptor=field_encryptor,
                    enable_priority_fairness=config.enable_priority_fairness,
                    high_priority_threshold=config.high_priority_threshold,
                    high_priority_burst_limit=config.high_priority_burst_limit,
                    capacity_mode=config.queue_capacity_mode,
                    child_affinity=config.queue_child_affinity,
                )
            return PartitionedQueueBackend.in_memory(
                num_partitions=config.queue_partitions,
                governance=config.queue_governance,
                field_encryptor=field_encryptor,
                enable_priority_fairness=config.enable_priority_fairness,
                high_priority_threshold=config.high_priority_threshold,
                high_priority_burst_limit=config.high_priority_burst_limit,
                capacity_mode=config.queue_capacity_mode,
                child_affinity=config.queue_child_affinity,
            )
        if config.queue_backend == QueueBackendType.REDIS:
            from strider.queue.redis_lease import RedisLeaseQueue

            ns = queue_namespace or config.effective_queue_id
            return RedisLeaseQueue(
                ns,
                url=config.redis.url,
                host=config.redis.host,
                port=config.redis.port,
                db=config.redis.db,
                password=config.redis.password,
                governance=config.queue_governance,
                field_encryptor=field_encryptor,
            )
        return InMemoryLeaseQueue(
            governance=config.queue_governance,
            field_encryptor=field_encryptor,
        )

    def _load_pipelines(self) -> List[BasePipeline]:
        loaded: List[BasePipeline] = []
        for path in self.config.pipeline.pipelines:
            cls = tools.import_cls(path)
            if hasattr(cls, "from_runtime_config") and callable(cls.from_runtime_config):
                instance = cls.from_runtime_config(self.config)
            else:
                instance = cls()
            if not isinstance(instance, BasePipeline):
                raise ValueError(f"{path} must inherit strider.pipelines.BasePipeline")
            loaded.append(instance)
        return loaded

    @property
    def has_pipeline_factory(self) -> bool:
        return self._pipeline_factory is not None

    def create_worker_pipelines(self) -> List[BasePipeline]:
        if self._pipeline_factory is None:
            return []
        created = list(self._pipeline_factory())
        for inst in created:
            if not isinstance(inst, BasePipeline):
                raise ValueError("pipeline_factory must return BasePipeline instances")
        return self._wrap_pipelines_with_receipts(created)

    def create_render_downloader(self) -> Downloader:
        if self._render_downloader_factory is not None:
            dl = self._render_downloader_factory()
        else:
            cls_path = self.config.transport.render_downloader
            try:
                cls = tools.import_cls(cls_path)
            except (AttributeError, ImportError, ModuleNotFoundError) as exc:
                raise ImportError(
                    'Render mode requires browser extras: pip install "strider[render]"'
                ) from exc
            try:
                sig = inspect.signature(cls.__init__)
                accepts_no_global = "use_global_setting" in sig.parameters
            except (TypeError, ValueError):
                accepts_no_global = False
            dl = cls(use_global_setting=False) if accepts_no_global else cls()
        with self._render_downloaders_lock:
            self._created_render_downloaders.append(dl)
        return dl

    def close_render_downloaders(self) -> None:
        with self._render_downloaders_lock:
            downloaders = list(self._created_render_downloaders)
            self._created_render_downloaders.clear()
        closed_pool_ids: Set[int] = set()
        closed_dl_ids: Set[int] = set()
        for dl in downloaders:
            if id(dl) in closed_dl_ids:
                continue
            closed_dl_ids.add(id(dl))
            try:
                pool = (
                    dl.__dict__.get("_inst_pool")
                    or dl.__dict__.get("webdriver_pool")
                    or getattr(dl.__class__, "webdriver_pool", None)
                )
                if pool is not None:
                    if getattr(pool, "thread_safe", False):
                        # Thread-local drivers are closed on each exiting worker thread
                        continue
                    if id(pool) in closed_pool_ids:
                        continue
                    closed_pool_ids.add(id(pool))
                    if hasattr(dl, "close_all"):
                        dl.close_all()
                elif hasattr(dl, "close_all"):
                    dl.close_all()
                elif hasattr(dl, "close"):
                    sig = inspect.signature(dl.close)
                    req_params = [
                        p
                        for p in sig.parameters.values()
                        if p.default is inspect.Parameter.empty
                        and p.kind
                        in (
                            inspect.Parameter.POSITIONAL_ONLY,
                            inspect.Parameter.POSITIONAL_OR_KEYWORD,
                        )
                    ]
                    if not req_params:
                        dl.close()
            except Exception:
                pass

    @property
    def receipt_store(self) -> Optional[SinkReceiptStore]:
        return self._receipt_store

    @property
    def item_dedup(self) -> Optional[Any]:
        return self._item_dedup

    @property
    def pipelines(self) -> List[BasePipeline]:
        return self._pipelines

    def commit_items_result(
        self,
        items: List[Item],
        *,
        request_id: str,
        lease_token: str,
        committed_pipelines: Set[str],
        lease: Optional[Lease] = None,
        stop_event: Optional[threading.Event] = None,
        buckets: Optional[List[Dict[str, Any]]] = None,
        result_digest: Optional[str] = None,
        invoke_pre_to_db: bool = True,
    ) -> SinkCommitResult:
        if not items and not buckets:
            return SinkCommitResult(
                status=SinkCommitStatus.COMMITTED_AND_RECORDED,
                pipeline_id="",
                progress_key="",
            )
        return self._sink_router.commit_result(
            items,
            request_id=request_id,
            lease_token=lease_token,
            committed_pipelines=committed_pipelines,
            queue=self.queue,
            batch_max_size=self.config.pipeline.batch_max_size,
            lease=lease,
            run_id=self.run_id,
            item_dedup=self._item_dedup,
            receipt_store=self._receipt_store,
            stop_event=stop_event,
            buckets=buckets,
            result_digest=result_digest,
            invoke_pre_to_db=invoke_pre_to_db,
        )

    def commit_items(
        self,
        items: List[Item],
        *,
        request_id: str,
        lease_token: str,
        committed_pipelines: Set[str],
        lease: Optional[Lease] = None,
        stop_event: Optional[threading.Event] = None,
        buckets: Optional[List[Dict[str, Any]]] = None,
        result_digest: Optional[str] = None,
        before_write: Optional[Callable[[], None]] = None,
        invoke_pre_to_db: bool = True,
    ) -> bool:
        if not items and not buckets:
            return True
        return self._sink_router.commit(
            items,
            request_id=request_id,
            lease_token=lease_token,
            committed_pipelines=committed_pipelines,
            queue=self.queue,
            batch_max_size=self.config.pipeline.batch_max_size,
            lease=lease,
            run_id=self.run_id,
            item_dedup=self._item_dedup,
            receipt_store=self._receipt_store,
            stop_event=stop_event,
            buckets=buckets,
            result_digest=result_digest,
            before_write=before_write,
            invoke_pre_to_db=invoke_pre_to_db,
        )

    def create_downloader(self, *, use_session: bool = False) -> Downloader:
        if self._downloader_factory is not None:
            return self._downloader_factory(use_session)

        tcfg = self.config.transport
        cls_path = tcfg.session_downloader if use_session else tcfg.downloader
        cls = tools.import_cls(cls_path)
        if issubclass(cls, CurlCffiDownloader):
            return cls(config=tcfg.to_curl_cffi_config(), use_global_setting=False)
        return cls()

    def notify_child_enqueuing(
        self, parent_request_id: str, child_request_id: str, *, child_identity: str = ""
    ) -> object:
        if self._on_child_enqueuing is not None:
            try:
                notify: Any = self._on_child_enqueuing
                return notify(parent_request_id, child_request_id,
                              **({"child_identity": child_identity} if child_identity else {}))
            except Exception as exc:
                log.error(
                    "Critical on_child_enqueuing registration failed parent=%s child=%s: %s",
                    parent_request_id,
                    child_request_id,
                    redact_exception(exc),
                )
                raise
        return None

    def notify_child_enqueue_aborted(
        self, parent_request_id: str, child_request_id: str
    ) -> None:
        if self._on_child_enqueue_aborted is not None:
            try:
                self._on_child_enqueue_aborted(parent_request_id, child_request_id)
            except Exception as exc:
                log.warning(
                    "on_child_enqueue_aborted callback error parent=%s child=%s: %s",
                    parent_request_id,
                    child_request_id,
                    redact_exception(exc),
                )

    def notify_child_enqueued(self, parent_request_id: str, child_request_id: str) -> None:
        if self._on_child_enqueued is not None:
            try:
                self._on_child_enqueued(parent_request_id, child_request_id)
            except Exception as exc:
                log.error(
                    "Critical on_child_enqueued registration failed parent=%s child=%s: %s",
                    parent_request_id,
                    child_request_id,
                    redact_exception(exc),
                )
                raise

    def get_queue_delivery_receipt(self, request_id: str, identity: str = "") -> Optional[QueueDeliveryReceipt]:
        # 同名新请求不能抹去尚未结算的失败，也不能读走旧业务的失败。
        lookup = getattr(self.queue, "get_delivery_receipt", None)
        current = lookup(request_id) if lookup else None
        if not identity or (current and current.root_identity == identity):
            return current
        archived = getattr(self.queue, "get_archived_failure", None)
        return archived(request_id, identity) if archived else None

    def record_pending_nack(self, request_id: str, token: str) -> None:
        with self._stats_lock:
            self._pending_nacks.setdefault(request_id, set()).add(token)

    def confirm_nack(self, request_id: str, token: str) -> None:
        with self._stats_lock:
            tokens = self._pending_nacks.get(request_id)
            if tokens:
                tokens.discard(token)
                if not tokens:
                    self._pending_nacks.pop(request_id)

    def record_task_outcome(self, request_id: str, outcome: str, generation: str = "") -> None:
        with self._stats_lock:
            self._pending_nacks.pop(request_id, None)
            if outcome == "succeeded":
                self._unresolved_generations.pop(request_id, None)
            elif generation:
                self._unresolved_generations[request_id] = generation
            if outcome == "dead":
                self._unresolved_dead_ids.add(request_id)
                self._unresolved_uncertain_ids.discard(request_id)
            elif outcome == "uncertain":
                self._unresolved_uncertain_ids.add(request_id)
                self._unresolved_dead_ids.discard(request_id)
            elif outcome == "succeeded":
                self._unresolved_dead_ids.discard(request_id)
                self._unresolved_uncertain_ids.discard(request_id)

    def notify_task_finished(
        self, request_id: str, outcome: str, error: Optional[str] = None,
        *, lease_token: str = "", generation: str = "",
        recovery_callback: Optional[Callable[[str, str, Optional[str]], None]] = None,
        deferred_event_id: str = "",
    ) -> bool:
        callback = recovery_callback or self._on_task_finished
        receipt = None
        if callback is not None and outcome in ("dead", "uncertain"):
            try:
                receipt = self.get_queue_delivery_receipt(request_id)
                if self.task_child_binding:
                    child = self.task_child_binding(self.run_id, request_id)
                    if deferred_event_id and (
                        not child or child[1] != "PENDING"
                        or deferred_child_identity(self.run_id, request_id, child[2])[1] != deferred_event_id
                    ):
                        # 旧事件失去归属后只记录事件失败，不得结算或核销同名新请求。
                        return False
                    if child and (not child[2] or not receipt or receipt.root_identity != child[2]):
                        # 本次延后发布失败只结算自己的事件，异源回执仍由原运行处理。
                        receipt = self.get_queue_delivery_receipt(request_id, child[2]) if child[2] else None
            except Exception as exc:
                log.warning("Failure receipt unavailable for %s: %s", request_id, redact_exception(exc))
                return False
            if receipt and lease_token and receipt.lease_token != lease_token:
                self.record_stale()
                return recovery_callback is None
        if recovery_callback is None:
            self.record_task_outcome(request_id, outcome, generation)
        if callback is not None:
            tree_outcome = "dead" if outcome == "uncertain" else outcome
            try:
                callback(request_id, tree_outcome, error)
                # 扫描后可能已经换代。回写确认归属之前不能覆盖新代的运行统计。
                if recovery_callback is not None:
                    self.record_task_outcome(request_id, outcome, generation)
                if receipt is not None and receipt.state.value == outcome:
                    self.queue.release_delivery_receipt(request_id, receipt)
            except Exception as exc:
                log.warning(
                    "on_task_finished callback error request_id=%s outcome=%s: %s",
                    request_id,
                    outcome,
                    redact_exception(exc),
                )
                return False
        return True

    def record_anonymous_dead(self, count: int = 1) -> None:
        if count <= 0:
            return
        with self._stats_lock:
            self._unresolved_dead_anonymous += int(count)

    def has_unconfirmed_nacks(self) -> bool:
        with self._stats_lock:
            return bool(self._pending_nacks)

    def unmatched_failures(self, states: Mapping[Tuple[str, str], QueueState]) -> Tuple[int, int]:
        """仅同代的持久证据能替换相应本地通知，匿名失败仍保留。"""
        with self._stats_lock:
            known = {
                rid for rid, generation in states
                if self._unresolved_generations.get(rid, generation) == generation
            }
            return (
                len(self._unresolved_dead_ids - known) + self._unresolved_dead_anonymous,
                len(self._unresolved_uncertain_ids - known) + self._unresolved_uncertain_anonymous,
            )

    def get_delivery_evidence(self) -> Tuple[int, int, int]:
        """Return run-scoped (unresolved_dead, unresolved_uncertain, unresolved_failed_events)."""
        with self._stats_lock:
            return (
                len(self._unresolved_dead_ids) + self._unresolved_dead_anonymous,
                len(self._unresolved_uncertain_ids) + self._unresolved_uncertain_anonymous,
                len(self._unresolved_failed_event_ids),
            )

    def resolve_task_context(self, request_id: str) -> Optional[Any]:
        if self._resolve_task_context is None:
            return None
        return self._resolve_task_context(request_id)

    def record_success(self) -> None:
        with self._stats_lock:
            self.succeeded_count += 1

    def record_failure(self) -> None:
        with self._stats_lock:
            self.failed_count += 1

    def record_stale(self) -> None:
        with self._stats_lock:
            self.stale_count += 1

    def record_uncertain(self, request_id: Optional[str] = None, *, generation: str = "") -> None:
        with self._stats_lock:
            self.uncertain_count += 1
            if request_id:
                if generation:
                    self._unresolved_generations[str(request_id)] = generation
                self._unresolved_uncertain_ids.add(str(request_id))
                self._unresolved_dead_ids.discard(str(request_id))
            else:
                self._unresolved_uncertain_anonymous += 1

    def record_enqueue(self, *, inserted: bool) -> None:
        with self._stats_lock:
            self.enqueue_attempted += 1
            if inserted:
                self.enqueue_inserted += 1
            else:
                self.enqueue_duplicate += 1

    def set_run_state(self, parser_name: str, state: Any) -> None:
        self._run_states[parser_name] = state

    def get_run_state(self, parser_name: str) -> Any:
        return self._run_states.get(parser_name)

    def set_v2_parser_bindings(self, bindings: Mapping[str, Any]) -> None:
        with self._v2_parser_bindings_lock:
            self._v2_parser_bindings = dict(bindings)

    def update_v2_parser_binding(self, key: str, value: Any) -> None:
        with self._v2_parser_bindings_lock:
            self._v2_parser_bindings[key] = value

    def get_v2_parser_bindings(self) -> Dict[str, Any]:
        with self._v2_parser_bindings_lock:
            return dict(self._v2_parser_bindings)

    def register_event_handler(
        self, name: str, handler: Callable[[RuntimeEvent], Any]
    ) -> str:
        return self.event_handlers.register(name, handler)

    def _has_task_event(self, event: RuntimeEvent) -> bool:
        record = self.event_outbox.get_event(event.event_id)
        if record and event_receipt_signature(record.event.to_dict()) == event_receipt_signature(event.to_dict()):
            return True
        # 终态正文可能已清理，或 event_id 已被新事件复用。
        return self.event_outbox.get_task_state_outcome(event) is not None

    def stage_runtime_events(
        self,
        events: Sequence[RuntimeEvent],
        *,
        pre_marked_dispatch_ids: Sequence[str] = (),
    ) -> Tuple[int, List[str]]:
        if not events:
            return 0, []
        events = list(events)
        pre_marked = set(pre_marked_dispatch_ids) if pre_marked_dispatch_ids else set()
        # T2: Persist explicit task-state intent BEFORE staging into Outbox / ACKing
        # so a transient dispatch-store failure fails closed instead of letting auto-ACK
        # override an already-staged TaskStateEvent.
        ts_cb = self._on_task_state_event_staged
        commit_cb = self._on_task_state_event_committed
        rollback_cb = self._on_task_state_event_rollback
        marks: List[Tuple[str, str, RuntimeEvent, bool]] = []
        attempted = False
        completed = False
        try:
            for index, ev in enumerate(events):
                if ev.event_type != "task_state":
                    continue
                # 直接调用也在登记前固定完整身份，派发、重试与应用回执共用同一份正文。
                if not ev.event_id or not ev.idempotency_key or not ev.run_id or ev.created_at <= 0:
                    ev = events[index] = ev.bind_context(
                        run_id=ev.run_id or self.run_id, request_id=ev.request_id,
                        parser_name=ev.parser_name, scope="direct", logical_index=0,
                    )
                if not (self._on_task_state_intent or ts_cb):
                    continue
                tid = str(ev.payload.get("task_id") or "")
                disp_id = str(ev.payload.get("dispatch_id") or "")
                if not tid or not disp_id or disp_id in pre_marked:
                    continue
                if self._on_task_state_intent:
                    mark = self._on_task_state_intent(ev)
                    if isinstance(mark, RuntimeEvent):
                        events[index] = mark
                        continue
                    if isinstance(mark, tuple):
                        events[index], disp_id, mark = mark
                else:
                    assert ts_cb is not None
                    mark = ts_cb(tid, disp_id, int(ev.payload.get("state", 1)))
                marks.append((tid, disp_id, events[index], mark is not False))
            attempted = True
            newly, eids = self.event_outbox.stage_events(events)
            if newly < len(events):
                # 普通事件可按幂等键复用首份正文，任务状态不能借用别的意图。
                for ev in events:
                    if ev.event_type == "task_state" and ev.event_id and not self._has_task_event(ev):
                        raise ValueError(f"Outbox task state identity conflict for event {ev.event_id!r}")
            completed = True
        finally:
            for tid, disp_id, event, new in reversed(marks):
                keep = completed
                if attempted and not completed:
                    try:
                        keep = self._has_task_event(event)
                    except Exception as exc:
                        # 失去回包且无法读回时保留持久意图，阻止请求树自动确认。
                        keep = True
                        log.warning("无法核实任务状态事件 event_id=%s: %s",
                                    event.event_id, redact_exception(exc))
                callback = commit_cb if keep else rollback_cb
                if callback and (keep or commit_cb or new):
                    try:
                        callback(tid, disp_id)
                    except Exception as exc:
                        log.warning("任务状态登记回调失败 dispatch_id=%s keep=%s: %s",
                                    disp_id, keep, redact_exception(exc))
        self.wake_event_outbox()
        return newly, eids

    def sink_health(self) -> List[Dict[str, Any]]:
        if self._sink_router is None:
            return []
        return self._sink_router.sink_health()

    def has_active_event_dispatcher(self) -> bool:
        """Return True iff an active EventOutboxDispatcher is attached to drain staged events."""
        return callable(self._on_events_staged)

    def wake_event_outbox(self) -> None:
        wake_fn = self._on_events_staged
        if callable(wake_fn):
            try:
                wake_fn()
            except Exception:
                pass

    def stage_deferred_children(self, events: Sequence[RuntimeEvent]) -> int:
        """
        Durably stage deferred child-request publish events into EventOutbox and track
        their child_ids BEFORE writing to Outbox / waking the dispatcher so fast
        consumption or immediate dead-lettering never races ahead of registration.
        """
        ev_list = list(events)
        if not ev_list:
            return 0
        pre_pairs: List[Tuple[str, str, bool]] = []
        with self._stats_lock:
            for ev in ev_list:
                cid = str((ev.payload or {}).get("child_id") or "")
                if not cid:
                    continue
                pre_eid = str(ev.event_id or "")
                was_pending = cid in self._pending_deferred_child_ids
                pre_pairs.append((pre_eid, cid, was_pending))
                self._staging_deferred_child_counts[cid] = (
                    self._staging_deferred_child_counts.get(cid, 0) + 1
                )
                self._pending_deferred_child_ids.add(cid)
                if pre_eid:
                    self._deferred_event_to_child[pre_eid] = cid
            self._deferred_stage_seq += 1
            self._deferred_unchanged = 0
            self._deferred_retry_at = 0.0
        try:
            staged_count, eids = self.stage_runtime_events(ev_list)
            all_newly_staged = int(staged_count) >= len(ev_list)
            for ev, eid in zip(ev_list, eids):
                cid = str((ev.payload or {}).get("child_id") or "")
                if not cid:
                    continue
                pre_eid = str(ev.event_id or "")
                canon_eid = str(eid or pre_eid)
                if not all_newly_staged or (canon_eid and canon_eid != pre_eid):
                    rec = None
                    identity = str(ev.payload.get("child_identity") or "")
                    if identity:
                        rec = self.deferred_child_record(cid, identity)
                        if not rec or rec.event.event_id != canon_eid or rec.event.request_id != ev.request_id:
                            raise ValueError(f"Outbox deferred child identity conflict for event {canon_eid!r}")
                    elif canon_eid:
                        try:
                            rec = self.event_outbox.get_event(canon_eid)
                        except Exception:
                            rec = None
                    is_active = rec is None or rec.status in (
                        EventStatus.PENDING,
                        EventStatus.LEASED,
                    )
                    with self._stats_lock:
                        if is_active:
                            if canon_eid and canon_eid != pre_eid:
                                if pre_eid:
                                    self._deferred_event_to_child.pop(pre_eid, None)
                                self._deferred_event_to_child[canon_eid] = cid
                        else:
                            self._pending_deferred_child_ids.discard(cid)
                            if pre_eid:
                                self._deferred_event_to_child.pop(pre_eid, None)
                            if canon_eid:
                                self._deferred_event_to_child.pop(canon_eid, None)
            with self._stats_lock:
                self._deferred_stage_seq += 1
            return int(staged_count)
        except BaseException:
            # Roll back pre-registered entries unless Outbox already durably holds an active record.
            for pre_eid, cid, was_pending in pre_pairs:
                keep = was_pending
                if not keep and pre_eid:
                    try:
                        rec = self.event_outbox.get_event(pre_eid)
                        if (rec and rec.event.event_type == "deferred_child"
                                and rec.event.payload.get("child_id") == cid
                                and rec.status in (EventStatus.PENDING, EventStatus.LEASED)):
                            keep = True
                    except Exception:
                        keep = False
                if not keep:
                    with self._stats_lock:
                        self._pending_deferred_child_ids.discard(cid)
                        if pre_eid:
                            self._deferred_event_to_child.pop(pre_eid, None)
            raise
        finally:
            with self._stats_lock:
                for _, cid, _ in pre_pairs:
                    rem = self._staging_deferred_child_counts.get(cid, 0) - 1
                    if rem > 0:
                        self._staging_deferred_child_counts[cid] = rem
                    else:
                        self._staging_deferred_child_counts.pop(cid, None)
                self._deferred_stage_seq += 1

    def deferred_stage_seq(self) -> int:
        with self._stats_lock:
            return int(self._deferred_stage_seq)

    def _reconcile_deferred_page(self) -> None:
        # Rotate a bounded prefix under the lock; do all remote reads outside
        # it. Long-running early leases must not starve later completions.
        with self._stats_lock:
            pending = self._deferred_event_to_child
            if not pending or time.monotonic() < self._deferred_retry_at:
                return
            generation = self._deferred_stage_seq
            page = dict(islice(pending.items(), self._DEFERRED_PAGE_SIZE))
            for eid in page:
                pending.move_to_end(eid)

        lookup = getattr(self.event_outbox, "get_event_statuses", None)
        ids = list(page)
        statuses = (
            lookup(ids) if lookup else EventOutboxStore.get_event_statuses(self.event_outbox, ids)
        )
        # A successful publish clears only the dependency, not the child's
        # actual request. Report failed delivery separately to the task tree.
        resolved: Dict[str, Optional[Tuple[str, str, str]]] = {}
        for eid, cid in page.items():
            status = statuses.get(eid)
            if status == EventStatus.SUCCEEDED:
                resolved[eid] = None
            elif status == EventStatus.DEAD:
                record = self.event_outbox.get_event(eid)
                if record is not None and record.status != EventStatus.DEAD:
                    continue  # replayed since the metadata read
                error = (record.last_error if record else None) or "Deferred child publish failed"
                resolved[eid] = ("dead", error, "")
            elif status is None:
                # The event and the child's dead payload can both have expired.
                binding = self.task_child_binding(self.run_id, cid) if self.task_child_binding else None
                identity = binding[2] if binding else ""
                inspect_root = getattr(self.queue, "inspect_task_root", None)
                if identity and callable(inspect_root):
                    state, actual = inspect_root(cid)
                    if actual != identity:
                        state = None
                else:
                    state = self.queue.get_request_state(cid)
                receipt = self.get_queue_delivery_receipt(cid, identity) if state is None else None
                if receipt is not None:
                    state = receipt.state
                if state in (QueueState.DEAD, QueueState.UNCERTAIN):
                    token = receipt.lease_token if receipt else ""
                    resolved[eid] = (state.value, "Deferred child reached failed queue state", token)
                elif state is not None:
                    resolved[eid] = None

        failures = []
        with self._stats_lock:
            if generation != self._deferred_stage_seq:
                return  # a concurrent publish or local delivery changed the mirror
            if not resolved:
                # Back off only after whole scans without progress, not after
                # a single busy page. New publications restart probing immediately.
                size = len(pending)
                previous = self._deferred_unchanged // size
                self._deferred_unchanged += len(page)
                passes = self._deferred_unchanged // size
                if passes >= 3 and passes > previous:
                    delay = (0.02, 0.05, 0.1, 0.2)[min(passes - 3, 3)]
                    self._deferred_retry_at = time.monotonic() + delay
                return
            self._deferred_unchanged = 0
            for eid, failure in resolved.items():
                cid = page[eid]
                if pending.get(eid) != cid or self._staging_deferred_child_counts.get(cid):
                    continue
                del pending[eid]
                self._pending_deferred_child_ids.discard(cid)
                self._deferred_stage_seq += 1
                if failure:
                    failures.append((eid, cid, failure))
        for eid, cid, (outcome, error, token) in failures:
            self.notify_task_finished(cid, outcome, error, lease_token=token, deferred_event_id=eid)

    def _inspect_pending_deferred_children(
        self,
        *,
        include_outbox: bool = False,
        log_error: bool = True,
    ) -> Tuple[bool, bool]:
        """Return (has_pending, outbox_query_failed)."""
        try:
            self._reconcile_deferred_page()
        except Exception as exc:
            if log_error:
                log.warning("Unable to reconcile deferred events: %s", redact_exception(exc))
            return True, True
        with self._stats_lock:
            if self._pending_deferred_child_ids or self._staging_deferred_child_counts:
                return True, False
        if include_outbox:
            has_type_fn = getattr(self.event_outbox, "has_active_event_type", None)
            if callable(has_type_fn):
                try:
                    return bool(has_type_fn("deferred_child")), False
                except Exception as exc:
                    if log_error:
                        log.warning(
                            "RuntimeContext unable to check outbox active deferred_child events (fail-closed): %s",
                            redact_exception(exc),
                        )
                    return True, True
        return False, False

    def has_unfinished_publications(self) -> bool:
        probe = getattr(self.queue, "has_unfinished_publications", None)
        return bool(probe and probe())

    def has_pending_deferred_children(
        self,
        *,
        include_outbox: bool = False,
        fail_closed: bool = False,
    ) -> bool:
        pending, outbox_err = self._inspect_pending_deferred_children(
            include_outbox=include_outbox,
            log_error=fail_closed,
        )
        if outbox_err:
            with self._stats_lock:
                if self._pending_deferred_child_ids or self._staging_deferred_child_counts:
                    return True
            return bool(fail_closed)
        return pending

    def _deferred_event_id(self, child_id: str) -> str:
        binding = self.task_child_binding(self.run_id, child_id) if self.task_child_binding else None
        return deferred_child_identity(self.run_id, child_id, binding[2] if binding else "")[1]

    def deferred_child_record(self, child_id: str, identity: Optional[str] = None) -> Optional[OutboxEventRecord]:
        if identity is None:
            binding = self.task_child_binding(self.run_id, child_id) if self.task_child_binding else None
            identity = binding[2] if binding else ""
        key, eid = deferred_child_identity(self.run_id, child_id, identity)
        record = self.event_outbox.get_event(eid)
        if not record or not identity:
            return record
        ev = record.event
        if (ev.event_type != "deferred_child" or ev.handler_name != DEFERRED_CHILD_PUBLISH_HANDLER
                or ev.idempotency_key != key or ev.event_id != eid or ev.run_id != self.run_id
                or not ev.request_id or ev.payload.get("parent_request_id") != ev.request_id
                or ev.payload.get("child_id") != child_id or ev.payload.get("child_identity") != identity):
            return None
        return record

    def is_deferred_child_pending(self, child_id: str) -> bool:
        cid = str(child_id or "")
        if not cid:
            return False
        with self._stats_lock:
            if (
                cid in self._pending_deferred_child_ids
                or self._staging_deferred_child_counts.get(cid, 0) > 0
            ):
                return True
        try:
            record = self.deferred_child_record(cid)
            return record is not None and record.status in (EventStatus.PENDING, EventStatus.LEASED)
        except Exception:
            # A failed read is not evidence that a durable dependency vanished.
            return True

    def get_deferred_child_event_status(self, child_id: str) -> Optional[EventStatus]:
        cid = str(child_id or "")
        if not cid:
            return None
        rec = self.deferred_child_record(cid)
        return rec.status if rec is not None else None

    def _handle_deferred_child_publish(self, ev: RuntimeEvent) -> None:
        payload = ev.payload or {}
        parent_id = str(payload.get("parent_request_id") or ev.request_id or "")
        child_id = str(payload.get("child_id") or "")
        payload_json = str(payload.get("payload_json") or "")
        priority = int(payload.get("priority", 300))
        max_retries = int(payload.get("max_retries", self.config.retry.max_retries))
        if not child_id or not payload_json:
            raise ValueError(
                f"Malformed deferred_child event {ev.event_id!r}: missing child_id or payload_json"
            )
        identity = str(payload.get("child_identity") or "")
        options: Dict[str, Any] = {}
        if identity:
            read_version = getattr(self.queue, "root_ack_version", None)
            if callable(read_version):
                options["_ack_version"] = read_version(child_id, priority)
            binding = self.task_child_binding(self.run_id, child_id) if self.task_child_binding else None
            if not binding or binding[2] != identity or ev.run_id != self.run_id:
                # 派发可能已结算并清理。归属缺失按普通投递失败消耗预算，
                # 不得借用新主人的登记，也不能作为容量不足无限退避。
                raise ValueError(f"Unverified deferred child owner for request_id={child_id}")
            if binding[1] in ("SUCCEEDED", "DEAD"):
                self._forget_deferred(ev.event_id, child_id)
                return
            if binding[1] != "PENDING":
                raise EventBackpressureRetryError("Deferred child no longer pending", delay_seconds=0.1)
            # 已有事件和扫描撤销在同一节点上竞争。只有不可撤销的登记才可访问队列。
            if self.confirm_deferred_child and not self.confirm_deferred_child(
                self.run_id, parent_id, child_id, identity
            ):
                raise EventBackpressureRetryError("Deferred child ownership changed", delay_seconds=0.05)
            failure = self.get_queue_delivery_receipt(child_id, identity)
            if failure and failure.root_identity == identity:
                # 上次入队回复可能丢失。即使正文已过期，失败收据仍证明本次曾发布。
                if not self.notify_task_finished(child_id, failure.state.value, "Deferred child failed",
                                                 lease_token=failure.lease_token):
                    raise EventBackpressureRetryError("Child failure unresolved", delay_seconds=0.05)
                self._forget_deferred(ev.event_id, child_id)
                return
            options["_root_identity"] = identity
        elif self.task_child_binding and self.task_child_binding(self.run_id, child_id):
            raise EventBackpressureRetryError("Missing deferred child identity", delay_seconds=0.1)
        try:
            inserted = self.queue.enqueue(
                child_id,
                payload_json,
                priority=priority,
                max_retries=max_retries,
                **options,
            )
        except RootAckChanged as exc:
            raise EventBackpressureRetryError("Child ACK changed", delay_seconds=0.005) from exc
        except QueueFullError as exc:
            raise EventBackpressureRetryError(
                f"Queue full while publishing deferred child {child_id!r}: {exc}",
                delay_seconds=0.005,
            ) from exc

        self.record_enqueue(inserted=bool(inserted))

        if parent_id:
            self.notify_child_enqueued(parent_id, child_id)
        if not inserted and (
            self.queue.capabilities.request_state_inspection
            or hasattr(self.queue, "get_request_state")
        ):
            try:
                if identity:
                    inspect_child = getattr(self.queue, "inspect_task_root")
                    q_state, actual = inspect_child(child_id)
                    if actual != identity:
                        raise EventBackpressureRetryError("Foreign child publication", delay_seconds=0.05)
                else:
                    q_state = self.queue.get_request_state(child_id)
            except EventBackpressureRetryError:
                raise
            except Exception as exc:
                raise EventBackpressureRetryError(
                    f"Unable to verify deferred child {child_id!r}: {exc}", delay_seconds=0.05
                ) from exc
            if q_state is None:
                raise EventBackpressureRetryError(
                    f"Deferred child {child_id!r} is not confirmed active", delay_seconds=0.05
                )
            if q_state == QueueState.DEAD:
                self.notify_task_finished(
                    child_id,
                    "dead",
                    "Deferred child request already dead-lettered",
                )
            elif q_state == QueueState.UNCERTAIN:
                self.notify_task_finished(
                    child_id,
                    "uncertain",
                    "Deferred child request parked in sink commit uncertainty",
                )
            elif q_state == QueueState.SUCCEEDED:
                self.notify_task_finished(child_id, "succeeded")
        self._forget_deferred(ev.event_id, child_id)

    def _forget_deferred(self, event_id: str, child_id: str) -> None:
        with self._stats_lock:
            self._pending_deferred_child_ids.discard(child_id)
            self._deferred_event_to_child.pop(event_id, None)
            self._deferred_stage_seq += 1

    def has_pipeline_route(self, route_name: str) -> bool:
        if self._sink_router is None:
            return False
        return self._sink_router.has_route(route_name)

    def record_hook_event(
        self,
        *,
        request_id: str,
        parser_name: str,
        hook_type: str,
        status: str,
        error: Optional[str] = None,
        details: Optional[Dict[str, Any]] = None,
    ) -> HookEvent:
        event = HookEvent(
            event_id=f"evt_{uuid.uuid4().hex}",
            run_id=self.run_id,
            request_id=request_id,
            parser_name=parser_name,
            hook_type=hook_type,
            status=status,
            timestamp=time.time(),
            error=redact_text(error, max_len=512) if error else None,
            details=dict(details) if details else {},
        )
        with self._hook_events_lock:
            self._hook_events.append(event)
        dead_deferred_cid: Optional[str] = None
        if hook_type.startswith("event:") and details and details.get("event_id"):
            ev_id = str(details["event_id"])
            detail_cid = str(details.get("child_id") or "")
            with self._stats_lock:
                if status == "dead":
                    self._unresolved_failed_event_ids.add(ev_id)
                    cid = self._deferred_event_to_child.pop(ev_id, None) or detail_cid
                    if cid:
                        self._pending_deferred_child_ids.discard(cid)
                        self._deferred_stage_seq += 1
                        dead_deferred_cid = cid
                elif status == "succeeded":
                    self._unresolved_failed_event_ids.discard(ev_id)
                    cid = self._deferred_event_to_child.pop(ev_id, None) or detail_cid
                    if cid:
                        self._pending_deferred_child_ids.discard(cid)
                        self._deferred_stage_seq += 1
        if dead_deferred_cid:
            self.notify_task_finished(
                dead_deferred_cid,
                "dead",
                error or "Deferred child publish event dead-lettered",
                deferred_event_id=ev_id,
            )
        if self._hook_event_sink is not None:
            try:
                self._hook_event_sink(event)
            except Exception as sink_exc:
                log.warning(
                    "hook_event_sink failed for event_id=%s: %s",
                    event.event_id,
                    redact_exception(sink_exc),
                )
        return event

    def get_hook_events(self) -> List[HookEvent]:
        with self._hook_events_lock:
            return list(self._hook_events)

    def _close_queue_once(self) -> None:
        with self._stats_lock:
            if self._queue_closed:
                return
            self._queue_closed = True
        resources = [self.queue]
        if self._owns_event_outbox:
            resources.insert(0, self.event_outbox)
        if self._owns_item_dedup:
            resources.insert(0, self._item_dedup)
        for resource in resources:
            close = getattr(resource, "close", None)
            if callable(close):
                try:
                    close()
                except Exception as exc:
                    self.resource_close_failed = True
                    log.warning("Failed closing %s: %s", type(resource).__name__, redact_exception(exc))

    def _claim_execution(self) -> None:
        # 与 close 在同一把锁下决定资源归属，两个执行器也不能共享一次运行。
        with self._stats_lock:
            if self._closed or self._executor_owns_close:
                raise RuntimeError("RuntimeContext 已启动或已关闭，不能重复运行")
            self._executor_owns_close = True

    def _release_execution(self) -> None:
        with self._stats_lock:
            self._executor_owns_close = False

    def close(self) -> None:
        self._close_after_sinks()

    def _close_after_sinks(
        self, *, capture: Optional[Callable[[], None]] = None,
        finalized: Optional[Callable[[], None]] = None,
    ) -> None:
        with self._stats_lock:
            # 执行器可能已超时返回，但还有 Dispatcher 或请求线程在使用依赖。
            if self._closed or (self._executor_owns_close and capture is None):
                return
            self._closed = True
        router = self._sink_router
        exited = False

        def release() -> None:
            if not exited:
                router.wait_closed()
            self._close_queue_once()
            if finalized:
                finalized()

        try:
            self.close_render_downloaders()
            exited = router.close(timeout=self.config.pipeline.sink_close_timeout_seconds)
        finally:
            # 即使等待被中断也要安排清理。先取快照，防止队列被提前关闭。
            self.sink_shutdown_incomplete = not exited or router.close_failed
            try:
                if capture:
                    capture()
            finally:
                if exited:
                    release()
                else:
                    self._defer_sink_release(release)

    @staticmethod
    def _defer_sink_release(release: Callable[[], None]) -> None:
        log.error("Sink 尚未全部退出，延后释放队列")
        thread = threading.Thread(target=release, name="strider-sink-finalizer", daemon=False)
        try:
            thread.start()
        except BaseException as exc:
            if thread_launched(thread):
                raise
            # 无法再创建线程时，只能由当前调用者等候剩余写入并完成释放。
            log.error("无法启动 Sink 清理线程，转为同步关闭: %s", redact_exception(exc))
            release()
            if not isinstance(exc, RuntimeError):
                raise
