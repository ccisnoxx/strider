# -*- coding: utf-8 -*-
"""
Strider isolated runtime: immutable RuntimeConfig, RuntimeContext,
dependency-injected ParserWorker, single-threaded SinkDispatcher, and RuntimeExecutor.

Key invariants:
- Never mutates global `strider.setting`; multiple RuntimeContexts stay isolated.
- Every ParserWorker thread owns its own Downloader (and curl_cffi Session pool),
  and optionally its own Parser (via factory) and Pipelines (via pipeline_factory).
- By default, BasePipeline runs strictly on a single dedicated SinkDispatcher thread,
  honoring BasePipeline's single-threaded contract.
- Strict Queue V2 lifecycle: claim -> renew -> download -> parse -> stale check
  -> deterministic child enqueue (tracked) -> per-pipeline commit (tracked) -> ack/nack.
- Clean graceful stop: never closes shared Queue/Pipelines underneath hung live workers.
"""

from collections import deque
from collections.abc import Iterable
from contextlib import nullcontext
import copy
from dataclasses import dataclass, field
from enum import Enum
import hashlib
import inspect
import threading
import time
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Set, Tuple, Union
import uuid
import warnings

from strider.core.base_parser import RunParser, WorkerParser  # noqa: F401
from strider.core.events import (
    CompensationEvent,  # noqa: F401
    EventHandlerRegistry,
    EventOutboxDispatcher,
    EventOutboxStore,
    InMemoryEventOutboxStore,
    NotificationEvent,  # noqa: F401
    PostCommitEvent,  # noqa: F401
    RedisEventOutboxStore,
    RuntimeEvent,
    TaskStateEvent,  # noqa: F401
    bind_runtime_event_with_task_context,
)
from strider.core.exceptions import MigrationError, RequestExecutionError
from strider.core.schema_limits import MAX_RUN_ID_LENGTH, validate_bounded_identifier
from strider.core.serialization import (
    DeserializationError,
    ParserRegistry,
    SerializationError,
    compute_deterministic_child_request_id,
    compute_deterministic_compensation_request_id,
    deserialize_request_v2,
    safe_dumps,
    safe_loads,
    serialize_request_v2,
)
from strider.dedup.redis_item_dedup import RedisItemDedup, is_distributed_item_dedup
from strider.network.downloader import (
    CurlCffiDownloader,
    CurlCffiSessionDownloader,  # noqa: F401
)
from strider.network.downloader.base import (
    Downloader,
    RenderDownloader,  # noqa: F401
)
from strider.network.downloader.errors import InvalidRequestError
from strider.network.item import Item
from strider.network.request import Request
from strider.pipelines import (
    BasePipeline,
    DELIVERY_GUARANTEE_NATIVE_IDEMPOTENT,
    DELIVERY_GUARANTEE_TRANSACTIONAL,
)
from strider.pipelines.receipt import (
    IdempotentPipelineWrapper,
    SinkReceiptStore,
    StaleFencingTokenError,
)
from strider.pipelines.sink_router import (
    SinkCircuitOpenError,  # noqa: F401
    SinkCommitResult,
    SinkCommitStatus,
    SinkCommitUncertaintyError,
    SinkInFlightTimeoutError,  # noqa: F401
    SinkTimeoutError,  # noqa: F401
    _PerSinkWorker,  # noqa: F401
    _SinkCircuitBreaker,  # noqa: F401
    _SinkDispatcher,  # noqa: F401
    _SinkRouter,
    buckets_from_item_events as _buckets_from_item_events,
    chunk_rows as _chunk_rows,  # noqa: F401
    compute_children_digest as _compute_children_digest,
    compute_chunk_digest as _compute_chunk_digest,  # noqa: F401
    compute_pipeline_config_version,  # noqa: F401
    compute_result_digest as _compute_result_digest,
    execute_buckets_for_pipelines as _execute_buckets_for_pipelines,  # noqa: F401
    execute_pipelines_for_items as _execute_pipelines_for_items,  # noqa: F401
    normalize_items_into_buckets as _normalize_items_into_buckets,
    resolve_pipeline_id,
)
from strider.queue.base import (
    InMemoryLeaseQueue,
    Lease,
    LeaseRenewer,
    QueueBackend,
    QueueCapabilities,  # noqa: F401
    QueueCapabilityError,
    QueueConnectionError,
    QueueGovernanceConfig,
    QueueResetConflictError,
    TaskResult,
    UncertaintyRecord,
)
from strider.utils.log import log
from strider.utils.redact import (
    QueueFieldEncryptor,
    redact_exception,
    redact_text,
    redact_value,
)
import strider.utils.tools as tools

_pipeline_stable_id = resolve_pipeline_id

_MAX_REQUEST_SYNC_DEPTH = 32

_SINK_STOP_SENTINEL = object()


class QueueBackendType(str, Enum):
    """Explicitly supported Queue V2 backend types (rejects typos fail-fast)."""

    MEMORY = "memory"
    REDIS = "redis"


class TaskResultConflictError(RuntimeError):
    """Raised when a retried parse produces a different result digest after partial sink commit."""


class RunIdMismatchError(RuntimeError):
    """Raised when a worker claims a task belonging to a different run_id."""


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


def _parse_redis_host_port(ip_ports: Any) -> Tuple[str, int]:
    """Parse strider.setting.REDISDB_IP_PORTS into (host, port) with safe defaults."""
    if not ip_ports:
        return "127.0.0.1", 6379
    if isinstance(ip_ports, (list, tuple)):
        first = str(ip_ports[0]).strip() if ip_ports else ""
    else:
        first = str(ip_ports).split(",")[0].strip()
    if not first:
        return "127.0.0.1", 6379
    if ":" in first:
        host_part, port_part = first.rsplit(":", 1)
        host = host_part.strip() or "127.0.0.1"
        try:
            port = int(port_part.strip())
        except ValueError:
            port = 6379
        return host, port
    return first, 6379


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


def _invoke_error_hook(parser: Any, hook_name: str, request: Request, response: Any, exc: Exception):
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



@dataclass(frozen=True)
class RedisConfig:
    url: Optional[str] = None
    host: str = "127.0.0.1"
    port: int = 6379
    db: int = 0
    password: Optional[str] = None


@dataclass(frozen=True)
class MysqlConfig:
    host: Optional[str] = None
    port: int = 3306
    database: Optional[str] = None
    username: Optional[str] = None
    password: Optional[str] = None
    charset: str = "utf8mb4"
    connect_timeout: int = 10
    read_timeout: int = 30
    write_timeout: int = 30
    max_retries: int = 3


_DEFAULT_USERAGENT = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_14_2) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/73.0.3683.103 Safari/537.36"
)
_DEFAULT_RENDER_DOWNLOADER = "strider.network.downloader.SeleniumDownloader"


@dataclass(frozen=True)
class TransportConfig:
    downloader: str = "strider.network.downloader.CurlCffiDownloader"
    session_downloader: str = "strider.network.downloader.CurlCffiSessionDownloader"
    use_session: bool = False
    impersonate: Optional[str] = None
    verify: Any = True
    trust_env: bool = False
    default_headers: bool = True
    stream: bool = False
    timeout: Any = 22
    max_sessions: int = 64
    allow_floating_impersonate: bool = False
    random_headers: bool = True
    user_agent_type: str = "chrome"
    default_useragent: str = _DEFAULT_USERAGENT
    render_downloader: str = _DEFAULT_RENDER_DOWNLOADER


@dataclass(frozen=True)
class RetryConfig:
    max_retries: int = 3
    retry_delay_seconds: float = 0.5
    lease_seconds: float = 60.0
    renew_interval_seconds: float = 20.0
    reap_interval_seconds: float = 2.0


@dataclass(frozen=True)
class PipelineConfig:
    pipelines: Tuple[str, ...] = ()
    batch_max_size: int = 100
    enable_item_dedup: bool = False
    allow_in_memory_item_dedup: bool = False
    item_dedup_backend: str = "auto"  # "auto" | "memory" | "redis"
    item_dedup_ttl_seconds: Optional[float] = 86400.0 * 7
    sink_timeout_seconds: float = 30.0
    sink_queue_maxsize: int = 256
    circuit_breaker_failure_threshold: int = 5
    circuit_breaker_recovery_seconds: float = 30.0
    sink_retry_attempts: int = 0
    sink_retry_backoff_seconds: float = 0.2
    sink_close_timeout_seconds: float = 5.0
    sink_concurrency: int = 1
    max_pipeline_routes: int = 32
    max_sink_workers: int = 64
    allow_legacy_item_pipelines: bool = False
    max_legacy_custom_workers: int = 16
    progress_persist_retries: int = 2
    progress_persist_backoff_seconds: float = 0.05


@dataclass(frozen=True)
class RuntimeConfig:
    spider_name: str
    queue_id: Optional[str] = None
    thread_count: int = 1
    keep_alive: bool = False
    grace_period_seconds: float = 10.0
    redis: RedisConfig = field(default_factory=RedisConfig)
    mysql: MysqlConfig = field(default_factory=MysqlConfig)
    transport: TransportConfig = field(default_factory=TransportConfig)
    retry: RetryConfig = field(default_factory=RetryConfig)
    pipeline: PipelineConfig = field(default_factory=PipelineConfig)
    parameters: Tuple[Tuple[str, Any], ...] = ()
    queue_backend: Union[QueueBackendType, str] = QueueBackendType.MEMORY
    queue_governance: QueueGovernanceConfig = field(default_factory=QueueGovernanceConfig)
    worker_group_id: Optional[str] = None
    strict_run_id: bool = True
    result_conflict_policy: str = "dead_letter"  # "dead_letter" | "reset_progress"
    persist_task_result: bool = True
    fail_on_start_callback_error: bool = True
    queue_partitions: int = 1
    queue_capacity_mode: str = "strict_global"  # "strict_global" | "per_partition"
    queue_child_affinity: str = "hash"  # "hash" | "parent_shard"
    enable_priority_fairness: bool = False
    high_priority_threshold: int = 100
    high_priority_burst_limit: int = 4
    require_queue_encryption: bool = False
    require_idempotent_sinks: bool = False
    allow_non_durable_callbacks: bool = False
    allow_degraded_queue_capabilities: bool = False
    require_atomic_child_enqueue: Optional[bool] = None
    event_outbox_poll_interval: float = 0.05
    event_outbox_lease_seconds: float = 30.0
    event_outbox_retry_backoff_seconds: float = 0.25
    event_outbox_drain_timeout_seconds: float = 3.0

    def __post_init__(self) -> None:
        if isinstance(self.queue_backend, QueueBackendType):
            backend = self.queue_backend
        elif isinstance(self.queue_backend, str):
            try:
                backend = QueueBackendType(self.queue_backend)
            except ValueError as exc:
                allowed = [b.value for b in QueueBackendType]
                raise ValueError(
                    f"Invalid queue_backend {self.queue_backend!r}; expected one of {allowed}"
                ) from exc
        else:
            raise ValueError(
                f"Invalid queue_backend type {type(self.queue_backend).__name__}; expected QueueBackendType or str"
            )
        object.__setattr__(self, "queue_backend", backend)

        if self.result_conflict_policy not in ("dead_letter", "reset_progress"):
            raise ValueError(
                f"Invalid result_conflict_policy {self.result_conflict_policy!r}; "
                "expected 'dead_letter' or 'reset_progress'"
            )

        if (
            isinstance(self.queue_partitions, bool)
            or not isinstance(self.queue_partitions, int)
            or self.queue_partitions < 1
        ):
            raise ValueError(
                f"queue_partitions must be an integer >= 1, got {self.queue_partitions!r}"
            )
        if self.queue_capacity_mode not in ("strict_global", "per_partition"):
            raise ValueError(
                f"Invalid queue_capacity_mode {self.queue_capacity_mode!r}; "
                "expected 'strict_global' or 'per_partition'"
            )
        if self.queue_child_affinity not in ("hash", "parent_shard"):
            raise ValueError(
                f"Invalid queue_child_affinity {self.queue_child_affinity!r}; "
                "expected 'hash' or 'parent_shard'"
            )
        if self.pipeline.item_dedup_backend not in ("auto", "memory", "redis"):
            raise ValueError(
                f"Invalid pipeline.item_dedup_backend {self.pipeline.item_dedup_backend!r}; "
                "expected 'auto', 'memory', or 'redis'"
            )

    @property
    def effective_queue_id(self) -> str:
        if self.queue_id:
            return self.queue_id
        if self.worker_group_id:
            return f"{self.spider_name}:{self.worker_group_id}"
        return self.spider_name

    def resolve_queue_namespace(self, run_id: str) -> str:
        """
        Compute the isolated Queue namespace for a Run:
        - Explicit `queue_id` takes precedence when intentionally shared/pinned.
        - Otherwise `worker_group_id` groups multiple workers sharing one logical Run.
        - By default, isolates per Run via `<spider_name>:<run_id>` so concurrent runs
          of the same spider never steal each other's tasks.
        """
        if self.queue_id:
            return self.queue_id
        if self.worker_group_id:
            return f"{self.spider_name}:{self.worker_group_id}"
        return f"{self.spider_name}:{run_id}"

    @property
    def parameters_dict(self) -> Dict[str, Any]:
        return dict(self.parameters)

    def sanitized_dict(self) -> Dict[str, Any]:
        """Return a safe-to-log effective config summary with credentials masked."""
        return {
            "spider_name": self.spider_name,
            "queue_id": self.effective_queue_id,
            "worker_group_id": self.worker_group_id,
            "queue_backend": self.queue_backend.value,
            "strict_run_id": self.strict_run_id,
            "result_conflict_policy": self.result_conflict_policy,
            "persist_task_result": self.persist_task_result,
            "require_idempotent_sinks": self.require_idempotent_sinks,
            "allow_non_durable_callbacks": self.allow_non_durable_callbacks,
            "allow_degraded_queue_capabilities": self.allow_degraded_queue_capabilities,
            "require_atomic_child_enqueue": self.require_atomic_child_enqueue,
            "thread_count": self.thread_count,
            "keep_alive": self.keep_alive,
            "grace_period_seconds": self.grace_period_seconds,
            "redis": {
                "url": "***" if self.redis.url else None,
                "host": self.redis.host,
                "port": self.redis.port,
                "db": self.redis.db,
                "password": "***" if self.redis.password else None,
            },
            "mysql": {
                "host": self.mysql.host,
                "port": self.mysql.port,
                "database": self.mysql.database,
                "username": self.mysql.username,
                "password": "***" if self.mysql.password else None,
                "charset": self.mysql.charset,
                "max_retries": self.mysql.max_retries,
            },
            "transport": {
                "downloader": self.transport.downloader,
                "session_downloader": self.transport.session_downloader,
                "use_session": self.transport.use_session,
                "impersonate": self.transport.impersonate,
                "verify": self.transport.verify,
                "timeout": self.transport.timeout,
                "max_sessions": self.transport.max_sessions,
                "random_headers": self.transport.random_headers,
                "user_agent_type": self.transport.user_agent_type,
            },
            "retry": {
                "max_retries": self.retry.max_retries,
                "retry_delay_seconds": self.retry.retry_delay_seconds,
                "lease_seconds": self.retry.lease_seconds,
                "renew_interval_seconds": self.retry.renew_interval_seconds,
                "reap_interval_seconds": self.retry.reap_interval_seconds,
            },
            "pipeline": {
                "pipelines": list(self.pipeline.pipelines),
                "batch_max_size": self.pipeline.batch_max_size,
            },
        }

    @classmethod
    def from_setting(
        cls,
        spider_name: str,
        *,
        queue_id: Optional[str] = None,
        queue_backend: str = "memory",
        thread_count: Optional[int] = None,
        keep_alive: Optional[bool] = None,
        transport: Optional[TransportConfig] = None,
        retry: Optional[RetryConfig] = None,
        pipeline: Optional[PipelineConfig] = None,
        redis_cfg: Optional[RedisConfig] = None,
        mysql_cfg: Optional[MysqlConfig] = None,
        parameters: Optional[Dict[str, Any]] = None,
        worker_group_id: Optional[str] = None,
        strict_run_id: bool = True,
        result_conflict_policy: str = "dead_letter",
        persist_task_result: bool = True,
        require_idempotent_sinks: bool = False,
    ) -> "RuntimeConfig":
        """Build an immutable snapshot from strider.setting without mutating globals."""
        import strider.setting as setting

        curl_cfg = dict(getattr(setting, "CURL_CFFI", {}) or {})
        resolved_transport = transport or TransportConfig(
            downloader=setting.DOWNLOADER,
            session_downloader=setting.SESSION_DOWNLOADER,
            use_session=bool(setting.USE_SESSION),
            impersonate=curl_cfg.get("impersonate"),
            verify=curl_cfg.get("verify", True),
            trust_env=bool(curl_cfg.get("trust_env", False)),
            default_headers=bool(curl_cfg.get("default_headers", True)),
            timeout=setting.REQUEST_TIMEOUT,
            max_sessions=int(curl_cfg.get("max_sessions", 64)),
            allow_floating_impersonate=bool(
                curl_cfg.get("allow_floating_impersonate", False)
            ),
            random_headers=bool(setting.RANDOM_HEADERS),
            user_agent_type=str(setting.USER_AGENT_TYPE),
            default_useragent=str(setting.DEFAULT_USERAGENT),
            render_downloader=str(
                getattr(
                    setting,
                    "RENDER_DOWNLOADER",
                    "strider.network.downloader.SeleniumDownloader",
                )
            ),
        )
        lease_seconds = float(setting.REQUEST_LOST_TIMEOUT)
        resolved_retry = retry or RetryConfig(
            max_retries=int(setting.SPIDER_MAX_RETRY_TIMES),
            lease_seconds=lease_seconds,
            renew_interval_seconds=min(20.0, max(0.05, lease_seconds / 3.0)),
        )
        resolved_pipeline = pipeline or PipelineConfig(
            pipelines=tuple(setting.ITEM_PIPELINES or ()),
            batch_max_size=int(setting.ITEM_UPLOAD_BATCH_MAX_SIZE),
            enable_item_dedup=bool(getattr(setting, "ITEM_FILTER_ENABLE", False)),
        )
        resolved_mysql = mysql_cfg or MysqlConfig(
            host=setting.MYSQL_IP,
            port=int(setting.MYSQL_PORT or 3306),
            database=setting.MYSQL_DB,
            username=setting.MYSQL_USER_NAME,
            password=setting.MYSQL_USER_PASS,
        )
        redis_host, redis_port = _parse_redis_host_port(
            getattr(setting, "REDISDB_IP_PORTS", None)
        )
        resolved_redis = redis_cfg or RedisConfig(
            host=redis_host,
            port=redis_port,
            db=int(setting.REDISDB_DB or 0),
            password=setting.REDISDB_USER_PASS,
        )
        return cls(
            spider_name=spider_name,
            queue_id=queue_id,
            queue_backend=queue_backend,
            thread_count=int(
                thread_count if thread_count is not None else setting.SPIDER_THREAD_COUNT
            ),
            keep_alive=bool(keep_alive if keep_alive is not None else setting.KEEP_ALIVE),
            redis=resolved_redis,
            mysql=resolved_mysql,
            transport=resolved_transport,
            retry=resolved_retry,
            pipeline=resolved_pipeline,
            parameters=tuple(sorted((parameters or {}).items())),
            worker_group_id=worker_group_id,
            strict_run_id=strict_run_id,
            result_conflict_policy=result_conflict_policy,
            persist_task_result=persist_task_result,
            require_idempotent_sinks=require_idempotent_sinks,
        )


class RuntimeContext:
    """Isolated runtime container holding per-run config, queue, registry, and sink/pipelines."""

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
        on_child_enqueuing: Optional[Callable[[str, str], None]] = None,
        on_child_enqueue_aborted: Optional[Callable[[str, str], None]] = None,
        on_child_enqueued: Optional[Callable[[str, str], None]] = None,
        on_task_finished: Optional[Callable[[str, str, Optional[str]], None]] = None,
        resolve_task_context: Optional[Callable[[str], Optional[Any]]] = None,
        on_task_state_event_staged: Optional[Callable[[str, str, int], None]] = None,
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
            self.event_handlers: EventHandlerRegistry = (
                event_handler_registry or EventHandlerRegistry()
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
        self._pipelines: List[BasePipeline] = [
            w.pipeline for _, w in self._sink_router._default_workers
        ]
        self.pipeline_config_version: str = self._sink_router.pipeline_config_version
        self._closed = False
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
        self.succeeded_count = 0
        self.failed_count = 0
        self.stale_count = 0
        self.uncertain_count = 0
        self.sink_shutdown_incomplete = False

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
        direct = getattr(queue, "_redis", None)
        if direct is not None:
            return direct
        shards = getattr(queue, "_all_shards", None)
        if shards:
            first_client = getattr(shards[0], "_redis", None)
            if first_client is not None:
                return first_client
        return None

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
            invoke_pre_to_db=invoke_pre_to_db,
        )

    def create_downloader(self, *, use_session: bool = False) -> Downloader:
        if self._downloader_factory is not None:
            return self._downloader_factory(use_session)

        tcfg = self.config.transport
        cls_path = tcfg.session_downloader if use_session else tcfg.downloader
        cls = tools.import_cls(cls_path)
        if issubclass(cls, CurlCffiDownloader):
            dl_cfg = {
                "impersonate": tcfg.impersonate,
                "verify": tcfg.verify,
                "trust_env": tcfg.trust_env,
                "default_headers": tcfg.default_headers,
                "retry": 0,
                "max_sessions": tcfg.max_sessions,
                "allow_floating_impersonate": tcfg.allow_floating_impersonate,
                "timeout": tcfg.timeout,
                "random_headers": tcfg.random_headers,
                "user_agent_type": tcfg.user_agent_type,
                "default_useragent": tcfg.default_useragent,
            }
            return cls(config=dl_cfg, use_global_setting=False)
        return cls()

    def notify_child_enqueuing(self, parent_request_id: str, child_request_id: str) -> None:
        if self._on_child_enqueuing is not None:
            try:
                self._on_child_enqueuing(parent_request_id, child_request_id)
            except Exception as exc:
                log.warning(
                    "on_child_enqueuing callback error parent=%s child=%s: %s",
                    parent_request_id,
                    child_request_id,
                    redact_exception(exc),
                )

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
                log.warning(
                    "on_child_enqueued callback error parent=%s child=%s: %s",
                    parent_request_id,
                    child_request_id,
                    redact_exception(exc),
                )

    def notify_task_finished(
        self, request_id: str, outcome: str, error: Optional[str] = None
    ) -> None:
        if self._on_task_finished is not None:
            try:
                self._on_task_finished(request_id, outcome, error)
            except Exception as exc:
                log.warning(
                    "on_task_finished callback error request_id=%s outcome=%s: %s",
                    request_id,
                    outcome,
                    redact_exception(exc),
                )

    def resolve_task_context(self, request_id: str) -> Optional[Any]:
        if self._resolve_task_context is None:
            return None
        try:
            return self._resolve_task_context(request_id)
        except Exception as exc:
            log.warning(
                "resolve_task_context error request_id=%s: %s",
                request_id,
                redact_exception(exc),
            )
            return None

    def record_success(self) -> None:
        with self._stats_lock:
            self.succeeded_count += 1

    def record_failure(self) -> None:
        with self._stats_lock:
            self.failed_count += 1

    def record_stale(self) -> None:
        with self._stats_lock:
            self.stale_count += 1

    def record_uncertain(self) -> None:
        with self._stats_lock:
            self.uncertain_count += 1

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

    def stage_runtime_events(
        self, events: Sequence[RuntimeEvent]
    ) -> Tuple[int, List[str]]:
        if not events:
            return 0, []
        newly, eids = self.event_outbox.stage_events(events)
        # P0-1: Synchronously mark explicit task-state transitions BEFORE caller ACKs or
        # finalizes the request tree so auto-convergence never races ahead of TaskStateEvent.
        ts_cb = self._on_task_state_event_staged
        if callable(ts_cb):
            for ev in events:
                if ev.event_type == "task_state":
                    pl = ev.payload or {}
                    tid = str(pl.get("task_id") or "")
                    disp_id = str(pl.get("dispatch_id") or "")
                    if tid and disp_id:
                        try:
                            ts_cb(tid, disp_id, int(pl.get("state", 1)))
                        except Exception as cb_exc:
                            log.warning(
                                "on_task_state_event_staged error task_id=%s dispatch_id=%s: %s",
                                tid,
                                disp_id,
                                redact_exception(cb_exc),
                            )
        wake_fn = self._on_events_staged
        if callable(wake_fn):
            try:
                wake_fn()
            except Exception:
                pass
        return newly, eids

    def sink_health(self) -> List[Dict[str, Any]]:
        if self._sink_router is None:
            return []
        return self._sink_router.sink_health()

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
        if getattr(self, "_owns_item_dedup", False) and self._item_dedup is not None:
            close_dedup = getattr(self._item_dedup, "close", None)
            if callable(close_dedup):
                try:
                    close_dedup()
                except Exception:
                    pass
        if getattr(self, "_owns_event_outbox", False) and getattr(self, "event_outbox", None) is not None:
            try:
                self.event_outbox.close()
            except Exception:
                pass
        try:
            self.queue.close()
        except Exception:
            pass

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self.close_render_downloaders()
        if self._sink_router is not None:
            try:
                all_sinks_exited = self._sink_router.close(
                    timeout=self.config.pipeline.sink_close_timeout_seconds,
                    on_all_exited=self._close_queue_once,
                )
            except Exception:
                all_sinks_exited = True
            if all_sinks_exited:
                self._close_queue_once()
            else:
                self.sink_shutdown_incomplete = True
                log.error(
                    "RuntimeContext close timeout with live sink worker threads; "
                    "deferring queue.close() until hung sink threads exit"
                )
        else:
            for pipeline in self._pipelines:
                try:
                    pipeline.close()
                except Exception:
                    pass
            self._close_queue_once()


class ParserWorker(threading.Thread):
    """Dependency-injected Queue V2 worker with thread-exclusive Downloader & LeaseRenewer."""

    def __init__(
        self,
        worker_id: str,
        context: RuntimeContext,
        stop_event: threading.Event,
        *,
        poll_interval: float = 0.05,
        on_exit: Optional[Callable[[], None]] = None,
    ):
        super().__init__(name=worker_id, daemon=False)
        self.worker_id = worker_id
        self.context = context
        self._stop_event = stop_event
        self._poll_interval = poll_interval
        self._on_exit = on_exit
        self._downloader: Optional[Downloader] = None
        self._session_downloader: Optional[Downloader] = None
        self._render_downloader: Optional[Downloader] = None
        self._owned_parsers: Dict[str, Any] = {}
        self._worker_pipelines: Optional[List[BasePipeline]] = None
        self.is_idle = True

    def _get_parser(self, parser_name: str) -> Tuple[Any, Optional[threading.Lock]]:
        v2_bindings = self.context.get_v2_parser_bindings()
        if parser_name in self._owned_parsers:
            inst = self._owned_parsers[parser_name]
            if v2_bindings:
                for bk, bv in v2_bindings.items():
                    if getattr(inst, bk, None) is not bv:
                        try:
                            setattr(inst, bk, bv)
                        except Exception:
                            pass
            return inst, None
        registry = self.context.parser_registry
        parser, owned = registry.create_worker_instance(
            parser_name,
            worker_id=self.worker_id,
            run_state=self.context.get_run_state(parser_name),
        )
        if owned:
            if v2_bindings:
                for bk, bv in v2_bindings.items():
                    try:
                        setattr(parser, bk, bv)
                    except Exception:
                        pass
            open_fn = getattr(parser, "open", None)
            if callable(open_fn):
                try:
                    open_fn()
                except Exception:
                    if hasattr(parser, "close"):
                        try:
                            parser.close()
                        except Exception:
                            pass
                    raise
            self._owned_parsers[parser_name] = parser
            return parser, None
        return parser, registry.get_shared_lock(parser_name)

    def _get_worker_pipelines(self) -> List[BasePipeline]:
        if self._worker_pipelines is None:
            self._worker_pipelines = self.context.create_worker_pipelines()
        return self._worker_pipelines

    def _get_downloader(self, request: Request) -> Downloader:
        if getattr(request, "render", False):
            if self._render_downloader is None:
                self._render_downloader = self.context.create_render_downloader()
                if hasattr(self._render_downloader, "open"):
                    self._render_downloader.open(self)
            return self._render_downloader
        use_session = (
            self.context.config.transport.use_session
            if request.use_session is None
            else bool(request.use_session)
        )
        if use_session:
            if self._session_downloader is None:
                self._session_downloader = self.context.create_downloader(use_session=True)
                self._session_downloader.open(self)
            return self._session_downloader
        if self._downloader is None:
            self._downloader = self.context.create_downloader(use_session=False)
            self._downloader.open(self)
        return self._downloader

    def _close_owned_resources(self) -> None:
        for attr in ("_downloader", "_session_downloader"):
            dl = getattr(self, attr, None)
            if dl is not None:
                try:
                    dl.close()
                except Exception:
                    pass
                setattr(self, attr, None)
        if self._render_downloader is not None:
            try:
                pool = (
                    self._render_downloader.__dict__.get("_inst_pool")
                    or self._render_downloader.__dict__.get("webdriver_pool")
                    or getattr(self._render_downloader.__class__, "webdriver_pool", None)
                )
                if pool is not None and getattr(pool, "thread_safe", False):
                    # Release thread-local browser (e.g., PlaywrightDriver) on this exiting thread
                    thread_driver = getattr(pool, "driver", None)
                    if thread_driver is not None and hasattr(
                        self._render_downloader, "close"
                    ):
                        self._render_downloader.close(thread_driver)
                elif pool is None and not hasattr(self._render_downloader, "close_all"):
                    close_fn = getattr(self._render_downloader, "close", None)
                    if callable(close_fn):
                        sig = inspect.signature(close_fn)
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
                            close_fn()
                # Shared pool / close_all() is closed once by RuntimeContext after all workers exit
            except Exception:
                pass
            self._render_downloader = None
        for parser in list(self._owned_parsers.values()):
            if hasattr(parser, "close"):
                try:
                    parser.close()
                except Exception:
                    pass
        self._owned_parsers.clear()
        if self._worker_pipelines is not None:
            for pipeline in self._worker_pipelines:
                try:
                    pipeline.close()
                except Exception:
                    pass
            self._worker_pipelines = None

    def _commit_items(
        self,
        items: List[Item],
        *,
        request_id: str,
        lease_token: str,
        committed_pipelines: Set[str],
        lease: Optional[Lease] = None,
        buckets: Optional[List[Dict[str, Any]]] = None,
        result_digest: Optional[str] = None,
        invoke_pre_to_db: bool = True,
    ) -> bool:
        if not items and not buckets:
            return True
        return self.context.commit_items(
            items,
            request_id=request_id,
            lease_token=lease_token,
            committed_pipelines=committed_pipelines,
            lease=lease,
            stop_event=self._stop_event,
            buckets=buckets,
            result_digest=result_digest,
            invoke_pre_to_db=invoke_pre_to_db,
        )

    def _release_response(self, response: Any, downloader: Optional[Downloader] = None) -> None:
        if response is None:
            return
        browser = getattr(response, "browser", None)
        if browser is not None:
            render_dl = downloader or self._render_downloader or Request.render_downloader
            if render_dl is not None and hasattr(render_dl, "put_back"):
                try:
                    render_dl.put_back(browser)
                except Exception:
                    pass
                return
        if hasattr(response, "close"):
            try:
                response.close()
            except Exception:
                pass

    def _execute_request_pipeline(
        self,
        request: Request,
        parser_name: str,
        *,
        sync_depth: int = 0,
    ) -> Tuple[bool, List[Request], List[Item], List[Callable], List[RuntimeEvent], Any, Optional[Downloader]]:
        """
        Execute download_midware -> download -> validate -> callback (including recursive
        inline execution for child requests with `request_sync=True`).
        Returns (validated_ok, async_child_requests, items, callbacks, runtime_events, last_response, downloader).
        """
        if sync_depth > _MAX_REQUEST_SYNC_DEPTH:
            depth_err = RecursionError(
                f"Exceeded max request_sync depth ({_MAX_REQUEST_SYNC_DEPTH}) for {request.url}"
            )
            raise RequestExecutionError(
                request=request,
                parser_name=parser_name,
                cause=depth_err,
                stage="sync_depth",
                sync_depth=sync_depth,
            ) from depth_err
        cfg = self.context.config
        registry = self.context.parser_registry
        stage = "init_parser"
        response = None
        used_downloader = None

        try:
            parser, parser_lock = self._get_parser(parser_name)
            lock_ctx = parser_lock if parser_lock is not None else nullcontext()

            if request.auto_request:
                req_to_send = request
                stage = "download_midware"
                with lock_ctx:
                    if request.download_midware:
                        mws = (
                            request.download_midware
                            if isinstance(request.download_midware, (list, tuple))
                            else [request.download_midware]
                        )
                        for mw_name in mws:
                            if callable(mw_name):
                                maybe_req = mw_name(req_to_send)
                            else:
                                mw = registry.resolve_method(
                                    parser_name, mw_name, parser=parser
                                )
                                maybe_req = mw(req_to_send)
                            if maybe_req is not None:
                                req_to_send = maybe_req
                    elif request.download_midware is not False:
                        maybe_req = parser.download_midware(request)
                        if maybe_req is not None:
                            req_to_send = maybe_req

                if isinstance(req_to_send, (tuple, list)) and len(req_to_send) == 2:
                    req_to_send, response = req_to_send

                if response is None:
                    stage = "download"
                    used_downloader = self._get_downloader(req_to_send)
                    if (
                        not getattr(req_to_send, "render", False)
                        and "timeout" not in req_to_send.requests_kwargs
                    ):
                        req_to_send.requests_kwargs["timeout"] = cfg.transport.timeout
                    response = req_to_send.get_response(
                        downloader=used_downloader, stop_event=self._stop_event
                    )

                stage = "validate"
                with lock_ctx:
                    valid = parser.validate(request, response)
                if valid is False:
                    return False, [], [], [], [], response, used_downloader

            child_requests: List[Request] = []
            items: List[Item] = []
            callbacks: List[Callable] = []
            runtime_events: List[RuntimeEvent] = []
            sync_children: List[Request] = []

            stage = "callback"
            with lock_ctx:
                if callable(request.callback):
                    cb_fn = request.callback
                else:
                    cb_fn = registry.resolve_callback(
                        parser_name, request.callback, parser=parser
                    )
                results = cb_fn(request, response)
                if results is not None and not isinstance(results, Iterable):
                    raise TypeError(
                        f"{parser_name}.{request.callback or 'parse'} must return an iterable"
                    )

                for result in results or []:
                    if isinstance(result, Request):
                        result.parser_name = result.parser_name or parser_name
                        if getattr(result, "request_sync", False):
                            sync_children.append(result)
                        else:
                            child_requests.append(result)
                    elif isinstance(result, Item):
                        items.append(result)
                    elif isinstance(result, RuntimeEvent):
                        runtime_events.append(result)
                    elif callable(result):
                        if not cfg.allow_non_durable_callbacks:
                            raise MigrationError(
                                f"{parser_name}.{request.callback or 'parse'} yielded a non-durable "
                                "callable, which cannot be persisted reliably across crashes. Yield a "
                                "durable RuntimeEvent (PostCommitEvent, TaskStateEvent, NotificationEvent) "
                                "instead, or pass allow_non_durable_callbacks=True temporarily during migration."
                            )
                        warnings.warn(
                            f"{parser_name}.{request.callback or 'parse'} yielded a non-durable callable "
                            "under allow_non_durable_callbacks=True (best-effort only; planned for removal in 1.0.0).",
                            DeprecationWarning,
                            stacklevel=2,
                        )
                        callbacks.append(result)
                    elif result is not None:
                        raise TypeError(
                            f"Unsupported yielded result type: {type(result).__name__}"
                        )

            # Release parent response promptly before recursing into request_sync children
            if sync_children:
                self._release_response(response, used_downloader)
                response = None
                used_downloader = None
                for sync_req in sync_children:
                    _, sub_children, sub_items, sub_cbs, sub_events, sub_resp, sub_dl = (
                        self._execute_request_pipeline(
                            sync_req,
                            sync_req.parser_name or parser_name,
                            sync_depth=sync_depth + 1,
                        )
                    )
                    self._release_response(sub_resp, sub_dl)
                    child_requests.extend(sub_children)
                    items.extend(sub_items)
                    callbacks.extend(sub_cbs)
                    runtime_events.extend(sub_events)

            return True, child_requests, items, callbacks, runtime_events, response, used_downloader
        except RequestExecutionError as rex:
            if sync_depth == 0 and rex.parent_request is None:
                rex.parent_request = request
                rex.parent_parser_name = parser_name
            raise
        except (
            StaleFencingTokenError,
            SinkCommitUncertaintyError,
            TaskResultConflictError,
        ):
            self._release_response(response, used_downloader)
            raise
        except Exception as exc:
            raise RequestExecutionError(
                request=request,
                parser_name=parser_name,
                cause=exc,
                response=response,
                downloader=used_downloader,
                stage=stage,
                sync_depth=sync_depth,
                parent_request=request if sync_depth == 0 else None,
                parent_parser_name=parser_name if sync_depth == 0 else None,
            ) from exc

    def process_lease(self, lease: Lease) -> None:
        cfg = self.context.config
        queue = self.context.queue
        registry = self.context.parser_registry
        response = None
        response_dl = None

        try:
            request = deserialize_request_v2(
                lease.payload,
                parser_registry=registry,
                field_encryptor=self.context.field_encryptor,
            )
        except (DeserializationError, ValueError, TypeError) as exc:
            redacted_err = redact_exception(exc)
            log.error("Invalid Request V2 payload %s: %s", lease.request_id, redacted_err)
            try:
                queue.nack(
                    lease.request_id,
                    lease.lease_token,
                    error=redacted_err,
                    force_dead=True,
                )
            except QueueConnectionError as nack_exc:
                log.warning(
                    "Worker %s failed to dead-letter invalid payload %s: %s",
                    self.worker_id,
                    lease.request_id,
                    redact_exception(nack_exc),
                )
            self.context.record_failure()
            self.context.notify_task_finished(lease.request_id, "dead", redacted_err)
            return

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
                try:
                    queue.nack(
                        lease.request_id,
                        lease.lease_token,
                        error=err_msg,
                        force_dead=True,
                    )
                except QueueConnectionError as nack_exc:
                    log.warning(
                        "Worker %s failed to nack cross-run task %s: %s",
                        self.worker_id,
                        lease.request_id,
                        redact_exception(nack_exc),
                    )
                self.context.record_failure()
                self.context.notify_task_finished(lease.request_id, "dead", err_msg)
                return

        parser_name = request.parser_name
        if not parser_name:
            names = registry.names()
            if len(names) == 1:
                parser_name = names[0]
                request.parser_name = parser_name
            else:
                queue.nack(
                    lease.request_id,
                    lease.lease_token,
                    error="Missing parser_name",
                    force_dead=True,
                )
                self.context.record_failure()
                self.context.notify_task_finished(
                    lease.request_id, "dead", "Missing parser_name"
                )
                return

        renewer = LeaseRenewer(
            queue,
            lease,
            lease_seconds=cfg.retry.lease_seconds,
            interval_seconds=cfg.retry.renew_interval_seconds,
        )
        task_ctx = self.context.resolve_task_context(lease.request_id)
        task_ctx_mgr = None
        if task_ctx is not None:
            from strider.core.task_dispatch import task_execution_context

            task_ctx_mgr = task_execution_context(
                run_id=task_ctx.run_id,
                task_id=task_ctx.task_id,
                lease_token=task_ctx.lease_token,
                dispatch_id=task_ctx.dispatch_id,
                user_task_id=task_ctx.user_task_id,
            )
            task_ctx_mgr.__enter__()
        try:
            with renewer:
                existing_task_result: Optional[TaskResult] = None
                can_persist_result = (
                    queue.capabilities.durable_task_result
                    or getattr(queue, "_allow_degraded_fallback", False)
                )
                existing_tr_raw = (
                    queue.get_task_result(lease.request_id)
                    if (cfg.persist_task_result or can_persist_result)
                    else None
                )
                if existing_tr_raw:
                    try:
                        existing_task_result = TaskResult.from_dict(
                            safe_loads(
                                existing_tr_raw,
                                allow_legacy_literal=False,
                                restore_bytes=True,
                            )
                        )
                    except Exception as tr_exc:
                        log.warning(
                            "Ignoring unreadable TaskResult for request_id=%s: %s",
                            lease.request_id,
                            redact_exception(tr_exc),
                        )
                        existing_task_result = None

                progress = queue.get_task_progress(lease.request_id)
                enqueued_children: Set[str] = set(progress.get("children", ()))
                committed_pipelines: Set[str] = set(progress.get("pipelines", ()))
                has_staged_events: bool = self.context.event_outbox.has_staged_for_request(
                    lease.request_id
                )

                child_entries: List[Dict[str, Any]] = []
                buckets: List[Dict[str, Any]] = []
                callbacks: List[Callable] = []
                bound_events: List[RuntimeEvent] = []
                result_digest: str = ""
                children_digest: str = ""
                force_overwrite_result = False

                def _has_irrevocable_tree_or_events() -> bool:
                    return bool(enqueued_children or has_staged_events)

                def _try_reset_or_conflict(reason_msg: str) -> bool:
                    """
                    Enforce D12 conflict semantics:
                    - Irrevocable side effects (enqueued_children or staged_events) NEVER allow reset.
                    - Only committed_pipelines alone may reset when policy=='reset_progress'.
                    Returns True if progress was reset, False if lease became stale.
                    Raises TaskResultConflictError on conflict.
                    """
                    if _has_irrevocable_tree_or_events():
                        raise TaskResultConflictError(
                            f"{reason_msg} with irreversible side effects "
                            f"(enqueued_children={len(enqueued_children)}, "
                            f"staged_events={has_staged_events}, "
                            f"committed_pipelines={len(committed_pipelines)})"
                        )
                    if committed_pipelines:
                        if cfg.result_conflict_policy == "reset_progress":
                            try:
                                reset_ok = queue.reset_task_progress(
                                    lease.request_id, lease_token=lease.lease_token
                                )
                            except QueueResetConflictError as qrc_exc:
                                raise TaskResultConflictError(
                                    f"{reason_msg}: {qrc_exc}"
                                ) from qrc_exc
                            if not reset_ok:
                                lease.is_stale = True
                                self.context.record_stale()
                                return False
                            committed_pipelines.clear()
                            return True
                        raise TaskResultConflictError(
                            f"{reason_msg} with {len(committed_pipelines)} already-committed sink chunks"
                        )
                    return True

                def _is_task_result_compatible_with_sinks(tr: TaskResult) -> Tuple[bool, str]:
                    stored_ver = str(getattr(tr, "pipeline_config_version", "") or "")
                    cur_ver = str(self.context.pipeline_config_version or "")
                    if stored_ver and cur_ver and stored_ver != cur_ver:
                        return (
                            False,
                            f"pipeline_config_version changed (previous={stored_ver} current={cur_ver})",
                        )
                    for ev in tr.item_events:
                        for rname in ev.get("route_names") or ():
                            if not self.context._sink_router.has_route(str(rname)):
                                return (
                                    False,
                                    f"persisted static pipeline route {rname!r} is no longer registered",
                                )
                    return True, ""

                if existing_task_result is not None:
                    tr_ok, tr_reason = _is_task_result_compatible_with_sinks(
                        existing_task_result
                    )
                    if not tr_ok:
                        if not _try_reset_or_conflict(
                            f"TaskResult incompatible on retry for request_id={lease.request_id}: {tr_reason}"
                        ):
                            return
                        existing_task_result = None
                        force_overwrite_result = True

                if (
                    existing_task_result is not None
                    and existing_task_result.replayable
                    and cfg.persist_task_result
                ):
                    # Immutable TaskResult replay: all sinks consume the exact same first-attempt
                    # parse output without re-fetching or splitting across live page changes.
                    result_digest = existing_task_result.payload_digest
                    children_digest = existing_task_result.children_digest
                    child_entries = list(existing_task_result.children)
                    buckets = _buckets_from_item_events(
                        existing_task_result.item_events
                    )
                    bound_events = [
                        RuntimeEvent.from_dict(ev_d)
                        for ev_d in existing_task_result.post_commit_events
                    ]
                else:
                    validated, child_requests, items, callbacks, runtime_events, response, response_dl = (
                        self._execute_request_pipeline(request, parser_name, sync_depth=0)
                    )
                    if not validated:
                        if _has_irrevocable_tree_or_events() or committed_pipelines:
                            if not _try_reset_or_conflict(
                                f"Validation returned False on retry for request_id={lease.request_id} "
                                "after prior side effects"
                            ):
                                return
                        if queue.ack(lease.request_id, lease.lease_token):
                            self.context.record_success()
                            self.context.notify_task_finished(
                                lease.request_id, "succeeded"
                            )
                        else:
                            lease.is_stale = True
                            self.context.record_stale()
                        return

                    if lease.is_stale:
                        self.context.record_stale()
                        return

                    child_payload_digests: List[str] = []
                    for child_idx, child in enumerate(child_requests):
                        explicit_id = getattr(child, "request_id", None)
                        if not explicit_id or explicit_id == lease.request_id:
                            child_id = compute_deterministic_child_request_id(
                                self.context.run_id,
                                lease.request_id,
                                child,
                                child_idx,
                            )
                            child.request_id = child_id
                        else:
                            child_id = explicit_id
                        plain_child_payload = serialize_request_v2(
                            child,
                            request_id=child_id,
                            run_id=self.context.run_id,
                            field_encryptor=None,
                        )
                        child_payload_digests.append(
                            hashlib.sha256(plain_child_payload.encode("utf-8")).hexdigest()
                        )
                        if self.context.field_encryptor is not None:
                            child_payload_json = serialize_request_v2(
                                child,
                                request_id=child_id,
                                run_id=self.context.run_id,
                                field_encryptor=self.context.field_encryptor,
                            )
                        else:
                            child_payload_json = plain_child_payload
                        child_entries.append(
                            {
                                "child_id": child_id,
                                "payload_json": child_payload_json,
                                "priority": int(getattr(child, "priority", 300)),
                            }
                        )

                    buckets, item_events, has_custom_pipelines = (
                        _normalize_items_into_buckets(
                            items,
                            invoke_pre_to_db=True,
                            item_dedup=self.context.item_dedup,
                            allow_legacy_item_pipelines=cfg.pipeline.allow_legacy_item_pipelines,
                        )
                    )
                    now_ev_ts = time.time()
                    bound_events = [
                        bind_runtime_event_with_task_context(
                            ev,
                            run_id=self.context.run_id,
                            request_id=lease.request_id,
                            parser_name=parser_name,
                            scope="post_commit",
                            logical_index=ev_idx,
                            task_ctx=task_ctx,
                            now=now_ev_ts,
                        )
                        for ev_idx, ev in enumerate(runtime_events)
                    ]
                    post_commit_event_dicts = [ev.to_dict() for ev in bound_events]
                    children_digest = _compute_children_digest(
                        child_entries,
                        child_payload_digests=child_payload_digests,
                    )
                    result_digest = _compute_result_digest(
                        child_entries,
                        item_events,
                        child_payload_digests=child_payload_digests,
                        post_commit_events=post_commit_event_dicts or None,
                    )

                    # D12 L2 children lock: if a prior non-replayable attempt persisted its
                    # child request list (e.g. legacy custom pipelines or oversized items),
                    # lock child_entries to the first persisted snapshot whenever children
                    # match or protect against a divergent second child tree.
                    if (
                        existing_task_result is not None
                        and not existing_task_result.replayable
                        and existing_task_result.children_replayable
                        and existing_task_result.children
                    ):
                        prev_children_digest = (
                            existing_task_result.children_digest
                            or _compute_children_digest(list(existing_task_result.children))
                        )
                        if prev_children_digest != children_digest:
                            if _has_irrevocable_tree_or_events() or committed_pipelines:
                                if not _try_reset_or_conflict(
                                    f"Child request tree diverged on retry for request_id={lease.request_id}: "
                                    f"previous_children={prev_children_digest} current_children={children_digest}"
                                ):
                                    return
                                force_overwrite_result = True
                            else:
                                force_overwrite_result = True
                        else:
                            # Reuse exact first-persisted child entries to guarantee identical payloads
                            child_entries = list(existing_task_result.children)
                            if existing_task_result.post_commit_events and not bound_events:
                                bound_events = [
                                    RuntimeEvent.from_dict(ev_d)
                                    for ev_d in existing_task_result.post_commit_events
                                ]

                    should_overwrite_result = force_overwrite_result
                    if (
                        existing_task_result is not None
                        and existing_task_result.payload_digest != result_digest
                    ):
                        if not _try_reset_or_conflict(
                            f"Parse result digest changed on retry for request_id={lease.request_id}: "
                            f"previous={existing_task_result.payload_digest} current={result_digest}"
                        ):
                            return
                        should_overwrite_result = True

                    if (
                        (child_entries or buckets or post_commit_event_dicts)
                        and (existing_task_result is None or should_overwrite_result)
                        and (cfg.persist_task_result or can_persist_result)
                    ):
                        tr_json: Optional[str] = None
                        max_prog = queue.governance.max_progress_bytes
                        can_try_full = (
                            cfg.persist_task_result
                            and not has_custom_pipelines
                            and not callbacks
                        )
                        if can_try_full:
                            full_tr = TaskResult(
                                result_id=f"res_{result_digest}",
                                request_id=lease.request_id,
                                payload_digest=result_digest,
                                children=tuple(child_entries),
                                item_events=tuple(item_events),
                                replayable=True,
                                pipeline_config_version=self.context.pipeline_config_version,
                                children_digest=children_digest,
                                children_replayable=True,
                                post_commit_events=tuple(post_commit_event_dicts),
                            )
                            try:
                                candidate = safe_dumps(
                                    full_tr.to_dict(), allow_bytes_envelope=True
                                )
                                if not max_prog or len(candidate.encode("utf-8")) <= max_prog:
                                    tr_json = candidate
                            except SerializationError:
                                tr_json = None

                        # D12 L2 fallback: persist child requests (+ post_commit_events) even when
                        # items cannot be serialized (custom pipelines, legacy callbacks, or oversized items).
                        if tr_json is None and cfg.persist_task_result and (
                            child_entries or post_commit_event_dicts
                        ):
                            children_only_tr = TaskResult(
                                result_id=f"res_{result_digest}",
                                request_id=lease.request_id,
                                payload_digest=result_digest,
                                children=tuple(child_entries),
                                item_events=(),
                                replayable=False,
                                pipeline_config_version=self.context.pipeline_config_version,
                                children_digest=children_digest,
                                children_replayable=bool(child_entries),
                                post_commit_events=tuple(post_commit_event_dicts),
                            )
                            try:
                                candidate = safe_dumps(
                                    children_only_tr.to_dict(), allow_bytes_envelope=True
                                )
                                if not max_prog or len(candidate.encode("utf-8")) <= max_prog:
                                    tr_json = candidate
                            except SerializationError:
                                tr_json = None

                        if tr_json is None:
                            digest_only_tr = TaskResult(
                                result_id=f"res_{result_digest}",
                                request_id=lease.request_id,
                                payload_digest=result_digest,
                                children=(),
                                item_events=(),
                                replayable=False,
                                pipeline_config_version=self.context.pipeline_config_version,
                                children_digest=children_digest,
                                children_replayable=False,
                                post_commit_events=(),
                            )
                            tr_json = safe_dumps(digest_only_tr.to_dict())

                        save_status, stored_raw = queue.save_task_result(
                            lease.request_id,
                            tr_json,
                            lease_token=lease.lease_token,
                            overwrite=should_overwrite_result,
                        )
                        if save_status == "stale":
                            lease.is_stale = True
                            self.context.record_stale()
                            return
                        if save_status == "exists" and stored_raw:
                            # P1-4: Refresh progress/outbox state before resolving concurrent TaskResult conflict
                            fresh_progress = queue.get_task_progress(lease.request_id)
                            enqueued_children = set(fresh_progress.get("children", ()))
                            committed_pipelines = set(fresh_progress.get("pipelines", ()))
                            has_staged_events = self.context.event_outbox.has_staged_for_request(
                                lease.request_id
                            )
                            stored_tr = TaskResult.from_dict(
                                safe_loads(
                                    stored_raw,
                                    allow_legacy_literal=False,
                                    restore_bytes=True,
                                )
                            )
                            stored_ok, stored_reason = _is_task_result_compatible_with_sinks(
                                stored_tr
                            )
                            if not stored_ok:
                                if not _try_reset_or_conflict(
                                    f"TaskResult incompatible on retry for request_id={lease.request_id}: {stored_reason}"
                                ):
                                    return
                                ov_status, _ = queue.save_task_result(
                                    lease.request_id,
                                    tr_json,
                                    lease_token=lease.lease_token,
                                    overwrite=True,
                                )
                                if ov_status == "stale":
                                    lease.is_stale = True
                                    self.context.record_stale()
                                    return
                            elif stored_tr.replayable and stored_tr.payload_digest != result_digest:
                                result_digest = stored_tr.payload_digest
                                children_digest = stored_tr.children_digest
                                child_entries = list(stored_tr.children)
                                buckets = _buckets_from_item_events(stored_tr.item_events)
                                bound_events = [
                                    RuntimeEvent.from_dict(ev_d)
                                    for ev_d in stored_tr.post_commit_events
                                ]
                                callbacks = []
                            elif stored_tr.payload_digest != result_digest:
                                # Non-replayable stored snapshot diverged: check ALL side effects
                                # (children, staged events, AND committed pipelines); NEVER mix
                                # old children with new buckets!
                                if not _try_reset_or_conflict(
                                    f"Concurrent TaskResult digest conflict for request_id={lease.request_id}: "
                                    f"stored={stored_tr.payload_digest} current={result_digest}"
                                ):
                                    return
                                ov_status, _ = queue.save_task_result(
                                    lease.request_id,
                                    tr_json,
                                    lease_token=lease.lease_token,
                                    overwrite=True,
                                )
                                if ov_status == "stale":
                                    lease.is_stale = True
                                    self.context.record_stale()
                                    return
                            elif stored_tr.children_replayable and stored_tr.children:
                                child_entries = list(stored_tr.children)

                if lease.is_stale:
                    self.context.record_stale()
                    return

                # Commit order:
                # 1. single-Lua atomic child enqueue + parent progress
                # 2. chunk/result-digest tracked per-item pipeline commit
                # 3. durable Event Outbox staging (idempotent by idempotency_key)
                # 4. ack parent (+ completed tombstone)
                use_non_atomic_child_fallback = (
                    not queue.capabilities.atomic_child_enqueue
                    and cfg.require_atomic_child_enqueue is False
                    and not getattr(queue, "_all_shards", None)
                )
                for child_entry in child_entries:
                    if lease.is_stale:
                        self.context.record_stale()
                        return
                    child_id = child_entry["child_id"]
                    if child_id in enqueued_children:
                        continue
                    self.context.notify_child_enqueuing(lease.request_id, child_id)
                    try:
                        if use_non_atomic_child_fallback:
                            if queue.capabilities.fencing and not queue.verify_lease(
                                lease.request_id, lease.lease_token
                            ):
                                enqueue_status = 0
                            else:
                                child_inserted = queue.enqueue(
                                    child_id,
                                    child_entry["payload_json"],
                                    priority=int(child_entry.get("priority", 300)),
                                    max_retries=cfg.retry.max_retries,
                                )
                                rec_ok = queue.record_child_enqueued(
                                    lease.request_id,
                                    child_id,
                                    lease_token=lease.lease_token,
                                )
                                enqueue_status = (1 if child_inserted else 2) if rec_ok else 0
                        else:
                            enqueue_status = queue.enqueue_child_with_progress(
                                lease.request_id,
                                child_id,
                                child_entry["payload_json"],
                                lease_token=lease.lease_token,
                                priority=int(child_entry.get("priority", 300)),
                                max_retries=cfg.retry.max_retries,
                            )
                    except Exception:
                        self.context.notify_child_enqueue_aborted(
                            lease.request_id, child_id
                        )
                        raise
                    if enqueue_status == 0:
                        self.context.notify_child_enqueue_aborted(
                            lease.request_id, child_id
                        )
                        lease.is_stale = True
                        self.context.record_stale()
                        return
                    if enqueue_status != 1:
                        self.context.notify_child_enqueue_aborted(
                            lease.request_id, child_id
                        )
                    enqueued_children.add(child_id)
                    if enqueue_status == 1:
                        self.context.notify_child_enqueued(lease.request_id, child_id)

                if lease.is_stale:
                    self.context.record_stale()
                    return

                committed = self._commit_items(
                    [],
                    request_id=lease.request_id,
                    lease_token=lease.lease_token,
                    committed_pipelines=committed_pipelines,
                    lease=lease,
                    buckets=buckets,
                    result_digest=result_digest,
                    invoke_pre_to_db=False,
                )
                if lease.is_stale:
                    self.context.record_stale()
                    return
                if not committed:
                    raise RuntimeError("Pipeline commit returned False")

                if bound_events:
                    if lease.is_stale or (
                        queue.capabilities.fencing
                        and not queue.verify_lease(lease.request_id, lease.lease_token)
                    ):
                        lease.is_stale = True
                        self.context.record_stale()
                        return
                    self.context.stage_runtime_events(bound_events)

                acked = queue.ack(lease.request_id, lease.lease_token)
                if not acked:
                    lease.is_stale = True
                    self.context.record_stale()
                else:
                    for cb in callbacks:
                        cb_name = getattr(cb, "__name__", type(cb).__name__)
                        try:
                            cb()
                            self.context.record_hook_event(
                                request_id=lease.request_id,
                                parser_name=parser_name,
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
                                parser_name=parser_name,
                                hook_type="post_commit_callback",
                                status="failed",
                                error=redacted_cb,
                                details={"callback": cb_name},
                            )
                    self.context.record_success()
                    self.context.notify_task_finished(lease.request_id, "succeeded")

        except StaleFencingTokenError as stale_exc:
            lease.is_stale = True
            log.warning(
                "Worker %s aborted stale sink write request_id=%s: %s",
                self.worker_id,
                lease.request_id,
                redact_exception(stale_exc),
            )
            self.context.record_stale()
        except SinkCommitUncertaintyError as u_exc:
            u_res = u_exc.result
            redacted_u = redact_exception(u_exc)
            if lease.is_stale:
                self.context.record_stale()
                return
            self.context.record_hook_event(
                request_id=lease.request_id,
                parser_name=parser_name,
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
                nack_code = 0
                nack_conn_failed = False
                try:
                    nack_code = queue.nack(
                        lease.request_id,
                        lease.lease_token,
                        delay_seconds=cfg.retry.retry_delay_seconds,
                        error=redacted_u,
                        force_dead=False,
                    )
                except QueueConnectionError as nack_exc:
                    nack_conn_failed = True
                    log.warning(
                        "Worker %s failed to nack uncertain request_id=%s: %s",
                        self.worker_id,
                        lease.request_id,
                        redact_exception(nack_exc),
                    )
                if nack_code == 2:
                    self.context.notify_task_finished(
                        lease.request_id, "dead", redacted_u
                    )
                if nack_code == 0 and not nack_conn_failed:
                    self.context.record_stale()
                else:
                    self.context.record_failure()
            else:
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
                    self.context.record_uncertain()
                    self.context.notify_task_finished(
                        lease.request_id,
                        "dead",
                        f"sink_commit_uncertainty: {redacted_u}",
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
                    self.context.record_uncertain()
                else:
                    self.context.record_stale()
        except Exception as exc:
            # D15: Unwrap structured RequestExecutionError to attribute sync sub-request
            # failures to the exact failing child Request, Parser, Response, and cause.
            if isinstance(exc, RequestExecutionError):
                failed_request = exc.request if exc.request is not None else request
                failed_parser_name = exc.parser_name or parser_name
                response = exc.response if exc.response is not None else response
                response_dl = exc.downloader
                root_cause: Exception = exc.cause
                fail_stage = exc.stage
                fail_sync_depth = exc.sync_depth
            else:
                failed_request = request
                failed_parser_name = parser_name
                response = getattr(exc, "_strider_response", response)
                response_dl = getattr(exc, "_strider_downloader", None)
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

            # Invoke BaseParser.exception_request hook on the ACTUAL failing parser
            # (guarded so parser init/open failures still execute queue.nack()).
            parser_obj = None
            lock_ctx = nullcontext()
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
                            self.context.notify_child_enqueuing(lease.request_id, comp_id)
                            try:
                                if queue.capabilities.atomic_child_enqueue or getattr(
                                    queue, "_all_shards", None
                                ):
                                    comp_status = queue.enqueue_child_with_progress(
                                        lease.request_id,
                                        comp_id,
                                        comp_payload,
                                        lease_token=lease.lease_token,
                                        priority=comp_priority,
                                        max_retries=cfg.retry.max_retries,
                                    )
                                    if comp_status == 0:
                                        self.context.notify_child_enqueue_aborted(
                                            lease.request_id, comp_id
                                        )
                                        lease.is_stale = True
                                        break
                                    comp_inserted = comp_status == 1
                                else:
                                    comp_inserted = queue.enqueue(
                                        comp_id,
                                        comp_payload,
                                        priority=comp_priority,
                                        max_retries=cfg.retry.max_retries,
                                    )
                                    if queue.capabilities.durable_progress:
                                        queue.record_child_enqueued(
                                            lease.request_id,
                                            comp_id,
                                            lease_token=lease.lease_token,
                                        )
                            except Exception:
                                self.context.notify_child_enqueue_aborted(
                                    lease.request_id, comp_id
                                )
                                raise
                            if comp_inserted:
                                self.context.notify_child_enqueued(
                                    lease.request_id, comp_id
                                )
                            else:
                                self.context.notify_child_enqueue_aborted(
                                    lease.request_id, comp_id
                                )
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

            _non_retryable = (
                InvalidRequestError,
                SerializationError,
                DeserializationError,
                TaskResultConflictError,
                RunIdMismatchError,
                MigrationError,
                QueueResetConflictError,
            )
            force_dead = (
                abandoned
                or fail_stage == "sync_depth"
                or isinstance(exc, _non_retryable)
                or isinstance(root_cause, _non_retryable)
            )
            if lease.is_stale:
                self.context.record_stale()
                return
            nack_code = 0
            nack_conn_failed = False
            try:
                nack_code = queue.nack(
                    lease.request_id,
                    lease.lease_token,
                    delay_seconds=cfg.retry.retry_delay_seconds,
                    error=redacted_exc,
                    force_dead=force_dead,
                )
            except QueueConnectionError as nack_exc:
                nack_conn_failed = True
                log.warning(
                    "Worker %s failed to nack request_id=%s: %s",
                    self.worker_id,
                    lease.request_id,
                    redact_exception(nack_exc),
                )

            # Invoke BaseParser.failed_request hook when task moves to DEAD (nack_code == 2).
            # Per legacy BaseParser contract, yielded Request is for failed-table recording
            # (already in Queue V2 dead letter), never re-enqueued into the active retry loop.
            if nack_code == 2:
                if parser_obj is not None:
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
                self.context.notify_task_finished(
                    lease.request_id, "dead", redacted_exc
                )

            if nack_code == 0 and not nack_conn_failed:
                self.context.record_stale()
            else:
                self.context.record_failure()
        finally:
            if task_ctx_mgr is not None:
                task_ctx_mgr.__exit__(None, None, None)
            self._release_response(response, response_dl)

    def run(self) -> None:
        cfg = self.context.config
        try:
            while not self._stop_event.is_set():
                try:
                    leases = self.context.queue.claim(
                        self.worker_id,
                        lease_seconds=cfg.retry.lease_seconds,
                        count=1,
                    )
                except QueueConnectionError as exc:
                    log.warning(
                        "Worker %s queue claim connection error: %s",
                        self.worker_id,
                        redact_exception(exc),
                    )
                    self.is_idle = True
                    self._stop_event.wait(min(1.0, max(0.1, self._poll_interval * 4)))
                    continue
                except Exception as exc:
                    log.error(
                        "Worker %s unexpected claim error: %s",
                        self.worker_id,
                        redact_exception(exc),
                    )
                    self.is_idle = True
                    self._stop_event.wait(min(1.0, max(0.1, self._poll_interval * 4)))
                    continue

                if not leases:
                    self.is_idle = True
                    self._stop_event.wait(self._poll_interval)
                    continue

                self.is_idle = False
                for lease in leases:
                    try:
                        self.process_lease(lease)
                    except Exception as exc:
                        log.error(
                            "Worker %s unexpected error processing lease %s: %s",
                            self.worker_id,
                            lease.request_id,
                            redact_exception(exc),
                        )
                self.is_idle = True
        finally:
            self.is_idle = True
            self._close_owned_resources()
            if self._on_exit is not None:
                try:
                    self._on_exit()
                except Exception:
                    pass


class RuntimeExecutor:
    """Runs a RuntimeContext with owned ParserWorker + Reaper threads and clean shutdown."""

    def __init__(self, context: RuntimeContext):
        self.context = context
        self._stop_event = threading.Event()
        self._state_lock = threading.Lock()
        self._workers: List[ParserWorker] = []
        self._reaper_thread: Optional[threading.Thread] = None
        self._main_thread: Optional[threading.Thread] = None
        self._status = "created"
        self._graceful_stop = True
        self._stop_requested = False
        self._remaining_workers = 0
        self._deferred_close_armed = False
        self._finalized = False
        self._started_parsers: List[str] = []
        self._run_primary_parsers: Dict[str, Any] = {}
        self._parsers_started = False
        self._parsers_start_error: Optional[BaseException] = None
        self._parsers_started_event = threading.Event()
        self._event_dispatcher: Optional[EventOutboxDispatcher] = None
        self._on_finalized_callbacks: List[Callable[[], None]] = []
        self.shutdown_incomplete = False
        self.error: Optional[Exception] = None

    def add_finalized_callback(self, fn: Callable[[], None]) -> None:
        with self._state_lock:
            already = self._finalized
            if not already:
                self._on_finalized_callbacks.append(fn)
        if already:
            try:
                fn()
            except Exception:
                pass

    def wait_parsers_started(self, timeout: float = 5.0) -> bool:
        """Block until run-level `_start_parsers()` finishes populating `run_state`."""
        return self._parsers_started_event.wait(timeout=timeout)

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

    def _finish_and_close_parsers(self) -> None:
        """Run finish()/end_callback() for started parsers and close all run/shared parsers."""
        registry = self.context.parser_registry
        for parser_name in list(self._started_parsers):
            try:
                if registry.is_run_parser(parser_name):
                    rp = registry.get_run_parser(parser_name)
                    run_state = self.context.get_run_state(parser_name)
                    self._invoke_optional_arg_hook(rp.finish, run_state)
                elif parser_name in self._run_primary_parsers:
                    primary = self._run_primary_parsers[parser_name]
                    hook = getattr(primary, "end_callback", None)
                    if callable(hook):
                        hook()
                elif parser_name in registry:
                    parser = registry.get(parser_name)
                    hook = getattr(parser, "end_callback", None)
                    if callable(hook):
                        hook()
            except Exception as exc:
                log.warning(
                    "Parser %s finish/end_callback error: %s",
                    parser_name,
                    redact_exception(exc),
                )

        # Close primary factory instances (even if start_callback failed partway)
        for parser_name, primary in list(self._run_primary_parsers.items()):
            if hasattr(primary, "close") and callable(primary.close):
                try:
                    primary.close()
                except Exception as exc:
                    log.warning(
                        "Primary factory parser %s.close() error: %s",
                        parser_name,
                        redact_exception(exc),
                    )
        self._run_primary_parsers.clear()

        # Close RunParsers
        for parser_name in registry.names():
            if registry.is_run_parser(parser_name):
                rp = registry.get_run_parser(parser_name)
                if hasattr(rp, "close") and callable(rp.close):
                    try:
                        rp.close()
                    except Exception as exc:
                        log.warning(
                            "RunParser %s.close() error: %s",
                            parser_name,
                            redact_exception(exc),
                        )

        # Close shared instance-registered parsers uniformly after all workers exited
        for parser_name, shared_parser in registry.shared_parsers():
            if hasattr(shared_parser, "close") and callable(shared_parser.close):
                try:
                    shared_parser.close()
                except Exception as exc:
                    log.warning(
                        "Shared parser %s.close() error: %s",
                        parser_name,
                        redact_exception(exc),
                    )

    def _finalize_run_resources(self) -> None:
        """
        Idempotent teardown invoked strictly AFTER all ParserWorker threads have exited.
        Order: drain event outbox -> close render downloaders -> end_callback/finish & close parsers -> close context.
        """
        with self._state_lock:
            if self._finalized:
                return
            self._finalized = True
        dispatcher = self._event_dispatcher
        self._event_dispatcher = None
        self.context._on_events_staged = None
        if dispatcher is not None:
            try:
                dispatcher.stop(
                    drain_timeout=self.context.config.event_outbox_drain_timeout_seconds
                )
            except Exception as exc:
                log.warning("EventOutboxDispatcher stop error: %s", redact_exception(exc))
        try:
            self.context.close_render_downloaders()
        except Exception as exc:
            log.warning("close_render_downloaders error: %s", redact_exception(exc))
        try:
            self._finish_and_close_parsers()
        finally:
            try:
                self.context.close()
            finally:
                with self._state_lock:
                    cbs = list(self._on_finalized_callbacks)
                    self._on_finalized_callbacks.clear()
                for cb in cbs:
                    try:
                        cb()
                    except Exception:
                        pass

    def seed_start_requests(self) -> int:
        seeded = 0
        cfg = self.context.config
        registry = self.context.parser_registry
        for parser_name in registry.names():
            owned_temp = False
            parser: Any = None
            seed_items: List[Item] = []
            seed_callbacks: List[Callable] = []
            seed_events: List[RuntimeEvent] = []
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
                        if results is not None and not isinstance(results, Iterable):
                            raise TypeError(
                                f"{parser_name}.start_requests/seed must return an iterable"
                            )
                        results = list(results or [])

                if results is not None and not isinstance(results, Iterable):
                    raise TypeError(
                        f"{parser_name}.start_requests/seed must return an iterable"
                    )
                now_seed_ts = time.time()
                for res in results or []:
                    if isinstance(res, Request):
                        res.parser_name = res.parser_name or parser_name
                        self.context.queue.enqueue_request(
                            res,
                            run_id=self.context.run_id,
                            max_retries=cfg.retry.max_retries,
                        )
                        seeded += 1
                    elif isinstance(res, Item):
                        seed_items.append(res)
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

                if seed_items:
                    seed_req_id = f"{self.context.run_id}:seed:{parser_name}"
                    ok = self.context.commit_items(
                        seed_items,
                        request_id=seed_req_id,
                        lease_token="",
                        committed_pipelines=set(),
                        stop_event=self._stop_event,
                    )
                    if not ok:
                        raise RuntimeError(
                            f"Failed to commit seed items from {parser_name}.start_requests"
                        )

                if seed_events:
                    self.context.stage_runtime_events(seed_events)

                for cb in seed_callbacks:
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
                registry.close_seed_parser(parser_name, parser, owned=owned_temp)
        return seeded

    def _reaper_loop(self) -> None:
        cfg = self.context.config
        while not self._stop_event.wait(cfg.retry.reap_interval_seconds):
            try:
                _, dead_n = self.context.queue.reap_expired(
                    retry_delay_seconds=cfg.retry.retry_delay_seconds
                )
                if dead_n > 0 and self.context._on_task_finished is not None:
                    q_gov = getattr(self.context.queue, "governance", None)
                    max_lim = int(
                        getattr(q_gov, "max_reap_limit", None)
                        or cfg.queue_governance.max_reap_limit
                        or 1000
                    )
                    stats_now = self.context.queue.stats()
                    fetch_lim = min(max_lim, max(100, int(stats_now.dead or dead_n)))
                    for dl_entry in self.context.queue.get_dead_letters(limit=fetch_lim):
                        self.context.notify_task_finished(
                            dl_entry.request_id,
                            "dead",
                            dl_entry.last_error
                            or "lease expired and max_retries exhausted",
                        )
                ttl = cfg.queue_governance.dead_letter_ttl_seconds
                if ttl is None:
                    q_gov = getattr(self.context.queue, "governance", None)
                    ttl = getattr(q_gov, "dead_letter_ttl_seconds", None)
                if ttl is not None:
                    self.context.queue.purge_expired_dead_letters(max_age_seconds=ttl)
            except Exception as exc:
                log.warning("Queue V2 reaper transient error: %s", redact_exception(exc))

    def stop(self, *, graceful: bool = True) -> None:
        """Async-signal-safe stop (lock-free so signal handlers can never self-deadlock)."""
        if not graceful:
            self._graceful_stop = False
        self._stop_requested = True
        self._stop_event.set()

    def _on_worker_exit(self) -> None:
        should_finalize = False
        with self._state_lock:
            self._remaining_workers = max(0, self._remaining_workers - 1)
            if self._deferred_close_armed and self._remaining_workers == 0:
                self._deferred_close_armed = False
                should_finalize = True
        if should_finalize:
            self._finalize_run_resources()

    def run_blocking(self, *, seed: bool = True) -> None:
        cfg = self.context.config
        early_stop = False
        with self._state_lock:
            if self._stop_event.is_set() or self._stop_requested:
                self._status = "stopped"
                early_stop = True
            else:
                self._status = "running"
        if early_stop:
            self._finalize_run_resources()
            return

        all_workers_exited = True
        try:
            log.info(
                "Starting RuntimeExecutor run_id=%s config=%s",
                self.context.run_id,
                cfg.sanitized_dict(),
            )
            self.ensure_parsers_started()
            self._event_dispatcher = EventOutboxDispatcher(
                self.context.event_outbox,
                self.context.event_handlers,
                worker_id=f"{cfg.spider_name}-event-outbox",
                poll_interval=cfg.event_outbox_poll_interval,
                lease_seconds=cfg.event_outbox_lease_seconds,
                retry_backoff_seconds=cfg.event_outbox_retry_backoff_seconds,
                record_hook_event=self.context.record_hook_event,
            )
            self.context._on_events_staged = self._event_dispatcher.wake
            self._event_dispatcher.start()
            if seed:
                self.seed_start_requests()

            worker_count = max(1, cfg.thread_count)
            with self._state_lock:
                self._remaining_workers = worker_count
            self._workers = [
                ParserWorker(
                    worker_id=f"{cfg.spider_name}-worker-{idx}",
                    context=self.context,
                    stop_event=self._stop_event,
                    on_exit=self._on_worker_exit,
                )
                for idx in range(worker_count)
            ]
            for worker in self._workers:
                worker.start()
            all_workers_exited = False

            self._reaper_thread = threading.Thread(
                target=self._reaper_loop,
                name=f"{cfg.spider_name}-reaper",
                daemon=True,
            )
            self._reaper_thread.start()

            while not self._stop_event.is_set():
                if not cfg.keep_alive:
                    try:
                        stats = self.context.queue.stats()
                    except QueueConnectionError as exc:
                        log.warning(
                            "RuntimeExecutor stats transient error: %s",
                            redact_exception(exc),
                        )
                        self._stop_event.wait(0.2)
                        continue
                    if stats.active == 0 and all(w.is_idle for w in self._workers):
                        break
                    if (
                        stats.active > 0
                        and self._workers
                        and all(not w.is_alive() for w in self._workers)
                    ):
                        raise RuntimeError(
                            f"All {len(self._workers)} ParserWorker threads exited while "
                            f"{stats.active} tasks remain active"
                        )
                self._stop_event.wait(0.05)

            with self._state_lock:
                final_status = (
                    "stopped"
                    if (self._stop_event.is_set() or self._stop_requested)
                    else "succeeded"
                )
                graceful = self._graceful_stop
                self._stop_event.set()
            join_timeout = (
                cfg.grace_period_seconds
                if graceful
                else min(0.1, max(0.01, cfg.grace_period_seconds))
            )
            all_workers_exited = self._join_owned_threads(timeout=join_timeout)
            with self._state_lock:
                self._status = final_status
        except BaseException as exc:
            if isinstance(exc, Exception):
                self.error = exc
            with self._state_lock:
                graceful = self._graceful_stop
                self._status = "failed" if isinstance(exc, Exception) else "stopped"
                self._stop_event.set()
            join_timeout = (
                cfg.grace_period_seconds
                if graceful
                else min(0.1, max(0.01, cfg.grace_period_seconds))
            )
            all_workers_exited = self._join_owned_threads(timeout=join_timeout)
            raise
        finally:
            if all_workers_exited:
                self._finalize_run_resources()
            else:
                finalize_now = False
                with self._state_lock:
                    if self._remaining_workers == 0:
                        finalize_now = True
                    else:
                        self._deferred_close_armed = True
                        self.shutdown_incomplete = True
                if finalize_now:
                    self._finalize_run_resources()
                else:
                    still_alive = [w.worker_id for w in self._workers if w.is_alive()]
                    log.error(
                        "RuntimeExecutor shutdown grace period expired with live workers %s; "
                        "deferring end_callback and close of shared parsers/pipelines/queue until workers exit",
                        still_alive,
                    )

    def _join_owned_threads(self, timeout: float = 10.0) -> bool:
        deadline = time.monotonic() + max(0.01, timeout)
        for worker in self._workers:
            remaining = max(0.0, deadline - time.monotonic())
            if worker.is_alive():
                worker.join(timeout=remaining)
        if self._reaper_thread is not None and self._reaper_thread.is_alive():
            self._reaper_thread.join(timeout=min(1.0, max(0.05, timeout)))
        return all(not w.is_alive() for w in self._workers)

    def start_run(self, *, seed: bool = True):
        from strider.control.models import RunHandle

        self._main_thread = threading.Thread(
            target=self.run_blocking,
            kwargs={"seed": seed},
            name=f"{self.context.config.spider_name}-runtime",
            daemon=False,
        )
        self._main_thread.start()
        return RunHandle(self, self._main_thread)
