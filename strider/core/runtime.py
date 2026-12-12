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

from collections import OrderedDict, deque
from collections.abc import Iterable
from contextlib import nullcontext
import copy
from dataclasses import dataclass, field
from enum import Enum
import hashlib
import inspect
from itertools import islice
import threading
import time
from typing import (
    Any,
    Callable,
    Dict,
    List,
    Mapping,
    Optional,
    Protocol,
    Sequence,
    Set,
    Tuple,
    Union,
    runtime_checkable,
)
import uuid
import warnings

from strider.core.base_parser import RunParser, WorkerParser  # noqa: F401
from strider.core.events import (
    CompensationEvent,  # noqa: F401
    DEFERRED_CHILD_PUBLISH_HANDLER,
    EventBackpressureRetryError,
    EventHandlerRegistry,
    EventOutboxDispatcher,
    EventOutboxStore,
    EventStatus,
    InMemoryEventOutboxStore,
    NotificationEvent,  # noqa: F401
    PostCommitEvent,  # noqa: F401
    RedisEventOutboxStore,
    RuntimeEvent,
    TaskStateEvent,  # noqa: F401
)
from strider.core.exceptions import (
    MigrationError,
    RequestExecutionError,
    RunIdMismatchError,  # noqa: F401
    TaskResultConflictError,
)
from strider.core.lease_processor import (
    ChildPublishStatus,  # noqa: F401
    ChildRequestPublisher,
    CommitCoordinator,
    CommitOutcome,  # noqa: F401
    LeaseFailureHandler,
    LeaseRequestLoader,
    LoadedLeaseTask,  # noqa: F401
    PreparedLeaseOutput,  # noqa: F401
    ResponseTracker,
    TaskResultManager,
    _DETERMINISTIC_CHILD_REJECT_ERRORS,  # noqa: F401
    _invoke_error_hook,  # noqa: F401
    _materialize_hook_results,  # noqa: F401
)
from strider.core.schema_limits import MAX_RUN_ID_LENGTH, validate_bounded_identifier
from strider.core.serialization import ParserRegistry
from strider.dedup.redis_item_dedup import RedisItemDedup, is_distributed_item_dedup
from strider.network.downloader import (
    CurlCffiDownloader,
    CurlCffiSessionDownloader,  # noqa: F401
)
from strider.network.downloader._curl_cffi import SUPPORTED_CURL_CFFI_CONFIG_KEYS
from strider.network.downloader.base import (
    Downloader,
    RenderDownloader,  # noqa: F401
)
from strider.network.downloader.errors import UnsupportedTransportOption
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
    buckets_from_item_events as _buckets_from_item_events,  # noqa: F401
    chunk_rows as _chunk_rows,  # noqa: F401
    compute_children_digest as _compute_children_digest,  # noqa: F401
    compute_chunk_digest as _compute_chunk_digest,  # noqa: F401
    compute_pipeline_config_version,  # noqa: F401
    compute_result_digest as _compute_result_digest,  # noqa: F401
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
    QueueDeliveryReceipt,
    QueueFullError,
    QueueGovernanceConfig,
    QueueState,  # noqa: F401
    QueueStats,
    TaskResult,  # noqa: F401
    UncertaintyRecord,  # noqa: F401
)
from strider.utils.log import log
from strider.utils.redact import (
    QueueFieldEncryptor,
    redact_exception,
    redact_text,
    redact_url,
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
    unrouted_items: int = 0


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
    insert_policy: str = "ignore_duplicate"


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
    http_version: Any = None
    ja3: Optional[str] = None
    akamai: Optional[str] = None
    extra_fp: Any = None
    allow_redirects: bool = True
    max_redirects: int = 30
    proxies: Optional[Mapping[str, Any]] = None
    proxy: Optional[str] = None
    proxy_auth: Any = None
    cert: Any = None

    @classmethod
    def from_curl_cffi_dict(
        cls,
        curl_cfg: Optional[Mapping[str, Any]],
        *,
        downloader: str = "strider.network.downloader.CurlCffiDownloader",
        session_downloader: str = "strider.network.downloader.CurlCffiSessionDownloader",
        use_session: bool = False,
        stream: bool = False,
        timeout: Any = 22,
        random_headers: bool = True,
        user_agent_type: str = "chrome",
        default_useragent: str = _DEFAULT_USERAGENT,
        render_downloader: str = _DEFAULT_RENDER_DOWNLOADER,
    ) -> "TransportConfig":
        raw = dict(curl_cfg or {})
        unknown = sorted(set(raw.keys()) - SUPPORTED_CURL_CFFI_CONFIG_KEYS)
        if unknown:
            raise UnsupportedTransportOption(
                unknown[0],
                f"Unsupported CURL_CFFI config option(s): {', '.join(repr(k) for k in unknown)}",
            )
        retry_cfg = raw.get("retry", 0)
        if retry_cfg not in (0, None, False):
            raise UnsupportedTransportOption(
                "retry",
                "curl_cffi internal retries must be 0; manage retries at the Strider layer",
            )
        raw_proxies = raw.get("proxies")
        proxies_copy = (
            dict(raw_proxies) if isinstance(raw_proxies, Mapping) else raw_proxies
        )
        raw_extra_fp = raw.get("extra_fp")
        extra_fp_copy = (
            copy.deepcopy(raw_extra_fp)
            if isinstance(raw_extra_fp, (dict, list))
            else raw_extra_fp
        )
        resolved_timeout = raw["timeout"] if raw.get("timeout") is not None else timeout
        return cls(
            downloader=downloader,
            session_downloader=session_downloader,
            use_session=bool(use_session),
            impersonate=raw.get("impersonate"),
            verify=raw.get("verify", True),
            trust_env=bool(raw.get("trust_env", False)),
            default_headers=bool(raw.get("default_headers", True)),
            stream=bool(stream),
            timeout=resolved_timeout,
            max_sessions=int(raw.get("max_sessions", 64)),
            allow_floating_impersonate=bool(
                raw.get("allow_floating_impersonate", False)
            ),
            random_headers=bool(raw.get("random_headers", random_headers)),
            user_agent_type=str(raw.get("user_agent_type", user_agent_type)),
            default_useragent=str(raw.get("default_useragent", default_useragent)),
            render_downloader=str(render_downloader),
            http_version=raw.get("http_version"),
            ja3=raw.get("ja3"),
            akamai=raw.get("akamai"),
            extra_fp=extra_fp_copy,
            allow_redirects=bool(raw.get("allow_redirects", True)),
            max_redirects=int(raw.get("max_redirects", 30)),
            proxies=proxies_copy,
            proxy=raw.get("proxy"),
            proxy_auth=raw.get("proxy_auth"),
            cert=raw.get("cert"),
        )

    def to_curl_cffi_config(self) -> Dict[str, Any]:
        return {
            "impersonate": self.impersonate,
            "verify": self.verify,
            "trust_env": self.trust_env,
            "default_headers": self.default_headers,
            "retry": 0,
            "max_sessions": self.max_sessions,
            "allow_floating_impersonate": self.allow_floating_impersonate,
            "http_version": self.http_version,
            "ja3": self.ja3,
            "akamai": self.akamai,
            "extra_fp": copy.deepcopy(self.extra_fp)
            if isinstance(self.extra_fp, (dict, list))
            else self.extra_fp,
            "allow_redirects": self.allow_redirects,
            "max_redirects": self.max_redirects,
            "proxies": dict(self.proxies)
            if isinstance(self.proxies, Mapping)
            else self.proxies,
            "proxy": self.proxy,
            "proxy_auth": self.proxy_auth,
            "cert": self.cert,
            "timeout": self.timeout,
            "random_headers": self.random_headers,
            "user_agent_type": self.user_agent_type,
            "default_useragent": self.default_useragent,
        }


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
    require_item_targets: bool = False


@dataclass(frozen=True)
class RuntimeConfig:
    spider_name: str
    queue_id: Optional[str] = None
    thread_count: int = 1
    keep_alive: bool = False
    enable_request_filter: bool = False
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
    event_outbox_succeeded_retention_seconds: Optional[float] = None
    event_outbox_dead_retention_seconds: Optional[float] = None
    allow_partial_success: bool = False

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
            "enable_request_filter": self.enable_request_filter,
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
                "insert_policy": self.mysql.insert_policy,
            },
            "transport": {
                "downloader": self.transport.downloader,
                "session_downloader": self.transport.session_downloader,
                "use_session": self.transport.use_session,
                "impersonate": self.transport.impersonate,
                "verify": self.transport.verify,
                "trust_env": self.transport.trust_env,
                "default_headers": self.transport.default_headers,
                "timeout": self.transport.timeout,
                "max_sessions": self.transport.max_sessions,
                "allow_floating_impersonate": self.transport.allow_floating_impersonate,
                "http_version": self.transport.http_version,
                "ja3": self.transport.ja3,
                "akamai": self.transport.akamai,
                "extra_fp": redact_value(self.transport.extra_fp),
                "allow_redirects": self.transport.allow_redirects,
                "max_redirects": self.transport.max_redirects,
                "proxy": redact_url(self.transport.proxy)
                if isinstance(self.transport.proxy, str)
                else self.transport.proxy,
                "proxies": {
                    k: redact_url(v) if isinstance(v, str) else v
                    for k, v in self.transport.proxies.items()
                }
                if isinstance(self.transport.proxies, Mapping)
                else self.transport.proxies,
                "proxy_auth": "***" if self.transport.proxy_auth else None,
                "cert": "***" if self.transport.cert else None,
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
                "require_item_targets": self.pipeline.require_item_targets,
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
        enable_request_filter: Optional[bool] = None,
    ) -> "RuntimeConfig":
        """Build an immutable snapshot from strider.setting without mutating globals."""
        import strider.setting as setting

        curl_cfg = dict(getattr(setting, "CURL_CFFI", {}) or {})
        resolved_transport = transport or TransportConfig.from_curl_cffi_dict(
            curl_cfg,
            downloader=setting.DOWNLOADER,
            session_downloader=setting.SESSION_DOWNLOADER,
            use_session=bool(setting.USE_SESSION),
            timeout=setting.REQUEST_TIMEOUT,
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
            enable_request_filter=bool(
                enable_request_filter
                if enable_request_filter is not None
                else getattr(setting, "REQUEST_FILTER_ENABLE", False)
            ),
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
        on_child_enqueuing: Optional[Callable[[str, str], None]] = None,
        on_child_enqueue_aborted: Optional[Callable[[str, str], None]] = None,
        on_child_enqueued: Optional[Callable[[str, str], None]] = None,
        on_task_finished: Optional[Callable[[str, str, Optional[str]], None]] = None,
        resolve_task_context: Optional[Callable[[str], Optional[Any]]] = None,
        on_task_state_event_staged: Optional[Callable[[str, str, int], Any]] = None,
        on_task_state_intent: Optional[
            Callable[[RuntimeEvent], bool | Tuple[RuntimeEvent, str, bool]]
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
            self.check_item_targets = self._sink_router.check_item_targets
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
        self._run_failure_counts = on_task_finished is None and QueueBackend.supports_run_failures(self.queue)
        self._resolve_task_context = resolve_task_context
        self._on_task_state_event_staged = on_task_state_event_staged
        self._on_task_state_intent = on_task_state_intent
        # TaskBatchRunner adds one final snapshot per drained cycle, not per claim.
        self.source_succeeded = 0
        self.source_failed = 0
        self.missing_batch_settlement = False
        self.missing_source_settlement = False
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
        # Run-scoped delivery evidence so TTL DLQ purge or transient stats disconnects
        # never mask unresolved failures observed during this run.
        self._unresolved_dead_ids: Set[str] = set()
        # A peer can replay a failed lease without notifying this process. These
        # observations are only a fallback when the run counter is unavailable.
        self._observed_lease_deaths: Set[str] = set()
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
    def unrouted_items(self) -> int:
        return self._sink_router.unrouted_items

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
            return cls(config=tcfg.to_curl_cffi_config(), use_global_setting=False)
        return cls()

    def notify_child_enqueuing(self, parent_request_id: str, child_request_id: str) -> None:
        if self._on_child_enqueuing is not None:
            try:
                self._on_child_enqueuing(parent_request_id, child_request_id)
            except Exception as exc:
                log.error(
                    "Critical on_child_enqueuing registration failed parent=%s child=%s: %s",
                    parent_request_id,
                    child_request_id,
                    redact_exception(exc),
                )
                raise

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

    def get_queue_delivery_receipt(self, request_id: str) -> Optional[QueueDeliveryReceipt]:
        # Older, structurally typed queues only expose get_request_state.
        lookup = getattr(self.queue, "get_delivery_receipt", None)
        return lookup(request_id) if lookup else None

    def notify_task_finished(
        self, request_id: str, outcome: str, error: Optional[str] = None,
        *, lease_token: str = "", failure_run_id: Optional[str] = None,
    ) -> bool:
        with self._stats_lock:
            self._observed_lease_deaths.discard(request_id)
            if outcome == "dead":
                if self._run_failure_counts and failure_run_id == self.run_id:
                    self._observed_lease_deaths.add(request_id)
                    self._unresolved_dead_ids.discard(request_id)
                else:
                    self._unresolved_dead_ids.add(request_id)
                self._unresolved_uncertain_ids.discard(request_id)
            elif outcome == "uncertain":
                self._unresolved_uncertain_ids.add(request_id)
                self._unresolved_dead_ids.discard(request_id)
            elif outcome == "succeeded":
                self._unresolved_dead_ids.discard(request_id)
                self._unresolved_uncertain_ids.discard(request_id)
        if self._on_task_finished is not None:
            tree_outcome = "dead" if outcome == "uncertain" else outcome
            try:
                receipt = (
                    self.get_queue_delivery_receipt(request_id)
                    if outcome in ("dead", "uncertain") else None
                )
                self._on_task_finished(request_id, tree_outcome, error)
                if (
                    receipt is not None
                    and receipt.state.value == outcome
                    and (not lease_token or receipt.lease_token == lease_token)
                ):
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

    def get_delivery_evidence(self, *, include_lease_deaths: bool = True) -> Tuple[int, int, int]:
        """Return run-scoped (unresolved_dead, unresolved_uncertain, unresolved_failed_events)."""
        with self._stats_lock:
            return (
                len(self._unresolved_dead_ids) + self._unresolved_dead_anonymous
                + (len(self._observed_lease_deaths) if include_lease_deaths else 0),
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

    def record_uncertain(self, request_id: Optional[str] = None) -> None:
        with self._stats_lock:
            self.uncertain_count += 1
            if request_id:
                self._unresolved_uncertain_ids.add(str(request_id))
                self._unresolved_dead_ids.discard(str(request_id))
                self._observed_lease_deaths.discard(str(request_id))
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
        entered_task_state: List[Tuple[str, str]] = []
        marked_for_rollback: List[Tuple[str, str]] = []
        try:
            if self._on_task_state_intent or ts_cb:
                for event_index, ev in enumerate(events):
                    if ev.event_type == "task_state":
                        pl = ev.payload or {}
                        tid = str(pl.get("task_id") or "")
                        disp_id = str(pl.get("dispatch_id") or "")
                        if tid and disp_id:
                            if disp_id in pre_marked:
                                continue
                            if self._on_task_state_intent:
                                newly_marked = self._on_task_state_intent(ev)
                                if isinstance(newly_marked, tuple):
                                    canonical, disp_id, newly_marked = newly_marked
                                    events[event_index] = canonical
                            else:
                                assert ts_cb is not None
                                newly_marked = ts_cb(tid, disp_id, int(pl.get("state", 1)))
                            entered_task_state.append((tid, disp_id))
                            if newly_marked is not False:
                                marked_for_rollback.append((tid, disp_id))
            newly, eids = self.event_outbox.stage_events(events)
        except Exception:
            if callable(rollback_cb) and entered_task_state:
                rollback_targets = (
                    entered_task_state
                    if callable(commit_cb)
                    else marked_for_rollback
                )
                for tid, disp_id in reversed(rollback_targets):
                    try:
                        rollback_cb(tid, disp_id)
                    except Exception as rb_exc:
                        log.warning(
                            "on_task_state_event_rollback error task_id=%s dispatch_id=%s: %s",
                            tid,
                            disp_id,
                            redact_exception(rb_exc),
                        )
            raise
        if callable(commit_cb) and entered_task_state:
            for tid, disp_id in entered_task_state:
                try:
                    commit_cb(tid, disp_id)
                except Exception as cm_exc:
                    log.warning(
                        "on_task_state_event_committed error task_id=%s dispatch_id=%s: %s",
                        tid,
                        disp_id,
                        redact_exception(cm_exc),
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
                    if canon_eid:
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
                        if rec is not None and rec.status in (
                            EventStatus.PENDING,
                            EventStatus.LEASED,
                        ):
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
                state = self.queue.get_request_state(cid)
                receipt = self.get_queue_delivery_receipt(cid) if state is None else None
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
                    failures.append((cid, failure))
        for cid, (outcome, error, token) in failures:
            self.notify_task_finished(cid, outcome, error, lease_token=token)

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
        idem_key = f"{self.run_id}:deferred_child:{cid}"
        ev_id = f"ev_def_{hashlib.sha256(idem_key.encode('utf-8')).hexdigest()[:24]}"
        try:
            rec = self.event_outbox.get_event(ev_id)
        except Exception:
            # A failed read is not evidence that a durable dependency vanished.
            return True
        return rec is not None and rec.status in (
            EventStatus.PENDING,
            EventStatus.LEASED,
        )

    def get_deferred_child_event_status(self, child_id: str) -> Optional[EventStatus]:
        cid = str(child_id or "")
        if not cid:
            return None
        idem_key = f"{self.run_id}:deferred_child:{cid}"
        ev_id = f"ev_def_{hashlib.sha256(idem_key.encode('utf-8')).hexdigest()[:24]}"
        rec = self.event_outbox.get_event(ev_id)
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
        try:
            inserted = self.queue.enqueue(
                child_id,
                payload_json,
                priority=priority,
                max_retries=max_retries,
            )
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
                q_state = self.queue.get_request_state(child_id)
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
        with self._stats_lock:
            self._pending_deferred_child_ids.discard(child_id)
            self._deferred_event_to_child.pop(ev.event_id, None)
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
        self._request_loader = LeaseRequestLoader(worker_id, context)
        self._result_manager = TaskResultManager(context)
        self._child_publisher = ChildRequestPublisher(context)
        self._commit_coordinator = CommitCoordinator(
            context,
            self._child_publisher,
            self._commit_items,
        )
        self._failure_handler = LeaseFailureHandler(
            worker_id=worker_id,
            context=context,
            stop_event=stop_event,
            child_publisher=self._child_publisher,
            get_parser_fn=self._get_parser,
            commit_items_fn=self._commit_items,
        )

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

    @staticmethod
    def _child_confirmed_absent_from_queue(
        queue: QueueBackend, child_id: str
    ) -> bool:
        return ChildRequestPublisher.child_confirmed_absent_from_queue(queue, child_id)

    def _sync_existing_child_terminal_state(
        self, queue: QueueBackend, child_id: str
    ) -> None:
        self._child_publisher.sync_existing_child_terminal_state(queue, child_id)

    def process_lease(self, lease: Lease) -> None:
        task = self._request_loader.load(lease)
        if task is None:
            return

        cfg = self.context.config
        renewer = LeaseRenewer(
            self.context.queue,
            lease,
            lease_seconds=cfg.retry.lease_seconds,
            interval_seconds=cfg.retry.renew_interval_seconds,
        )
        task_ctx = None
        task_ctx_mgr = None
        response_tracker = ResponseTracker()
        try:
            task_ctx = self.context.resolve_task_context(lease.request_id)
            if task_ctx is not None:
                from strider.core.task_dispatch import task_execution_context

                task_ctx_mgr = task_execution_context(
                    run_id=task_ctx.run_id,
                    task_id=task_ctx.task_id,
                    lease_token=task_ctx.lease_token,
                    dispatch_id=task_ctx.dispatch_id,
                    user_task_id=task_ctx.user_task_id,
                    batch_id=task_ctx.batch_id,
                    batch_epoch=task_ctx.batch_epoch,
                    task_stable_key=task_ctx.task_stable_key,
                    requeue_epoch=task_ctx.requeue_epoch,
                )
                task_ctx_mgr.__enter__()

            with renewer:
                prepared = self._result_manager.restore_or_execute(
                    task,
                    task_ctx=task_ctx,
                    response_tracker=response_tracker,
                    execute_pipeline=self._execute_request_pipeline,
                )
                if prepared.status != "ready":
                    return
                self._commit_coordinator.commit(task, prepared)
        except StaleFencingTokenError as stale_exc:
            self._failure_handler.handle_stale_fencing(lease, stale_exc)
        except SinkCommitUncertaintyError as u_exc:
            self._failure_handler.handle_uncertainty(task, u_exc)
        except Exception as exc:
            self._failure_handler.handle_exception(
                task,
                exc,
                task_ctx=task_ctx,
                response_tracker=response_tracker,
            )
        finally:
            if task_ctx_mgr is not None:
                task_ctx_mgr.__exit__(None, None, None)
            self._release_response(
                response_tracker.response, response_tracker.downloader
            )

    def run(self) -> None:
        cfg = self.context.config
        claim_options: Dict[str, Any] = {}
        if self.context._run_failure_counts:
            claim_options["failure_run_id"] = self.context.run_id
        try:
            while not self._stop_event.is_set():
                try:
                    leases = self.context.queue.claim(
                        self.worker_id,
                        lease_seconds=cfg.retry.lease_seconds,
                        count=1,
                        **claim_options,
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

    def __init__(
        self, context: RuntimeContext, *, close_seed_parsers: Optional[Callable[[], None]] = None
    ):
        self.context = context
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
        self._remaining_workers = 0
        self._seed_thread_active = False
        self._reaper_thread_active = False
        self._deferred_close_armed = False
        self._finalized = False
        self._finalizing = False
        self._result_finalized = False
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
            unrouted_items=self.context.unrouted_items,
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
        dead = 0
        uncertain = 0
        active_tasks = 0
        queue_stats_ok = False
        last_q_err: Optional[Exception] = None
        for attempt in range(3):
            try:
                q_stats = self.context.queue.stats()
                dead = int(getattr(q_stats, "dead", 0) or 0)
                uncertain = int(getattr(q_stats, "uncertain", 0) or 0)
                active_tasks = int(getattr(q_stats, "active", 0) or 0)
                if self.context._run_failure_counts:
                    dead = max(dead, self.context.queue.get_run_dead_count(self.context.run_id))
                if not active_tasks and self.context.has_unfinished_publications():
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
                self.context.run_id,
                redact_exception(last_q_err),
            )

        pending_events = 0
        failed_events = 0
        event_stats_ok = False
        last_ev_err: Optional[Exception] = None
        for attempt in range(3):
            try:
                ev_stats = self.context.event_outbox.stats()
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
                self.context.run_id,
                redact_exception(last_ev_err),
            )

        # Merge live queue/outbox inventory with run-scoped delivery evidence so
        # TTL dead-letter expiry or final stats disconnects never hide observed failures.
        ev_fn = getattr(self.context, "get_delivery_evidence", None)
        if callable(ev_fn):
            if queue_stats_ok and self.context._run_failure_counts:
                rec_dead, rec_uncertain, rec_failed_events = ev_fn(include_lease_deaths=False)
            else:
                rec_dead, rec_uncertain, rec_failed_events = ev_fn()
            dead = max(dead, int(rec_dead))
            uncertain = max(uncertain, int(rec_uncertain))
            failed_events = max(failed_events, int(rec_failed_events))

        missing_list: List[str] = []
        if not queue_stats_ok:
            missing_list.append("queue_stats")
        if not event_stats_ok:
            missing_list.append("event_outbox_stats")
        if self.context.missing_batch_settlement:
            missing_list.append("batch_settlement")
        if self.context.missing_source_settlement:
            missing_list.append("source_settlement")
        missing_evidence = tuple(missing_list)

        succeeded = int(getattr(self.context, "succeeded_count", 0) or 0)
        shutdown_incomplete = bool(self.shutdown_incomplete)
        source_succeeded = self.context.source_succeeded
        source_failed = self.context.source_failed

        if execution_status == "failed":
            delivery_status = "failed"
        elif execution_status == "stopped" or shutdown_incomplete:
            delivery_status = "incomplete"
        elif not ignore_active_tasks and queue_stats_ok and active_tasks > 0:
            delivery_status = "incomplete"
        elif uncertain > 0:
            delivery_status = "uncertain"
        elif pending_events or self.context.missing_batch_settlement or self.context.missing_source_settlement:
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

        if execution_status in ("failed", "stopped"):
            resolved_status = execution_status
        elif delivery_status == "complete":
            resolved_status = "succeeded"
        elif (
            delivery_status == "partial_failure"
            and not missing_evidence
            and bool(self.context.config.allow_partial_success)
        ):
            resolved_status = "partial_success"
        else:
            resolved_status = delivery_status
        return res, resolved_status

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

    def _finalize_run_resources(self, *, ignore_active_tasks: bool = False) -> None:
        """
        Idempotent teardown invoked strictly AFTER all ParserWorker threads have exited.
        Order: drain event outbox -> close render downloaders -> end_callback/finish & close parsers -> close context.
        """
        with self._state_lock:
            if self._finalized or self._finalizing:
                return
            self._finalizing = True
        dispatcher = self._event_dispatcher
        if dispatcher is not None:
            try:
                if dispatcher.is_alive():
                    dispatcher.stop(
                        drain_timeout=self.context.config.event_outbox_drain_timeout_seconds
                    )
            except Exception as exc:
                self.shutdown_incomplete = True
                log.warning("EventOutboxDispatcher stop error: %s", redact_exception(exc))
            if dispatcher.is_alive():
                self.shutdown_incomplete = True
                self._capture_run_result(finalized=False, ignore_active_tasks=ignore_active_tasks)
                with self._state_lock:
                    self._finalizing = False
                dispatcher.add_stopped_callback(
                    lambda: self._finalize_run_resources(ignore_active_tasks=ignore_active_tasks)
                )
                return
        self._event_dispatcher = None
        self.context._on_events_staged = None
        try:
            self.context.close_render_downloaders()
        except Exception as exc:
            log.warning("close_render_downloaders error: %s", redact_exception(exc))
        try:
            # Task seed parsers may share state with handlers, but must close
            # before RunParser.finish tears down their run_state.
            if self._close_seed_parsers is not None:
                self._close_seed_parsers()
            self._finish_and_close_parsers()
        finally:
            try:
                self._capture_run_result(
                    finalized=True, ignore_active_tasks=ignore_active_tasks
                )
            except Exception as exc:
                log.warning("capture_run_result error: %s", redact_exception(exc))
            try:
                self.context.close()
            finally:
                with self._state_lock:
                    self._finalized = True
                    self._finalizing = False
                    cbs = list(self._on_finalized_callbacks)
                    self._on_finalized_callbacks.clear()
                for cb in cbs:
                    try:
                        cb()
                    except Exception:
                        pass

    def seed_start_requests(
        self,
        *,
        wait_on_full: bool = False,
        backpressure_interval: float = 0.01,
    ) -> int:
        seeded = 0
        cfg = self.context.config
        registry = self.context.parser_registry
        item_flush_size = max(1, int(cfg.pipeline.batch_max_size or 100))

        def _flush_seed_items(p_name: str, items_buf: List[Item], batch_idx: int) -> None:
            if not items_buf:
                return
            seed_id = f"{self.context.run_id}:seed:{p_name}"
            seed_req_id = seed_id if batch_idx == 0 else f"{seed_id}:{batch_idx}"
            buckets, _, _ = _normalize_items_into_buckets(
                items_buf,
                item_dedup=self.context.item_dedup,
                allow_legacy_item_pipelines=cfg.pipeline.allow_legacy_item_pipelines,
                check_targets=self.context.check_item_targets,
            )
            # Native targets need stable positions even without a layout store.
            for bucket in buckets:
                if seed_plan_version == 0:
                    del bucket["item_start"]
                else:
                    bucket["item_start"] += seed_item_offset
                    bucket["_seed_request_id"] = seed_id
            ok = self.context.commit_items(
                items_buf,
                buckets=buckets,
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
            seed_item_offset = 0
            seed_item_flush_size: Optional[int] = None
            seed_plan_version = 1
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
                                    if callable(enqueue_with_status):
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
                                run_id = self.context.run_id
                                seed_id = f"{run_id}:seed:{parser_name}"
                                layout_fn = getattr(store, "get_or_create_seed_layout", None)
                                if callable(layout_fn):
                                    seed_item_flush_size, seed_plan_version = layout_fn(
                                        run_id, seed_id, item_flush_size
                                    )
                                else:
                                    size_fn = getattr(store, "get_or_create_seed_batch_size", None)
                                    seed_item_flush_size = (
                                        size_fn(run_id, seed_id, item_flush_size)
                                        if callable(size_fn) else item_flush_size
                                    )
                            seed_items.append(res)
                            if len(seed_items) >= seed_item_flush_size:
                                _flush_seed_items(parser_name, seed_items, seed_item_batch_idx)
                                seed_item_offset += seed_item_flush_size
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
                    # The reaper may serve another run's leases. The queue already
                    # charged the claiming run, not the worker doing the sweep.
                    if dead_n > 0 and not self.context._run_failure_counts:
                        notified_ids: Set[str] = set()
                        if reaped_dead_ids:
                            for rid in reaped_dead_ids:
                                self.context.notify_task_finished(
                                    rid,
                                    "dead",
                                    "lease expired and max_retries exhausted",
                                )
                                notified_ids.add(rid)
                        if self.context._on_task_finished is not None or not notified_ids:
                            q_gov = getattr(self.context.queue, "governance", None)
                            max_lim = int(
                                getattr(q_gov, "max_reap_limit", None)
                                or cfg.queue_governance.max_reap_limit
                                or 1000
                            )
                            stats_now = self.context.queue.stats()
                            fetch_lim = min(max_lim, max(100, int(stats_now.dead or dead_n)))
                            for dl_entry in self.context.queue.get_dead_letters(limit=fetch_lim):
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

    def _has_live_owned_threads_locked(self) -> bool:
        return (
            self._remaining_workers > 0
            or self._seed_thread_active
            or self._reaper_thread_active
        )

    def _mark_owned_thread_exited(self, kind: str) -> None:
        should_finalize = False
        with self._state_lock:
            if kind == "worker":
                self._remaining_workers = max(0, self._remaining_workers - 1)
            elif kind == "seed":
                self._seed_thread_active = False
            elif kind == "reaper":
                self._reaper_thread_active = False
            if self._deferred_close_armed and not self._has_live_owned_threads_locked():
                self._deferred_close_armed = False
                should_finalize = True
        if should_finalize:
            self._finalize_run_resources()

    def _on_worker_exit(self) -> None:
        self._mark_owned_thread_exited("worker")

    def _start_event_dispatcher(self) -> EventOutboxDispatcher:
        """Closed batch recovery also needs delivery, without starting parser workers."""
        if self._event_dispatcher is None:
            cfg = self.context.config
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
            self._event_dispatcher.start()
        return self._event_dispatcher

    def run_blocking(self, *, seed: bool = True) -> None:
        cfg = self.context.config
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
            self.ensure_parsers_started()
            recover = getattr(self.context.queue, "recover_pending_publishes", None)
            if callable(recover):
                try:
                    recover()
                except QueueConnectionError as exc:
                    log.warning("Pending publish recovery will retry: %s", redact_exception(exc))
            self._start_event_dispatcher()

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
            if all_workers_exited:
                self._finalize_run_resources()
            else:
                finalize_now = False
                with self._state_lock:
                    if not self._has_live_owned_threads_locked():
                        finalize_now = True
                    else:
                        self.shutdown_incomplete = True
                if finalize_now:
                    self._finalize_run_resources()
                else:
                    # Capture preliminary snapshot BEFORE arming deferred close so we never
                    # read a closed queue/outbox or overwrite a finalized RunResult.
                    self._capture_run_result(finalized=False)
                    with self._state_lock:
                        if not self._has_live_owned_threads_locked():
                            finalize_now = True
                        else:
                            self._deferred_close_armed = True
                    if finalize_now:
                        self._finalize_run_resources()
                    else:
                        still_alive = [w.worker_id for w in self._workers if w.is_alive()]
                        if self._seed_thread is not None and self._seed_thread.is_alive():
                            still_alive.append(self._seed_thread.name)
                        if self._reaper_thread is not None and self._reaper_thread.is_alive():
                            still_alive.append(self._reaper_thread.name)
                        log.error(
                            "RuntimeExecutor shutdown grace period expired with live owned threads %s; "
                            "deferring end_callback and close of shared parsers/pipelines/queue until threads exit",
                            still_alive,
                        )

    def _join_owned_threads(self, timeout: float = 10.0) -> bool:
        deadline = time.monotonic() + max(0.01, timeout)
        for worker in self._workers:
            remaining = max(0.0, deadline - time.monotonic())
            if worker.is_alive() and remaining > 0:
                worker.join(timeout=remaining)
        if self._reaper_thread is not None and self._reaper_thread.is_alive():
            remaining = max(0.0, deadline - time.monotonic())
            if remaining > 0:
                self._reaper_thread.join(timeout=remaining)
        if self._seed_thread is not None and self._seed_thread.is_alive():
            remaining = max(0.0, deadline - time.monotonic())
            if remaining > 0:
                self._seed_thread.join(timeout=remaining)
        workers_dead = all(not w.is_alive() for w in self._workers)
        seed_dead = self._seed_thread is None or not self._seed_thread.is_alive()
        reaper_dead = self._reaper_thread is None or not self._reaper_thread.is_alive()
        return workers_dead and seed_dead and reaper_dead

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
