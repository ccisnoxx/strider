"""隔离的运行配置和显式的全局设置适配入口。"""

import copy
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, Mapping, Optional, Tuple, Union

from strider.network.downloader._curl_cffi import SUPPORTED_CURL_CFFI_CONFIG_KEYS
from strider.network.downloader.errors import UnsupportedTransportOption
from strider.queue.base import QueueGovernanceConfig
from strider.utils.redact import redact_url, redact_value


class QueueBackendType(str, Enum):
    """Explicitly supported Queue V2 backend types (rejects typos fail-fast)."""

    MEMORY = "memory"
    REDIS = "redis"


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
