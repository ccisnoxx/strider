# -*- coding: utf-8 -*-
"""
Feapder 2.0 isolated runtime: immutable RuntimeConfig, RuntimeContext,
dependency-injected ParserWorker, single-threaded SinkDispatcher, and RuntimeExecutor.

Key invariants:
- Never mutates global `feapder.setting`; multiple RuntimeContexts stay isolated.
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
from concurrent.futures import Future
from contextlib import nullcontext
from dataclasses import dataclass, field
import inspect
import threading
import time
from typing import Any, Callable, Dict, List, Optional, Set, Tuple
import uuid

import feapder.setting as setting
from feapder.core.serialization import (
    DeserializationError,
    ParserRegistry,
    SerializationError,
    compute_deterministic_child_request_id,
    deserialize_request_v2,
)
from feapder.network.downloader import CurlCffiDownloader, CurlCffiSessionDownloader
from feapder.network.downloader.base import Downloader, RenderDownloader
from feapder.network.downloader.errors import InvalidRequestError
from feapder.network.item import Item, UpdateItem
from feapder.network.request import Request
from feapder.pipelines import BasePipeline
from feapder.pipelines.receipt import (
    IdempotentPipelineWrapper,
    SinkReceiptStore,
    StaleFencingTokenError,
    sink_execution_context,
)
from feapder.queue.base import (
    InMemoryLeaseQueue,
    Lease,
    LeaseRenewer,
    QueueBackend,
    QueueConnectionError,
    QueueGovernanceConfig,
)
from feapder.utils.log import log
import feapder.utils.tools as tools

_MAX_REQUEST_SYNC_DEPTH = 32

_SINK_STOP_SENTINEL = object()


def _parse_redis_host_port(ip_ports: Any) -> Tuple[str, int]:
    """Parse feapder.setting.REDISDB_IP_PORTS into (host, port) with safe defaults."""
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


def _chunk_rows(rows: List[Dict[str, Any]], batch_max_size: int) -> Iterable[List[Dict[str, Any]]]:
    step = max(1, int(batch_max_size or 100))
    for i in range(0, len(rows), step):
        yield rows[i : i + step]


class _InMemoryItemDedup:
    """Thread-safe in-memory item fingerprint deduplicator for RuntimeContext."""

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
    if isinstance(raw, (Request, Item)) or callable(raw):
        return [raw]
    return list(raw)


def _execute_pipelines_for_items(
    pipelines: List[BasePipeline],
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
) -> bool:
    if not items:
        return True

    # Invoke Item.pre_to_db() contract once per item before serialization/dedup
    for item in items:
        pre_fn = getattr(item, "pre_to_db", None)
        if callable(pre_fn):
            pre_fn()

    add_by_table: Dict[str, List[Dict[str, Any]]] = {}
    add_fps_by_table: Dict[str, List[str]] = {}
    seen_batch_fps: Set[str] = set()
    upd_by_table: Dict[str, Tuple[Tuple[str, ...], List[Dict[str, Any]]]] = {}
    table_custom_pipelines: Dict[str, List[BasePipeline]] = {}

    for item in items:
        table = item.table_name
        custom_pipes = getattr(item, "pipelines", None)
        if custom_pipes and table not in table_custom_pipelines:
            table_custom_pipelines[table] = list(custom_pipes)

        if isinstance(item, UpdateItem):
            keys = tuple(item.update_key or ())
            if table not in upd_by_table:
                upd_by_table[table] = (keys, [])
            upd_by_table[table][1].append(item.to_dict)
        else:
            if item_dedup is not None:
                fp = item.fingerprint
                if fp is not None:
                    if fp in seen_batch_fps or item_dedup.get(fp):
                        continue
                    seen_batch_fps.add(fp)
                    add_fps_by_table.setdefault(table, []).append(fp)
            add_by_table.setdefault(table, []).append(item.to_dict)

    if not add_by_table and not upd_by_table:
        return True

    fencing_token = int(getattr(lease, "fencing_token", 0) or 0) if lease is not None else 0

    def _run_pipeline_list(
        target_pipelines: List[BasePipeline],
        scope_prefix: str,
        add_tables: Dict[str, List[Dict[str, Any]]],
        upd_tables: Dict[str, Tuple[Tuple[str, ...], List[Dict[str, Any]]]],
    ) -> bool:
        if not target_pipelines:
            return True
        for idx, pipeline in enumerate(target_pipelines):
            if lease is not None and lease.is_stale:
                return False

            pipeline_id = (
                f"{scope_prefix}{idx}:{pipeline.__class__.__module__}.{pipeline.__class__.__qualname__}"
            )
            if pipeline_id in committed_pipelines:
                continue

            with sink_execution_context(
                run_id=run_id,
                request_id=request_id,
                fencing_token=fencing_token,
            ):
                for table, rows in add_tables.items():
                    for chunk in _chunk_rows(rows, batch_max_size):
                        if lease is not None and lease.is_stale:
                            return False
                        if not pipeline.save_items(table, chunk):
                            return False

                for table, (update_keys, rows) in upd_tables.items():
                    for chunk in _chunk_rows(rows, batch_max_size):
                        if lease is not None and lease.is_stale:
                            return False
                        if not pipeline.update_items(
                            table, chunk, update_keys=update_keys
                        ):
                            return False

            committed_pipelines.add(pipeline_id)
            if lease_token:
                try:
                    recorded = queue.record_pipeline_committed(
                        request_id, pipeline_id, lease_token=lease_token
                    )
                    if recorded is False:
                        if lease is not None:
                            lease.is_stale = True
                        return False
                except Exception as exc:
                    log.warning(
                        "Failed to persist pipeline commit receipt request_id=%s pipeline=%s: %s",
                        request_id,
                        pipeline_id,
                        exc,
                    )
        return True

    # Default-routed tables (items without custom item.pipelines)
    default_add = {t: r for t, r in add_by_table.items() if t not in table_custom_pipelines}
    default_upd = {t: r for t, r in upd_by_table.items() if t not in table_custom_pipelines}
    if (default_add or default_upd) and not _run_pipeline_list(
        pipelines, "", default_add, default_upd
    ):
        return False

    # Item-level custom pipelines routing (wrapped with receipt_store when configured)
    for table, custom_pipes in table_custom_pipelines.items():
        if receipt_store is not None:
            effective_custom = [
                pipe
                if isinstance(pipe, IdempotentPipelineWrapper)
                else IdempotentPipelineWrapper(
                    pipe,
                    receipt_store,
                    pipeline_name=(
                        f"item:{table}:{idx}:{pipe.__class__.__module__}.{pipe.__class__.__qualname__}"
                    ),
                )
                for idx, pipe in enumerate(custom_pipes)
            ]
        else:
            effective_custom = custom_pipes
        c_add = {table: add_by_table[table]} if table in add_by_table else {}
        c_upd = {table: upd_by_table[table]} if table in upd_by_table else {}
        if not _run_pipeline_list(effective_custom, f"item:{table}:", c_add, c_upd):
            return False

    # Commit item deduplication fingerprints ONLY after all pipelines succeeded
    if item_dedup is not None:
        all_fps = [fp for fps in add_fps_by_table.values() for fp in fps]
        if all_fps:
            item_dedup.add(all_fps, skip_check=True)

    return True


class _SinkDispatcher:
    """
    Single-threaded pipeline dispatcher guaranteeing that all `save_items`,
    `update_items`, and `close` calls on shared BasePipeline instances execute
    exclusively on one dedicated thread, with atomic close/enqueue coordination.
    """

    def __init__(
        self,
        pipelines: List[BasePipeline],
        *,
        spider_name: str,
        maxsize: int = 256,
    ):
        self._pipelines = pipelines
        self._spider_name = spider_name
        self._maxsize = max(1, int(maxsize))
        self._cond = threading.Condition()
        self._pending: deque = deque()
        self._thread: Optional[threading.Thread] = None
        self._closed = False

    def _ensure_started_locked(self) -> None:
        if self._closed:
            raise RuntimeError("SinkDispatcher is closed")
        if self._thread is None:
            self._thread = threading.Thread(
                target=self._run,
                name=f"{self._spider_name}-sink",
                daemon=False,
            )
            self._thread.start()

    def _run(self) -> None:
        try:
            while True:
                with self._cond:
                    while not self._pending and not self._closed:
                        self._cond.wait(timeout=0.5)
                    if not self._pending and self._closed:
                        break
                    future, kwargs = self._pending.popleft()
                    self._cond.notify_all()
                try:
                    ok = _execute_pipelines_for_items(self._pipelines, **kwargs)
                    future.set_result(ok)
                except Exception as exc:
                    future.set_exception(exc)
                except BaseException as exc:
                    future.set_exception(exc)
                    raise
        finally:
            # Fail any remaining queued futures so callers never deadlock
            with self._cond:
                self._closed = True
                leftovers = list(self._pending)
                self._pending.clear()
                self._cond.notify_all()
            for future, _ in leftovers:
                if not future.done():
                    future.set_exception(RuntimeError("SinkDispatcher closed"))
            for pipeline in self._pipelines:
                try:
                    pipeline.close()
                except Exception:
                    pass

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
    ) -> bool:
        if not items:
            return True
        has_custom = any(bool(getattr(it, "pipelines", None)) for it in items)
        if not self._pipelines and not has_custom:
            return True
        future: Future = Future()
        payload = (
            future,
            {
                "items": items,
                "request_id": request_id,
                "lease_token": lease_token,
                "committed_pipelines": committed_pipelines,
                "queue": queue,
                "batch_max_size": batch_max_size,
                "lease": lease,
                "run_id": run_id,
                "item_dedup": item_dedup,
                "receipt_store": receipt_store,
            },
        )
        with self._cond:
            self._ensure_started_locked()
            while len(self._pending) >= self._maxsize:
                if self._closed:
                    raise RuntimeError("SinkDispatcher closed while submitting batch")
                if stop_event is not None and stop_event.is_set():
                    raise RuntimeError("Sink commit interrupted by shutdown")
                self._cond.wait(timeout=0.05)
            if self._closed:
                raise RuntimeError("SinkDispatcher closed while submitting batch")
            self._pending.append(payload)
            self._cond.notify()
        return bool(future.result())

    def close(self, timeout: float = 5.0) -> None:
        with self._cond:
            if self._closed:
                return
            self._closed = True
            thread = self._thread
            self._cond.notify_all()

        if thread is None:
            for pipeline in self._pipelines:
                try:
                    pipeline.close()
                except Exception:
                    pass
            return

        if thread.is_alive():
            thread.join(timeout=max(0.5, timeout))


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


@dataclass(frozen=True)
class TransportConfig:
    downloader: str = "feapder.network.downloader.CurlCffiDownloader"
    session_downloader: str = "feapder.network.downloader.CurlCffiSessionDownloader"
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
    default_useragent: str = setting.DEFAULT_USERAGENT
    render_downloader: str = setting.RENDER_DOWNLOADER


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
    queue_backend: str = "memory"  # "memory" | "redis"
    queue_governance: QueueGovernanceConfig = field(default_factory=QueueGovernanceConfig)

    @property
    def effective_queue_id(self) -> str:
        return self.queue_id or self.spider_name

    @property
    def parameters_dict(self) -> Dict[str, Any]:
        return dict(self.parameters)

    def sanitized_dict(self) -> Dict[str, Any]:
        """Return a safe-to-log effective config summary with credentials masked."""
        return {
            "spider_name": self.spider_name,
            "queue_id": self.effective_queue_id,
            "queue_backend": self.queue_backend,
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
    ) -> "RuntimeConfig":
        """Build an immutable snapshot from feapder.setting without mutating globals."""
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
                    "feapder.network.downloader.SeleniumDownloader",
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
        downloader_factory: Optional[Callable[[bool], Downloader]] = None,
        render_downloader_factory: Optional[Callable[[], Downloader]] = None,
        receipt_store: Optional[SinkReceiptStore] = None,
        item_dedup: Optional[Any] = None,
        run_id: Optional[str] = None,
        sink_queue_maxsize: int = 256,
    ):
        self.config = config
        self.run_id = run_id or f"run_{uuid.uuid4().hex[:12]}"
        self.queue: QueueBackend = self._init_queue(
            config, queue=queue, queue_factory=queue_factory
        )
        self.parser_registry: ParserRegistry = parser_registry or ParserRegistry()
        self._downloader_factory = downloader_factory
        self._render_downloader_factory = render_downloader_factory
        self._receipt_store = receipt_store
        self._item_dedup = (
            item_dedup
            if item_dedup is not None
            else (_InMemoryItemDedup() if config.pipeline.enable_item_dedup else None)
        )
        self._pipeline_factory = pipeline_factory
        if pipeline_factory is not None:
            self._pipelines: List[BasePipeline] = []
            self._sink_dispatcher: Optional[_SinkDispatcher] = None
        else:
            raw_pipelines = (
                list(pipelines) if pipelines is not None else self._load_pipelines()
            )
            self._pipelines = self._wrap_pipelines_with_receipts(raw_pipelines)
            self._sink_dispatcher = _SinkDispatcher(
                self._pipelines,
                spider_name=config.spider_name,
                maxsize=sink_queue_maxsize,
            )
        self._closed = False
        self._stats_lock = threading.Lock()
        self._render_downloaders_lock = threading.Lock()
        self._created_render_downloaders: List[Downloader] = []
        self.succeeded_count = 0
        self.failed_count = 0
        self.stale_count = 0

    def _wrap_pipelines_with_receipts(
        self, pipelines: List[BasePipeline]
    ) -> List[BasePipeline]:
        if self._receipt_store is None:
            return pipelines
        wrapped: List[BasePipeline] = []
        for idx, pipe in enumerate(pipelines):
            if isinstance(pipe, IdempotentPipelineWrapper):
                wrapped.append(pipe)
            else:
                name = f"{idx}:{pipe.__class__.__module__}.{pipe.__class__.__qualname__}"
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
        queue: Optional[QueueBackend],
        queue_factory: Optional[Callable[[RuntimeConfig], QueueBackend]],
    ) -> QueueBackend:
        if queue is not None:
            return queue
        if queue_factory is not None:
            return queue_factory(config)
        if config.queue_backend == "redis" or config.redis.url:
            from feapder.queue.redis_lease import RedisLeaseQueue

            return RedisLeaseQueue(
                config.effective_queue_id,
                url=config.redis.url,
                host=config.redis.host,
                port=config.redis.port,
                db=config.redis.db,
                password=config.redis.password,
                governance=config.queue_governance,
            )
        return InMemoryLeaseQueue(governance=config.queue_governance)

    def _load_pipelines(self) -> List[BasePipeline]:
        loaded: List[BasePipeline] = []
        for path in self.config.pipeline.pipelines:
            cls = tools.import_cls(path)
            if hasattr(cls, "from_runtime_config") and callable(cls.from_runtime_config):
                instance = cls.from_runtime_config(self.config)
            else:
                instance = cls()
            if not isinstance(instance, BasePipeline):
                raise ValueError(f"{path} must inherit feapder.pipelines.BasePipeline")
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
                dl = tools.import_cls(cls_path)()
            except (AttributeError, ImportError, ModuleNotFoundError) as exc:
                raise ImportError(
                    'Render mode requires browser extras: pip install "feapder[render]"'
                ) from exc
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
                pool = dl.__dict__.get("webdriver_pool") or getattr(
                    dl.__class__, "webdriver_pool", None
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

    def commit_items(
        self,
        items: List[Item],
        *,
        request_id: str,
        lease_token: str,
        committed_pipelines: Set[str],
        lease: Optional[Lease] = None,
        stop_event: Optional[threading.Event] = None,
    ) -> bool:
        if not items or self._sink_dispatcher is None:
            return True
        return self._sink_dispatcher.commit(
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

    def record_success(self) -> None:
        with self._stats_lock:
            self.succeeded_count += 1

    def record_failure(self) -> None:
        with self._stats_lock:
            self.failed_count += 1

    def record_stale(self) -> None:
        with self._stats_lock:
            self.stale_count += 1

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self.close_render_downloaders()
        if self._sink_dispatcher is not None:
            try:
                self._sink_dispatcher.close()
            except Exception:
                pass
        else:
            for pipeline in self._pipelines:
                try:
                    pipeline.close()
                except Exception:
                    pass
        try:
            self.queue.close()
        except Exception:
            pass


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
        if parser_name in self._owned_parsers:
            return self._owned_parsers[parser_name], None
        registry = self.context.parser_registry
        parser, owned = registry.create_worker_instance(parser_name)
        if owned:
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
                pool = self._render_downloader.__dict__.get("webdriver_pool") or getattr(
                    self._render_downloader.__class__, "webdriver_pool", None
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
    ) -> bool:
        if not items:
            return True
        if self.context.has_pipeline_factory:
            pipelines = self._get_worker_pipelines()
            return _execute_pipelines_for_items(
                pipelines,
                items,
                request_id=request_id,
                lease_token=lease_token,
                committed_pipelines=committed_pipelines,
                queue=self.context.queue,
                batch_max_size=self.context.config.pipeline.batch_max_size,
                lease=lease,
                run_id=self.context.run_id,
                item_dedup=self.context.item_dedup,
                receipt_store=self.context.receipt_store,
            )
        return self.context.commit_items(
            items,
            request_id=request_id,
            lease_token=lease_token,
            committed_pipelines=committed_pipelines,
            lease=lease,
            stop_event=self._stop_event,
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
    ) -> Tuple[bool, List[Request], List[Item], List[Callable], Any]:
        """
        Execute download_midware -> download -> validate -> callback (including recursive
        inline execution for child requests with `request_sync=True`).
        Returns (validated_ok, async_child_requests, items, callbacks, last_response).
        """
        if sync_depth > _MAX_REQUEST_SYNC_DEPTH:
            raise RecursionError(
                f"Exceeded max request_sync depth ({_MAX_REQUEST_SYNC_DEPTH}) for {request.url}"
            )
        cfg = self.context.config
        registry = self.context.parser_registry
        parser, parser_lock = self._get_parser(parser_name)
        lock_ctx = parser_lock if parser_lock is not None else nullcontext()
        response = None
        used_downloader = None

        try:
            if request.auto_request:
                req_to_send = request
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
                    used_downloader = self._get_downloader(req_to_send)
                    if (
                        not getattr(req_to_send, "render", False)
                        and "timeout" not in req_to_send.requests_kwargs
                    ):
                        req_to_send.requests_kwargs["timeout"] = cfg.transport.timeout
                    response = req_to_send.get_response(
                        downloader=used_downloader, stop_event=self._stop_event
                    )

                with lock_ctx:
                    valid = parser.validate(request, response)
                if valid is False:
                    return False, [], [], [], response

            child_requests: List[Request] = []
            items: List[Item] = []
            callbacks: List[Callable] = []
            sync_children: List[Request] = []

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
                    elif callable(result):
                        callbacks.append(result)
                    elif result is not None:
                        raise TypeError(
                            f"Unsupported yielded result type: {type(result).__name__}"
                        )

            # Release parent response promptly before recursing into request_sync children
            if sync_children:
                self._release_response(response, used_downloader)
                response = None
                for sync_req in sync_children:
                    _, sub_children, sub_items, sub_cbs, sub_resp = (
                        self._execute_request_pipeline(
                            sync_req,
                            sync_req.parser_name or parser_name,
                            sync_depth=sync_depth + 1,
                        )
                    )
                    self._release_response(sub_resp)
                    child_requests.extend(sub_children)
                    items.extend(sub_items)
                    callbacks.extend(sub_cbs)

            return True, child_requests, items, callbacks, response
        except Exception as exc:
            # Preserve innermost response/downloader (e.g., from request_sync child) so
            # browser/stream handles are released and error hooks see the failing response.
            if getattr(exc, "_feapder_response", None) is None and response is not None:
                exc._feapder_response = response
                exc._feapder_downloader = used_downloader
            raise

    def process_lease(self, lease: Lease) -> None:
        cfg = self.context.config
        queue = self.context.queue
        registry = self.context.parser_registry
        response = None
        response_dl = None

        try:
            request = deserialize_request_v2(lease.payload, parser_registry=registry)
        except (DeserializationError, ValueError, TypeError) as exc:
            log.error("Invalid Request V2 payload %s: %s", lease.request_id, exc)
            try:
                queue.nack(
                    lease.request_id,
                    lease.lease_token,
                    error=f"{type(exc).__name__}: {exc}",
                    force_dead=True,
                )
            except QueueConnectionError as nack_exc:
                log.warning(
                    "Worker %s failed to dead-letter invalid payload %s: %s",
                    self.worker_id,
                    lease.request_id,
                    nack_exc,
                )
            self.context.record_failure()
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
                return

        renewer = LeaseRenewer(
            queue,
            lease,
            lease_seconds=cfg.retry.lease_seconds,
            interval_seconds=cfg.retry.renew_interval_seconds,
        )
        try:
            with renewer:
                validated, child_requests, items, callbacks, response = (
                    self._execute_request_pipeline(request, parser_name, sync_depth=0)
                )
                if not validated:
                    if queue.ack(lease.request_id, lease.lease_token):
                        self.context.record_success()
                    else:
                        lease.is_stale = True
                        self.context.record_stale()
                    return

                # Stale attempt guard: abort writes & ack if lease was already lost
                if lease.is_stale:
                    self.context.record_stale()
                    return

                progress = queue.get_task_progress(lease.request_id)
                enqueued_children: Set[str] = set(progress.get("children", ()))
                committed_pipelines: Set[str] = set(progress.get("pipelines", ()))

                # Commit order: 1. deterministic tracked children -> 2. per-pipeline tracked items -> 3. ack parent
                for child_idx, child in enumerate(child_requests):
                    if lease.is_stale:
                        self.context.record_stale()
                        return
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

                    if child_id in enqueued_children:
                        continue

                    queue.enqueue_request(
                        child,
                        request_id=child_id,
                        run_id=self.context.run_id,
                        max_retries=cfg.retry.max_retries,
                    )
                    if (
                        queue.record_child_enqueued(
                            lease.request_id,
                            child_id,
                            lease_token=lease.lease_token,
                        )
                        is False
                    ):
                        lease.is_stale = True
                        self.context.record_stale()
                        return
                    enqueued_children.add(child_id)

                if lease.is_stale:
                    self.context.record_stale()
                    return

                committed = self._commit_items(
                    items,
                    request_id=lease.request_id,
                    lease_token=lease.lease_token,
                    committed_pipelines=committed_pipelines,
                    lease=lease,
                )
                if lease.is_stale:
                    self.context.record_stale()
                    return
                if not committed:
                    raise RuntimeError("Pipeline commit returned False")

                acked = queue.ack(lease.request_id, lease.lease_token)
                if not acked:
                    lease.is_stale = True
                    self.context.record_stale()
                else:
                    for cb in callbacks:
                        try:
                            cb()
                        except Exception as cb_exc:
                            log.exception("Post-commit callback failed: %s", cb_exc)
                    self.context.record_success()

        except StaleFencingTokenError as stale_exc:
            lease.is_stale = True
            log.warning(
                "Worker %s aborted stale sink write request_id=%s: %s",
                self.worker_id,
                lease.request_id,
                stale_exc,
            )
            self.context.record_stale()
        except Exception as exc:
            response = getattr(exc, "_feapder_response", response)
            response_dl = getattr(exc, "_feapder_downloader", None)
            if lease.is_stale:
                log.warning(
                    "Worker %s suppressed error handling for stale lease request_id=%s: %s",
                    self.worker_id,
                    lease.request_id,
                    exc,
                )
                self.context.record_stale()
                return

            log.error(
                "Worker %s failed request_id=%s attempt=%s: %s",
                self.worker_id,
                lease.request_id,
                lease.attempt,
                exc,
            )

            # Invoke BaseParser.exception_request hook (materialize generator under parser lock)
            parser_obj, parser_lock = self._get_parser(parser_name)
            lock_ctx = parser_lock if parser_lock is not None else nullcontext()
            abandoned = bool(getattr(request, "is_abandoned", False))
            try:
                with lock_ctx:
                    exc_results = _materialize_hook_results(
                        _invoke_error_hook(
                            parser_obj, "exception_request", request, response, exc
                        )
                    )
                for res in exc_results:
                    if isinstance(res, Request):
                        if getattr(res, "is_abandoned", False):
                            abandoned = True
                        if res is not request:
                            res.parser_name = res.parser_name or parser_name
                            queue.enqueue_request(
                                res,
                                run_id=self.context.run_id,
                                max_retries=cfg.retry.max_retries,
                            )
                    elif callable(res):
                        res()
            except Exception as hook_exc:
                log.warning("exception_request hook error: %s", hook_exc)

            force_dead = abandoned or isinstance(
                exc, (InvalidRequestError, SerializationError, DeserializationError)
            )
            nack_code = 0
            try:
                nack_code = queue.nack(
                    lease.request_id,
                    lease.lease_token,
                    delay_seconds=cfg.retry.retry_delay_seconds,
                    error=f"{type(exc).__name__}: {exc}",
                    force_dead=force_dead,
                )
            except QueueConnectionError as nack_exc:
                log.warning(
                    "Worker %s failed to nack request_id=%s: %s",
                    self.worker_id,
                    lease.request_id,
                    nack_exc,
                )

            # Invoke BaseParser.failed_request hook when task moves to DEAD (nack_code == 2).
            # Per legacy BaseParser contract, yielded Request is for failed-table recording
            # (already in Queue V2 dead letter), never re-enqueued into the active retry loop.
            if nack_code == 2:
                try:
                    with lock_ctx:
                        failed_results = _materialize_hook_results(
                            _invoke_error_hook(
                                parser_obj, "failed_request", request, response, exc
                            )
                        )
                    fallback_items: List[Item] = []
                    fallback_cbs: List[Callable] = []
                    for res in failed_results:
                        if isinstance(res, Item):
                            fallback_items.append(res)
                        elif callable(res):
                            fallback_cbs.append(res)
                    if fallback_items:
                        self._commit_items(
                            fallback_items,
                            request_id=f"{lease.request_id}:failed_hook",
                            lease_token="",
                            committed_pipelines=set(),
                            lease=None,
                        )
                    for cb in fallback_cbs:
                        cb()
                except Exception as fhook_exc:
                    log.warning("failed_request hook error: %s", fhook_exc)

            self.context.record_failure()
        finally:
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
                        exc,
                    )
                    self.is_idle = True
                    self._stop_event.wait(min(1.0, max(0.1, self._poll_interval * 4)))
                    continue
                except Exception as exc:
                    log.exception("Worker %s unexpected claim error: %s", self.worker_id, exc)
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
                        log.exception(
                            "Worker %s unexpected error processing lease %s: %s",
                            self.worker_id,
                            lease.request_id,
                            exc,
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
        self.shutdown_incomplete = False
        self.error: Optional[Exception] = None

    @property
    def status(self) -> str:
        with self._state_lock:
            if self._stop_requested and self._status in ("created", "running"):
                return "stopping"
            return self._status

    def _run_lifecycle_callbacks(self, hook_name: str) -> None:
        registry = self.context.parser_registry
        for parser_name in registry.names():
            parser, owned = registry.create_worker_instance(parser_name)
            try:
                hook = getattr(parser, hook_name, None)
                if callable(hook):
                    hook()
            except Exception as exc:
                log.warning("Parser %s.%s error: %s", parser_name, hook_name, exc)
            finally:
                if owned and hasattr(parser, "close"):
                    try:
                        parser.close()
                    except Exception:
                        pass

    def seed_start_requests(self) -> int:
        seeded = 0
        cfg = self.context.config
        registry = self.context.parser_registry
        for parser_name in registry.names():
            parser, owned = registry.create_worker_instance(parser_name)
            seed_items: List[Item] = []
            seed_callbacks: List[Callable] = []
            try:
                results = parser.start_requests()
                if results is not None and not isinstance(results, Iterable):
                    raise TypeError(
                        f"{parser_name}.start_requests must return an iterable"
                    )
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
                    elif callable(res):
                        seed_callbacks.append(res)
                    elif res is not None:
                        raise TypeError(
                            f"start_requests must yield Request, Item, or callable, got {type(res).__name__}"
                        )

                if seed_items:
                    seed_req_id = f"{self.context.run_id}:seed:{parser_name}"
                    if self.context.has_pipeline_factory:
                        pipes = self.context.create_worker_pipelines()
                        try:
                            ok = _execute_pipelines_for_items(
                                pipes,
                                seed_items,
                                request_id=seed_req_id,
                                lease_token="",
                                committed_pipelines=set(),
                                queue=self.context.queue,
                                batch_max_size=cfg.pipeline.batch_max_size,
                                run_id=self.context.run_id,
                                item_dedup=self.context.item_dedup,
                                receipt_store=self.context.receipt_store,
                            )
                        finally:
                            for p in pipes:
                                try:
                                    p.close()
                                except Exception:
                                    pass
                    else:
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

                for cb in seed_callbacks:
                    cb()
            finally:
                if owned and hasattr(parser, "close"):
                    try:
                        parser.close()
                    except Exception:
                        pass
        return seeded

    def _reaper_loop(self) -> None:
        cfg = self.context.config
        while not self._stop_event.wait(cfg.retry.reap_interval_seconds):
            try:
                self.context.queue.reap_expired(
                    retry_delay_seconds=cfg.retry.retry_delay_seconds
                )
                ttl = cfg.queue_governance.dead_letter_ttl_seconds
                if ttl is None:
                    q_gov = getattr(self.context.queue, "governance", None)
                    ttl = getattr(q_gov, "dead_letter_ttl_seconds", None)
                if ttl is not None:
                    self.context.queue.purge_expired_dead_letters(max_age_seconds=ttl)
            except Exception as exc:
                log.warning("Queue V2 reaper transient error: %s", exc)

    def stop(self, *, graceful: bool = True) -> None:
        """Async-signal-safe stop (lock-free so signal handlers can never self-deadlock)."""
        if not graceful:
            self._graceful_stop = False
        self._stop_requested = True
        self._stop_event.set()

    def _on_worker_exit(self) -> None:
        should_close = False
        with self._state_lock:
            self._remaining_workers = max(0, self._remaining_workers - 1)
            if self._deferred_close_armed and self._remaining_workers == 0:
                self._deferred_close_armed = False
                should_close = True
        if should_close:
            self.context.close()

    def run_blocking(self, *, seed: bool = True) -> None:
        cfg = self.context.config
        with self._state_lock:
            if self._stop_event.is_set() or self._stop_requested:
                self._status = "stopped"
                self.context.close()
                return
            self._status = "running"

        all_workers_exited = True
        start_callbacks_ran = False
        try:
            log.info(
                "Starting RuntimeExecutor run_id=%s config=%s",
                self.context.run_id,
                cfg.sanitized_dict(),
            )
            self._run_lifecycle_callbacks("start_callback")
            start_callbacks_ran = True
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
                        log.warning("RuntimeExecutor stats transient error: %s", exc)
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
        except Exception as exc:
            self.error = exc
            with self._state_lock:
                graceful = self._graceful_stop
                self._status = "failed"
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
                self.context.close_render_downloaders()
            if start_callbacks_ran:
                self._run_lifecycle_callbacks("end_callback")
            if all_workers_exited:
                self.context.close()
            else:
                close_now = False
                with self._state_lock:
                    if self._remaining_workers == 0:
                        close_now = True
                    else:
                        self._deferred_close_armed = True
                        self.shutdown_incomplete = True
                if close_now:
                    self.context.close()
                else:
                    still_alive = [w.worker_id for w in self._workers if w.is_alive()]
                    log.error(
                        "RuntimeExecutor shutdown grace period expired with live workers %s; "
                        "deferring close of shared pipelines/queue until workers exit",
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
        from feapder.control.models import RunHandle

        self._main_thread = threading.Thread(
            target=self.run_blocking,
            kwargs={"seed": seed},
            name=f"{self.context.config.spider_name}-runtime",
            daemon=False,
        )
        self._main_thread.start()
        return RunHandle(self, self._main_thread)
