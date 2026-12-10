# -*- coding: utf-8 -*-
"""
Feapder 2.0 isolated runtime: immutable RuntimeConfig, RuntimeContext,
dependency-injected ParserWorker, and RuntimeExecutor.

Key invariants:
- Never mutates global `feapder.setting`; multiple RuntimeContexts stay isolated.
- Every ParserWorker thread owns its own Downloader (and curl_cffi Session pool).
- Strict Queue V2 lifecycle: claim -> renew -> download -> parse -> stale check
  -> enqueue children -> idempotent pipeline commit -> ack (or nack on failure).
- Clean graceful stop (e.g. on SIGTERM): stop claiming, finish or release in-flight
  tasks within grace period, close all owned downloaders/pipelines/queue without os._exit.
"""

from collections.abc import Iterable
from dataclasses import dataclass, field, replace
import threading
import time
from typing import Any, Callable, Dict, List, Optional, Tuple
import uuid

import feapder.setting as setting
from feapder.core.serialization import (
    DeserializationError,
    ParserRegistry,
    SerializationError,
    deserialize_request_v2,
)
from feapder.network.downloader import CurlCffiDownloader, CurlCffiSessionDownloader
from feapder.network.downloader.base import Downloader
from feapder.network.downloader.errors import InvalidRequestError
from feapder.network.item import Item, UpdateItem
from feapder.network.request import Request
from feapder.pipelines import BasePipeline
from feapder.queue.base import (
    InMemoryLeaseQueue,
    Lease,
    LeaseRenewer,
    QueueBackend,
    QueueConnectionError,
)
from feapder.utils.log import log
import feapder.utils.tools as tools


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

    @property
    def effective_queue_id(self) -> str:
        return self.queue_id or self.spider_name

    @property
    def parameters_dict(self) -> Dict[str, Any]:
        return dict(self.parameters)

    @classmethod
    def from_setting(
        cls,
        spider_name: str,
        *,
        queue_id: Optional[str] = None,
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
    """Isolated runtime container holding per-run config, queue, registry, and pipelines."""

    def __init__(
        self,
        config: RuntimeConfig,
        *,
        queue: Optional[QueueBackend] = None,
        parser_registry: Optional[ParserRegistry] = None,
        pipelines: Optional[List[BasePipeline]] = None,
        downloader_factory: Optional[Callable[[bool], Downloader]] = None,
        run_id: Optional[str] = None,
    ):
        self.config = config
        self.run_id = run_id or f"run_{uuid.uuid4().hex[:12]}"
        self.queue: QueueBackend = queue or InMemoryLeaseQueue()
        self.parser_registry: ParserRegistry = parser_registry or ParserRegistry()
        self._downloader_factory = downloader_factory
        self._pipelines: List[BasePipeline] = (
            list(pipelines) if pipelines is not None else self._load_pipelines()
        )
        self._closed = False
        self._stats_lock = threading.Lock()
        self.succeeded_count = 0
        self.failed_count = 0
        self.stale_count = 0

    def _load_pipelines(self) -> List[BasePipeline]:
        loaded: List[BasePipeline] = []
        for path in self.config.pipeline.pipelines:
            instance = tools.import_cls(path)()
            if not isinstance(instance, BasePipeline):
                raise ValueError(f"{path} must inherit feapder.pipelines.BasePipeline")
            loaded.append(instance)
        return loaded

    @property
    def pipelines(self) -> List[BasePipeline]:
        return self._pipelines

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
            }
            return cls(config=dl_cfg)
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
    ):
        super().__init__(name=worker_id, daemon=False)
        self.worker_id = worker_id
        self.context = context
        self._stop_event = stop_event
        self._poll_interval = poll_interval
        self._downloader: Optional[Downloader] = None
        self._session_downloader: Optional[Downloader] = None
        self.is_idle = True

    def _get_downloader(self, request: Request) -> Downloader:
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

    def _close_downloaders(self) -> None:
        for attr in ("_downloader", "_session_downloader"):
            dl = getattr(self, attr, None)
            if dl is not None:
                try:
                    dl.close()
                except Exception:
                    pass
                setattr(self, attr, None)

    def _commit_items(self, items: List[Item]) -> bool:
        if not items or not self.context.pipelines:
            return True

        add_by_table: Dict[str, List[Dict[str, Any]]] = {}
        upd_by_table: Dict[str, Tuple[Tuple[str, ...], List[Dict[str, Any]]]] = {}

        for item in items:
            table = item.table_name
            if isinstance(item, UpdateItem):
                keys = tuple(item.update_key or ())
                if table not in upd_by_table:
                    upd_by_table[table] = (keys, [])
                upd_by_table[table][1].append(item.to_dict)
            else:
                add_by_table.setdefault(table, []).append(item.to_dict)

        for pipeline in self.context.pipelines:
            for table, rows in add_by_table.items():
                if not pipeline.save_items(table, rows):
                    return False
            for table, (update_keys, rows) in upd_by_table.items():
                if not pipeline.update_items(table, rows, update_keys=update_keys):
                    return False

        return True

    def process_lease(self, lease: Lease) -> None:
        cfg = self.context.config
        queue = self.context.queue
        registry = self.context.parser_registry
        response = None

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
                parser = registry.get(parser_name)
                if request.auto_request:
                    req_to_send = request
                    if request.download_midware:
                        mws = (
                            request.download_midware
                            if isinstance(request.download_midware, (list, tuple))
                            else [request.download_midware]
                        )
                        for mw_name in mws:
                            mw = registry.resolve_method(parser_name, mw_name)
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
                        dl = self._get_downloader(req_to_send)
                        if "timeout" not in req_to_send.requests_kwargs:
                            req_to_send.requests_kwargs["timeout"] = cfg.transport.timeout
                        response = req_to_send.get_response(downloader=dl)

                    if parser.validate(request, response) is False:
                        queue.ack(lease.request_id, lease.lease_token)
                        self.context.record_success()
                        return

                callback = registry.resolve_callback(parser_name, request.callback)
                results = callback(request, response)
                if results is not None and not isinstance(results, Iterable):
                    raise TypeError(
                        f"{parser_name}.{request.callback or 'parse'} must return an iterable"
                    )

                child_requests: List[Request] = []
                items: List[Item] = []
                for result in results or []:
                    if isinstance(result, Request):
                        result.parser_name = result.parser_name or parser_name
                        child_requests.append(result)
                    elif isinstance(result, Item):
                        items.append(result)
                    elif result is not None:
                        raise TypeError(
                            f"Unsupported yielded result type: {type(result).__name__}"
                        )

                # Stale attempt guard: abort writes & ack if lease was already lost
                if lease.is_stale:
                    self.context.record_stale()
                    return

                # Commit order: 1. enqueue children -> 2. commit items -> 3. ack parent
                for child in child_requests:
                    if getattr(child, "request_id", None) == lease.request_id:
                        child.request_id = None
                    queue.enqueue_request(
                        child,
                        run_id=self.context.run_id,
                        max_retries=cfg.retry.max_retries,
                    )

                if not self._commit_items(items):
                    raise RuntimeError("Pipeline commit returned False")

                acked = queue.ack(lease.request_id, lease.lease_token)
                if not acked:
                    lease.is_stale = True
                    self.context.record_stale()
                else:
                    self.context.record_success()

        except Exception as exc:
            log.error(
                "Worker %s failed request_id=%s attempt=%s: %s",
                self.worker_id,
                lease.request_id,
                lease.attempt,
                exc,
            )
            force_dead = isinstance(
                exc, (InvalidRequestError, SerializationError, DeserializationError)
            )
            try:
                queue.nack(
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
            self.context.record_failure()
        finally:
            if response is not None and hasattr(response, "close"):
                response.close()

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
            self._close_downloaders()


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
        self.error: Optional[Exception] = None

    @property
    def status(self) -> str:
        with self._state_lock:
            return self._status

    def seed_start_requests(self) -> int:
        seeded = 0
        cfg = self.context.config
        for parser_name in self.context.parser_registry.names():
            parser = self.context.parser_registry.get(parser_name)
            reqs = parser.start_requests()
            for req in reqs or []:
                if not isinstance(req, Request):
                    raise TypeError(f"start_requests must yield Request, got {type(req).__name__}")
                req.parser_name = req.parser_name or parser_name
                self.context.queue.enqueue_request(
                    req,
                    run_id=self.context.run_id,
                    max_retries=cfg.retry.max_retries,
                )
                seeded += 1
        return seeded

    def _reaper_loop(self) -> None:
        cfg = self.context.config
        while not self._stop_event.wait(cfg.retry.reap_interval_seconds):
            try:
                self.context.queue.reap_expired(
                    retry_delay_seconds=cfg.retry.retry_delay_seconds
                )
            except Exception as exc:
                log.warning("Queue V2 reaper transient error: %s", exc)

    def stop(self) -> None:
        with self._state_lock:
            self._stop_event.set()
            if self._status in ("created", "running"):
                self._status = "stopping"

    def run_blocking(self, *, seed: bool = True) -> None:
        cfg = self.context.config
        with self._state_lock:
            if self._stop_event.is_set():
                self._status = "stopped"
                self.context.close()
                return
            self._status = "running"

        try:
            if seed:
                self.seed_start_requests()

            self._workers = [
                ParserWorker(
                    worker_id=f"{cfg.spider_name}-worker-{idx}",
                    context=self.context,
                    stop_event=self._stop_event,
                )
                for idx in range(max(1, cfg.thread_count))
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
                    if (self._stop_event.is_set() and self._status == "stopping")
                    else "succeeded"
                )
                self._stop_event.set()
            self._join_owned_threads(timeout=cfg.grace_period_seconds)
            with self._state_lock:
                self._status = final_status
        except Exception as exc:
            self.error = exc
            with self._state_lock:
                self._status = "failed"
                self._stop_event.set()
            self._join_owned_threads(timeout=cfg.grace_period_seconds)
            raise
        finally:
            self.context.close()

    def _join_owned_threads(self, timeout: float = 10.0) -> None:
        deadline = time.monotonic() + max(0.1, timeout)
        for worker in self._workers:
            remaining = max(0.0, deadline - time.monotonic())
            if worker.is_alive():
                worker.join(timeout=remaining)
        if self._reaper_thread is not None and self._reaper_thread.is_alive():
            self._reaper_thread.join(timeout=1.0)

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
