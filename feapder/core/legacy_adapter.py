# -*- coding: utf-8 -*-
"""
Legacy Spider API Adapter running AirSpider / Spider / TaskSpider / BatchSpider
subclasses on the single Feapder 2.0 RuntimeExecutor + Queue V2 kernel without
mutating global `feapder.setting`.
"""

import inspect
import threading
from typing import Any, Callable, Dict, Iterable, List, Optional

import feapder.setting as setting
from feapder.core.exceptions import MigrationError
from feapder.core.runtime import (
    MysqlConfig,
    PipelineConfig,
    RedisConfig,
    RetryConfig,
    RuntimeConfig,
    RuntimeContext,
    RuntimeExecutor,
    TransportConfig,
    _parse_redis_host_port,
)
from feapder.core.serialization import ParserRegistry
from feapder.network.downloader.base import Downloader
from feapder.pipelines import BasePipeline
from feapder.pipelines.receipt import SinkReceiptStore
from feapder.queue.base import QueueBackend, QueueGovernanceConfig
from feapder.utils.redact import QueueFieldEncryptor

_UNSUPPORTED_V2_SETTINGS = frozenset(
    {
        "COLLECTOR_SLEEP_TIME",
        "COLLECTOR_TASK_COUNT",
        "DELETE_KEYS",
        "SPIDER_DEBUG",
        "USE_PICKLE",
        "REDIS_DB_TYPE",
    }
)


def validate_v2_custom_setting(overrides: Dict[str, Any], *, spider_name: str = "") -> None:
    """Reject removed/incompatible legacy `__custom_setting__` keys instead of silently ignoring."""
    if not overrides:
        return
    bad = sorted(k for k in overrides if k in _UNSUPPORTED_V2_SETTINGS)
    if bad:
        prefix = f"{spider_name}: " if spider_name else ""
        raise MigrationError(
            f"{prefix}Unsupported legacy setting(s) under Runtime V2: {bad}. "
            "Remove them, migrate to RuntimeConfig/QueueGovernanceConfig, or pass "
            "use_runtime_v2=False to opt into feapder.legacy.Scheduler."
        )


def validate_v2_migration_args(
    *,
    spider_cls: str,
    delete_keys: Any = (),
    wait_lock: Any = True,
    related_redis_key: Any = None,
    related_batch_record: Any = None,
    batch_interval: Any = 0,
    allow_batch_interval: bool = False,
    unknown_kwargs: Optional[Dict[str, Any]] = None,
) -> None:
    """Fail fast with MigrationError when unsupported legacy kwargs are supplied under Runtime V2."""
    if delete_keys:
        raise MigrationError(
            f"{spider_cls}: 'delete_keys' is not supported under Runtime V2; each run uses an "
            "isolated queue namespace (<spider_name>:<run_id>) instead of Redis wildcard deletion. "
            "Remove 'delete_keys' or pass use_runtime_v2=False to opt into feapder.legacy.Scheduler."
        )
    if wait_lock is False:
        raise MigrationError(
            f"{spider_cls}: 'wait_lock=False' is not supported under Runtime V2; Queue V2 enforces "
            "atomic Lua lease ownership. Pass use_runtime_v2=False to opt into feapder.legacy.Scheduler."
        )
    if related_redis_key is not None or related_batch_record is not None:
        raise MigrationError(
            f"{spider_cls}: 'related_redis_key' and 'related_batch_record' are not supported under "
            "Runtime V2; orchestrate cross-spider dependencies via Control Plane or BatchCoordinator. "
            "Pass use_runtime_v2=False to opt into feapder.legacy.Scheduler."
        )
    if not allow_batch_interval and batch_interval:
        raise MigrationError(
            f"{spider_cls}: 'batch_interval' is not supported on {spider_cls} under Runtime V2; "
            "use BatchSpider (BatchCoordinator) or Control Plane scheduling, or pass "
            "use_runtime_v2=False to opt into feapder.legacy.Scheduler."
        )
    if unknown_kwargs:
        raise MigrationError(
            f"{spider_cls}: unsupported legacy parameter(s) under Runtime V2: "
            f"{sorted(unknown_kwargs.keys())}. Remove them or pass use_runtime_v2=False "
            "to opt into feapder.legacy.Scheduler."
        )


def _merged_setting_dict(
    spider_cls_or_instance: Any,
    custom_setting: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Snapshot `feapder.setting` overlaid with `__custom_setting__` purely in memory."""
    cls = (
        spider_cls_or_instance
        if inspect.isclass(spider_cls_or_instance)
        else spider_cls_or_instance.__class__
    )
    overrides: Dict[str, Any] = {}
    # Walk MRO from base to derived so subclass __custom_setting__ overrides base class
    for base in reversed(cls.__mro__):
        base_cs = getattr(base, "__custom_setting__", None)
        if isinstance(base_cs, dict):
            overrides.update(base_cs)
    if custom_setting:
        overrides.update(custom_setting)

    validate_v2_custom_setting(overrides, spider_name=cls.__name__)

    def _get(key: str, default: Any = None) -> Any:
        if key in overrides:
            return overrides[key]
        return getattr(setting, key, default)

    if "AUTO_STOP_WHEN_SPIDER_DONE" in overrides and "KEEP_ALIVE" not in overrides:
        overrides["KEEP_ALIVE"] = not bool(overrides["AUTO_STOP_WHEN_SPIDER_DONE"])

    return {
        "DOWNLOADER": _get("DOWNLOADER", "feapder.network.downloader.CurlCffiDownloader"),
        "SESSION_DOWNLOADER": _get(
            "SESSION_DOWNLOADER", "feapder.network.downloader.CurlCffiSessionDownloader"
        ),
        "RENDER_DOWNLOADER": _get(
            "RENDER_DOWNLOADER", "feapder.network.downloader.SeleniumDownloader"
        ),
        "USE_SESSION": bool(_get("USE_SESSION", False)),
        "CURL_CFFI": {
            **(dict(getattr(setting, "CURL_CFFI", {}) or {})),
            **(dict(overrides.get("CURL_CFFI") or {})),
        },
        "REQUEST_TIMEOUT": _get("REQUEST_TIMEOUT", 22),
        "RANDOM_HEADERS": bool(_get("RANDOM_HEADERS", True)),
        "USER_AGENT_TYPE": str(_get("USER_AGENT_TYPE", "chrome")),
        "DEFAULT_USERAGENT": str(_get("DEFAULT_USERAGENT", "")),
        "SPIDER_MAX_RETRY_TIMES": int(_get("SPIDER_MAX_RETRY_TIMES", 10)),
        "REQUEST_LOST_TIMEOUT": float(_get("REQUEST_LOST_TIMEOUT", 600)),
        "SPIDER_THREAD_COUNT": int(_get("SPIDER_THREAD_COUNT", 1)),
        "SPIDER_AUTO_START_REQUESTS": bool(_get("SPIDER_AUTO_START_REQUESTS", True)),
        "KEEP_ALIVE": bool(_get("KEEP_ALIVE", False)),
        "ITEM_PIPELINES": tuple(_get("ITEM_PIPELINES", ()) or ()),
        "ITEM_UPLOAD_BATCH_MAX_SIZE": int(_get("ITEM_UPLOAD_BATCH_MAX_SIZE", 1000)),
        "ITEM_FILTER_ENABLE": bool(_get("ITEM_FILTER_ENABLE", False)),
        "REDIS_KEY": _get("REDIS_KEY", ""),
        "REDISDB_IP_PORTS": _get("REDISDB_IP_PORTS", None),
        "REDISDB_DB": int(_get("REDISDB_DB", 0) or 0),
        "REDISDB_USER_PASS": _get("REDISDB_USER_PASS", None),
        "MYSQL_IP": _get("MYSQL_IP", None),
        "MYSQL_PORT": int(_get("MYSQL_PORT", 3306) or 3306),
        "MYSQL_DB": _get("MYSQL_DB", None),
        "MYSQL_USER_NAME": _get("MYSQL_USER_NAME", None),
        "MYSQL_USER_PASS": _get("MYSQL_USER_PASS", None),
    }


def build_runtime_config_from_spider(
    spider_cls_or_instance: Any,
    *,
    spider_name: Optional[str] = None,
    redis_key: Optional[str] = None,
    queue_backend: str = "memory",
    thread_count: Optional[int] = None,
    keep_alive: Optional[bool] = None,
    grace_period_seconds: float = 10.0,
    lease_seconds: Optional[float] = None,
    custom_setting: Optional[Dict[str, Any]] = None,
    parameters: Optional[Dict[str, Any]] = None,
    queue_governance: Optional[QueueGovernanceConfig] = None,
    worker_group_id: Optional[str] = None,
    strict_run_id: bool = True,
    result_conflict_policy: str = "dead_letter",
    persist_task_result: bool = True,
    fail_on_start_callback_error: bool = True,
    queue_partitions: int = 1,
    enable_priority_fairness: bool = False,
    high_priority_threshold: int = 100,
    high_priority_burst_limit: int = 4,
) -> RuntimeConfig:
    """
    Build an isolated, immutable RuntimeConfig from a legacy Spider/AirSpider class
    or instance without mutating `feapder.setting`.
    """
    cls = (
        spider_cls_or_instance
        if inspect.isclass(spider_cls_or_instance)
        else spider_cls_or_instance.__class__
    )
    resolved_name = spider_name or getattr(spider_cls_or_instance, "name", None)
    if not isinstance(resolved_name, str) or not resolved_name:
        resolved_name = cls.__name__

    merged = _merged_setting_dict(spider_cls_or_instance, custom_setting=custom_setting)
    curl_cfg = merged["CURL_CFFI"]
    resolved_lease = (
        float(lease_seconds)
        if lease_seconds is not None
        else float(merged["REQUEST_LOST_TIMEOUT"])
    )
    redis_host, redis_port = _parse_redis_host_port(merged["REDISDB_IP_PORTS"])

    return RuntimeConfig(
        spider_name=resolved_name,
        queue_id=redis_key or merged["REDIS_KEY"] or None,
        thread_count=int(
            thread_count if thread_count is not None else merged["SPIDER_THREAD_COUNT"]
        ),
        keep_alive=bool(keep_alive if keep_alive is not None else merged["KEEP_ALIVE"]),
        grace_period_seconds=float(grace_period_seconds),
        redis=RedisConfig(
            host=redis_host,
            port=redis_port,
            db=merged["REDISDB_DB"],
            password=merged["REDISDB_USER_PASS"],
        ),
        mysql=MysqlConfig(
            host=merged["MYSQL_IP"],
            port=merged["MYSQL_PORT"],
            database=merged["MYSQL_DB"],
            username=merged["MYSQL_USER_NAME"],
            password=merged["MYSQL_USER_PASS"],
        ),
        transport=TransportConfig(
            downloader=merged["DOWNLOADER"],
            session_downloader=merged["SESSION_DOWNLOADER"],
            use_session=merged["USE_SESSION"],
            impersonate=curl_cfg.get("impersonate"),
            verify=curl_cfg.get("verify", True),
            trust_env=bool(curl_cfg.get("trust_env", False)),
            default_headers=bool(curl_cfg.get("default_headers", True)),
            timeout=merged["REQUEST_TIMEOUT"],
            max_sessions=int(curl_cfg.get("max_sessions", 64)),
            allow_floating_impersonate=bool(
                curl_cfg.get("allow_floating_impersonate", False)
            ),
            random_headers=merged["RANDOM_HEADERS"],
            user_agent_type=merged["USER_AGENT_TYPE"],
            default_useragent=merged["DEFAULT_USERAGENT"],
            render_downloader=merged["RENDER_DOWNLOADER"],
        ),
        retry=RetryConfig(
            max_retries=merged["SPIDER_MAX_RETRY_TIMES"],
            lease_seconds=resolved_lease,
            renew_interval_seconds=min(20.0, max(0.05, resolved_lease / 3.0)),
        ),
        pipeline=PipelineConfig(
            pipelines=merged["ITEM_PIPELINES"],
            batch_max_size=merged["ITEM_UPLOAD_BATCH_MAX_SIZE"],
            enable_item_dedup=merged["ITEM_FILTER_ENABLE"],
        ),
        parameters=tuple(sorted((parameters or {}).items())),
        queue_backend=queue_backend,
        queue_governance=queue_governance or QueueGovernanceConfig(),
        worker_group_id=worker_group_id,
        strict_run_id=strict_run_id,
        result_conflict_policy=result_conflict_policy,
        persist_task_result=persist_task_result,
        fail_on_start_callback_error=bool(fail_on_start_callback_error),
        queue_partitions=queue_partitions,
        enable_priority_fairness=enable_priority_fairness,
        high_priority_threshold=high_priority_threshold,
        high_priority_burst_limit=high_priority_burst_limit,
    )


def _instantiate_isolated_parser(spider_cls: type) -> Any:
    """
    Create a parser instance from a legacy AirSpider/Spider subclass without invoking
    legacy Scheduler/RedisDB/global-setting side effects in `__init__`.
    """
    from feapder.core.base_parser import BaseParser
    from feapder.core.scheduler import Scheduler
    from feapder.core.spiders.air_spider import AirSpider
    from feapder.core.spiders.spider import Spider
    from feapder.utils.log import log

    if issubclass(spider_cls, (AirSpider, Scheduler)):
        base_inits = (
            AirSpider.__init__,
            Spider.__init__,
            Scheduler.__init__,
            BaseParser.__init__,
            object.__init__,
        )
        if spider_cls.__init__ not in base_inits:
            log.warning(
                "LegacySpiderAdapter instantiated %s via object.__new__ (skipping custom __init__); "
                "pass an initialized instance (e.g. %s(use_runtime_v2=True)) or initialize state in start_callback().",
                spider_cls.__name__,
                spider_cls.__name__,
            )
        inst = object.__new__(spider_cls)
        if isinstance(inst, threading.Thread):
            threading.Thread.__init__(inst, name=spider_cls.__name__)
        return inst
    return spider_cls()


class LegacySpiderAdapter:
    """
    Unified kernel adapter that executes any legacy AirSpider / Spider / BaseParser
    subclass or instance on the single RuntimeExecutor + Queue V2 engine.
    """

    def __init__(
        self,
        spider_cls_or_instance: Any,
        *,
        spider_name: Optional[str] = None,
        redis_key: Optional[str] = None,
        queue_backend: str = "memory",
        thread_count: Optional[int] = None,
        keep_alive: Optional[bool] = None,
        grace_period_seconds: float = 10.0,
        lease_seconds: Optional[float] = None,
        custom_setting: Optional[Dict[str, Any]] = None,
        parameters: Optional[Dict[str, Any]] = None,
        queue: Optional[QueueBackend] = None,
        queue_factory: Optional[Callable[[RuntimeConfig], QueueBackend]] = None,
        pipelines: Optional[List[BasePipeline]] = None,
        pipeline_factory: Optional[Callable[[], List[BasePipeline]]] = None,
        downloader_factory: Optional[Callable[[bool], Downloader]] = None,
        render_downloader_factory: Optional[Callable[[], Downloader]] = None,
        receipt_store: Optional[SinkReceiptStore] = None,
        item_dedup: Optional[Any] = None,
        extra_parsers: Optional[Iterable[Any]] = None,
        use_parser_factory: bool = False,
        strict_callbacks: bool = False,
        queue_governance: Optional[QueueGovernanceConfig] = None,
        run_id: Optional[str] = None,
        worker_group_id: Optional[str] = None,
        strict_run_id: bool = True,
        result_conflict_policy: str = "dead_letter",
        persist_task_result: bool = True,
        fail_on_start_callback_error: bool = True,
        queue_partitions: int = 1,
        enable_priority_fairness: bool = False,
        high_priority_threshold: int = 100,
        high_priority_burst_limit: int = 4,
        field_encryptor: Optional[QueueFieldEncryptor] = None,
        hook_event_sink: Optional[Callable[[Any], None]] = None,
    ):
        self.config = build_runtime_config_from_spider(
            spider_cls_or_instance,
            spider_name=spider_name,
            redis_key=redis_key,
            queue_backend=queue_backend,
            thread_count=thread_count,
            keep_alive=keep_alive,
            grace_period_seconds=grace_period_seconds,
            lease_seconds=lease_seconds,
            custom_setting=custom_setting,
            parameters=parameters,
            queue_governance=queue_governance,
            worker_group_id=worker_group_id,
            strict_run_id=strict_run_id,
            result_conflict_policy=result_conflict_policy,
            persist_task_result=persist_task_result,
            fail_on_start_callback_error=fail_on_start_callback_error,
            queue_partitions=queue_partitions,
            enable_priority_fairness=enable_priority_fairness,
            high_priority_threshold=high_priority_threshold,
            high_priority_burst_limit=high_priority_burst_limit,
        )

        self.registry = ParserRegistry(strict=strict_callbacks)
        if inspect.isclass(spider_cls_or_instance):
            if use_parser_factory:
                self.registry.register_factory(
                    lambda cls=spider_cls_or_instance: _instantiate_isolated_parser(cls),
                    name=spider_cls_or_instance.__name__,
                )
            else:
                self.registry.register(
                    _instantiate_isolated_parser(spider_cls_or_instance),
                    name=spider_cls_or_instance.__name__,
                )
        else:
            self.registry.register(spider_cls_or_instance)

        for parser in extra_parsers or []:
            if inspect.isclass(parser):
                if use_parser_factory:
                    self.registry.register_factory(
                        lambda cls=parser: _instantiate_isolated_parser(cls),
                        name=parser.__name__,
                    )
                else:
                    self.registry.register(_instantiate_isolated_parser(parser))
            else:
                self.registry.register(parser)

        self.context = RuntimeContext(
            self.config,
            queue=queue,
            queue_factory=queue_factory,
            parser_registry=self.registry,
            pipelines=pipelines,
            pipeline_factory=pipeline_factory,
            downloader_factory=downloader_factory,
            render_downloader_factory=render_downloader_factory,
            receipt_store=receipt_store,
            item_dedup=item_dedup,
            run_id=run_id,
            field_encryptor=field_encryptor,
            hook_event_sink=hook_event_sink,
        )
        self.executor = RuntimeExecutor(self.context)
        self._handle = None

    @property
    def status(self) -> str:
        return self.executor.status

    def start(self, *, seed: bool = True):
        self._handle = self.executor.start_run(seed=seed)
        return self._handle

    def join(self, timeout: Optional[float] = None) -> None:
        if self._handle is not None:
            self._handle.join(timeout=timeout)

    def run_blocking(self, *, seed: bool = True) -> None:
        self.executor.run_blocking(seed=seed)

    def stop(self, *, graceful: bool = True) -> None:
        self.executor.stop(graceful=graceful)
