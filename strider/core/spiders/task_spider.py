# -*- coding: utf-8 -*-
"""
Created on 2020/4/22 12:06 AM
---------
@summary:
---------
@author: Boris
@email: boris_liu@foxmail.com
"""

import inspect
import time
import warnings
from collections.abc import Iterable
from typing import List, Tuple, Dict, Union

import strider.setting as setting
import strider.utils.tools as tools
from strider.core.base_parser import TaskParser
from strider.core.exceptions import SpiderRuntimeError
from strider.core.scheduler import Scheduler
from strider.core.serialization import safe_loads
from strider.utils import metrics
from strider.db.mysqldb import MysqlDB
from strider.db.redisdb import RedisDB
from strider.network.item import Item
from strider.network.item import UpdateItem
from strider.network.request import Request
from strider.utils.log import log
from strider.utils.perfect_dict import PerfectDict

CONSOLE_PIPELINE_PATH = "strider.pipelines.console_pipeline.ConsolePipeline"


class TaskSpider(TaskParser, Scheduler):
    def __init__(
        self,
        redis_key=None,
        task_table=None,
        task_table_type="mysql",
        task_keys=None,
        task_state="state",
        min_task_count=10000,
        check_task_interval=5,
        task_limit=10000,
        related_redis_key=None,
        related_batch_record=None,
        task_condition="",
        task_order_by="",
        thread_count=None,
        begin_callback=None,
        end_callback=None,
        delete_keys=(),
        keep_alive=None,
        batch_interval=0,
        use_mysql=True,
        use_runtime_v2=True,
        **kwargs,
    ):
        """
        @summary: 任务爬虫
        必要条件 需要指定任务表，可以是redis表或者mysql表作为任务种子
        redis任务种子表：zset类型。值为 {"xxx":xxx, "xxx2":"xxx2"}；若为集成模式，需指定parser_name字段，如{"xxx":xxx, "xxx2":"xxx2", "parser_name":"TestTaskSpider"}
        mysql任务表：
            任务表中必须有id及任务状态字段 如 state, 其他字段可根据爬虫需要的参数自行扩充。若为集成模式，需指定parser_name字段。

            参考建表语句如下：
            CREATE TABLE `table_name` (
              `id` int(11) NOT NULL AUTO_INCREMENT,
              `param` varchar(1000) DEFAULT NULL COMMENT '爬虫需要的抓取数据需要的参数',
              `state` int(11) DEFAULT NULL COMMENT '任务状态',
              `parser_name` varchar(255) DEFAULT NULL COMMENT '任务解析器的脚本类名',
              PRIMARY KEY (`id`),
              UNIQUE KEY `nui` (`param`) USING BTREE
            ) ENGINE=InnoDB AUTO_INCREMENT=1 DEFAULT CHARSET=utf8;

        ---------
        @param task_table: mysql中的任务表 或 redis中存放任务种子的key，zset类型
        @param task_table_type: 任务表类型 支持 redis 、mysql
        @param task_keys: 需要获取的任务字段 列表 [] 如需指定解析的parser，则需将parser_name字段取出来。
        @param task_state: mysql中任务表的任务状态字段
        @param min_task_count: redis 中最少任务数, 少于这个数量会从种子表中取任务
        @param check_task_interval: 检查是否还有任务的时间间隔；
        @param task_limit: 每次从数据库中取任务的数量
        @param redis_key: 任务等数据存放在redis中的key前缀
        @param thread_count: 线程数，默认为配置文件中的线程数
        @param begin_callback: 爬虫开始回调函数
        @param end_callback: 爬虫结束回调函数
        @param delete_keys: 爬虫启动时删除的key，类型: 元组/bool/string。 支持正则; 常用于清空任务队列，否则重启时会断点续爬
        @param keep_alive: 爬虫是否常驻，默认否
        @param related_redis_key: 有关联的其他爬虫任务表（redis）注意：要避免环路 如 A -> B & B -> A 。
        @param related_batch_record: 有关联的其他爬虫批次表（mysql）注意：要避免环路 如 A -> B & B -> A 。
            related_redis_key 与 related_batch_record 选其一配置即可；用于相关联的爬虫没结束时，本爬虫也不结束
            若相关连的爬虫为批次爬虫，推荐以related_batch_record配置，
            若相关连的爬虫为普通爬虫，无批次表，可以以related_redis_key配置
        @param task_condition: 任务条件 用于从一个大任务表中挑选出数据自己爬虫的任务，即where后的条件语句
        @param task_order_by: 取任务时的排序条件 如 id desc
        @param batch_interval: 抓取时间间隔 默认为0 天为单位 多次启动时，只有当前时间与第一次抓取结束的时间间隔大于指定的时间间隔时，爬虫才启动
        @param use_mysql: 是否使用mysql数据库
        @param use_runtime_v2: 是否运行在统一 RuntimeExecutor + Queue V2 + TaskSource 内核上（默认 True）
        ---------
        @result:
        """
        self._use_runtime_v2 = bool(use_runtime_v2)
        self._task_runner = None
        self._v2_owned_task_source = False

        if self._use_runtime_v2:
            from strider.core.legacy_adapter import (
                build_runtime_config_from_spider,
                validate_v2_migration_args,
            )
            from strider.utils.tail_thread import TailThread

            TailThread.__init__(self)
            self._parsers = []
            self._task_table = task_table
            self._task_keys = task_keys
            self._task_table_type = task_table_type
            self._task_state = task_state
            self._min_task_count = min_task_count
            self._check_task_interval = check_task_interval
            self._task_limit = task_limit
            self._task_condition = task_condition
            self._task_order_by = task_order_by
            self._begin_callback = begin_callback
            self._end_callback = end_callback
            self._v2_stop_requested = False
            self._is_more_parsers = True

            if "auto_stop_when_spider_done" in kwargs:
                resolved_keep_alive = not bool(kwargs.pop("auto_stop_when_spider_done"))
            else:
                resolved_keep_alive = keep_alive

            self._v2_task_source = kwargs.pop("task_source", None)
            self._v2_dispatch_store = kwargs.pop("dispatch_store", None)
            self._v2_task_lease_seconds = float(kwargs.pop("task_lease_seconds", 300.0))
            self._v2_task_renew_interval_seconds = kwargs.pop(
                "task_renew_interval_seconds", None
            )
            self._v2_task_reap_interval_seconds = float(
                kwargs.pop("task_reap_interval_seconds", 2.0)
            )
            self._v2_allow_non_durable_callbacks = bool(
                kwargs.pop("allow_non_durable_callbacks", False)
            )
            self._v2_allow_unguarded_task_state_update = bool(
                kwargs.pop("allow_unguarded_task_state_update", False)
            )
            self._v2_auto_migrate_schema = bool(kwargs.pop("auto_migrate_schema", False))
            self._v2_legacy_unleased_mode = bool(
                kwargs.pop("legacy_unleased_mode", False)
            )
            self._v2_retain_seed = bool(kwargs.pop("retain_seed", False))
            self._v2_explicit_redis_key = redis_key
            self._v2_queue_backend = kwargs.pop("queue_backend", "redis")
            self._v2_thread_count = thread_count
            self._v2_keep_alive = resolved_keep_alive
            self._v2_queue = kwargs.pop("queue", None)
            self._v2_pipelines = kwargs.pop("pipelines", None)
            self._v2_pipeline_factory = kwargs.pop("pipeline_factory", None)
            self._v2_pipeline_routes = kwargs.pop("pipeline_routes", None)
            self._v2_downloader_factory = kwargs.pop("downloader_factory", None)
            self._v2_render_downloader_factory = kwargs.pop(
                "render_downloader_factory", None
            )
            self._v2_receipt_store = kwargs.pop("receipt_store", None)
            self._v2_item_dedup = kwargs.pop("item_dedup", None)
            self._v2_queue_governance = kwargs.pop("queue_governance", None)
            self._v2_custom_setting = kwargs.pop("custom_setting", None)
            self._v2_parameters = kwargs.pop("parameters", None)
            self._v2_strict_callbacks = bool(kwargs.pop("strict_callbacks", True))
            self._v2_allowed_callbacks = kwargs.pop("allowed_callbacks", None)
            self._v2_allowed_midwares = kwargs.pop("allowed_midwares", None)
            self._v2_run_id = kwargs.pop("run_id", None)
            self._v2_worker_group_id = kwargs.pop("worker_group_id", None)
            raw_strict_run_id = kwargs.pop("strict_run_id", None)
            self._v2_result_conflict_policy = kwargs.pop(
                "result_conflict_policy", "dead_letter"
            )
            self._v2_persist_task_result = bool(
                kwargs.pop("persist_task_result", True)
            )
            self._v2_fail_on_start_callback_error = bool(
                kwargs.pop("fail_on_start_callback_error", True)
            )
            self._v2_grace_period_seconds = float(
                kwargs.pop("grace_period_seconds", 10.0)
            )
            self._v2_lease_seconds = kwargs.pop("lease_seconds", None)
            self._v2_max_dispatch_retries = int(
                kwargs.pop("max_dispatch_retries", 3)
            )
            self._v2_queue_partitions = int(kwargs.pop("queue_partitions", 1))
            self._v2_queue_capacity_mode = str(
                kwargs.pop("queue_capacity_mode", "strict_global")
            )
            self._v2_queue_child_affinity = str(
                kwargs.pop("queue_child_affinity", "hash")
            )
            self._v2_enable_priority_fairness = bool(
                kwargs.pop("enable_priority_fairness", False)
            )
            self._v2_high_priority_threshold = int(
                kwargs.pop("high_priority_threshold", 100)
            )
            self._v2_high_priority_burst_limit = int(
                kwargs.pop("high_priority_burst_limit", 4)
            )
            self._v2_field_encryptor = kwargs.pop("field_encryptor", None)
            self._v2_require_queue_encryption = bool(
                kwargs.pop("require_queue_encryption", False)
            )
            self._v2_hook_event_sink = kwargs.pop("hook_event_sink", None)
            self._v2_event_outbox = kwargs.pop("event_outbox", None)
            self._v2_event_handlers = kwargs.pop("event_handlers", None)
            self._v2_event_handler_registry = kwargs.pop("event_handler_registry", None)
            self._v2_clock = kwargs.pop("clock", None)
            self._v2_require_idempotent_sinks = bool(
                kwargs.pop("require_idempotent_sinks", False)
            )
            self._v2_require_item_targets = bool(kwargs.pop("require_item_targets", False))
            self._v2_allow_legacy_item_pipelines = bool(
                kwargs.pop("allow_legacy_item_pipelines", False)
            )
            self._v2_sink_concurrency = int(kwargs.pop("sink_concurrency", 1))
            self._v2_sink_timeout_seconds = float(
                kwargs.pop("sink_timeout_seconds", 30.0)
            )
            self._v2_allow_degraded_queue_capabilities = bool(
                kwargs.pop("allow_degraded_queue_capabilities", False)
            )
            self._v2_require_atomic_child_enqueue = kwargs.pop(
                "require_atomic_child_enqueue", None
            )
            self._v2_allow_in_memory_item_dedup = bool(
                kwargs.pop("allow_in_memory_item_dedup", False)
            )
            self._v2_item_dedup_backend = str(kwargs.pop("item_dedup_backend", "auto"))
            self._v2_item_dedup_ttl_seconds = kwargs.pop(
                "item_dedup_ttl_seconds", 86400.0 * 7
            )

            validate_v2_migration_args(
                spider_cls=self.__class__.__name__,
                delete_keys=delete_keys,
                related_redis_key=related_redis_key,
                related_batch_record=related_batch_record,
                batch_interval=batch_interval,
                allow_batch_interval=False,
                unknown_kwargs=kwargs,
            )

            if self._v2_task_source is None and self._task_table_type == "mysql" and not self._task_keys:
                raise ValueError("TaskSpider(task_table_type='mysql') requires task_keys or an explicit task_source")

            if not self._v2_strict_callbacks:
                import warnings

                warnings.warn(
                    f"{self.__class__.__name__}(strict_callbacks=False) is deprecated "
                    "(planned for removal in 1.0.0). Decorate callbacks with @strider.callback "
                    "or pass allowed_callbacks.",
                    DeprecationWarning,
                    stacklevel=2,
                )

            # D19: Legacy redis_key only migrates queue namespace; NEVER implicitly relax strict_run_id.
            if raw_strict_run_id is not None:
                self._v2_strict_run_id = bool(raw_strict_run_id)
                if not self._v2_strict_run_id:
                    log.warning(
                        "%s initialized with strict_run_id=False; cross-run task consumption "
                        "is enabled. Prefer sharing an explicit run_id across cooperating workers.",
                        self.__class__.__name__,
                    )
            else:
                self._v2_strict_run_id = True

            preview_cfg = build_runtime_config_from_spider(
                self,
                redis_key=self._v2_explicit_redis_key,
                queue_backend=self._v2_queue_backend,
                thread_count=self._v2_thread_count,
                keep_alive=self._v2_keep_alive,
                grace_period_seconds=self._v2_grace_period_seconds,
                lease_seconds=self._v2_lease_seconds,
                custom_setting=self._v2_custom_setting,
                parameters=self._v2_parameters,
                queue_governance=self._v2_queue_governance,
                worker_group_id=self._v2_worker_group_id,
                strict_run_id=self._v2_strict_run_id,
                result_conflict_policy=self._v2_result_conflict_policy,
                persist_task_result=self._v2_persist_task_result,
                fail_on_start_callback_error=self._v2_fail_on_start_callback_error,
                queue_partitions=self._v2_queue_partitions,
                queue_capacity_mode=self._v2_queue_capacity_mode,
                queue_child_affinity=self._v2_queue_child_affinity,
                enable_priority_fairness=self._v2_enable_priority_fairness,
                high_priority_threshold=self._v2_high_priority_threshold,
                high_priority_burst_limit=self._v2_high_priority_burst_limit,
                require_queue_encryption=self._v2_require_queue_encryption,
                require_idempotent_sinks=self._v2_require_idempotent_sinks,
                require_item_targets=self._v2_require_item_targets,
                allow_legacy_item_pipelines=self._v2_allow_legacy_item_pipelines,
                sink_concurrency=self._v2_sink_concurrency,
                sink_timeout_seconds=self._v2_sink_timeout_seconds,
                allow_non_durable_callbacks=self._v2_allow_non_durable_callbacks,
                allow_degraded_queue_capabilities=self._v2_allow_degraded_queue_capabilities,
                require_atomic_child_enqueue=self._v2_require_atomic_child_enqueue,
                allow_in_memory_item_dedup=self._v2_allow_in_memory_item_dedup,
                item_dedup_backend=self._v2_item_dedup_backend,
                item_dedup_ttl_seconds=self._v2_item_dedup_ttl_seconds,
            )
            self._v2_config = preview_cfg
            self._redis_key = preview_cfg.queue_id
            self._thread_count = preview_cfg.thread_count
            self._keep_alive = preview_cfg.keep_alive
            self._mysqldb = None
            return

        Scheduler.__init__(
            self,
            redis_key=redis_key,
            thread_count=thread_count,
            begin_callback=begin_callback,
            end_callback=end_callback,
            delete_keys=delete_keys,
            keep_alive=keep_alive,
            auto_start_requests=False,
            batch_interval=batch_interval,
            task_table=task_table,
            **kwargs,
        )

        self._redisdb = RedisDB()
        self._mysqldb = MysqlDB() if use_mysql else None

        self._task_table = task_table  # mysql中的任务表
        self._task_keys = task_keys  # 需要获取的任务字段
        self._task_table_type = task_table_type

        if self._task_table_type == "mysql" and not self._task_keys:
            raise Exception("需指定任务字段 使用task_keys")

        self._task_state = task_state  # mysql中任务表的state字段名
        self._min_task_count = min_task_count  # redis 中最少任务数
        self._check_task_interval = check_task_interval
        self._task_limit = task_limit  # mysql中一次取的任务数量
        self._related_task_tables = [
            setting.TAB_REQUESTS.format(redis_key=redis_key)
        ]  # 自己的task表也需要检查是否有任务
        if related_redis_key:
            self._related_task_tables.append(
                setting.TAB_REQUESTS.format(redis_key=related_redis_key)
            )

        self._related_batch_record = related_batch_record
        self._task_condition = task_condition
        self._task_condition_prefix_and = task_condition and " and {}".format(
            task_condition
        )
        self._task_condition_prefix_where = task_condition and " where {}".format(
            task_condition
        )
        self._task_order_by = task_order_by and " order by {}".format(task_order_by)

        self._is_more_parsers = True  # 多模版类爬虫

    def add_parser(self, parser, **kwargs):
        if getattr(self, "_use_runtime_v2", False):
            if inspect.isclass(parser):
                from strider.core.base_parser import TaskParser, _DEFERRED_MYSQLDB

                if issubclass(parser, TaskParser):
                    inst = parser(
                        self._task_table,
                        self._task_state,
                        _DEFERRED_MYSQLDB,
                        **kwargs,
                    )
                else:
                    inst = parser(**kwargs)
                    inst._task_table = self._task_table
                    inst._task_state = self._task_state
                    inst._mysqldb = None
            else:
                inst = parser
            self._parsers.append(inst)
            return

        parser = parser(
            self._task_table,
            self._task_state,
            self._mysqldb,
            **kwargs,
        )  # parser 实例化
        self._parsers.append(parser)

    def _ensure_task_runner(self):
        if self._task_runner is not None:
            return self._task_runner
        from strider.core.serialization import ParserRegistry
        from strider.core.task_runtime import (
            MysqlTaskSource,
            RedisTaskSource,
            TaskBatchRunner,
        )

        source = self._v2_task_source
        if source is None:
            if self._task_table_type == "mysql":
                source = MysqlTaskSource(
                    self._task_table,
                    self._task_keys,
                    task_state=self._task_state,
                    task_condition=self._task_condition,
                    task_order_by=self._task_order_by,
                    mysql_config=self._v2_config.mysql,
                    lease_seconds=self._v2_task_lease_seconds,
                    auto_migrate_schema=self._v2_auto_migrate_schema,
                    legacy_unleased_mode=self._v2_legacy_unleased_mode,
                )
            elif self._task_table_type == "redis":
                source = RedisTaskSource(
                    self._task_table,
                    redis_config=self._v2_config.redis,
                    lease_seconds=self._v2_task_lease_seconds,
                    retain_seed=self._v2_retain_seed,
                )
            else:
                raise ValueError(
                    f"Unsupported task_table_type={self._task_table_type!r}; "
                    "expected 'mysql', 'redis', or explicit task_source"
                )
            self._v2_owned_task_source = True
            self._v2_task_source = source

        from collections.abc import Mapping as _Mapping

        parsers = list(self._parsers) if self._parsers else [self]
        registry = ParserRegistry(strict=self._v2_strict_callbacks)
        for idx, p in enumerate(parsers):
            pname = getattr(p, "name", None) or p.__class__.__name__
            p_cbs = (
                self._v2_allowed_callbacks.get(pname)
                if isinstance(self._v2_allowed_callbacks, _Mapping)
                else (self._v2_allowed_callbacks if idx == 0 else None)
            )
            p_mws = (
                self._v2_allowed_midwares.get(pname)
                if isinstance(self._v2_allowed_midwares, _Mapping)
                else (self._v2_allowed_midwares if idx == 0 else None)
            )
            registry.register(p, allowed_callbacks=p_cbs, allowed_midwares=p_mws)

        self._task_runner = TaskBatchRunner(
            self._v2_config,
            parser_registry=registry,
            task_source=source,
            batch_coordinator=None,
            dispatch_store=self._v2_dispatch_store,
            min_task_count=self._min_task_count,
            task_limit=self._task_limit,
            check_task_interval=self._check_task_interval,
            max_dispatch_retries=self._v2_max_dispatch_retries,
            task_lease_seconds=self._v2_task_lease_seconds,
            task_renew_interval_seconds=self._v2_task_renew_interval_seconds,
            task_reap_interval_seconds=self._v2_task_reap_interval_seconds,
            allow_non_durable_callbacks=self._v2_allow_non_durable_callbacks,
            allow_unguarded_task_state_update=self._v2_allow_unguarded_task_state_update,
            queue=self._v2_queue,
            pipelines=self._v2_pipelines,
            pipeline_factory=self._v2_pipeline_factory,
            pipeline_routes=self._v2_pipeline_routes,
            downloader_factory=self._v2_downloader_factory,
            render_downloader_factory=self._v2_render_downloader_factory,
            receipt_store=self._v2_receipt_store,
            item_dedup=self._v2_item_dedup,
            run_id=self._v2_run_id,
            field_encryptor=self._v2_field_encryptor,
            hook_event_sink=self._v2_hook_event_sink,
            event_outbox=self._v2_event_outbox,
            event_handlers=self._v2_event_handlers,
            event_handler_registry=self._v2_event_handler_registry,
            clock=self._v2_clock,
        )
        return self._task_runner

    def stop_spider(self):
        if getattr(self, "_use_runtime_v2", False):
            self._v2_stop_requested = True
            if self._task_runner is not None:
                self._task_runner.stop(graceful=True)
            return
        super(TaskSpider, self).stop_spider()

    def stop(self):
        self.stop_spider()

    @property
    def result(self):
        if getattr(self, "_use_runtime_v2", False):
            if self._task_runner is not None and self._task_runner.result is not None:
                return self._task_runner.result
            return getattr(self, "_v2_last_result", None)
        return None

    @property
    def executor(self):
        if getattr(self, "_use_runtime_v2", False) and self._task_runner is not None:
            return self._task_runner.executor
        return None

    def start_monitor_task(self):
        """
        @summary: 监控任务状态
        ---------
        ---------
        @result:
        """
        if getattr(self, "_use_runtime_v2", False):
            from strider.core.exceptions import MigrationError

            raise MigrationError(
                "TaskSpider.start_monitor_task() is replaced under Runtime V2: "
                "call spider.run() directly (TaskBatchRunner unifies task claiming and execution), "
                "or pass use_runtime_v2=False for the legacy two-process monitor/worker split."
            )

        if not self._parsers:  # 不是多模版模式， 将自己注入到parsers，自己为模版
            self._is_more_parsers = False
            self._parsers.append(self)

        elif len(self._parsers) <= 1:
            self._is_more_parsers = False

        # 添加任务
        for parser in self._parsers:
            parser.add_task()

        while True:
            try:
                # 检查redis中是否有任务 任务小于_min_task_count 则从mysql中取
                tab_requests = setting.TAB_REQUESTS.format(redis_key=self._redis_key)
                todo_task_count = self._redisdb.zget_count(tab_requests)

                tasks = []
                if todo_task_count < self._min_task_count:
                    tasks = self.get_task(todo_task_count)
                    if not tasks:
                        if not todo_task_count:
                            if self._keep_alive:
                                log.info("任务均已做完，爬虫常驻, 等待新任务")
                                time.sleep(self._check_task_interval)
                                continue
                            elif self.have_alive_spider():
                                log.info("任务均已做完，但还有爬虫在运行，等待爬虫结束")
                                time.sleep(self._check_task_interval)
                                continue
                            elif not self.related_spider_is_done():
                                continue
                            else:
                                log.info("任务均已做完，爬虫结束")
                                break

                else:
                    log.info("redis 中尚有%s条积压任务，暂时不派发新任务" % todo_task_count)

                if not tasks:
                    if todo_task_count >= self._min_task_count:
                        # log.info('任务正在进行 redis中剩余任务 %s' % todo_task_count)
                        pass
                    else:
                        log.info("无待做种子 redis中剩余任务 %s" % todo_task_count)
                else:
                    # make start requests
                    self.distribute_task(tasks)
                    log.info(f"添加任务到redis成功 共{len(tasks)}条")

            except Exception as e:
                log.exception(e)

            time.sleep(self._check_task_interval)

    def get_task(self, todo_task_count) -> List[Union[Tuple, Dict]]:
        """
        获取任务
        Args:
            todo_task_count: redis里剩余的任务数

        Returns:

        """
        tasks = []
        if self._task_table_type == "mysql":
            # 从mysql中取任务
            log.info("redis 中剩余任务%s 数量过小 从mysql中取任务追加" % todo_task_count)
            tasks = self.get_todo_task_from_mysql()
            if not tasks:  # 状态为0的任务已经做完，需要检查状态为2的任务是否丢失
                # redis 中无待做任务，此时mysql中状态为2的任务为丢失任务。需重新做
                if todo_task_count == 0:
                    log.info("无待做任务，尝试取丢失的任务")
                    tasks = self.get_doing_task_from_mysql()
        elif self._task_table_type == "redis":
            log.info("redis 中剩余任务%s 数量过小 从redis种子任务表中取任务追加" % todo_task_count)
            tasks = self.get_task_from_redis()
        else:
            raise Exception(
                f"task_table_type expect mysql or redis，bug got {self._task_table_type}"
            )

        return tasks

    def distribute_task(self, tasks):
        """
        @summary: 分发任务
        ---------
        @param tasks:
        ---------
        @result:
        """
        if self._is_more_parsers:  # 为多模版类爬虫，需要下发指定的parser
            for task in tasks:
                for parser in self._parsers:  # 寻找task对应的parser
                    if parser.name in task:
                        if isinstance(task, dict):
                            task = PerfectDict(_dict=task)
                        else:
                            task = PerfectDict(
                                _dict=dict(zip(self._task_keys, task)),
                                _values=list(task),
                            )
                        requests = parser.start_requests(task)
                        if requests and not isinstance(requests, Iterable):
                            raise Exception(
                                "%s.%s返回值必须可迭代" % (parser.name, "start_requests")
                            )

                        result_type = 1
                        for request in requests or []:
                            if isinstance(request, Request):
                                request.parser_name = request.parser_name or parser.name
                                self._request_buffer.put_request(request)
                                result_type = 1

                            elif isinstance(request, Item):
                                self._item_buffer.put_item(request)
                                result_type = 2

                                if (
                                    self._item_buffer.get_items_count()
                                    >= setting.ITEM_MAX_CACHED_COUNT
                                ):
                                    self._item_buffer.flush()

                            elif callable(request):  # callbale的request可能是更新数据库操作的函数
                                if result_type == 1:
                                    self._request_buffer.put_request(request)
                                else:
                                    self._item_buffer.put_item(request)

                                    if (
                                        self._item_buffer.get_items_count()
                                        >= setting.ITEM_MAX_CACHED_COUNT
                                    ):
                                        self._item_buffer.flush()

                            else:
                                raise TypeError(
                                    "start_requests yield result type error, expect Request、Item、callback func, bug get type: {}".format(
                                        type(requests)
                                    )
                                )

                        break

        else:  # task没对应的parser 则将task下发到所有的parser
            for task in tasks:
                for parser in self._parsers:
                    if isinstance(task, dict):
                        task = PerfectDict(_dict=task)
                    else:
                        task = PerfectDict(
                            _dict=dict(zip(self._task_keys, task)), _values=list(task)
                        )
                    requests = parser.start_requests(task)
                    if requests and not isinstance(requests, Iterable):
                        raise Exception(
                            "%s.%s返回值必须可迭代" % (parser.name, "start_requests")
                        )

                    result_type = 1
                    for request in requests or []:
                        if isinstance(request, Request):
                            request.parser_name = request.parser_name or parser.name
                            self._request_buffer.put_request(request)
                            result_type = 1

                        elif isinstance(request, Item):
                            self._item_buffer.put_item(request)
                            result_type = 2

                            if (
                                self._item_buffer.get_items_count()
                                >= setting.ITEM_MAX_CACHED_COUNT
                            ):
                                self._item_buffer.flush()

                        elif callable(request):  # callbale的request可能是更新数据库操作的函数
                            if result_type == 1:
                                self._request_buffer.put_request(request)
                            else:
                                self._item_buffer.put_item(request)

                                if (
                                    self._item_buffer.get_items_count()
                                    >= setting.ITEM_MAX_CACHED_COUNT
                                ):
                                    self._item_buffer.flush()

        self._request_buffer.flush()
        self._item_buffer.flush()

    def get_task_from_redis(self):
        tasks = self._redisdb.zget(self._task_table, count=self._task_limit)
        tasks = [safe_loads(task) for task in tasks]
        return tasks

    def get_todo_task_from_mysql(self):
        """
        @summary: 取待做的任务
        ---------
        ---------
        @result:
        """
        # TODO 分批取数据 每批最大取 1000000个，防止内存占用过大
        # 查询任务
        task_keys = ", ".join([f"`{key}`" for key in self._task_keys])
        sql = "select %s from %s where %s = 0%s%s limit %s" % (
            task_keys,
            self._task_table,
            self._task_state,
            self._task_condition_prefix_and,
            self._task_order_by,
            self._task_limit,
        )
        tasks = self._mysqldb.find(sql)

        if tasks:
            # 更新任务状态
            for i in range(0, len(tasks), 10000):  # 10000 一批量更新
                task_ids = str(
                    tuple([task[0] for task in tasks[i : i + 10000]])
                ).replace(",)", ")")
                sql = "update %s set %s = 2 where id in %s" % (
                    self._task_table,
                    self._task_state,
                    task_ids,
                )
                self._mysqldb.update(sql)

        return tasks

    def get_doing_task_from_mysql(self):
        """
        @summary: 取正在做的任务
        ---------
        ---------
        @result:
        """

        # 查询任务
        task_keys = ", ".join([f"`{key}`" for key in self._task_keys])
        sql = "select %s from %s where %s = 2%s%s limit %s" % (
            task_keys,
            self._task_table,
            self._task_state,
            self._task_condition_prefix_and,
            self._task_order_by,
            self._task_limit,
        )
        tasks = self._mysqldb.find(sql)

        return tasks

    def get_lose_task_count(self):
        sql = "select count(1) from %s where %s = 2%s" % (
            self._task_table,
            self._task_state,
            self._task_condition_prefix_and,
        )
        doing_count = self._mysqldb.find(sql)[0][0]
        return doing_count

    def reset_lose_task_from_mysql(self):
        """
        @summary: 重置丢失任务为待做
        ---------
        ---------
        @result:
        """

        sql = "update {table} set {state} = 0 where {state} = 2{task_condition}".format(
            table=self._task_table,
            state=self._task_state,
            task_condition=self._task_condition_prefix_and,
        )
        return self._mysqldb.update(sql)

    def related_spider_is_done(self):
        """
        相关连的爬虫是否跑完
        @return: True / False / None 表示无相关的爬虫 可由自身的total_count 和 done_count 来判断
        """

        for related_redis_task_table in self._related_task_tables:
            if self._redisdb.exists_key(related_redis_task_table):
                log.info(f"依赖的爬虫还未结束，任务表为：{related_redis_task_table}")
                return False

        if self._related_batch_record:
            sql = "select is_done from {} order by id desc limit 1".format(
                self._related_batch_record
            )
            is_done = self._mysqldb.find(sql)
            is_done = is_done[0][0] if is_done else None

            if is_done is None:
                log.warning("相关联的批次表不存在或无批次信息")
                return True

            if not is_done:
                log.info(f"依赖的爬虫还未结束，批次表为：{self._related_batch_record}")
                return False

        return True

    # -------- 批次结束逻辑 ------------

    def task_is_done(self):
        """
        @summary: 检查种子表是否做完
        ---------
        ---------
        @result: True / False （做完 / 未做完）
        """
        is_done = False
        if self._task_table_type == "mysql":
            sql = "select 1 from %s where (%s = 0 or %s=2)%s limit 1" % (
                self._task_table,
                self._task_state,
                self._task_state,
                self._task_condition_prefix_and,
            )
            count = self._mysqldb.find(sql)  # [(1,)]  / []
        elif self._task_table_type == "redis":
            count = self._redisdb.zget_count(self._task_table)
        else:
            raise Exception(
                f"task_table_type expect mysql or redis，bug got {self._task_table_type}"
            )

        if not count:
            log.info("种子表中任务均已完成")
            is_done = True

        return is_done

    def run(self):
        """
        @summary: 重写run方法 检查mysql中的任务是否做完， 做完停止
        ---------
        ---------
        @result:
        """
        if getattr(self, "_use_runtime_v2", False):
            if getattr(self, "_v2_stop_requested", False):
                from strider.core.runtime import RunResult

                self._v2_last_result = RunResult(
                    execution_status="stopped",
                    delivery_status="incomplete",
                )
                return
            runner = self._ensure_task_runner()
            started_blocking = False
            try:
                if callable(self._begin_callback):
                    self._begin_callback()
                started_blocking = True
                runner.run_blocking()
            except BaseException as exc:
                if not started_blocking:
                    with runner.executor._state_lock:
                        if isinstance(exc, Exception):
                            runner.executor.error = exc
                            runner.executor._execution_status = "failed"
                        else:
                            runner.executor._stop_requested = True
                            runner.executor._execution_status = "stopped"
                raise
            finally:
                try:
                    if not started_blocking:
                        try:
                            runner.executor._finalize_run_resources()
                        finally:
                            runner._close_owned_dispatch_store()
                    if runner.result is not None:
                        self._v2_last_result = runner.result
                    if callable(self._end_callback):
                        self._end_callback()
                finally:
                    if self._v2_owned_task_source and self._v2_task_source is not None:
                        self._v2_task_source.close()
            return

        try:
            if not self.is_reach_next_spider_time():
                return

            if not self._parsers:  # 不是add_parser 模式
                self._parsers.append(self)

            self._start()

            while True:
                try:
                    if self._stop_spider or (
                        self.all_thread_is_done()
                        and self.task_is_done()
                        and self.related_spider_is_done()
                    ):  # redis全部的任务已经做完 并且mysql中的任务已经做完（检查各个线程all_thread_is_done，防止任务没做完，就更新任务状态，导致程序结束的情况）
                        if not self._is_notify_end:
                            self.spider_end()
                            self._is_notify_end = True

                        if self._stop_spider or not self._keep_alive:
                            self._stop_all_thread()
                            break
                        else:
                            log.info("常驻爬虫，等待新任务")
                    else:
                        self._is_notify_end = False

                    self.check_task_status()

                except Exception as e:
                    log.exception(e)

                self._stop_event.wait(10)  # 10秒钟检查一次爬虫状态

        except Exception as e:
            msg = "《%s》主线程异常 爬虫结束 exception: %s" % (self.name, e)
            log.error(msg)
            self.send_msg(
                msg, level="error", message_prefix="《%s》爬虫异常结束" % (self.name)
            )

            raise SpiderRuntimeError(msg, exit_code=137) from e
        finally:
            self._stop_all_thread()
            Request.render_downloader and Request.render_downloader.close_all()
            metrics.close()

    @classmethod
    def to_DebugTaskSpider(cls, *args, **kwargs):
        # DebugBatchSpider 继承 cls
        DebugTaskSpider.__bases__ = (cls,)
        DebugTaskSpider.__name__ = cls.__name__
        return DebugTaskSpider(*args, **kwargs)


class DebugTaskSpider(TaskSpider):
    """
    Debug批次爬虫
    """

    __debug_custom_setting__ = dict(
        COLLECTOR_TASK_COUNT=1,
        # SPIDER
        SPIDER_THREAD_COUNT=1,
        SPIDER_SLEEP_TIME=0,
        SPIDER_MAX_RETRY_TIMES=10,
        REQUEST_LOST_TIMEOUT=600,  # 10分钟
        PROXY_ENABLE=False,
        RETRY_FAILED_REQUESTS=False,
        # 保存失败的request
        SAVE_FAILED_REQUEST=False,
        # 过滤
        ITEM_FILTER_ENABLE=False,
        REQUEST_FILTER_ENABLE=False,
        OSS_UPLOAD_TABLES=(),
        DELETE_KEYS=True,
    )

    def __init__(
        self,
        task_id=None,
        task=None,
        save_to_db=False,
        update_task=False,
        *args,
        **kwargs,
    ):
        """
        @param task_id:  任务id
        @param task:  任务  task 与 task_id 二者选一即可。如 task = {"url":""}
        @param save_to_db: 数据是否入库 默认否
        @param update_task: 是否更新任务 默认否
        @param args:
        @param kwargs:
        """
        warnings.warn(
            "您正处于debug模式下，该模式下不会更新任务状态及数据入库，仅用于调试。正式发布前请更改为正常模式", category=Warning
        )

        if not task and not task_id:
            raise Exception("task_id 与 task 不能同时为空")

        kwargs["redis_key"] = kwargs["redis_key"] + "_debug"
        debug_settings = dict(self.__class__.__debug_custom_setting__)
        if not save_to_db:
            debug_settings["ITEM_PIPELINES"] = [CONSOLE_PIPELINE_PATH]
        merged_custom = {}
        for base in reversed(self.__class__.__mro__):
            if base is DebugTaskSpider:
                continue
            base_cs = base.__dict__.get("__custom_setting__")
            if isinstance(base_cs, dict):
                merged_custom.update(base_cs)
        merged_custom.update(debug_settings)
        self.__class__.__custom_setting__ = merged_custom

        kwargs.setdefault("use_runtime_v2", False)
        super(DebugTaskSpider, self).__init__(*args, **kwargs)

        self._task_id = task_id
        self._task = task
        self._update_task = update_task

    def start_monitor_task(self):
        """
        @summary: 监控任务状态
        ---------
        ---------
        @result:
        """
        if not self._parsers:  # 不是多模版模式， 将自己注入到parsers，自己为模版
            self._is_more_parsers = False
            self._parsers.append(self)

        elif len(self._parsers) <= 1:
            self._is_more_parsers = False

        if self._task:
            self.distribute_task([self._task])
        else:
            tasks = self.get_todo_task_from_mysql()
            if not tasks:
                raise Exception("未获取到任务 请检查 task_id: {} 是否存在".format(self._task_id))
            self.distribute_task(tasks)

        log.debug("下发任务完毕")

    def get_todo_task_from_mysql(self):
        """
        @summary: 取待做的任务
        ---------
        ---------
        @result:
        """

        # 查询任务
        task_keys = ", ".join([f"`{key}`" for key in self._task_keys])
        sql = "select %s from %s where id=%s" % (
            task_keys,
            self._task_table,
            self._task_id,
        )
        tasks = self._mysqldb.find(sql)

        return tasks

    def save_cached(self, request, response, table):
        pass

    def update_task_state(self, task_id, state=1, *args, **kwargs):
        """
        @summary: 更新任务表中任务状态，做完每个任务时代码逻辑中要主动调用。可能会重写
        调用方法为 yield lambda : self.update_task_state(task_id, state)
        ---------
        @param task_id:
        @param state:
        ---------
        @result:
        """
        if self._update_task:
            kwargs["id"] = task_id
            kwargs[self._task_state] = state

            sql = tools.make_update_sql(
                self._task_table,
                kwargs,
                condition="id = {task_id}".format(task_id=task_id),
            )

            if self._mysqldb.update(sql):
                log.debug("置任务%s状态成功" % task_id)
            else:
                log.error("置任务%s状态失败  sql=%s" % (task_id, sql))

    def update_task_batch(self, task_id, state=1, *args, **kwargs):
        """
        批量更新任务 多处调用，更新的字段必须一致
        注意：需要 写成 yield update_task_batch(...) 否则不会更新
        @param task_id:
        @param state:
        @param kwargs:
        @return:
        """
        if self._update_task:
            kwargs["id"] = task_id
            kwargs[self._task_state] = state

            update_item = UpdateItem(**kwargs)
            update_item.table_name = self._task_table
            update_item.name_underline = self._task_table + "_item"

            return update_item

    def run(self):
        self.start_monitor_task()

        if not self._parsers:  # 不是add_parser 模式
            self._parsers.append(self)

        self._start()

        while True:
            try:
                if self.all_thread_is_done():
                    self._stop_all_thread()
                    break

            except Exception as e:
                log.exception(e)

            tools.delay_time(1)  # 1秒钟检查一次爬虫状态

        self.delete_tables([self._redis_key + "*"])
