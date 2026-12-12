# -*- coding: utf-8 -*-
"""
Created on 2020/4/22 12:05 AM
---------
@summary: 基于内存队列的爬虫，不支持分布式
---------
@author: Boris
@email: boris_liu@foxmail.com
"""

import threading

import strider.setting as setting
import strider.utils.tools as tools
from strider.buffer.item_buffer import ItemBuffer
from strider.buffer.request_buffer import AirSpiderRequestBuffer
from strider.core.base_parser import BaseParser
from strider.core.parser_control import AirSpiderParserControl
from strider.db.memorydb import MemoryDB
from strider.network.request import Request
from strider.utils import metrics
from strider.utils.log import log
from strider.utils.tail_thread import TailThread


class AirSpider(BaseParser, TailThread):
    __custom_setting__ = {}

    def __init__(
        self,
        thread_count=None,
        *,
        use_runtime_v2=True,
        queue=None,
        pipelines=None,
        pipeline_factory=None,
        pipeline_routes=None,
        downloader_factory=None,
        render_downloader_factory=None,
        receipt_store=None,
        item_dedup=None,
        queue_governance=None,
        parameters=None,
        strict_callbacks=True,
        allowed_callbacks=None,
        allowed_midwares=None,
        run_id=None,
        worker_group_id=None,
        strict_run_id=True,
        result_conflict_policy="dead_letter",
        persist_task_result=True,
        fail_on_start_callback_error=True,
        grace_period_seconds=10.0,
        lease_seconds=None,
        custom_setting=None,
        queue_partitions=1,
        queue_capacity_mode="strict_global",
        queue_child_affinity="hash",
        enable_priority_fairness=False,
        high_priority_threshold=100,
        high_priority_burst_limit=4,
        field_encryptor=None,
        require_queue_encryption=False,
        hook_event_sink=None,
        event_outbox=None,
        event_handlers=None,
        event_handler_registry=None,
        require_idempotent_sinks=False,
        require_item_targets=False,
        allow_legacy_item_pipelines=False,
        sink_concurrency=1,
        sink_timeout_seconds=30.0,
        allow_non_durable_callbacks=False,
        allow_degraded_queue_capabilities=False,
        require_atomic_child_enqueue=None,
        allow_in_memory_item_dedup=False,
        item_dedup_backend="auto",
        item_dedup_ttl_seconds=86400.0 * 7,
        **kwargs,
    ):
        """
        基于内存队列的爬虫，不支持分布式
        :param thread_count: 线程数
        :param use_runtime_v2: 是否直接运行在统一的 RuntimeExecutor + Queue V2 内核上（默认 True，不污染全局 setting）
        """
        super(AirSpider, self).__init__()
        self._use_runtime_v2 = bool(use_runtime_v2)
        self._runtime_adapter = None
        self._stop_event = threading.Event()

        if self._use_runtime_v2:
            from strider.core.legacy_adapter import (
                LegacySpiderAdapter,
                validate_v2_migration_args,
            )

            validate_v2_migration_args(
                spider_cls=self.__class__.__name__,
                unknown_kwargs=kwargs,
            )

            self._runtime_adapter = LegacySpiderAdapter(
                self,
                queue_backend="memory",
                thread_count=thread_count,
                keep_alive=False,
                grace_period_seconds=grace_period_seconds,
                lease_seconds=lease_seconds,
                custom_setting=custom_setting,
                parameters=parameters,
                queue=queue,
                pipelines=pipelines,
                pipeline_factory=pipeline_factory,
                pipeline_routes=pipeline_routes,
                downloader_factory=downloader_factory,
                render_downloader_factory=render_downloader_factory,
                receipt_store=receipt_store,
                item_dedup=item_dedup,
                strict_callbacks=strict_callbacks,
                allowed_callbacks=allowed_callbacks,
                allowed_midwares=allowed_midwares,
                queue_governance=queue_governance,
                run_id=run_id,
                worker_group_id=worker_group_id,
                strict_run_id=strict_run_id,
                result_conflict_policy=result_conflict_policy,
                persist_task_result=persist_task_result,
                fail_on_start_callback_error=fail_on_start_callback_error,
                queue_partitions=queue_partitions,
                queue_capacity_mode=queue_capacity_mode,
                queue_child_affinity=queue_child_affinity,
                enable_priority_fairness=enable_priority_fairness,
                high_priority_threshold=high_priority_threshold,
                high_priority_burst_limit=high_priority_burst_limit,
                field_encryptor=field_encryptor,
                require_queue_encryption=require_queue_encryption,
                hook_event_sink=hook_event_sink,
                event_outbox=event_outbox,
                event_handlers=event_handlers,
                event_handler_registry=event_handler_registry,
                require_idempotent_sinks=require_idempotent_sinks,
                require_item_targets=require_item_targets,
                allow_legacy_item_pipelines=allow_legacy_item_pipelines,
                sink_concurrency=sink_concurrency,
                sink_timeout_seconds=sink_timeout_seconds,
                allow_non_durable_callbacks=allow_non_durable_callbacks,
                allow_degraded_queue_capabilities=allow_degraded_queue_capabilities,
                require_atomic_child_enqueue=require_atomic_child_enqueue,
                allow_in_memory_item_dedup=allow_in_memory_item_dedup,
                item_dedup_backend=item_dedup_backend,
                item_dedup_ttl_seconds=item_dedup_ttl_seconds,
            )
            self._thread_count = self._runtime_adapter.config.thread_count
            self._parser_controls = []
            self._owned_threads = []
            return

        for key, value in self.__class__.__custom_setting__.items():
            setattr(setting, key, value)

        if thread_count:
            setattr(setting, "SPIDER_THREAD_COUNT", thread_count)
        self._thread_count = setting.SPIDER_THREAD_COUNT

        self._memory_db = MemoryDB()
        self._parser_controls = []
        self._owned_threads = []
        self._item_buffer = ItemBuffer(redis_key=self.name, is_air_spider=True)
        self._request_buffer = AirSpiderRequestBuffer(
            db=self._memory_db, dedup_name=self.name
        )

        metrics.init(**setting.METRICS_OTHER_ARGS)

    @property
    def _stop_spider(self):
        return self._stop_event.is_set()

    @_stop_spider.setter
    def _stop_spider(self, value):
        if value:
            self._stop_event.set()
        else:
            self._stop_event.clear()

    def distribute_task(self):
        for request in self.start_requests():
            if not isinstance(request, Request):
                raise ValueError("仅支持 yield Request")

            request.parser_name = request.parser_name or self.name
            self._request_buffer.put_request(request, ignore_max_size=False)

    def all_thread_is_done(self):
        for i in range(3):  # 降低偶然性, 因为各个环节不是并发的，很有可能当时状态为假，但检测下一条时该状态为真。一次检测很有可能遇到这种偶然性
            # 检测 parser_control 状态
            for parser_control in self._parser_controls:
                if not parser_control.is_not_task():
                    return False

            # 检测 任务队列 状态
            if not self._memory_db.empty():
                return False

            # 检测 item_buffer 状态
            if (
                self._item_buffer.get_items_count() > 0
                or self._item_buffer.is_adding_to_db()
            ):
                return False

            tools.delay_time(1)

        return True

    def run(self):
        if getattr(self, "_use_runtime_v2", False) and self._runtime_adapter is not None:
            self._runtime_adapter.run_blocking(seed=True)
            return

        self.start_callback()

        for i in range(self._thread_count):
            parser_control = AirSpiderParserControl(
                memory_db=self._memory_db,
                request_buffer=self._request_buffer,
                item_buffer=self._item_buffer,
            )
            parser_control.add_parser(self)
            parser_control.start()
            self._parser_controls.append(parser_control)

        self._item_buffer.start()
        self._owned_threads = [*self._parser_controls, self._item_buffer]

        try:
            self.distribute_task()

            while True:
                try:
                    if self._stop_spider or self.all_thread_is_done():
                        if self._stop_spider:
                            log.info("爬虫被终止")
                        else:
                            log.info("无任务，爬虫结束")
                        break

                except Exception as e:
                    log.exception(e)

                self._stop_event.wait(1)  # 1秒钟检查一次爬虫状态
        finally:
            self._stop_owned_threads()
            # 关闭webdirver
            Request.render_downloader and Request.render_downloader.close_all()
            self.end_callback()
            # 关闭打点
            metrics.close()

    def _stop_owned_threads(self, join_timeout: float = 5.0):
        current = threading.current_thread()
        # 先停止 parser_controls 并等待退出，再停止 item_buffer 刷出剩余 item
        for parser_control in self._parser_controls:
            parser_control.stop()
        for parser_control in self._parser_controls:
            if (
                parser_control is not current
                and parser_control._started.is_set()
            ):
                parser_control.join(timeout=join_timeout)

        self._item_buffer.stop()
        if (
            self._item_buffer is not current
            and self._item_buffer._started.is_set()
        ):
            self._item_buffer.join(timeout=join_timeout)

    def join(self, timeout=None):
        """
        重写线程的join
        """
        if not self._started.is_set():
            return

        super().join(timeout=timeout)

    def stop_spider(self):
        self._stop_event.set()
        if getattr(self, "_use_runtime_v2", False) and self._runtime_adapter is not None:
            self._runtime_adapter.stop(graceful=True)

    def stop(self):
        self.stop_spider()

    @property
    def result(self):
        if getattr(self, "_use_runtime_v2", False) and self._runtime_adapter is not None:
            return self._runtime_adapter.result
        return None

    @property
    def executor(self):
        if getattr(self, "_use_runtime_v2", False) and self._runtime_adapter is not None:
            return self._runtime_adapter.executor
        return None

    @classmethod
    def as_runtime_adapter(cls, **kwargs):
        from strider.core.legacy_adapter import LegacySpiderAdapter

        return LegacySpiderAdapter(cls, queue_backend="memory", **kwargs)
