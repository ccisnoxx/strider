# -*- coding: utf-8 -*-
"""
Created on 2020/4/22 12:05 AM
---------
@summary:
---------
@author: Boris
@email: boris_liu@foxmail.com
"""

import time
import warnings
from collections.abc import Iterable

import feapder.setting as setting
import feapder.utils.tools as tools
from feapder.core.base_parser import BaseParser
from feapder.core.scheduler import Scheduler
from feapder.db.redisdb import RedisDB
from feapder.network.item import Item
from feapder.network.request import Request
from feapder.utils import metrics
from feapder.utils.log import log

CONSOLE_PIPELINE_PATH = "feapder.pipelines.console_pipeline.ConsolePipeline"


class Spider(
    BaseParser, Scheduler
):  # threading 中有name函数， 必须先继承BaseParser 否则其内部的name会被Schedule的基类threading.Thread的name覆盖
    """
    @summary: 为了简化搭建爬虫
    ---------
    """

    def __init__(
        self,
        redis_key=None,
        min_task_count=1,
        check_task_interval=5,
        thread_count=None,
        begin_callback=None,
        end_callback=None,
        delete_keys=(),
        keep_alive=None,
        auto_start_requests=None,
        batch_interval=0,
        wait_lock=True,
        use_runtime_v2=False,
        **kwargs
    ):
        """
        @summary: 爬虫
        ---------
        @param redis_key: 任务等数据存放在redis中的key前缀
        @param min_task_count: 任务队列中最少任务数, 少于这个数量才会添加任务，默认1。start_monitor_task 模式下生效
        @param check_task_interval: 检查是否还有任务的时间间隔；默认5秒
        @param thread_count: 线程数，默认为配置文件中的线程数
        @param begin_callback: 爬虫开始回调函数
        @param end_callback: 爬虫结束回调函数
        @param delete_keys: 爬虫启动时删除的key，类型: 元组/bool/string。 支持正则; 常用于清空任务队列，否则重启时会断点续爬
        @param keep_alive: 爬虫是否常驻
        @param auto_start_requests: 爬虫是否自动添加任务
        @param batch_interval: 抓取时间间隔 默认为0 天为单位 多次启动时，只有当前时间与第一次抓取结束的时间间隔大于指定的时间间隔时，爬虫才启动
        @param wait_lock: 下发任务时否等待锁，若不等待锁，可能会存在多进程同时在下发一样的任务，因此分布式环境下请将该值设置True
        @param use_runtime_v2: 是否直接通过统一 RuntimeExecutor + Queue V2 内核运行（不污染全局 setting）
        ---------
        @result:
        """
        self._use_runtime_v2 = bool(use_runtime_v2)
        self._runtime_adapter = None

        if self._use_runtime_v2:
            from feapder.core.legacy_adapter import (
                _merged_setting_dict,
                build_runtime_config_from_spider,
            )
            from feapder.utils.tail_thread import TailThread

            TailThread.__init__(self)
            self._parsers = []
            self._min_task_count = min_task_count
            self._check_task_interval = check_task_interval
            self._is_distributed_task = False
            self._is_show_not_task = False
            self._v2_stop_requested = False

            if "auto_stop_when_spider_done" in kwargs:
                resolved_keep_alive = not bool(kwargs.pop("auto_stop_when_spider_done"))
            else:
                resolved_keep_alive = keep_alive

            self._v2_explicit_redis_key = redis_key
            self._v2_queue_backend = kwargs.pop("queue_backend", "redis")
            self._v2_thread_count = thread_count
            self._v2_keep_alive = resolved_keep_alive
            self._v2_queue = kwargs.pop("queue", None)
            self._v2_pipelines = kwargs.pop("pipelines", None)
            self._v2_pipeline_factory = kwargs.pop("pipeline_factory", None)
            self._v2_downloader_factory = kwargs.pop("downloader_factory", None)
            self._v2_render_downloader_factory = kwargs.pop(
                "render_downloader_factory", None
            )
            self._v2_receipt_store = kwargs.pop("receipt_store", None)
            self._v2_item_dedup = kwargs.pop("item_dedup", None)
            self._v2_queue_governance = kwargs.pop("queue_governance", None)
            self._v2_custom_setting = kwargs.pop("custom_setting", None)
            self._v2_parameters = kwargs.pop("parameters", None)
            self._v2_strict_callbacks = bool(kwargs.pop("strict_callbacks", False))
            self._v2_run_id = kwargs.pop("run_id", None)

            merged_v2 = _merged_setting_dict(self, custom_setting=self._v2_custom_setting)
            preview_cfg = build_runtime_config_from_spider(
                self,
                redis_key=self._v2_explicit_redis_key,
                queue_backend=self._v2_queue_backend,
                thread_count=self._v2_thread_count,
                keep_alive=self._v2_keep_alive,
                custom_setting=self._v2_custom_setting,
                parameters=self._v2_parameters,
                queue_governance=self._v2_queue_governance,
            )
            self._redis_key = preview_cfg.queue_id
            self._thread_count = preview_cfg.thread_count
            self._keep_alive = preview_cfg.keep_alive
            self._auto_start_requests = (
                bool(auto_start_requests)
                if auto_start_requests is not None
                else bool(merged_v2["SPIDER_AUTO_START_REQUESTS"])
            )
            self._begin_callback = begin_callback
            self._end_callback = end_callback
            return

        super(Spider, self).__init__(
            redis_key=redis_key,
            thread_count=thread_count,
            begin_callback=begin_callback,
            end_callback=end_callback,
            delete_keys=delete_keys,
            keep_alive=keep_alive,
            auto_start_requests=auto_start_requests,
            batch_interval=batch_interval,
            wait_lock=wait_lock,
            **kwargs
        )

        self._min_task_count = min_task_count
        self._check_task_interval = check_task_interval

        self._is_distributed_task = False
        self._is_show_not_task = False

    def start_monitor_task(self, *args, **kws):
        if not self.is_reach_next_spider_time():
            return

        self._auto_start_requests = False
        redisdb = RedisDB()

        if not self._parsers:  # 不是add_parser 模式
            self._parsers.append(self)

        while True:
            try:
                # 检查redis中是否有任务
                tab_requests = setting.TAB_REQUESTS.format(redis_key=self._redis_key)
                todo_task_count = redisdb.zget_count(tab_requests)

                if todo_task_count < self._min_task_count:  # 添加任务
                    # make start requests
                    self.distribute_task(*args, **kws)

                else:
                    log.info("redis 中尚有%s条积压任务，暂时不派发新任务" % todo_task_count)

            except Exception as e:
                log.exception(e)

            if not self._keep_alive:
                break

            time.sleep(self._check_task_interval)

    def distribute_task(self, *args, **kws):
        """
        @summary: 分发任务 并将返回的request入库
        ---------
        @param tasks:
        ---------
        @result:
        """
        self._is_distributed_task = False

        for parser in self._parsers:
            requests = parser.start_requests(*args, **kws)
            if requests and not isinstance(requests, Iterable):
                raise Exception("%s.%s返回值必须可迭代" % (parser.name, "start_requests"))

            result_type = 1
            for request in requests or []:
                if isinstance(request, Request):
                    request.parser_name = request.parser_name or parser.name
                    self._request_buffer.put_request(request)

                    self._is_distributed_task = True
                    result_type = 1

                elif isinstance(request, Item):
                    self._item_buffer.put_item(request)
                    result_type = 2

                elif callable(request):  # callbale的request可能是更新数据库操作的函数
                    if result_type == 1:
                        self._request_buffer.put_request(request)
                    else:
                        self._item_buffer.put_item(request)
                else:
                    raise TypeError(
                        "start_requests yield result type error, expect Request、Item、callback func, bug get type: {}".format(
                            type(request)
                        )
                    )

            self._request_buffer.flush()
            self._item_buffer.flush()

        if self._is_distributed_task:  # 有任务时才提示启动爬虫
            # begin
            self.spider_begin()

            # 重置已经提示无任务状态为False
            self._is_show_not_task = False

        elif not self._is_show_not_task:  # 无任务，且没推送过无任务信息
            # 发送无任务消息
            msg = "《%s》start_requests无任务添加" % (self._spider_name)
            log.info(msg)

            # self.send_msg(msg)

            self._is_show_not_task = True

    def _prepare_parsers(self):
        if not self._parsers:  # 不是add_parser 模式
            self._parsers.append(self)

    def _ensure_runtime_adapter(self):
        if self._runtime_adapter is not None:
            return self._runtime_adapter
        from feapder.core.legacy_adapter import LegacySpiderAdapter

        spider_overrides = {}
        for base in reversed(self.__class__.__mro__):
            base_cs = getattr(base, "__custom_setting__", None)
            if isinstance(base_cs, dict):
                spider_overrides.update(base_cs)
        if self._v2_custom_setting:
            spider_overrides.update(self._v2_custom_setting)

        parsers = list(self._parsers) if self._parsers else [self]
        primary = parsers[0]
        extras = parsers[1:]
        self._runtime_adapter = LegacySpiderAdapter(
            primary,
            spider_name=self.name,
            redis_key=self._redis_key,
            queue_backend=self._v2_queue_backend,
            thread_count=self._thread_count,
            keep_alive=self._keep_alive,
            custom_setting=spider_overrides or None,
            parameters=self._v2_parameters,
            queue=self._v2_queue,
            pipelines=self._v2_pipelines,
            pipeline_factory=self._v2_pipeline_factory,
            downloader_factory=self._v2_downloader_factory,
            render_downloader_factory=self._v2_render_downloader_factory,
            receipt_store=self._v2_receipt_store,
            item_dedup=self._v2_item_dedup,
            extra_parsers=extras,
            strict_callbacks=self._v2_strict_callbacks,
            queue_governance=self._v2_queue_governance,
            run_id=self._v2_run_id,
        )
        return self._runtime_adapter

    def run(self):
        if getattr(self, "_use_runtime_v2", False):
            if getattr(self, "_v2_stop_requested", False):
                return
            adapter = self._ensure_runtime_adapter()
            if callable(self._begin_callback):
                self._begin_callback()
            try:
                adapter.run_blocking(seed=bool(self._auto_start_requests))
            finally:
                if callable(self._end_callback):
                    self._end_callback()
            return
        try:
            super(Spider, self).run()
        except BaseException:
            # Keep metrics import referenced cleanly in Spider module
            raise

    def stop_spider(self):
        if getattr(self, "_use_runtime_v2", False):
            self._v2_stop_requested = True
            if self._runtime_adapter is not None:
                self._runtime_adapter.stop(graceful=True)
            return
        super(Spider, self).stop_spider()

    @classmethod
    def as_runtime_adapter(cls, **kwargs):
        from feapder.core.legacy_adapter import LegacySpiderAdapter

        kwargs.setdefault("queue_backend", "redis")
        return LegacySpiderAdapter(cls, **kwargs)

    @classmethod
    def to_DebugSpider(cls, *args, **kwargs):
        # DebugSpider 继承 cls
        DebugSpider.__bases__ = (cls,)
        DebugSpider.__name__ = cls.__name__
        return DebugSpider(*args, **kwargs)


class DebugSpider(Spider):
    """
    Debug爬虫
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
        self, request=None, request_dict=None, save_to_db=False, *args, **kwargs
    ):
        """
        @param request: request 类对象
        @param request_dict: request 字典。 request 与 request_dict 二者选一即可
        @param save_to_db: 数据是否入库 默认否
        @param kwargs:
        """
        warnings.warn(
            "您正处于debug模式下，该模式下不会更新任务状态及数据入库，仅用于调试。正式发布前请更改为正常模式", category=Warning
        )

        if not request and not request_dict:
            raise Exception("request 与 request_dict 不能同时为null")

        kwargs["redis_key"] = kwargs["redis_key"] + "_debug"
        if not save_to_db:
            self.__class__.__debug_custom_setting__["ITEM_PIPELINES"] = [
                CONSOLE_PIPELINE_PATH
            ]
        self.__class__.__custom_setting__.update(
            self.__class__.__debug_custom_setting__
        )

        super(DebugSpider, self).__init__(*args, **kwargs)

        self._request = request or Request.from_dict(request_dict)

    def save_cached(self, request, response, table):
        pass

    def __start_requests(self):
        yield self._request

    def distribute_task(self):
        """
        @summary: 分发任务 并将返回的request入库
        ---------
        ---------
        @result:
        """
        self._is_distributed_task = False

        for parser in self._parsers:
            requests = parser.__start_requests()
            if requests and not isinstance(requests, Iterable):
                raise Exception("%s.%s返回值必须可迭代" % (parser.name, "start_requests"))

            result_type = 1
            for request in requests or []:
                if isinstance(request, Request):
                    request.parser_name = request.parser_name or parser.name
                    self._request_buffer.put_request(request)

                    self._is_distributed_task = True
                    result_type = 1

                elif isinstance(request, Item):
                    self._item_buffer.put_item(request)
                    result_type = 2

                elif callable(request):  # callbale的request可能是更新数据库操作的函数
                    if result_type == 1:
                        self._request_buffer.put_request(request)
                    else:
                        self._item_buffer.put_item(request)

            self._request_buffer.flush()
            self._item_buffer.flush()

        if self._is_distributed_task:  # 有任务时才提示启动爬虫
            # begin
            self.spider_begin()

            # 重置已经提示无任务状态为False
            self._is_show_not_task = False

        elif not self._is_show_not_task:  # 无任务，且没推送过无任务信息
            # 发送无任务消息
            msg = "《%s》start_requests无任务添加" % (self._spider_name)
            log.info(msg)

            # self.send_msg(msg)

            self._is_show_not_task = True

    def _start(self):
        # 启动parser 的 start_requests
        self.spider_begin()  # 不自动结束的爬虫此处只能执行一遍

        for parser in self._parsers:
            results = parser.__start_requests()
            # 添加request到请求队列，由请求队列统一入库
            if results and not isinstance(results, Iterable):
                raise Exception("%s.%s返回值必须可迭代" % (parser.name, "start_requests"))

            result_type = 1
            for result in results or []:
                if isinstance(result, Request):
                    result.parser_name = result.parser_name or parser.name
                    self._request_buffer.put_request(result)
                    result_type = 1

                elif isinstance(result, Item):
                    self._item_buffer.put_item(result)
                    result_type = 2

                elif callable(result):  # callbale的request可能是更新数据库操作的函数
                    if result_type == 1:
                        self._request_buffer.put_request(result)
                    else:
                        self._item_buffer.put_item(result)

            self._request_buffer.flush()
            self._item_buffer.flush()

        # 启动collector
        self._collector.start()

        # 启动parser control
        for i in range(self._thread_count):
            parser_control = self._parser_control_obj(
                self._collector,
                self._redis_key,
                self._request_buffer,
                self._item_buffer,
            )

            for parser in self._parsers:
                parser_control.add_parser(parser)

            parser_control.start()
            self._parser_controls.append(parser_control)

        # 启动request_buffer
        self._request_buffer.start()

        # 启动item_buffer
        self._item_buffer.start()

    def run(self):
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
