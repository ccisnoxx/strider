# -*- coding: utf-8 -*-
"""
Created on 2018-07-25 11:41:57
---------
@summary: parser 的基类
---------
@author: Boris
@email:  boris_liu@foxmail.com
"""
import os
from typing import Any, Iterable, Optional

import strider.utils.tools as tools
from strider.core.exceptions import SpiderRuntimeError
from strider.db.mysqldb import MysqlDB
from strider.network.item import UpdateItem
from strider.utils.log import log
from strider.network.request import Request
from strider.network.response import Response
from strider.utils.perfect_dict import PerfectDict


class BaseParser(object):
    def start_requests(self):
        """
        @summary: 添加初始url
        ---------
        ---------
        @result: yield Request()
        """

        pass

    def download_midware(self, request: Request):
        """
        @summary: 下载中间件 可修改请求的一些参数, 或可自定义下载，然后返回 request, response
        ---------
        @param request:
        ---------
        @result: return request / request, response
        """

        pass

    def validate(self, request: Request, response: Response):
        """
        @summary: 校验函数, 可用于校验response是否正确
        若函数内抛出异常，则重试请求
        若返回True 或 None，则进入解析函数
        若返回False，则抛弃当前请求
        可通过request.callback_name 区分不同的回调函数，编写不同的校验逻辑
        ---------
        @param request:
        @param response:
        ---------
        @result: True / None / False
        """

        pass

    def parse(self, request: Request, response: Response):
        """
        @summary: 默认的解析函数
        ---------
        @param request:
        @param response:
        ---------
        @result:
        """

        pass

    def exception_request(self, request: Request, response: Response, e: Exception):
        """
        @summary: 请求或者parser里解析出异常的request
        ---------
        @param request:
        @param response:
        @param e: 异常
        ---------
        @result: request / callback / None (返回值必须可迭代)
        """

        pass

    def failed_request(self, request: Request, response: Response, e: Exception):
        """
        @summary: 超过最大重试次数的request
        可返回修改后的request  若不返回request，则将传进来的request直接人redis的failed表。否则将修改后的request入failed表
        ---------
        @param request:
        @param response:
        @param e: 异常
        ---------
        @result: request / item / callback / None (返回值必须可迭代)
        """

        pass

    def start_callback(self):
        """
        @summary: 程序开始的回调
        ---------
        ---------
        @result: None
        """

        pass

    def end_callback(self):
        """
        @summary: 程序结束的回调
        ---------
        ---------
        @result: None
        """

        pass

    @property
    def name(self):
        return self.__class__.__name__

    def close(self):
        pass


class WorkerParser(BaseParser):
    """Per-worker isolated parser instance created for a single ParserWorker thread."""

    def __init__(
        self,
        worker_id: str = "",
        run_state: Optional[Any] = None,
    ):
        self.worker_id = worker_id
        self.run_state = run_state

    def open(self) -> None:
        """Initialize worker-local resources on the worker thread before parsing."""
        pass

    def close(self) -> None:
        """Release worker-local resources cleanly when the worker thread exits."""
        pass


class RunParser:
    """
    Two-level parser coordinator separating run-scoped setup/seeding/teardown
    from per-worker isolated `WorkerParser` execution.
    """

    name: Optional[str] = None
    worker_parser_cls: Optional[type] = None

    def start(self) -> Any:
        """Initialize run-scoped state once before seeding and workers start."""
        return {}

    def seed(self) -> Iterable[Any]:
        """Yield initial Request, Item, or RuntimeEvent seeds for this run."""
        return ()

    def add_task(self, run_state: Any = None) -> None:
        """Optional hook invoked before TaskSpider/BatchSpider starts claiming tasks."""
        pass

    def create_seed_parser(self, run_state: Any = None) -> WorkerParser:
        """
        Create a dedicated seed parser instance for TaskSpider/BatchSpider task dispatch.
        By default delegates to `create_worker_parser("__seed__", run_state)`.
        """
        return self.create_worker_parser("__seed__", run_state)

    def create_worker_parser(
        self, worker_id: str, run_state: Any = None
    ) -> WorkerParser:
        """Create a thread-exclusive WorkerParser for `worker_id` using `run_state`."""
        if self.worker_parser_cls is not None:
            return self.worker_parser_cls(worker_id=worker_id, run_state=run_state)
        raise NotImplementedError(
            f"{self.__class__.__name__} must implement create_worker_parser(worker_id, run_state)"
        )

    def finish(self, run_state: Any = None) -> None:
        """Finalize run-scoped state once AFTER all worker threads have exited."""
        pass

    def close(self) -> None:
        """Optional run-scoped cleanup invoked after finish()."""
        pass


_DEFERRED_MYSQLDB = object()


class TaskParser(BaseParser):
    def __init__(self, task_table, task_state, mysqldb=None):
        self._mysqldb = None if mysqldb is _DEFERRED_MYSQLDB else (mysqldb or MysqlDB())  # mysqldb

        self._task_state = task_state  # mysql中任务表的state字段名
        self._task_table = task_table  # mysql中的任务表

    def add_task(self):
        """
        @summary: 添加任务, 每次启动start_monitor 都会调用，且在init_task之前调用
        ---------
        ---------
        @result:
        """

    def start_requests(self, task: PerfectDict):
        """
        @summary:
        ---------
        @param task: 任务信息 list
        ---------
        @result:
        """

    def update_task_state(self, task_id, state=1, **kwargs):
        """
        @summary: 更新任务表中任务状态，做完每个任务时代码逻辑中要主动调用。可能会重写
        调用方法为 yield lambda : self.update_task_state(task_id, state)
        ---------
        @param task_id:
        @param state:
        ---------
        @result:
        """
        v2_source = self.__dict__.get("_v2_task_source")
        if v2_source is not None:
            import warnings
            from strider.core.task_dispatch import get_task_execution_context

            tid = str(task_id)
            ctx = get_task_execution_context()
            matched = (
                ctx is not None
                and bool(ctx.lease_token)
                and (ctx.task_id == tid or (ctx.user_task_id is not None and ctx.user_task_id == tid))
            )
            if matched:
                canonical_tid = ctx.task_id
                lease_token = ctx.lease_token
                use_unguarded = False
            else:
                allow_unguarded = bool(
                    self.__dict__.get("_v2_allow_unguarded_task_state_update", False)
                )
                if not allow_unguarded:
                    raise PermissionError(
                        f"update_task_state({tid!r}, state={state}) requires an active leased "
                        "task execution context (matching task_id + lease_token). Invoke it inside "
                        "the task's request callback, rely on automatic Request-Tree ACK/NACK, or "
                        "set allow_unguarded_task_state_update=True temporarily during migration."
                    )
                warnings.warn(
                    f"update_task_state({tid!r}, state={state}) called without matching lease_token "
                    "context under allow_unguarded_task_state_update=True (planned for removal in 1.0.0).",
                    DeprecationWarning,
                    stacklevel=2,
                )
                canonical_tid = tid
                lease_token = ""
                use_unguarded = True

            matched_dispatch_id = ctx.dispatch_id if matched else ""
            # Mark explicit update & bump requeue epoch BEFORE releasing the task in TaskSource
            # so a fast re-claim never observes a stale requeue_epoch or gets mis-marked!
            if matched and matched_dispatch_id:
                mark_fn = self.__dict__.get("_v2_mark_explicit_task")
                if callable(mark_fn):
                    try:
                        mark_fn(canonical_tid, dispatch_id=matched_dispatch_id)
                    except TypeError:
                        mark_fn(canonical_tid)
                if state == 0:
                    bump_fn = self.__dict__.get("_v2_bump_requeue_epoch")
                    if callable(bump_fn):
                        try:
                            bump_fn(canonical_tid, dispatch_id=matched_dispatch_id)
                        except TypeError:
                            bump_fn(canonical_tid)

            if state == 1:
                ok = bool(
                    v2_source.ack_task(
                        canonical_tid,
                        lease_token=lease_token,
                        allow_unguarded=use_unguarded,
                    )
                )
            else:
                ok = bool(
                    v2_source.nack_task(
                        canonical_tid,
                        lease_token=lease_token,
                        permanent=(state == -1),
                        allow_unguarded=use_unguarded,
                    )
                )
            if ok and not (matched and matched_dispatch_id):
                mark_fn = self.__dict__.get("_v2_mark_explicit_task")
                if callable(mark_fn):
                    mark_fn(canonical_tid)
                else:
                    tracker = self.__dict__.get("_v2_task_explicit_ack")
                    if isinstance(tracker, set):
                        tracker.add(canonical_tid)
                if state == 0:
                    bump_fn = self.__dict__.get("_v2_bump_requeue_epoch")
                    if callable(bump_fn):
                        bump_fn(canonical_tid)
            return

        kwargs["id"] = task_id
        kwargs[self._task_state] = state

        sql = tools.make_update_sql(
            self._task_table, kwargs, condition="id = {task_id}".format(task_id=task_id)
        )

        if self._mysqldb.update(sql):
            log.debug("置任务%s状态成功" % task_id)
        else:
            log.error("置任务%s状态失败  sql=%s" % (task_id, sql))

    update_task = update_task_state

    def update_task_batch(self, task_id, state=1, **kwargs):
        """
        批量更新任务 多处调用，更新的字段必须一致
        注意：需要 写成 yield update_task_batch(...) 否则不会更新
        @param task_id:
        @param state:
        @param kwargs:
        @return:
        """
        v2_source = self.__dict__.get("_v2_task_source")
        if v2_source is not None:
            mark_batch_fn = self.__dict__.get("_v2_mark_explicit_batch_task")
            if callable(mark_batch_fn):
                mark_batch_fn(str(task_id))
            else:
                mark_fn = self.__dict__.get("_v2_mark_explicit_task")
                if callable(mark_fn):
                    mark_fn(str(task_id))

        kwargs["id"] = task_id
        kwargs[self._task_state] = state

        update_item = UpdateItem(**kwargs)
        update_item.table_name = self._task_table
        update_item.name_underline = self._task_table + "_item"

        return update_item


class BatchParser(TaskParser):
    """
    @summary: 批次爬虫模版
    ---------
    """

    def __init__(
        self, task_table, batch_record_table, task_state, date_format, mysqldb=None
    ):
        super(BatchParser, self).__init__(
            task_table=task_table, task_state=task_state, mysqldb=mysqldb
        )
        self._batch_record_table = batch_record_table  # mysql 中的批次记录表
        self._date_format = date_format  # 批次日期格式

    @property
    def batch_date(self):
        """
        @summary: 获取批次时间
        ---------
        ---------
        @result:
        """
        v2_batch_date = self.__dict__.get("_v2_batch_date")
        if v2_batch_date:
            return v2_batch_date

        batch_date = os.environ.get("batch_date")
        if not batch_date:
            sql = 'select date_format(batch_date, "{date_format}") from {batch_record_table} order by id desc limit 1'.format(
                date_format=self._date_format.replace(":%M", ":%i"),
                batch_record_table=self._batch_record_table,
            )
            batch_info = MysqlDB().find(sql)  # (('2018-08-19'),)
            if batch_info:
                os.environ["batch_date"] = batch_date = batch_info[0][0]
            else:
                msg = "需先运行 start_monitor_task()"
                log.error(msg)
                raise SpiderRuntimeError(msg, exit_code=137)

        return batch_date
