"""Runtime V2 爬虫入口。任务与批次共享执行、注册及资源所有权规则。"""

from collections.abc import Mapping
from contextlib import ExitStack, contextmanager

from strider.core.runtime_results import RunResult


def stopped_before_start(spider) -> bool:
    # 已有上下文（包括仅投种的监控阶段）时仍须正常交接并关闭资源。
    if not spider._v2_stop_requested or spider.executor is not None:
        return False
    spider._v2_last_result = RunResult(execution_status="stopped", delivery_status="incomplete")
    return True


@contextmanager
def runtime_entry(spider):
    # 构造之前还没有可用于互斥的 RuntimeContext，而且回调可能重入 run。
    if not spider._v2_run_lock.acquire(blocking=False):
        raise RuntimeError("爬虫已在运行")
    try:
        yield
    finally:
        spider._v2_run_lock.release()


def run_runtime_spider(spider, create, *, close_owned=None, **options) -> None:
    with runtime_entry(spider):
        if stopped_before_start(spider):
            return
        runner = create()
        executor = runner.executor
        executor._claim_run()
        with ExitStack() as cleanup:
            if close_owned is not None:
                # 先执行外层结束钩子。任务前台返回后，事件或续租仍可能在访问源和协调器。
                cleanup.callback(executor.add_finalized_callback, close_owned)
            if spider._v2_stop_requested:
                runner.stop()
                executor._finish_without_workers()
                return
            if callable(spider._end_callback):
                cleanup.callback(spider._end_callback)
            if callable(spider._begin_callback):
                try:
                    spider._begin_callback()
                except BaseException as exc:
                    executor._finish_without_workers(exc)
                    raise
            executor._run_prepared(runner.run_blocking, **options)


class _TaskSpiderRuntime:
    def _run_task_spider(self):
        run_runtime_spider(self, self._ensure_task_runner, close_owned=self._close_task_resources)

    def _close_task_resources(self):
        try:
            if self._v2_owned_task_source:
                self._v2_task_source.close()
        finally:
            if getattr(self, "_v2_owned_batch_coordinator", False):
                self._v2_batch_coordinator.close()

    def _ensure_task_runner(self):
        if self._task_runner is None:
            try:
                self._task_runner = self._build_task_runner()
            except BaseException:
                self._close_task_resources()
                raise
        return self._task_runner

    def _create_task_runner(self, source, **batch_options):
        from strider.core.serialization import ParserRegistry
        from strider.core.task_runtime import TaskBatchRunner

        parsers = list(self._parsers) if self._parsers else [self]
        registry = ParserRegistry(strict=self._v2_strict_callbacks)
        for idx, p in enumerate(parsers):
            pname = getattr(p, "name", None) or p.__class__.__name__
            p_cbs = (
                self._v2_allowed_callbacks.get(pname)
                if isinstance(self._v2_allowed_callbacks, Mapping)
                else (self._v2_allowed_callbacks if idx == 0 else None)
            )
            p_mws = (
                self._v2_allowed_midwares.get(pname)
                if isinstance(self._v2_allowed_midwares, Mapping)
                else (self._v2_allowed_midwares if idx == 0 else None)
            )
            registry.register(p, allowed_callbacks=p_cbs, allowed_midwares=p_mws)

        return TaskBatchRunner(
            self._v2_config,
            parser_registry=registry,
            task_source=source,
            **batch_options,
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

    def stop_spider(self):
        if getattr(self, "_use_runtime_v2", False):
            self._v2_stop_requested = True
            if self._task_runner is not None:
                self._task_runner.stop(graceful=True)
            return
        super().stop_spider()

    def stop(self):
        self.stop_spider()

    @property
    def result(self):
        if getattr(self, "_use_runtime_v2", False):
            if self._task_runner is not None:
                return self._task_runner.result
            return getattr(self, "_v2_last_result", None)
        return None

    @property
    def executor(self):
        if getattr(self, "_use_runtime_v2", False) and self._task_runner is not None:
            return self._task_runner.executor
        return None
