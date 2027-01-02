"""用事件控制启动、投种、任务维护与资源关闭之间的交错。"""

import threading
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import Mock, patch

import pytest

from strider.core.base_parser import BaseParser
from strider.core.runtime import RuntimeConfig, RuntimeContext, RuntimeExecutor
from strider.core.serialization import ParserRegistry
from strider.core.task_runtime import InMemoryBatchCoordinator, InMemoryTaskSource, TaskBatchRunner
from strider.queue.base import InMemoryLeaseQueue


def executor_for(*parsers, **config):
    return RuntimeExecutor(RuntimeContext(
        RuntimeConfig(spider_name="lifecycle", thread_count=1, **config),
        queue=InMemoryLeaseQueue(), pipelines=[], parser_registry=ParserRegistry(parsers),
    ))


def test_parser_start_failure_published_before_waiters_wake():
    failure = ValueError("startup failed")

    class Parser(BaseParser):
        def start_callback(self):
            raise failure

    executor = executor_for(Parser())
    notified, resume = threading.Event(), threading.Event()
    publish = executor._parsers_started_event.set

    def pause_after_notification():
        publish()
        notified.set()
        assert resume.wait(4)

    with patch.object(executor._parsers_started_event, "set", pause_after_notification), ThreadPoolExecutor(1) as pool:
        owner = pool.submit(executor.ensure_parsers_started)
        try:
            assert notified.wait(2)
            with pytest.raises(ValueError) as waiter:
                executor.ensure_parsers_started()
            assert waiter.value is failure
        finally:
            resume.set()
            executor.context.close()
        assert owner.exception(2) is failure


def test_start_reserves_the_context_before_the_main_thread_runs():
    entered, release = threading.Event(), threading.Event()

    class Paused(RuntimeExecutor):
        def run_blocking(self, *, seed=True):
            entered.set()
            assert release.wait(4)
            super().run_blocking(seed=seed)

    executor = Paused(executor_for().context)
    handle = executor.start_run(seed=False)
    extra = None
    try:
        assert entered.wait(2)
        with pytest.raises(RuntimeError):
            extra = executor.start_run(seed=False)
        with pytest.raises(RuntimeError):
            RuntimeExecutor(executor.context).run_blocking(seed=False)
        executor.context.close()
        assert not executor.context._closed
    finally:
        handle.stop()
        release.set()
        handle.join(3)
        if extra:
            extra.join(3)
    assert handle.result().execution_status == "stopped"
    with pytest.raises(RuntimeError):
        executor.run_blocking(seed=False)
    assert handle.result().execution_status == "stopped"


def test_closed_context_rejects_execution_without_starting_parsers():
    parser = BaseParser()
    parser.start_callback = Mock()
    executor = executor_for(parser)
    executor.context.close()
    with pytest.raises(RuntimeError):
        executor.run_blocking(seed=False)
    parser.start_callback.assert_not_called()


def test_stop_during_parser_start_does_not_launch_new_consumers():
    entered, release = threading.Event(), threading.Event()

    class Parser(BaseParser):
        def start_callback(self):
            entered.set()
            assert release.wait(4)

    executor = executor_for(Parser())
    with patch("strider.core.runtime.EventOutboxDispatcher.start") as launch:
        handle = executor.start_run(seed=False)
        try:
            assert entered.wait(2)
            handle.stop()
        finally:
            release.set()
            handle.join(3)
        launch.assert_not_called()
    assert handle.wait_started(0) and handle.result().execution_status == "stopped"
    assert not executor.worker_count


def task_runner(**options):
    return TaskBatchRunner(
        RuntimeConfig(spider_name="task-life", thread_count=1, grace_period_seconds=0.05),
        task_source=InMemoryTaskSource([]), parser_registry=ParserRegistry([]),
        queue=InMemoryLeaseQueue(), pipelines=[], check_task_interval=0.01, **options,
    )


def test_no_batch_and_pre_stopped_runner_share_executor_result_and_finalization():
    for stop in (False, True):
        coordinator = InMemoryBatchCoordinator("idle")
        coordinator.open_batch = Mock(return_value=None)
        runner = task_runner(batch_coordinator=coordinator)
        results = []
        runner.executor.add_finalized_callback(lambda: results.append(runner.executor.result))
        if stop:
            runner.stop()
        runner.run_blocking()
        assert runner.result.execution_status == ("stopped" if stop else "succeeded")
        assert results == [runner.result] and runner.executor.result is runner.result
        assert runner.executor.status == runner.result.execution_status
        assert coordinator.open_batch.call_count == int(not stop)
        with pytest.raises(RuntimeError):
            runner.run_blocking()
        assert coordinator.open_batch.call_count == int(not stop)


def test_stop_while_claiming_retains_resources_until_the_producer_returns():
    runner = task_runner()
    entered, release, closed = threading.Event(), threading.Event(), threading.Event()

    def claim(**kwargs):
        entered.set()
        assert release.wait(5)
        return []

    runner.task_source.claim_tasks = claim
    with patch.object(runner.context.queue, "close", side_effect=closed.set), ThreadPoolExecutor(1) as pool:
        future = pool.submit(runner.run_blocking)
        try:
            assert entered.wait(2)
            runner.stop()
            assert not closed.wait(0.25)
        finally:
            release.set()
            future.result(3)
    assert closed.is_set()
    assert runner.result.execution_status == "stopped"


@pytest.mark.parametrize("loop", ["_task_lease_renewer_loop", "_task_source_reaper_loop"])
def test_background_task_io_defers_queue_store_and_final_result(loop):
    runner = task_runner()
    entered, release, closed = threading.Event(), threading.Event(), threading.Event()
    order = []

    def delayed_io():
        entered.set()
        assert release.wait(7)
        order.append("io")

    def feed(*args, **kwargs):
        assert entered.wait(2)

    setattr(runner, loop, delayed_io)
    runner._run_single_cycle = feed
    with patch.object(runner.context.queue, "close", side_effect=lambda: order.append("queue")), \
         patch.object(runner.dispatch_store, "close", side_effect=lambda: (order.append("store"), closed.set())):
        try:
            runner.run_blocking()
            assert not order
            assert runner.result.shutdown_incomplete and not runner.result.is_complete
        finally:
            release.set()
            assert closed.wait(3)
            runner._task_renewer_thread.join(2)
            runner._task_reaper_thread.join(2)
        assert order == ["io", "queue", "store"]


@pytest.mark.parametrize("kind", ["normal", "task", "batch"])
def test_stop_while_constructing_spider_runner_does_not_start_hooks(kind):
    from strider.core.spiders import BatchSpider, Spider, TaskSpider

    begun = Mock()
    options = dict(redis_key="startup", queue_backend="memory", pipelines=[], begin_callback=begun)
    if kind != "normal":
        options["task_source"] = InMemoryTaskSource([])
    if kind == "batch":
        options.update(batch_coordinator=InMemoryBatchCoordinator("startup"), max_batches=1)
    spider = {"normal": Spider, "task": TaskSpider, "batch": BatchSpider}[kind](**options)
    factory = "_ensure_runtime_adapter" if kind == "normal" else "_ensure_task_runner"
    create = getattr(spider, factory)

    def stop_during_construction():
        spider.stop()
        return create()

    with patch.object(spider, factory, stop_during_construction):
        spider.run()
    begun.assert_not_called()
    assert spider.result.execution_status == "stopped"
    assert spider.executor.context._closed


def test_spider_owned_source_remains_available_to_deferred_handler():
    from strider.core.events import PostCommitEvent
    from strider.core.spiders import TaskSpider

    entered, resume, closed = threading.Event(), threading.Event(), threading.Event()
    order = []

    class Parser(TaskSpider):
        def start_requests(self, task):
            yield PostCommitEvent("slow", event_id="slow-event")

    def handle(event):
        entered.set()
        assert resume.wait(6)
        order.append("handler")

    source = InMemoryTaskSource([{"id": "t"}])
    source.close = lambda: (order.append("source"), closed.set())
    spider = Parser(
        redis_key="deferred", task_source=source, queue_backend="memory", pipelines=[],
        check_task_interval=0.01, event_handlers={"slow": handle},
    )
    spider._v2_owned_task_source = True
    from dataclasses import replace
    spider._v2_config = replace(spider._v2_config, event_outbox_drain_timeout_seconds=0.05)
    try:
        spider.run_blocking(timeout=3)
        assert entered.is_set() and not spider.is_alive()
        assert spider.result.shutdown_incomplete and not closed.is_set()
    finally:
        resume.set()
        spider.join(3)
        assert closed.wait(2)
    assert order == ["handler", "source"]


def interrupt_after_start(suffix, entered):
    start = threading.Thread.start

    def launch(thread):
        start(thread)
        if thread.name.endswith(suffix):
            assert entered.wait(2)
            raise KeyboardInterrupt

    return patch.object(threading.Thread, "start", launch)


@pytest.mark.parametrize("interrupt", [False, True])
def test_supervisor_start_is_idempotent_until_the_previous_loop_exits(interrupt):
    from strider.control.supervisor import WorkerSupervisor

    supervisor = WorkerSupervisor(Mock(), Mock(), {})
    supervisor.reconcile_runs = Mock()
    supervisor.reap_finished = Mock()
    entered, release = threading.Event(), threading.Event()
    loops = []

    def process_once(**kwargs):
        loops.append(threading.current_thread())
        entered.set()
        assert release.wait(5)

    supervisor.process_once = process_once
    try:
        if interrupt:
            with interrupt_after_start("-supervisor", entered), pytest.raises(KeyboardInterrupt):
                supervisor.start()
        else:
            supervisor.start()
        assert entered.wait(2)
        first = supervisor._thread
        assert first is loops[0]
        assert supervisor.start() is supervisor
        assert supervisor._thread is first
        supervisor.stop(timeout=0)
        supervisor.start()
        assert supervisor._thread is first and supervisor._stop_event.is_set()
    finally:
        release.set()
        supervisor.stop()
        for thread in set(loops):
            thread.join(2)
    assert supervisor.reconcile_runs.call_count == 1
    assert loops == [first]


@pytest.mark.parametrize("prestop", [False, True])
def test_monitor_then_run_reuses_only_the_injected_queue(prestop):
    from strider.core.spiders import Spider
    from strider.network.request import Request

    seen = []

    class Parser(Spider):
        def start_requests(self):
            yield Request("https://example.invalid/seed", auto_request=False)

        def parse(self, request, response):
            seen.append((request.url, self.result))

    queue = InMemoryLeaseQueue()
    spider = Parser(
        redis_key="monitor", queue=queue, pipelines=[], queue_backend="memory",
        run_id="same", auto_start_requests=False, keep_alive=False, thread_count=1,
    )
    with patch.object(queue, "close", wraps=queue.close) as close:
        spider.start_monitor_task()
        monitor = spider.executor
        assert monitor.result.is_complete and not close.called
        if prestop:
            spider.stop()
        spider.run_blocking(timeout=3)
        assert not spider.is_alive()
        assert monitor.result.is_complete and spider.executor is not monitor
        if prestop:
            assert spider.result.execution_status == "stopped" and not seen
        else:
            assert seen == [("https://example.invalid/seed", None)]
            assert spider.result.is_complete and spider.result.succeeded == 1
        close.assert_called_once()


def test_executor_stop_interrupts_task_feeder_wait():
    runner = task_runner()
    claimed = threading.Event()

    def claim(**kwargs):
        claimed.set()
        return []

    runner.task_source.claim_tasks = claim
    runner.task_source.task_counts = lambda **kwargs: {"todo": 1}
    with ThreadPoolExecutor(1) as pool:
        future = pool.submit(runner.run_blocking)
        try:
            assert claimed.wait(2)
            runner.executor.stop()
            future.result(2)
        finally:
            runner.stop()
    assert runner.result.execution_status == "stopped"


def test_duplicate_thread_start_cannot_erase_the_original_exception():
    from strider.utils.tail_thread import TailThread

    failure = ValueError("fatal")

    class SpiderThread(TailThread):
        def run(self):
            raise failure

        def join(self, timeout=None):
            super().join(timeout)
            with pytest.raises(RuntimeError):
                self.start()

    with pytest.raises(ValueError) as caught:
        SpiderThread().run_blocking(2)
    assert caught.value is failure


@pytest.mark.parametrize("kind", ["normal", "task", "batch"])
def test_spider_run_reserves_construction_and_outer_hooks(kind):
    from strider.core.spiders import BatchSpider, Spider, TaskSpider

    constructing, release, begun, proceed = (threading.Event() for _ in range(4))
    hooks = []

    def begin():
        hooks.append("begin")
        begun.set()
        assert proceed.wait(4)

    options = dict(
        redis_key="one-run", queue_backend="memory", pipelines=[], thread_count=1,
        check_task_interval=0.01, begin_callback=begin, end_callback=lambda: hooks.append("end"),
    )
    if kind != "normal":
        options["task_source"] = InMemoryTaskSource([])
    if kind == "batch":
        options.update(batch_coordinator=InMemoryBatchCoordinator("one-run"), max_batches=1)
    spider = {"normal": Spider, "task": TaskSpider, "batch": BatchSpider}[kind](**options)
    factory = "_ensure_runtime_adapter" if kind == "normal" else "_ensure_task_runner"
    build = getattr(spider, factory)

    def construct():
        constructing.set()
        assert release.wait(4)
        return build()

    with patch.object(spider, factory, side_effect=construct) as create, ThreadPoolExecutor(1) as pool:
        first = pool.submit(spider.run)
        try:
            assert constructing.wait(2)
            with pytest.raises(RuntimeError):
                spider.run()
            assert create.call_count == 1
            release.set()
            assert begun.wait(2)
            with pytest.raises(RuntimeError):
                spider.run()
            assert hooks == ["begin"]
            spider.executor.context.close()
            assert not spider.executor.context._closed
        finally:
            release.set()
            proceed.set()
            first.result(3)
    assert hooks == ["begin", "end"]
    assert spider.result.is_complete
    with pytest.raises(RuntimeError):
        spider.run()
    assert hooks == ["begin", "end"]


def test_monitor_publishes_running_and_wakes_on_stop():
    from strider.core.spiders import Spider

    entered = threading.Event()

    class Parser(Spider):
        def start_requests(self):
            entered.set()
            return []

    spider = Parser(redis_key="monitor", queue=InMemoryLeaseQueue(), queue_backend="memory",
                    pipelines=[], keep_alive=True, check_task_interval=60)
    with ThreadPoolExecutor(1) as pool:
        future = pool.submit(spider.start_monitor_task)
        try:
            assert entered.wait(2)
            assert spider.executor.status == "running"
            with pytest.raises(RuntimeError):
                spider.run()
        finally:
            spider.stop()
            future.result(2)
            spider.executor.context.close()
        assert spider.result.execution_status == "stopped"


@pytest.mark.parametrize("role", ["seed", "claim"])
def test_late_producer_failure_wins_over_stop(role):
    entered, release, finalized = (threading.Event() for _ in range(3))
    failure = ValueError("late producer failure")

    def delayed_error(**kwargs):
        entered.set()
        assert release.wait(5)
        raise failure

    if role == "seed":
        parser = BaseParser()
        parser.start_requests = delayed_error
        runner = executor = executor_for(parser, grace_period_seconds=0.05)
    else:
        runner = task_runner()
        executor = runner.executor
        runner.task_source.claim_tasks = delayed_error
    executor.add_finalized_callback(finalized.set)
    with ThreadPoolExecutor(1) as pool:
        running = pool.submit(runner.run_blocking)
        try:
            assert entered.wait(2)
            runner.stop()
            assert executor._maintenance_stop.wait(2)
        finally:
            release.set()
        if role == "claim":
            assert running.exception(3) is failure
        else:
            assert running.exception(3) in (None, failure)
        assert finalized.wait(2)
    assert executor.error is failure
    assert runner.result.execution_status == runner.result.delivery_status == "failed"


def test_supervisor_failed_start_after_stop_still_releases_manual_runs():
    from strider.control.supervisor import WorkerSupervisor

    supervisor = WorkerSupervisor(Mock(), Mock(), {})
    supervisor._stop_owned_runs = Mock()
    supervisor.reconcile_runs = supervisor.stop
    with patch.object(threading.Thread, "start", side_effect=RuntimeError("launch failed")):
        with pytest.raises(RuntimeError, match="launch failed"):
            supervisor.start()
    supervisor._stop_owned_runs.assert_called_once()
    assert supervisor._thread is None


def test_request_renewal_owns_queue_until_blocked_io_exits():
    from strider.core.runtime import RetryConfig
    from strider.network.request import Request

    entered, release, finalized = (threading.Event() for _ in range(3))
    order = []

    class Parser(BaseParser):
        def start_requests(self):
            yield Request("https://example.invalid/io", auto_request=False)

        def parse(self, request, response):
            assert entered.wait(2)
            return []

    def renew(*args, **kwargs):
        entered.set()
        assert release.wait(6)
        order.append("renew")
        return False

    executor = executor_for(
        Parser(), grace_period_seconds=0.05,
        retry=RetryConfig(lease_seconds=5, renew_interval_seconds=0.01),
    )
    executor.context.queue.renew = renew
    executor.context.queue.close = lambda: order.append("queue")
    executor.add_finalized_callback(lambda: (order.append("done"), finalized.set()))
    handle = executor.start_run()
    try:
        assert entered.wait(2)
        handle.join(3)
        assert not handle.is_alive() and not order
        assert executor.result.shutdown_incomplete and not executor.result.is_complete
    finally:
        release.set()
        handle.stop()
        handle.join(3)
        assert finalized.wait(2)
    assert order == ["renew", "queue", "done"]


def test_join_interrupt_still_releases_executor_resources():
    executor = executor_for()
    closed = threading.Event()
    executor.add_finalized_callback(closed.set)
    try:
        with patch.object(executor, "_join_owned_threads", side_effect=KeyboardInterrupt):
            with pytest.raises(KeyboardInterrupt):
                executor.run_blocking(seed=False)
        assert closed.wait(2)
    finally:
        if not closed.is_set():
            executor._finalize_run_resources()
    assert executor.result.execution_status == "stopped"
    assert executor.context._closed


@pytest.mark.parametrize("owned", [True, False])
def test_context_construction_failure_only_closes_owned_dispatch_store(owned):
    from strider.core.task_runtime import InMemoryTaskDispatchStore

    store = InMemoryTaskDispatchStore()
    store.close = Mock()
    source = InMemoryTaskSource([])
    source.create_default_dispatch_store = lambda: store
    with pytest.raises(ValueError, match="queue unavailable"):
        TaskBatchRunner(
            RuntimeConfig(spider_name="init-failure"), parser_registry=ParserRegistry([]),
            task_source=source, dispatch_store=None if owned else store,
            queue_factory=Mock(side_effect=ValueError("queue unavailable")), pipelines=[],
        )
    assert store.close.call_count == int(owned)


@pytest.mark.parametrize("owner", ["executor", "task", "seeder"])
def test_interrupt_after_launch_preserves_the_live_owner(owner):
    entered, release, finalized = (threading.Event() for _ in range(3))
    runner = task_runner() if owner == "task" else None
    executor = runner.executor if runner else executor_for(grace_period_seconds=0.05)
    executor.add_finalized_callback(finalized.set)
    original = executor.run_blocking

    def pause(**options):
        entered.set()
        assert release.wait(4)
        if owner != "seeder":
            original(**options)

    if owner == "seeder":
        executor.seed_start_requests = pause
        launch = original
    else:
        executor.run_blocking = pause
        launch = runner.run_blocking if runner else executor.start_run

    suffix = "-seeder" if owner == "seeder" else "-runtime"
    try:
        with interrupt_after_start(suffix, entered), pytest.raises(KeyboardInterrupt):
            launch()
        executor.context.close()
        assert not executor.context._closed and not finalized.is_set()
        assert executor._stop_event.is_set()
    finally:
        executor.stop()
        release.set()
    assert finalized.wait(2)
    assert executor._remaining_workers == 0 and executor.context._closed
    assert executor.result.execution_status == "stopped"


def test_dispatcher_stop_interrupt_propagates_after_arranging_cleanup():
    from strider.core.events import EventOutboxDispatcher

    executor = executor_for()
    close = Mock()
    executor.context.queue.close = close
    finalized = threading.Event()
    executor.add_finalized_callback(finalized.set)
    stop = EventOutboxDispatcher.stop

    def interrupt(dispatcher, **options):
        stop(dispatcher, **options)
        raise KeyboardInterrupt

    with patch.object(EventOutboxDispatcher, "stop", interrupt), pytest.raises(KeyboardInterrupt):
        executor.run_blocking(seed=False)
    assert finalized.wait(2)
    close.assert_called_once()
    assert executor.result.execution_status == "stopped"


@pytest.mark.parametrize("exhausted", [False, True])
def test_interrupted_sink_shutdown_releases_queue_after_pipeline(exhausted):
    from strider.pipelines import BasePipeline

    entered, release, finalized = (threading.Event() for _ in range(3))
    order = []

    class Pipeline(BasePipeline):
        pipeline_id = "blocking"

        def save_items(self, table, items):
            return True

        def close(self):
            entered.set()
            if not exhausted:
                assert release.wait(4)
            order.append("pipeline")

    context = RuntimeContext(
        RuntimeConfig(spider_name="interrupt"), queue=InMemoryLeaseQueue(), pipelines=[Pipeline()],
    )
    context.queue.close = lambda: order.append("queue")
    executor = RuntimeExecutor(context)
    executor.add_finalized_callback(lambda: (order.append("done"), finalized.set()))
    executor.stop()
    join = threading.Thread.join

    def interrupt(thread, timeout=None):
        if threading.current_thread() is threading.main_thread():
            assert entered.wait(2)
            raise KeyboardInterrupt
        return join(thread, timeout)

    if exhausted:
        errors = [RuntimeError("sink unavailable"), RuntimeError("finalizer unavailable")]
        with patch.object(threading.Thread, "start", side_effect=errors):
            with pytest.raises(RuntimeError, match="sink unavailable"):
                executor.run_blocking()
    else:
        try:
            with patch.object(threading.Thread, "join", interrupt), pytest.raises(KeyboardInterrupt):
                executor.run_blocking()
            assert not order
        finally:
            release.set()
    assert finalized.wait(2)
    assert order == ["pipeline", "queue", "done"]
    assert executor.result.shutdown_incomplete and not executor.result.is_complete


def test_interrupted_provisional_snapshot_hands_off_shutdown():
    executor = executor_for(grace_period_seconds=0.05)
    queue = executor.context.queue
    queue.close = Mock()
    finalized = Mock()
    executor.add_finalized_callback(finalized)
    release = threading.Event()
    worker = executor._start_auxiliary(lambda: release.wait(4), "blocked")
    executor.stop()
    try:
        with patch.object(queue, "stats", side_effect=KeyboardInterrupt), pytest.raises(KeyboardInterrupt):
            executor.run_blocking()
        queue.close.assert_not_called()
        finalized.assert_not_called()
    finally:
        release.set()
        worker.join(2)
    queue.close.assert_called_once()
    finalized.assert_called_once()
    assert executor.result.shutdown_incomplete


def test_interrupted_renewer_start_does_not_leave_a_heartbeat():
    from strider.queue.base import Lease, LeaseRenewer

    entered = threading.Event()
    renewer = LeaseRenewer(InMemoryLeaseQueue(), Lease("item", "w", "t", "a", 1, 0, 0, ""))
    threads = []

    def heartbeat():
        threads.append(threading.current_thread())
        entered.set()
        renewer._stop_event.wait(4)

    renewer._run = heartbeat
    try:
        with interrupt_after_start("-item", entered), pytest.raises(KeyboardInterrupt):
            renewer.start()
        threads[0].join(0.5)
        assert not threads[0].is_alive()
    finally:
        renewer.stop()
        for thread in threads:
            thread.join(2)
