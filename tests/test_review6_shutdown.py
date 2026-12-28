"""第六轮 R1，退出顺序和 Worker 结果。"""
import subprocess
import sys
import threading
import time
from unittest.mock import patch

import pytest

from strider.control.worker_entry import _execute_worker_detailed
from strider.core.base_parser import BaseParser
from strider.core.events import PostCommitEvent
from strider.core.runtime import PipelineConfig, RuntimeConfig, RuntimeContext, RuntimeExecutor
from strider.core.serialization import ParserRegistry
from strider.network.item import Item
from strider.pipelines import BasePipeline
from strider.queue.base import InMemoryLeaseQueue


def worker_result(executor):
    with patch("strider.control.worker_entry._load_target", return_value=lambda **kw: executor):
        return _execute_worker_detailed("testing", "r", {})


@pytest.mark.parametrize("mode", ["idle", "active", "dispatcher", "exception", "normal", "stats", "queue_error"])
def test_sink_exit_owns_finalization(mode):
    entered, release, finalized = threading.Event(), threading.Event(), threading.Event()
    late_done = threading.Event()
    event_enter, event_release = threading.Event(), threading.Event()
    order, late_reads, calls = [], [], []

    class Queue(InMemoryLeaseQueue):
        def stats(self):
            if "queue" in order:
                late_reads.append(True)
            if mode == "stats" and "slow" in order:
                raise ConnectionError("final probe unavailable")
            return super().stats()

        def close(self):
            order.append("queue")
            if mode == "queue_error":
                raise RuntimeError("close failed")

    class Parser(BaseParser):
        def start_requests(self):
            if mode != "idle":
                item = Item(id=1)
                item.table_name = "products"
                yield item
            if mode == "dispatcher":
                yield PostCommitEvent("event")

    class Target(BasePipeline):
        def __init__(self, name):
            self.pipeline_id = name

        def save_items(self, table, rows):
            calls.append(self.pipeline_id)
            return True

        def close(self):
            order.append(self.pipeline_id)
            if self.pipeline_id == "slow":
                entered.set()
                if mode == "exception":
                    raise RuntimeError("close failed")
                if mode not in ("normal", "stats", "queue_error"):
                    assert release.wait(4)

    def event(ev):
        event_enter.set()
        assert event_release.wait(4)

    ctx = RuntimeContext(RuntimeConfig(spider_name="exit", thread_count=1,
                         pipeline=PipelineConfig(sink_close_timeout_seconds=0.05),
                         event_outbox_drain_timeout_seconds=0.05),
                         run_id="r", parser_registry=ParserRegistry([Parser()]),
                         pipelines=[Target("fast"), Target("slow")], queue=Queue())
    ctx.register_event_handler("event", event)
    ex = RuntimeExecutor(ctx)
    ex.add_finalized_callback(lambda: (order.append("finalized"), finalized.set()))
    try:
        code, _, _, result = worker_result(ex)
        if mode == "dispatcher":
            assert event_enter.is_set() and not entered.is_set() and not ex._finalized
            event_release.set()
        assert entered.wait(2)
        if mode in ("active", "idle", "dispatcher"):
            assert result["delivery_status"] == "incomplete" and result["shutdown_incomplete"]
            assert code != 0 and not ex._finalized
            assert "queue" not in order and "finalized" not in order
            assert any(w["thread_alive"] for w in ctx.sink_health())
            ex.add_finalized_callback(lambda: (order.append("late"), late_done.set()))
            ex.stop()
            ex.stop()
        elif mode == "normal":
            assert code == 0 and result["delivery_status"] == "complete"
        elif mode == "stats":
            assert code and "queue_stats" in result["missing_evidence"]
        else:
            assert code and result["shutdown_incomplete"] and result["delivery_status"] == "incomplete"
    finally:
        release.set()
        event_release.set()
        assert finalized.wait(3)
    ctx.close()
    assert not late_reads and not any(w["thread_alive"] for w in ctx.sink_health())
    assert order.count("fast") == order.count("slow") == order.count("queue") == order.count("finalized") == 1
    assert order.index("slow") < order.index("queue") < order.index("finalized")
    assert calls == ([] if mode == "idle" else ["fast", "slow"])
    if mode in ("active", "idle", "dispatcher"):
        assert late_done.wait(2)
        assert order[-1] == "late" and ex.result.shutdown_incomplete
        assert ex.result.delivery_status == "incomplete"


def test_process_waits_for_sink_after_nonzero_worker_result(tmp_path):
    # 子进程的主线程写出退出码后立即返回。只有实际存活的收尾线程能保证后续回调。
    child = """
import sys, time
from pathlib import Path
from unittest.mock import patch
from strider.control.worker_entry import _execute_worker_detailed
from strider.core.runtime import PipelineConfig, RuntimeConfig, RuntimeContext, RuntimeExecutor
from strider.core.serialization import ParserRegistry
from strider.pipelines import BasePipeline
from strider.queue.base import InMemoryLeaseQueue

root = Path(sys.argv[1])
class Sink(BasePipeline):
    def save_items(self, table, rows):
        return True
    def close(self):
        deadline = time.monotonic() + 8
        while not (root / 'release').exists():
            assert time.monotonic() < deadline
            time.sleep(0.01)
        (root / 'closed').touch()

ctx = RuntimeContext(RuntimeConfig(spider_name='process', thread_count=1,
    pipeline=PipelineConfig(sink_close_timeout_seconds=0.05)), run_id='r',
    parser_registry=ParserRegistry([]), pipelines=[Sink()], queue=InMemoryLeaseQueue())
executor = RuntimeExecutor(ctx)
executor.add_finalized_callback((root / 'finalized').touch)
with patch('strider.control.worker_entry._load_target', return_value=lambda **kw: executor):
    code, _, _, result = _execute_worker_detailed('test', 'r', {})
assert code and result['shutdown_incomplete'] and result['delivery_status'] == 'incomplete'
(root / 'returned').touch()
sys.exit(code)
"""
    with subprocess.Popen([sys.executable, "-c", child, str(tmp_path)]) as process:
        try:
            deadline = time.monotonic() + 8
            while not (tmp_path / "returned").exists():
                assert process.poll() is None and time.monotonic() < deadline
                time.sleep(0.01)
            with pytest.raises(subprocess.TimeoutExpired):
                process.wait(timeout=0.1)
            assert not (tmp_path / "finalized").exists()
        finally:
            (tmp_path / "release").touch()
        assert process.wait(timeout=5) != 0
        assert (tmp_path / "closed").exists() and (tmp_path / "finalized").exists()


@pytest.mark.parametrize("failure", ["normal", "coordinator", "first", "last", "client", "all", "execution"])
def test_partition_close_all_components_before_finalized(failure):
    from unittest.mock import Mock
    from strider.queue.partitioned import PartitionedQueueBackend

    queue = PartitionedQueueBackend.in_memory(num_partitions=2, enable_priority_fairness=False)
    queue._owned_redis_client = Mock()
    closed, callbacks, late_reads = [], [], []
    stats = queue.stats

    def read():
        if closed:
            late_reads.append(tuple(closed))
        return stats()

    def closer(name):
        def close():
            closed.append(name)
            if failure in (name, "all", "execution"):
                raise RuntimeError("failed " + name)
        return close

    queue.stats = read
    for obj, name in zip((queue.coordinator, *queue._all_shards, queue._owned_redis_client),
                         ("coordinator", "first", "last", "client")):
        obj.close = closer(name)
    ctx = RuntimeContext(RuntimeConfig(spider_name="exit", thread_count=1),
                         run_id="r", parser_registry=ParserRegistry([]), queue=queue, pipelines=[])
    ex = RuntimeExecutor(ctx)
    if failure == "execution":
        ex.ensure_parsers_started = Mock(side_effect=ValueError("parser startup"))
    ex.add_finalized_callback(lambda: callbacks.append((tuple(closed), ex.result)))
    code, _, error, result = worker_result(ex)
    assert closed == ["coordinator", "first", "last", "client"]
    if failure == "normal":
        assert not code and result["delivery_status"] == "complete"
    else:
        assert code == 1 and result["shutdown_incomplete"] and ctx.resource_close_failed
        assert result["delivery_status"] == ("failed" if failure == "execution" else "incomplete")
        if failure == "execution":
            assert result["execution_status"] == "failed" and "parser startup" in error
    ex.stop()
    ex.stop()
    ctx.close()
    ex.add_finalized_callback(lambda: callbacks.append((tuple(closed), ex.result)))
    assert not late_reads and callbacks == [(tuple(closed), ex.result)] * 2
    assert ex._finalized and not any(w.is_alive() for w in ex._workers)


def test_partition_close_errors_report_every_component_and_close_once():
    from strider.queue.partitioned import PartitionedQueueBackend

    q = PartitionedQueueBackend.in_memory(num_partitions=2, enable_priority_fairness=False)
    with patch.object(q.coordinator, "close", side_effect=ValueError("coord failed")) as coord, \
            patch.object(q._all_shards[0], "close", side_effect=RuntimeError("zero failed")) as first, \
            patch.object(q._all_shards[1], "close", side_effect=RuntimeError("one failed")) as last:
        for _ in range(2):
            with pytest.raises(RuntimeError) as failure:
                q.close()
            assert all(name in str(failure.value) for name in (
                "coordinator", "coord failed", "shard[0]", "zero failed", "shard[1]", "one failed"))
        for close in (coord, first, last):
            close.assert_called_once()


def test_partitioned_worker_process_exit_reports_incomplete():
    child = """
import sys
from unittest.mock import patch
from strider.control.worker_entry import _execute_worker_detailed
from strider.core.runtime import RuntimeConfig, RuntimeContext, RuntimeExecutor
from strider.queue.partitioned import PartitionedQueueBackend

q = PartitionedQueueBackend.in_memory(num_partitions=2)
ex = RuntimeExecutor(RuntimeContext(RuntimeConfig(spider_name="partitioned"),
                                   queue=q, pipelines=[], run_id="r"))
with patch.object(q.coordinator, "close", side_effect=RuntimeError("coord")), \\
        patch('strider.control.worker_entry._load_target', return_value=lambda **kw: ex):
    code, _, _, result = _execute_worker_detailed("test", "r", {})
assert result["shutdown_incomplete"] and result["delivery_status"] == "incomplete"
print("completed cleanup", ex._finalized)
sys.exit(code)
"""
    result = subprocess.run([sys.executable, "-B", "-c", child], capture_output=True, text=True, timeout=10)
    assert result.returncode == 1 and "completed cleanup True" in result.stdout, result.stderr


def test_concurrent_partition_close_waits_for_same_failure():
    from concurrent.futures import ThreadPoolExecutor
    from strider.queue.partitioned import PartitionedQueueBackend

    q = PartitionedQueueBackend.in_memory(num_partitions=1, enable_priority_fairness=False)
    entered, release, second = threading.Event(), threading.Event(), threading.Event()

    def slow():
        entered.set()
        assert release.wait(4)
        raise RuntimeError("late failure")

    def follow():
        second.set()
        q.close()

    with patch.object(q.coordinator, "close", side_effect=slow) as coord, \
            patch.object(q._all_shards[0], "close") as shard, ThreadPoolExecutor(2) as pool:
        first = pool.submit(q.close)
        try:
            assert entered.wait(2)
            another = pool.submit(follow)
            assert second.wait(2) and not another.done()
        finally:
            release.set()
        for task in (first, another):
            with pytest.raises(RuntimeError, match="late failure"):
                task.result(timeout=2)
        coord.assert_called_once()
        shard.assert_called_once()


def test_worker_process_waits_for_blocked_dispatcher_without_sinks(tmp_path):
    child = """
import sys, time
from pathlib import Path
from unittest.mock import patch
from strider.control.worker_entry import _execute_worker_detailed
from strider.core.events import PostCommitEvent
from strider.core.runtime import RuntimeConfig, RuntimeContext, RuntimeExecutor
from strider.queue.partitioned import PartitionedQueueBackend

root = Path(sys.argv[1])
def block(event):
    (root / 'entered').touch()
    deadline = time.monotonic() + 8
    while not (root / 'release').exists():
        assert time.monotonic() < deadline
        time.sleep(0.01)

q = PartitionedQueueBackend.in_memory(num_partitions=1)
def close():
    (root / 'closed').touch(exist_ok=False)
    raise RuntimeError("coordinator failure")
q.coordinator.close = close
ctx = RuntimeContext(RuntimeConfig(spider_name="dispatcher", event_outbox_drain_timeout_seconds=0.1),
                     run_id="r", event_handlers={"blocked": block}, queue=q, pipelines=[])
ctx.stage_runtime_events([PostCommitEvent("blocked")])
ex = RuntimeExecutor(ctx)
ex.add_finalized_callback(lambda: (root / 'finalized').write_text(
    str(ctx.resource_close_failed and ex.result.shutdown_incomplete)))
with patch('strider.control.worker_entry._load_target', return_value=lambda **kw: ex):
    code, _, _, result = _execute_worker_detailed('test', 'r', {})
assert code == 1 and result['shutdown_incomplete'] and (root / 'entered').exists()
(root / 'returned').touch()
sys.exit(code)
"""
    with subprocess.Popen([sys.executable, "-B", "-c", child, str(tmp_path)]) as process:
        try:
            deadline = time.monotonic() + 8
            while not (tmp_path / "returned").exists():
                assert process.poll() is None and time.monotonic() < deadline
                time.sleep(0.01)
            with pytest.raises(subprocess.TimeoutExpired):
                process.wait(timeout=0.2)
            assert not (tmp_path / "closed").exists()
        finally:
            (tmp_path / "release").touch()
        assert process.wait(timeout=5) == 1
        assert (tmp_path / "closed").exists() and (tmp_path / "finalized").read_text() == "True"


def test_stop_and_close_immediately_after_start_run():
    entered, release = threading.Event(), threading.Event()
    queue = InMemoryLeaseQueue()
    callbacks = []

    class Paused(RuntimeExecutor):
        def run_blocking(self, *, seed=True):
            entered.set()
            assert release.wait(4)
            super().run_blocking(seed=seed)

    ctx = RuntimeContext(RuntimeConfig(spider_name="startup"), queue=queue, pipelines=[])
    executor = Paused(ctx)
    executor.add_finalized_callback(lambda: callbacks.append(executor.result))
    with patch.object(queue, "close", wraps=queue.close) as close:
        handle = executor.start_run(seed=False)
        try:
            assert entered.wait(2)
            handle.stop()
            ctx.close()
            assert not close.called
        finally:
            release.set()
            handle.join(timeout=3)
        assert not handle.is_alive() and handle.result().execution_status == "stopped"
        close.assert_called_once()
    assert callbacks == [handle.result()]


def test_failed_thread_start_does_not_prevent_context_cleanup():
    queue = InMemoryLeaseQueue()
    ctx = RuntimeContext(RuntimeConfig(spider_name="startup"), queue=queue, pipelines=[])
    executor = RuntimeExecutor(ctx)
    with patch.object(queue, "close", wraps=queue.close) as close:
        try:
            with patch.object(threading.Thread, "start", side_effect=RuntimeError("start failed")):
                with pytest.raises(RuntimeError, match="start failed"):
                    executor.start_run()
        finally:
            ctx.close()
        close.assert_called_once()
