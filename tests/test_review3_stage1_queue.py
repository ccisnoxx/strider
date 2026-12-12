"""第三轮阶段一：发布恢复和请求树完整性，不以旧故障消失代替业务验收。"""
import shutil
import socket
import subprocess
import time
import uuid
from threading import Event
from unittest.mock import patch

import pytest
import redis

from strider.core.base_parser import BaseParser
from strider.core.events import EventOutboxDispatcher, InMemoryEventOutboxStore
from strider.core.runtime import ParserWorker, RetryConfig, RuntimeConfig, RuntimeContext, RuntimeExecutor
from strider.core.serialization import ParserRegistry
from strider.core.task_dispatch import InMemoryTaskDispatchStore
from strider.core.task_runtime import InMemoryTaskSource, TaskBatchRunner
from strider.network.request import Request
from strider.queue.base import InMemoryLeaseQueue, QueueConnectionError, QueueGovernanceConfig
from strider.queue.partitioned import PartitionedQueueBackend


@pytest.fixture(scope="module")
def queue_redis(tmp_path_factory):
    executable = shutil.which("redis-server")
    if executable is None:
        pytest.skip("redis-server unavailable")
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    process = subprocess.Popen([executable, "--bind", "127.0.0.1", "--port", str(port), "--save", "", "--appendonly", "no",
                                "--dir", str(tmp_path_factory.mktemp("review3_queue"))],
                               stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    client = redis.Redis(host="127.0.0.1", port=port)
    try:
        for _ in range(100):
            try:
                if client.ping():
                    break
            except redis.ConnectionError:
                time.sleep(0.01)
        else:
            pytest.fail("isolated Redis failed to start")
        yield client
    finally:
        client.close()
        process.terminate()
        process.wait(timeout=5)


def make_queue(kind, client, now=None, capacity=1):
    options = dict(num_partitions=1, enable_priority_fairness=False,
                   governance=QueueGovernanceConfig(max_queue_size=capacity))
    if kind == "redis":
        return PartitionedQueueBackend.redis("review3_" + uuid.uuid4().hex, redis_client=client, **options)
    return PartitionedQueueBackend.in_memory(clock=lambda: now[0] if now else time.time(), **options)


class ChildFailure(BaseParser):
    def start_requests(self, task):
        yield Request("https://example.invalid/p", request_id="p", auto_request=False)

    def parse(self, request, response):
        if request.request_id == "p":
            yield Request("https://example.invalid/c", request_id="c", auto_request=False)
        else:
            raise RuntimeError("expected child failure")


def make_runner(queue, source=None, box=None, tree=None):
    runner = TaskBatchRunner(RuntimeConfig(spider_name="review3", thread_count=1,
                                       retry=RetryConfig(max_retries=0)),
                           run_id="r", queue=queue, pipelines=[], task_source=source or InMemoryTaskSource([{"id": "t"}]),
                           parser_registry=ParserRegistry([ChildFailure()]),
                           dispatch_store=tree or InMemoryTaskDispatchStore(), event_outbox=box or InMemoryEventOutboxStore())
    runner.context._on_events_staged = lambda: None
    return runner


def close_runner(runner, worker):
    worker._close_owned_resources()
    runner._close_seed_parsers()
    runner.context.close()


@pytest.mark.parametrize("kind", ["memory", "redis"])
def test_q1_lost_confirmation_recovers_child_and_propagates_failure(kind, queue_redis):
    now = [100.0]
    queue = make_queue(kind, queue_redis, now)
    box = InMemoryEventOutboxStore(clock=lambda: now[0])
    runner = make_runner(queue, box=box)
    worker = ParserWorker("w", runner.context, Event())
    dispatcher = EventOutboxDispatcher(box, runner.context.event_handlers, retry_backoff_seconds=0)
    try:
        runner._dispatch_task_record(runner.task_source.claim_tasks()[0])
        worker.process_lease(queue.claim("w")[0])
        assert runner.task_source.get_state("t") == 2
        with patch.object(queue.coordinator, "confirm_published", side_effect=QueueConnectionError("lost reply")):
            dispatcher.drain_once()
        assert box.stats()["pending"] == 1
        assert runner.task_source.get_state("t") == 2
        now[0] += 1
        dispatcher.drain_once()
        child = queue.claim("w")
        assert [lease.request_id for lease in child] == ["c"]
        worker.process_lease(child[0])
        assert runner.task_source.get_state("t") == -1
        assert box.stats()["succeeded"] == 1
        assert queue.coordinator.active_count() == 0
    finally:
        close_runner(runner, worker)


@pytest.mark.parametrize("failed_reads", [1, 2])
def test_q2_outbox_unknown_never_prunes_valid_dependency(failed_reads):
    queue = InMemoryLeaseQueue(governance=QueueGovernanceConfig(max_queue_size=1))
    source, box, tree = InMemoryTaskSource([{"id": "t"}]), InMemoryEventOutboxStore(), InMemoryTaskDispatchStore()
    a, b = make_runner(queue, source, box, tree), make_runner(queue, source, box, tree)
    worker = ParserWorker("w", a.context, Event())
    worker_b = ParserWorker("wb", b.context, Event())
    original = box.get_event
    reads = []

    def transient(event_id):
        reads.append(event_id)
        if len(reads) <= failed_reads:
            raise ConnectionError("temporary outbox read failure")
        return original(event_id)

    try:
        a._dispatch_task_record(source.claim_tasks()[0])
        worker.process_lease(queue.claim("w")[0])
        with patch.object(box, "get_event", side_effect=transient):
            b._reconcile_orphaned_tracked_requests()
        assert source.get_state("t") == 2
        EventOutboxDispatcher(box, b.context.event_handlers, retry_backoff_seconds=0).drain_once()
        child = queue.claim("wb")[0]
        worker_b.process_lease(child)
        assert source.get_state("t") == -1
    finally:
        close_runner(a, worker)
        close_runner(b, worker_b)


@pytest.mark.parametrize("kind", ["memory", "redis"])
@pytest.mark.parametrize("confirmed", [False, True])
def test_q3_restart_finishes_staged_publish_exactly_once(kind, confirmed, queue_redis):
    queue = make_queue(kind, queue_redis)
    shard = queue._partitions[0]["all"]
    seen = []

    class One(BaseParser):
        def parse(self, request, response):
            seen.append(request.request_id)
            return []

    class Crash(BaseException):
        pass

    target = (shard, "activate_staged_publish") if confirmed else (queue.coordinator, "confirm_published")
    with pytest.raises(Crash), patch.object(*target, side_effect=Crash()):
        queue.enqueue_request(Request("https://example.invalid/one", parser_name="One", auto_request=False),
                              request_id="one", run_id="r")
    ctx = RuntimeContext(RuntimeConfig(spider_name="restart", thread_count=1), queue=queue, run_id="r",
                         pipelines=[], parser_registry=ParserRegistry([One()]))
    executor = RuntimeExecutor(ctx)
    sample = queue.coordinator.sample_active_routes
    pages = []

    def empty_first_page(**kwargs):
        # Startup and the first idle pass can both miss a reservation in
        # paginated coordinator scans. An empty sample is not an empty queue.
        pages.append(1)
        return [] if len(pages) <= 4 else sample(**kwargs)

    with patch.object(queue.coordinator, "sample_active_routes", side_effect=empty_first_page):
        executor.run_blocking(seed=False)
    assert seen == ["one"]
    assert executor.result.delivery_status == "complete"
    assert queue.is_completed("one")
    assert queue.coordinator.active_count() == 0
    assert shard.get_staged_publish_epoch("one") is None


@pytest.mark.parametrize("kind", ["memory", "redis"])
def test_recovery_completes_live_producer_same_epoch_without_stealing(kind, queue_redis):
    queue = make_queue(kind, queue_redis)
    shard = queue._partitions[0]["all"]
    original = queue.coordinator.confirm_published
    epochs = []

    def recovery(request_id, **kwargs):
        epochs.append(kwargs["expected_epoch"])
        if len(epochs) == 1:
            queue.recover_pending_publishes()
        return original(request_id, **kwargs)

    with patch.object(queue.coordinator, "confirm_published", side_effect=recovery):
        assert queue.enqueue("one", "{}")
    assert len(set(epochs)) == 1
    lease = queue.claim("w")
    assert len(lease) == 1
    assert queue.ack("one", lease[0].lease_token)
    assert queue.claim("w") == []
    assert shard.get_staged_publish_epoch("one") is None


def test_q1_outbox_success_alone_never_proves_child_delivery():
    q = InMemoryLeaseQueue(governance=QueueGovernanceConfig(max_queue_size=1))
    source, box, tree = InMemoryTaskSource([{"id": "t"}]), InMemoryEventOutboxStore(), InMemoryTaskDispatchStore()
    a, b = make_runner(q, source, box, tree), make_runner(q, source, box, tree)
    worker = ParserWorker("a", a.context, Event())
    try:
        a._dispatch_task_record(source.claim_tasks()[0])
        worker.process_lease(q.claim("a")[0])
        # Persist the old broken publisher's ACK without any request evidence.
        event, = box.claim_events(worker_id="old")
        assert box.ack_event(event.event.event_id, event.lease_token)
        assert b._reconcile_orphaned_tracked_requests() == 1
        assert tree.get_node_owner("r", "c")[2] == "DEAD"
        assert source.get_state("t") == -1
    finally:
        close_runner(a, worker)
        b.context.close()
