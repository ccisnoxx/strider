"""第六轮 T4，只有队列确认的失败才能终结请求树。"""
from dataclasses import replace
from threading import Event
from unittest.mock import patch

import pytest

from test_review3_stage1_queue import queue_redis  # noqa: F401
from test_review6_tasks import setup_runner
from strider.core.runtime import ParserWorker
from strider.queue.base import QueueConnectionError, QueueState


def test_late_unknown_parser_cannot_kill_reclaimed_root(queue_redis):
    runner, q, source, seen = setup_runner("memory", queue_redis)
    now = [100.0]
    q._clock = lambda: now[0]
    old, new = [ParserWorker(name, runner.context, Event()) for name in ("old", "new")]
    try:
        task = source.claim_tasks()[0]
        runner._dispatch_task_record(task)
        lease = q.claim("old", lease_seconds=1)[0]
        now[0] += 2
        assert q.reap_expired(retry_delay_seconds=0) == (1, 0)
        fresh = q.claim("new")[0]
        assert fresh.lease_token != lease.lease_token
        with patch.object(q, "nack", wraps=q.nack) as nack:
            old.process_lease(replace(lease, payload=lease.payload.replace("Roots", "Missing")))
            assert nack.call_count == 1
        assert runner.dispatch_store.get_node_owner("r", "target")[2] == "PENDING"
        assert source.get_task_lease_state(task.task_id)[:2] == (2, task.lease_token)
        assert runner.context.stale_count == 1 and not runner.context.failed_count
        assert runner.context.get_delivery_evidence() == (0, 0, 0)
        new.process_lease(fresh)
        assert q.stats().dead == 0 and q.get_request_state("target") == QueueState.SUCCEEDED
        assert runner.dispatch_store.get_node_owner("r", "target")[2] == "SUCCEEDED"
        assert source.get_task_lease_state(task.task_id)[0] == 1 and len(seen) == 1
    finally:
        old._close_owned_resources()
        new._close_owned_resources()
        runner._close_seed_parsers()
        runner.context.close()


@pytest.mark.parametrize("kind", ["memory", "redis", "partitioned"])
@pytest.mark.parametrize("response", ["retry", "dead", "unknown", "no_reply", "lost_dead", "callback", "new_generation"])
def test_nack_outcome_matches_confirmed_lease(kind, response, queue_redis):
    runner, q, source, _ = setup_runner(kind, queue_redis)
    worker = ParserWorker("one", runner.context, Event())
    ctx = runner.context
    original = q.nack

    def nack(rid, token, **kw):
        if response == "retry":
            return original(rid, token, delay_seconds=0)
        if response == "unknown":
            return 9
        if response == "no_reply":
            raise QueueConnectionError("before write")
        assert original(rid, token, **kw) == 2
        if response == "new_generation":
            assert q.delete_dead_letter(rid)
            assert q.enqueue(rid, "{}")
            assert original(rid, q.claim("other")[0].lease_token, force_dead=True) == 2
        if response in ("lost_dead", "new_generation"):
            raise QueueConnectionError("after write")
        return 2

    def owner():
        return runner.dispatch_store.get_node_owner("r", "target")[2]

    try:
        task = source.claim_tasks()[0]
        runner._dispatch_task_record(task)
        lease = q.claim("one")[0]
        with patch.object(q, "nack", side_effect=nack), patch.object(
            ctx, "_on_task_finished", wraps=ctx._on_task_finished,
            side_effect=RuntimeError("callback interrupted") if response == "callback" else None
        ) as notify:
            worker.process_lease(replace(lease, payload="{"))
            assert notify.call_count == int(response in ("dead", "lost_dead", "callback"))
        if response == "callback":
            assert owner() == "PENDING" and q.get_delivery_receipt("target").tree_pending
            assert runner._reconcile_orphaned_tracked_requests() == 1
        if response in ("dead", "lost_dead", "callback"):
            assert owner() == "DEAD" and source.get_task_lease_state(task.task_id)[0] == -1
            assert ctx.failed_count == 1 and ctx.get_delivery_evidence()[0] == 1
            assert q.get_delivery_receipt("target") is None
            for _ in range(2):
                assert not runner._reconcile_orphaned_tracked_requests()
        else:
            assert owner() == "PENDING" and source.get_task_lease_state(task.task_id)[0] == 2
            assert ctx.get_delivery_evidence()[0] == 0
            if response == "new_generation":
                new_receipt = q.get_delivery_receipt("target")
                assert new_receipt.generation != lease.generation
                assert ctx.notify_task_finished("target", "dead", lease_token=lease.lease_token)
                assert ctx.get_delivery_evidence()[0] == 0 and owner() == "PENDING"
                assert not runner._reconcile_orphaned_tracked_requests()
                assert q.delete_dead_letter("target")
                assert q.get_delivery_receipt("target") == new_receipt
                for _ in range(2):
                    assert not runner._reconcile_orphaned_tracked_requests()
                    assert owner() == "PENDING" and source.get_task_lease_state(task.task_id)[0] == 2
            if response == "retry":
                worker.process_lease(q.claim("retry")[0])
                assert owner() == "SUCCEEDED"
            else:
                assert ctx.failed_count == 0
    finally:
        worker._close_owned_resources()
        runner._close_seed_parsers()
        ctx.close()


def test_delayed_unknown_nack_after_success_does_not_reopen_confirmation(queue_redis):
    runner, queue, source, _ = setup_runner("memory", queue_redis)
    now = [10.0]
    queue._clock = lambda: now[0]
    first = ParserWorker("old", runner.context, Event())
    second = ParserWorker("new", runner.context, Event())
    try:
        task = source.claim_tasks()[0]
        runner._dispatch_task_record(task)
        lease = queue.claim("old", lease_seconds=1)[0]

        def delayed(*a, **kw):
            now[0] += 2
            assert queue.reap_expired(retry_delay_seconds=0) == (1, 0)
            second.process_lease(queue.claim("new")[0])
            raise QueueConnectionError("old reply lost")

        with patch.object(queue, "nack", side_effect=delayed):
            first.process_lease(replace(lease, payload="{"))
        assert source.get_task_lease_state(task.task_id)[0] == 1
        assert runner.executor._compute_run_result("succeeded")[0].is_complete
    finally:
        first._close_owned_resources()
        second._close_owned_resources()
        runner._close_seed_parsers()
        runner.context.close()


@pytest.mark.parametrize("kind", ["memory", "redis", "partitioned"])
def test_other_reaped_request_cannot_preempt_failed_hook(kind, queue_redis):
    import uuid
    from concurrent.futures import ThreadPoolExecutor

    from strider.core.base_parser import BaseParser
    from strider.core.events import TaskStateEvent
    from strider.core.runtime import RetryConfig, RuntimeConfig
    from strider.core.serialization import ParserRegistry
    from strider.core.task_runtime import InMemoryTaskSource, TaskBatchRunner
    from strider.network.request import Request
    from strider.queue.base import InMemoryLeaseQueue
    from strider.queue.partitioned import PartitionedQueueBackend
    from strider.queue.redis_lease import RedisLeaseQueue

    name = "hook_" + uuid.uuid4().hex
    if kind == "memory":
        queue = InMemoryLeaseQueue()
    elif kind == "redis":
        queue = RedisLeaseQueue(name, redis_client=queue_redis)
    else:
        queue = PartitionedQueueBackend.redis(name, num_partitions=2, redis_client=queue_redis)
    entered, release, reaped = Event(), Event(), Event()

    class Parser(BaseParser):
        def start_requests(self, task):
            yield Request("https://example.invalid/target", request_id="target", auto_request=False,
                          task_id=task.id)

        def parse(self, request, response):
            raise ValueError("recovered in failed_request")

        def failed_request(self, request, response, e):
            entered.set()
            assert release.wait(5)
            yield TaskStateEvent(request.task_id, state=1)

    source = InMemoryTaskSource([{"id": "1"}])
    runner = TaskBatchRunner(RuntimeConfig(spider_name="hook", queue_id=name, thread_count=1,
        retry=RetryConfig(max_retries=0, reap_interval_seconds=0.02)), run_id="r",
        task_source=source, queue=queue, pipelines=[],
        parser_registry=ParserRegistry([Parser()]), check_task_interval=0.01)
    method = "_reap_expired_detailed" if hasattr(queue, "_reap_expired_detailed") else "reap_expired"
    reap = getattr(queue, method)

    def tick(**kwargs):
        if queue.get_request_state("other") == QueueState.DEAD:
            reaped.set()  # 上一轮回收的所有通知已送达。
        return reap(**kwargs)

    assert queue.enqueue("other", "{}", max_retries=0)
    assert queue.claim("orphan", lease_seconds=0.25)
    with patch.object(queue, method, side_effect=tick), ThreadPoolExecutor(1) as pool:
        done = pool.submit(runner.run_blocking)
        try:
            assert entered.wait(3) and reaped.wait(2)
            assert queue.get_request_state("target") == QueueState.DEAD
            assert runner.dispatch_store.get_node_owner("r", "target")[2] == "PENDING"
            assert source.get_state("1") == 2
            release.set()
            done.result(timeout=5)
        finally:
            release.set()
            runner.stop()
    assert source.get_state("1") == 1
    assert runner.result.source_succeeded == 1 and runner.result.source_failed == 0
