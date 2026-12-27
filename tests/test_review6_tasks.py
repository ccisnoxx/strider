"""第六轮，根请求不能借用其他请求的终态。"""
import uuid

import pytest

from test_mysql8_integration import mysql_test_cfg  # noqa: F401
from test_review3_stage1_queue import queue_redis  # noqa: F401
from strider.core.base_parser import BaseParser
from strider.core.runtime import RuntimeConfig
from strider.core.serialization import ParserRegistry
from strider.core.task_runtime import InMemoryTaskSource, RedisTaskSource, TaskBatchRunner
from strider.network.request import Request
from strider.queue.base import InMemoryLeaseQueue
from strider.queue.partitioned import PartitionedQueueBackend
from strider.queue.redis_lease import RedisLeaseQueue


class Roots(BaseParser):
    def start_requests(self, task):
        yield Request("https://example.invalid/target", request_id="target", auto_request=False)

    def parse(self, request, response):
        self.seen.append(request.url)
        return []


def setup_runner(kind, client, governance=None, *, event_outbox=None):
    name = "task6_" + uuid.uuid4().hex
    if kind == "memory":
        q = InMemoryLeaseQueue(governance=governance)
        source = InMemoryTaskSource([{"id": "source"}])
    else:
        source = RedisTaskSource(name, redis_client=client)
        source.add_tasks([{"id": "source"}])
        if kind == "redis":
            q = RedisLeaseQueue(name, redis_client=client, governance=governance)
        else:
            q = PartitionedQueueBackend.redis(name, num_partitions=2, redis_client=client, governance=governance)
    parser = Roots()
    parser.seen = []
    r = TaskBatchRunner(RuntimeConfig(spider_name="task6", thread_count=1), run_id="r",
                        task_source=source, queue=q, pipelines=[], event_outbox=event_outbox,
                        parser_registry=ParserRegistry([parser]), check_task_interval=0.01)
    return r, q, source, parser.seen


@pytest.mark.parametrize("kind", ["memory", "redis", "partitioned"])
def test_delayed_foreign_request_cannot_settle_new_source(kind, queue_redis):
    runner, q, source, seen = setup_runner(kind, queue_redis)
    q.enqueue_request(Request("https://example.invalid/different", parser_name="Roots",
                              auto_request=False), request_id="target", run_id="r", delay_seconds=0.25)
    runner.run_blocking()
    assert seen == ["https://example.invalid/different"]
    assert runner.result.source_succeeded == 0
    assert runner.result.source_failed == 1
    assert runner.result.delivery_status != "complete"


@pytest.mark.parametrize("kind", ["memory", "redis", "partitioned"])
@pytest.mark.parametrize("state", ["active", "leased", "completed", "dead", "uncertain", "early_ack", "other_root"])
def test_foreign_or_unverified_publication(kind, state, queue_redis):
    from unittest.mock import patch
    runner, q, source, seen = setup_runner(kind, queue_redis)
    try:
        if state == "other_root":
            q.enqueue("target", "{}", _root_identity="different-task")
        else:
            q.enqueue("target", "{}")
        if state in ("leased", "completed", "dead", "uncertain"):
            lease = q.claim("first")[0]
            if state == "completed":
                assert q.ack("target", lease.lease_token)
            elif state == "uncertain":
                from strider.queue.base import UncertaintyRecord
                assert q.record_uncertainty("target", lease.lease_token, UncertaintyRecord(
                    "r", "target", "p", "chunk", "table", "digest", "unconfirmed"))
            elif state == "dead":
                assert q.nack("target", lease.lease_token, force_dead=True) == 2
        publish = q.enqueue

        def early(*args, **kwargs):
            if state == "early_ack":
                lease = q.claim("other")[0]
                assert runner.context.resolve_task_context("target") is None
                assert q.ack("target", lease.lease_token)
                assert not runner.context.notify_task_finished("target", "succeeded")
            return publish(*args, **kwargs)

        with patch.object(q, "enqueue", side_effect=early):
            task = source.claim_tasks()[0]
            runner._dispatch_task_record(task)
        assert source.get_task_lease_state(task.task_id)[0] == -1
        assert not seen
    finally:
        runner._close_seed_parsers()
        runner.context.close()


@pytest.mark.parametrize("kind", ["memory", "redis", "partitioned"])
@pytest.mark.parametrize("completed", [False, True])
@pytest.mark.parametrize("ttl", [0, 86400])
def test_lost_publish_response_can_resume_same_identity(kind, completed, queue_redis, ttl):
    from unittest.mock import patch
    from strider.queue.base import QueueConnectionError, QueueGovernanceConfig
    runner, q, source, seen = setup_runner(kind, queue_redis, QueueGovernanceConfig(
        completed_tombstone_ttl_seconds=ttl))
    publish = q.enqueue

    def lost(*args, **kwargs):
        assert publish(*args, **kwargs)
        if completed:
            lease = q.claim("other")[0]
            assert q.ack("target", lease.lease_token)
        raise QueueConnectionError("lost response")

    try:
        first = source.claim_tasks()[0]
        with patch.object(q, "enqueue", side_effect=lost):
            runner._dispatch_task_record(first)
        assert source.get_task_lease_state(first.task_id)[0] == 0
        runner._dispatch_task_record(source.claim_tasks()[0])
        assert source.get_task_lease_state(first.task_id)[0] == (1 if completed else 2)
        if not completed:
            assert len(q.claim("new", count=2)) == 1
        if completed and not ttl:
            assert not q.claim("late") and not q.inspect_task_root("target")[1]
        else:
            assert q.inspect_task_root("target")[1]
    finally:
        runner._close_seed_parsers()
        runner.context.close()


@pytest.mark.parametrize("kind", ["memory", "redis", "partitioned"])
def test_direct_execution_without_completion_tombstones(kind, queue_redis):
    from strider.queue.base import QueueGovernanceConfig
    runner, q, source, seen = setup_runner(
        kind, queue_redis, QueueGovernanceConfig(completed_tombstone_ttl_seconds=0))
    runner.run_blocking()
    assert not q.is_completed("target")
    assert seen == ["https://example.invalid/target"]
    assert runner.result.source_succeeded == 1
    assert runner.result.delivery_status == "complete"


def test_partitioned_root_ttl_begins_after_ack(queue_redis):
    import time
    from strider.queue.base import QueueGovernanceConfig, QueueState
    name = "ttl_" + uuid.uuid4().hex
    options = dict(redis_client=queue_redis, num_partitions=2,
                   governance=QueueGovernanceConfig(completed_tombstone_ttl_seconds=0.3))
    q = PartitionedQueueBackend.redis(name, **options)
    assert q.enqueue("x", "{}", _root_identity="owner")
    lease = q.claim("worker")[0]
    time.sleep(0.4)
    assert q.inspect_task_root("x") == (QueueState.LEASED, "owner")
    assert q.ack("x", lease.lease_token)
    for _ in range(2):
        reopened = PartitionedQueueBackend.redis(name, **options)
        assert reopened.inspect_task_root("x") == (QueueState.SUCCEEDED, "owner")


@pytest.mark.parametrize("kind", ["memory", "redis"])
def test_late_unowned_notification_cannot_finish_new_tree(kind, queue_redis):
    from concurrent.futures import ThreadPoolExecutor
    import threading
    from unittest.mock import patch
    runner, queue, source, seen = setup_runner(kind, queue_redis)
    task = source.claim_tasks()[0]
    store = runner.dispatch_store
    original = store.get_node_owner
    paused, release = threading.Event(), threading.Event()

    def pause_after_read(*args):
        owner = original(*args)
        if not paused.is_set():
            assert owner is None
            paused.set()
            assert release.wait(5)
        return owner

    try:
        with ThreadPoolExecutor(1) as pool, patch.object(store, "get_node_owner", side_effect=pause_after_read):
            future = pool.submit(runner._on_request_finished, "target", "succeeded")
            try:
                assert paused.wait(5)
                runner._dispatch_task_record(task)
            finally:
                release.set()
            future.result(5)
        assert store.get_node_owner("r", "target")[2] == "PENDING"
        assert store.finish_node("r", "target", "succeeded", expected_dispatch_id="old").action == "none"
        assert store.get_node_owner("r", "target")[2] == "PENDING"
        assert source.get_task_lease_state(task.task_id)[0] == 2
        assert queue.claim("worker")[0].request_id == "target"
    finally:
        runner._close_seed_parsers()
        runner.context.close()


def test_boolean_only_queue_cannot_attest_foreign_ack(queue_redis):
    from unittest.mock import patch
    runner, q, source, seen = setup_runner("memory", queue_redis)
    try:
        assert q.enqueue("target", "{}")
        original = q.enqueue

        def before_publish(*args, **kwargs):
            assert q.ack("target", q.claim("old")[0].lease_token)
            assert not runner.context.notify_task_finished("target", "succeeded")
            return original(*args, **kwargs)

        with patch.object(q, "inspect_task_root", None), patch.object(q, "enqueue", side_effect=before_publish):
            task = source.claim_tasks()[0]
            runner._dispatch_task_record(task)
        assert source.get_task_lease_state(task.task_id)[0] == -1
        assert not seen
    finally:
        runner._close_seed_parsers()
        runner.context.close()


def test_reused_id_two_targets_interrupted_then_resumed(queue_redis):
    import threading
    from strider.core.events import PostCommitEvent, RedisEventOutboxStore
    from strider.core.runtime import ParserWorker, PipelineConfig, RetryConfig, RuntimeContext
    from strider.pipelines import BasePipeline
    from strider.pipelines.receipt import InMemoryReceiptStore
    from strider.queue.base import QueueGovernanceConfig, QueueState
    from test_review6_queue import wait_expired
    from test_review6_sink import updates

    name = "combo_" + uuid.uuid4().hex
    writes, calls, parsed, events = {"a": [], "b": []}, [], [], []
    store = InMemoryReceiptStore()

    class Parser(BaseParser):
        def start_requests(self, task):
            yield Request("https://example.invalid/new", request_id="x", auto_request=False)

        def parse(self, request, response):
            value = request.url.split("/")[-1]
            parsed.append(value)
            for item in updates("products", 10):
                item.pipeline_routes = ["reports", "reports:daily"]
                yield item
                if value == "old":
                    break
            yield PostCommitEvent("observe", {"value": value})

    class Target(BasePipeline):
        def __init__(self, key, name):
            self.key, self.pipeline_id = key, name

        def save_items(self, table, items):
            raise AssertionError("expected updates")

        def update_items(self, table, items, update_keys=()):
            price = items[0]["price"]
            calls.append((step, self.key, price))
            if self.key == "b" and (step == 0 or (step == 1 and price == 20)):
                return False
            writes[self.key].append(price)
            return True

    for step, size in enumerate([1, 1, 100, 100]):
        q = RedisLeaseQueue(name, redis_client=queue_redis,
                            governance=QueueGovernanceConfig(dead_letter_ttl_seconds=0.2))
        routes = {"reports": Target("a", "daily:csv"), "reports:daily": Target("b", "csv")}
        if step >= 2:
            routes = dict(reversed(list(routes.items())))
        cfg = RuntimeConfig(spider_name=name, thread_count=1,
                            pipeline=PipelineConfig(batch_max_size=size),
                            retry=RetryConfig(max_retries=2, retry_delay_seconds=0))
        common = dict(run_id="r", queue=q, pipelines=[], pipeline_routes=routes, receipt_store=store,
                      parser_registry=ParserRegistry([Parser()]), event_handlers={"observe": events.append},
                      event_outbox=RedisEventOutboxStore(name, redis_client=queue_redis))
        if not step:
            ctx = RuntimeContext(cfg, **common)
            assert q.enqueue_request(Request("https://example.invalid/old", auto_request=False,
                                     parser_name="Parser"), request_id="x", run_id="r", max_retries=0)
        else:
            source = RedisTaskSource(name, redis_client=queue_redis)
            runner = TaskBatchRunner(cfg, task_source=source, check_task_interval=0.01, **common)
            ctx = runner.context
            if step == 1:
                source.add_tasks([{"id": "source"}])
                runner._dispatch_task_record(source.claim_tasks(owner_id="r:runner")[0])
                assert q.get_task_result("x") is None and not q.has_task_progress("x")
                assert q.inspect_task_root("x")[1]
            else:
                runner.run_blocking()
                assert runner.result.source_succeeded == 1
                assert runner.result.delivery_status == "complete"
                assert runner.dispatch_store.get_node_owner("r", "x")[2] == "SUCCEEDED"
                assert q.is_completed("x") and not q.claim("extra")
                assert len(events) == 1 and events[0].payload == {"value": "new"}
                assert parsed == ["old", "new"]
                assert writes == {"a": [10, 10, 20, 10], "b": [10, 20, 10]}
                assert len(store._receipts) == 7 and len(calls) == 9
                continue
        worker = ParserWorker("worker", ctx, threading.Event())
        try:
            worker.process_lease(q.claim("worker")[0])
            if step == 0:
                assert q.get_request_state("x") == QueueState.DEAD
                assert writes == {"a": [10], "b": []}
                wait_expired(queue_redis, q)
            else:
                assert writes == {"a": [10, 10, 20], "b": [10]}
                assert q.get_request_state("x") == QueueState.READY
                assert len(q.get_task_progress("x")["pipelines"]) == 3
                assert runner.dispatch_store.get_node_owner("r", "x")[2] == "PENDING"
                assert not events
        finally:
            worker._close_owned_resources()
            if step:
                runner._close_seed_parsers()
            ctx.close()


@pytest.mark.parametrize("kind", ["memory", "redis", "mysql"])
def test_completed_node_takeover_requires_same_business_identity(kind, queue_redis, request):
    from dataclasses import replace
    from strider.core.task_dispatch import (
        InMemoryTaskDispatchStore, RedisTaskDispatchStore, TaskDispatchDuplicateConflictError,
        TaskDispatchRecord, TaskDispatchStatus,
    )
    from test_mysql8_integration import _make_db
    from test_review4_intents import _mysql_store, _drop_mysql
    ns = "owner_" + uuid.uuid4().hex[:10]
    db = None
    if kind == "mysql":
        db = _make_db(request.getfixturevalue("mysql_test_cfg"))
        store = _mysql_store(db, ns)
    elif kind == "redis":
        store = RedisTaskDispatchStore(ns, redis_client=queue_redis)
    else:
        store = InMemoryTaskDispatchStore()

    def event(identity):
        return ({"request_id": "root", "payload_json": "{}", "root_identity": identity},)

    try:
        record = TaskDispatchRecord("before", "r", "b", "task", "stable", "claim1",
                                    TaskDispatchStatus.STAGED, request_events=event("parent"))
        assert store.stage_dispatch(record)[0] == "staged"
        assert store.mark_publishing("before", claim_token="claim1")
        store.finish_node("r", "root", "succeeded", expected_dispatch_id="other")
        assert store.get_node_owner("r", "root")[2] == "PENDING"
        store.finish_node("r", "root", "succeeded", expected_dispatch_id="before")
        assert store.get_node_owner("r", "root")[2] == "SUCCEEDED"
        takeover = replace(record, dispatch_id="after", claim_token="claim2")
        for changed in (dict(batch_id="other"), dict(batch_epoch=2),
                        dict(requeue_epoch=1, request_events=event("requeued")),
                        dict(request_events=event("changed-payload"))):
            with pytest.raises(TaskDispatchDuplicateConflictError):
                store.stage_dispatch(replace(takeover, **changed))
            assert store.get_node_owner("r", "root")[0] == "before"
        assert store.stage_dispatch(takeover)[0] == "staged"
        assert store.mark_published("after", claim_token="claim2").action == "ack"
    finally:
        if db:
            _drop_mysql(db, [ns + suffix for suffix in ("_d", "_n", "_r", "_d_intents")])
            db.close()


@pytest.mark.parametrize("kind", ["memory", "redis", "partitioned"])
@pytest.mark.parametrize("scenario", ["partial", "aborted", "purged"])
def test_ack_recovery_covers_terminal_root_in_open_or_aborted_tree(kind, scenario, queue_redis):
    aborted = scenario != "partial"
    from unittest.mock import patch
    from strider.queue.base import QueueGovernanceConfig
    runner, q, source, seen = setup_runner(kind, queue_redis, QueueGovernanceConfig(
        completed_tombstone_ttl_seconds=0))

    def two_roots(self, task):
        for rid in ("a", "b"):
            yield Request("https://example.invalid/" + rid, request_id=rid, auto_request=False)

    try:
        if aborted:
            assert q.enqueue("b", "{}", delay_seconds=3600)
        task = source.claim_tasks(owner_id="r:runner")[0]
        with patch.object(Roots, "start_requests", two_roots):
            runner._dispatch_task_record(task)
        if scenario == "purged":
            assert runner.dispatch_store.purge_settled_dispatches(run_id="r", max_age_seconds=0) == 1
            assert runner.dispatch_store.get_node_owner("r", "a") is None
        a = q.claim("worker")[0]
        assert a.request_id == "a"
        assert q.ack("a", a.lease_token)
        store = runner.dispatch_store
        owner = store.get_node_owner("r", "a")
        if aborted:
            assert (owner is None if scenario == "purged" else owner[2] == "ABORTED")
            assert source.get_task_lease_state(task.task_id)[0] == -1
        else:
            assert owner[2] == "PENDING"
            assert store.finish_node("r", "a", "succeeded", expected_dispatch_id=owner[0]).action == "none"
            assert store.get_node_owner("r", "b")[2] == "PENDING"
        assert not q.enqueue("a", "new")
        q.release_root_ack("a", "unrelated")
        assert list(q.iter_pending_root_ack_ids()) == ["a"]
        runner._close_seed_parsers()
        runner.context.close()
        runner = TaskBatchRunner(RuntimeConfig(spider_name="task6", thread_count=1), run_id="r",
                                 task_source=source, dispatch_store=store, queue=q, pipelines=[],
                                 parser_registry=ParserRegistry([Roots()]))
        runner.recover_unfinished_dispatches()
        assert not list(q.iter_pending_root_ack_ids())
        if not aborted:
            assert q.ack("b", q.claim("worker")[0].lease_token)
            assert runner.context.notify_task_finished("b", "succeeded")
        assert source.get_task_lease_state(task.task_id)[0] == (-1 if aborted else 1)
        assert q.enqueue("a", "new")
    finally:
        runner._close_seed_parsers()
        runner.context.close()
