"""交付、回执和接管交错。使用显式屏障或可控时钟，避免用睡眠猜测执行顺序。"""
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import replace
import multiprocessing
import threading
from unittest.mock import Mock, patch
import uuid

import pytest
import redis
from redis.exceptions import ResponseError

from test_review3_stage1_queue import queue_redis  # noqa: F401
from test_review6_leases import runner_for
from test_review7_children import Parent, consume
from strider.core.events import (
    EventHandlerRegistry, EventOutboxDispatcher, EventStatus, InMemoryEventOutboxStore,
    PostCommitEvent, RedisEventOutboxStore, TaskStateEvent,
)
from strider.core.exceptions import MigrationError
from strider.core.runtime import PipelineConfig, RuntimeConfig, RuntimeContext
from strider.core.task_dispatch import InMemoryTaskDispatchStore, TaskDispatchRecord, TaskDispatchStatus
from strider.core.task_runtime import InMemoryTaskSource, RedisTaskSource
from strider.network.item import Item
from strider.pipelines import BasePipeline
from strider.pipelines.delivery import SinkCommitUncertaintyError, execute_buckets_for_pipelines
from strider.pipelines.delivery_plan import normalize_items_into_buckets
from strider.pipelines.receipt import (
    IdempotentPipelineWrapper, InMemoryReceiptStore, MysqlReceiptStore, StaleFencingTokenError,
    sink_execution_context,
)
from strider.queue.base import InMemoryLeaseQueue, QueueGovernanceConfig, QueueState
from strider.queue.redis_lease import RedisLeaseQueue


def test_dispatch_archive_and_outbox_retry_own_nested_payloads():
    store = InMemoryTaskDispatchStore()
    request = {"request_id": "x", "headers": {"accept": ["original"]}}
    event = PostCommitEvent("write", {"data": [1]}, event_id="ev")
    raw = event.to_dict()
    _, staged = store.stage_dispatch(TaskDispatchRecord(
        "d", "r", "", "t", "s", "token", TaskDispatchStatus.STAGED,
        request_events=(request,), event_events=(raw,),
    ))
    request["headers"]["accept"].append("new")
    raw["payload"]["data"].append(2)
    staged.event_events[0]["payload"]["data"].append(3)
    staged.request_events[0]["headers"]["accept"].append("other")
    saved = store.get_dispatch("d")
    assert saved.request_events[0]["headers"]["accept"] == ["original"]
    assert saved.event_events[0]["payload"]["data"] == [1]
    assert event.payload["data"] == [1]

    box = InMemoryEventOutboxStore()
    box.stage_events([event])
    event.payload["data"].append(4)
    box.get_event("ev").event.payload["data"].append(5)
    seen = []

    def write(ev):
        seen.append(list(ev.payload["data"]))
        ev.payload["data"].append(6)
        if len(seen) == 1:
            raise RuntimeError("retry")

    dispatcher = EventOutboxDispatcher(box, EventHandlerRegistry({"write": write}), retry_backoff_seconds=0)
    assert dispatcher.drain_once() == dispatcher.drain_once() == 1
    assert seen == [[1], [1]]


@pytest.mark.parametrize("fault", ["takeover", "unavailable"])
def test_before_first_delivery_requires_current_lease(fault):
    now, writes = [1.0], []
    box = InMemoryEventOutboxStore(clock=lambda: now[0])
    box.stage_events([PostCommitEvent("write", event_id="ev")])
    dispatcher = EventOutboxDispatcher(box, EventHandlerRegistry({"write": writes.append}))
    claim = box.claim_events

    def interrupted(**kw):
        records = claim(**kw)
        if fault == "takeover":
            now[0] += 40
            assert box.reap_expired(retry_delay_seconds=0) == (1, 0)
            (new,) = claim(worker_id="new")
            assert box.ack_event("ev", new.lease_token)
        return records

    renew = box.renew_event if fault == "takeover" else Mock(side_effect=TimeoutError())
    with patch.object(box, "claim_events", interrupted), patch.object(box, "renew_event", renew):
        assert dispatcher.drain_once() == 0
    assert not writes
    record = box.get_event("ev")
    if fault == "takeover":
        assert record.status == EventStatus.SUCCEEDED
    else:
        assert record.status == EventStatus.PENDING and record.attempts == 0


def test_missing_handler_cannot_report_unconfirmed_dead_letter():
    records = []
    box = InMemoryEventOutboxStore()
    box.stage_events([PostCommitEvent("missing")])
    dispatcher = EventOutboxDispatcher(box, EventHandlerRegistry(), record_hook_event=lambda **kw: records.append(kw))
    with patch.object(box, "nack_event", return_value=0):
        dispatcher.drain_once()
    assert records == []


def test_unfinished_handler_is_not_acked():
    box = InMemoryEventOutboxStore()
    box.stage_events([PostCommitEvent("write", event_id="ev", max_attempts=1)])
    EventOutboxDispatcher(box, EventHandlerRegistry({"write": lambda _: Future()})).drain_once()
    assert box.get_event("ev").status == EventStatus.DEAD


def test_redis_claim_checks_entire_batch_before_moving_any_event(queue_redis):
    store = RedisEventOutboxStore(uuid.uuid4().hex, redis_client=queue_redis)
    scoped = store.for_run("r")
    scoped.stage_events([PostCommitEvent("write", {"i": i}, event_id=e) for i, e in enumerate(("a", "b"))])
    body = queue_redis.hget(store.key_data, "b")
    queue_redis.hdel(store.key_data, "b")
    with pytest.raises(ResponseError, match="Outbox"):
        scoped.claim_events(worker_id="old")
    assert queue_redis.zcard(store.key_ready) == 2 and queue_redis.zcard(store.key_leased) == 0
    with pytest.raises(ValueError, match="Outbox"):
        scoped.get_event("b")
    queue_redis.hset(store.key_data, "b", body)
    assert len(scoped.claim_events(worker_id="new")) == 2


@pytest.mark.parametrize("mode", ["before", "pending", "purged", "unreadable"])
def test_lost_outbox_reply_preserves_explicit_task_intent(mode):
    src = InMemoryTaskSource([{"id": "1"}])
    box = InMemoryEventOutboxStore()
    runner = runner_for(Parent(), src, [], event_outbox=box)
    try:
        (task,) = src.claim_tasks(lease_seconds=60)
        runner._dispatch_task_record(task)
        store = runner.dispatch_store
        did = store.get_node_owner("r", "a")[0]
        event = TaskStateEvent(task.task_id, -1, dispatch_id=did, lease_token=task.lease_token).bind_context(
            run_id="r", request_id="a", parser_name="Parent", scope="post_commit", logical_index=0,
        )
        stage = box.stage_events

        def lost(events):
            if mode != "before":
                stage(events)
            if mode == "purged":
                (record,) = box.claim_events(worker_id="peer")
                assert box.nack_event(event.event_id, record.lease_token, force_dead=True) == 2
                box.purge_terminal_events(dead_max_age_seconds=0)
                assert not box.get_event(event.event_id)
            raise TimeoutError("stage reply lost")

        read = Mock(side_effect=TimeoutError()) if mode == "unreadable" else box.get_event
        with patch.object(box, "stage_events", lost), patch.object(box, "get_event", read):
            with pytest.raises(TimeoutError, match="stage reply lost"):
                runner.context.stage_runtime_events([event])
        assert not runner._explicit_staging_refs
        disp = store.get_dispatch(did)
        assert disp.explicit_updated and disp.state_intent
        (lease,) = runner.context.queue.claim("old")
        assert runner.context.queue.ack("a", lease.lease_token)
        assert runner.context.notify_task_finished("a", "succeeded")
        assert src.get_state(task.task_id) == 2
        runner.recover_unfinished_dispatches()
        dispatcher = EventOutboxDispatcher(box, runner.context.event_handlers)
        assert dispatcher.drain_once() == int(mode != "purged")
        assert src.get_state(task.task_id) == -1
        assert store.get_dispatch(did).source_settled
    finally:
        runner._close_seed_parsers()
        runner.context.close()


def test_child_ack_during_deferred_check_with_tombstones_off():
    src = InMemoryTaskSource([{"id": "1"}])
    queue = InMemoryLeaseQueue(governance=QueueGovernanceConfig(max_queue_size=1, completed_tombstone_ttl_seconds=0))
    box = InMemoryEventOutboxStore()
    runner = runner_for(Parent(), src, [], queue=queue, event_outbox=box)
    runner.context._on_events_staged = lambda: None
    try:
        (task,) = src.claim_tasks(lease_seconds=60)
        runner._dispatch_task_record(task)
        consume(runner, queue.claim("parent")[0])
        (record,) = box.claim_events(worker_id="peer")
        did = runner.dispatch_store.get_node_owner("r", "z")[0]

        def finish_before_status(cid):
            runner.context._handle_deferred_child_publish(record.event)
            assert box.ack_event(record.event.event_id, record.lease_token)
            (child,) = queue.claim("child")
            assert queue.ack(cid, child.lease_token)
            assert queue.get_request_state(cid) is None
            assert queue.inspect_task_root(cid)[0] == QueueState.SUCCEEDED
            return False

        with patch.object(runner.context, "is_deferred_child_pending", finish_before_status):
            assert runner._reconcile_individually([("z", did)]) == 1
        assert src.get_task_lease_state(task.task_id)[0] == 1
        assert not list(queue.iter_pending_root_ack_ids())
    finally:
        runner._close_seed_parsers()
        runner.context.close()


class Writer(BasePipeline):
    pipeline_id = "writer"

    def __init__(self):
        self.writes = []

    def save_items(self, table, items):
        self.writes.extend(items)
        return True


@pytest.mark.parametrize("fault", ["fence", "cancel"])
def test_final_write_check_runs_after_callback(fault):
    store, writer = InMemoryReceiptStore(), Writer()
    wrapper = IdempotentPipelineWrapper(writer, store)
    cancel = threading.Event()
    before = cancel.set if fault == "cancel" else lambda: store.advance_fence("r", "q", 2)
    with sink_execution_context(run_id="r", request_id="q", fencing_token=1, before_write=before, cancel_event=cancel):
        with pytest.raises(TimeoutError if fault == "cancel" else StaleFencingTokenError):
            wrapper.save_items("items", [{"id": 1}])
    assert not writer.writes


@pytest.mark.parametrize("direct", [True, False])
@pytest.mark.parametrize("failure", [TimeoutError("no reply"), "unknown", "stale_fence"])
def test_receipt_failure_after_success_never_reinvokes_writer(direct, failure):
    store, writer = InMemoryReceiptStore(), Writer()
    wrapper = IdempotentPipelineWrapper(writer, store)
    queue = InMemoryLeaseQueue()
    config = RuntimeConfig(spider_name="test", pipeline=PipelineConfig(
        sink_retry_attempts=2, sink_retry_backoff_seconds=0))
    ctx = RuntimeContext(config, queue=queue, pipelines=[wrapper], run_id="r")
    item = Item(value=3)
    item.table_name = "items"
    buckets, _, _ = normalize_items_into_buckets([item])
    progress = set()
    try:
        with patch.object(store, "record_receipts_batch", side_effect=[failure] * 3):
            with pytest.raises(SinkCommitUncertaintyError) as caught:
                if direct:
                    execute_buckets_for_pipelines(
                        [wrapper], buckets, request_id="q", run_id="r", queue=queue, batch_max_size=1,
                        result_digest="d", lease_token="", committed_pipelines=progress)
                else:
                    ctx.commit_items([], request_id="q", buckets=buckets, lease_token="", committed_pipelines=progress)
        assert caught.value.result.progress_key
        assert len(writer.writes) == 1 and not progress
    finally:
        ctx.close()


@pytest.mark.parametrize("batch", [True, False])
@pytest.mark.parametrize("result", [False, Future()])
def test_transaction_requires_completed_business_write(batch, result):
    db, conn, cursor = Mock(), Mock(), Mock()
    db.get_connection.return_value = conn, cursor
    cursor.execute.return_value = cursor.executemany.return_value = 1
    cursor.fetchall.return_value = []
    store = MysqlReceiptStore(db)
    method = store.execute_batch_in_transaction if batch else store.execute_in_transaction
    keys = {"item_keys": ["a"]} if batch else {"item_key": "a"}
    with pytest.raises((MigrationError, RuntimeError)):
        method(run_id="r", request_id="q", pipeline_name="sink", business_fn=lambda *args: result, **keys)
    conn.commit.assert_not_called()
    conn.rollback.assert_called_once()
    db.close_connection.assert_called_once_with(conn, cursor)


def _redis_runner(client, namespace):
    source = RedisTaskSource(namespace, redis_client=client)
    queue = RedisLeaseQueue(namespace, redis_client=client, governance=QueueGovernanceConfig(
        max_queue_size=1, completed_tombstone_ttl_seconds=0,
    ))
    box = RedisEventOutboxStore(namespace, redis_client=client)
    return runner_for(Parent(), source, [], queue=queue, event_outbox=box)


def _publish_then_exit(port, namespace):
    """进程退出时有两份未完成的确认，队列已 ACK 子请求，树和 Outbox 仍未收到回调。"""
    client = redis.Redis(host="127.0.0.1", port=port)
    runner = _redis_runner(client, namespace)
    ctx = runner.context
    ctx._on_events_staged = lambda: None
    try:
        runner.task_source.add_tasks([{"id": "1"}])
        (task,) = runner.task_source.claim_tasks(lease_seconds=60)
        runner._dispatch_task_record(task)
        consume(runner, ctx.queue.claim("parent")[0])
        (record,) = ctx.event_outbox.claim_events(worker_id="old", lease_seconds=0)
        ctx._handle_deferred_child_publish(record.event)
        (child,) = ctx.queue.claim("child")
        assert ctx.queue.ack("z", child.lease_token)
    finally:
        runner._close_seed_parsers()
        ctx.close()
        client.close()


def test_redis_cross_process_recovery_after_child_ack(queue_redis):
    namespace = uuid.uuid4().hex
    port = queue_redis.connection_pool.connection_kwargs["port"]
    process = multiprocessing.get_context("spawn").Process(
        target=_publish_then_exit, args=(port, namespace),
    )
    process.start()
    try:
        process.join(20)
        assert process.exitcode == 0
    finally:
        if process.is_alive():
            process.terminate()
            process.join(5)
        process.close()
    runner = _redis_runner(queue_redis, namespace)
    ctx = runner.context
    try:
        assert ctx.queue.inspect_task_root("z")[0] == QueueState.SUCCEEDED
        assert ctx.event_outbox.reap_expired(retry_delay_seconds=0) == (1, 0)
        (replay,) = ctx.event_outbox.claim_events(worker_id="new")
        ctx._handle_deferred_child_publish(replay.event)
        assert ctx.event_outbox.ack_event(replay.event.event_id, replay.lease_token)
        runner._reconcile_orphaned_tracked_requests()
        assert runner._reconcile_orphaned_tracked_requests() == 0
        assert runner.task_source.get_task_lease_state("1")[0] == 1
        assert not ctx.queue.stats().active and not list(ctx.queue.iter_pending_root_ack_ids())
        assert not runner.dispatch_store.list_pending_nodes("r")
    finally:
        runner._close_seed_parsers()
        ctx.close()


def test_direct_default_pipeline_honors_supplied_receipt_store_on_replay():
    writer, store = Writer(), InMemoryReceiptStore()
    item = Item(value=1)
    item.table_name = "items"
    buckets, _, _ = normalize_items_into_buckets([item])
    for _ in range(2):
        assert execute_buckets_for_pipelines(
            [writer], buckets, request_id="q", run_id="r", queue=InMemoryLeaseQueue(), batch_max_size=1,
            result_digest="d", lease_token="", committed_pipelines=set(), receipt_store=store,
        )
    assert writer.writes == [{"value": 1}]


@pytest.mark.parametrize("indices", [None, [-1], [0, 0], [True], [1, 0]])
def test_invalid_receipt_query_cannot_skip_or_duplicate_rows(indices):
    store, writer = InMemoryReceiptStore(), Writer()
    wrapper = IdempotentPipelineWrapper(writer, store)
    with sink_execution_context(run_id="r", request_id="q"):
        with patch.object(store, "filter_uncommitted_batch", return_value=indices):
            with pytest.raises(MigrationError):
                wrapper.save_items("items", [{"id": 1}, {"id": 2}])
    assert not writer.writes


@pytest.mark.parametrize("mode", ["lost", "expired"])
def test_renew_reply_cannot_override_lost_lease(mode):
    box, writes = InMemoryEventOutboxStore(), []
    box.stage_events([PostCommitEvent("write", event_id="ev")])
    dispatcher = EventOutboxDispatcher(box, EventHandlerRegistry({"write": writes.append}))
    clock = Mock()
    clock.monotonic.side_effect = [10, 42 if mode == "expired" else 11]
    with patch("strider.core.events.time", clock), patch(
        "strider.core.events._EventLeaseRenewer.is_lost", side_effect=[False, mode == "lost"]
    ):
        assert dispatcher.drain_once() == 0
    assert not writes
    if mode == "expired":
        assert box.get_event("ev").attempts == 0


@pytest.mark.parametrize("when", ["before", "after"])
def test_redis_peer_reusing_mark_cannot_lose_authority_to_failed_publisher(queue_redis, when):
    namespace = uuid.uuid4().hex
    first, second = (_redis_runner(queue_redis, namespace) for _ in range(2))
    ready, proceed = threading.Event(), threading.Event()
    try:
        first.task_source.add_tasks([{"id": "1"}])
        (task,) = first.task_source.claim_tasks(lease_seconds=60)
        first._dispatch_task_record(task)
        (lease,) = first.context.queue.claim("parent")
        did = first.dispatch_store.get_node_owner("r", "a")[0]
        event = TaskStateEvent(task.task_id, -1, dispatch_id=did, lease_token=task.lease_token).bind_context(
            run_id="r", request_id="a", parser_name="Parent", scope="post_commit", logical_index=0,
        )
        stage = second.context.event_outbox.stage_events

        def pause(events):
            ready.set()
            assert proceed.wait(5)
            return stage(events)

        with ThreadPoolExecutor(1) as pool, patch.object(second.context.event_outbox, "stage_events", pause):
            other = None

            def race(events):
                nonlocal other
                other = pool.submit(second.context.stage_runtime_events, events)
                assert ready.wait(5)
                if when == "before":
                    proceed.set()
                    other.result(5)
                raise TimeoutError("failed first publisher")

            try:
                with patch.object(first.context.event_outbox, "stage_events", race), pytest.raises(
                    TimeoutError, match="first publisher"
                ):
                    first.context.stage_runtime_events([event])
                assert second.dispatch_store.get_dispatch(did).explicit_updated
            finally:
                proceed.set()
            assert other.result(5)[0] == 1
        assert first.context.queue.ack("a", lease.lease_token)
        assert first.context.notify_task_finished("a", "succeeded")
        assert first.task_source.get_task_lease_state(task.task_id)[0] == 2
        assert EventOutboxDispatcher(second.context.event_outbox, second.context.event_handlers).drain_once() == 1
        assert first.task_source.get_task_lease_state(task.task_id)[0] == -1
    finally:
        for runner in (first, second):
            runner._close_seed_parsers()
            runner.context.close()


def test_unrelated_dead_event_cannot_fail_a_bound_child():
    src = InMemoryTaskSource([{"id": "1"}])
    q = InMemoryLeaseQueue(governance=QueueGovernanceConfig(max_queue_size=1))
    box = InMemoryEventOutboxStore()
    runner = runner_for(Parent(), src, [], queue=q, event_outbox=box)
    ctx = runner.context
    ctx._on_events_staged = lambda: None
    try:
        (task,) = src.claim_tasks(lease_seconds=60)
        runner._dispatch_task_record(task)
        consume(runner, q.claim("parent")[0])
        eid = ctx._deferred_event_id("z")
        event = box.get_event(eid).event
        (pending,) = box.claim_events(worker_id="peer")
        assert box.ack_event(eid, pending.lease_token)
        assert box.purge_terminal_events(succeeded_max_age_seconds=0)["succeeded"] == 1
        ctx.event_outbox.stage_events([PostCommitEvent("other", event.payload, event_id=eid)])
        (foreign,) = box.claim_events(worker_id="other")
        assert box.nack_event(eid, foreign.lease_token, force_dead=True) == 2
        assert not ctx.notify_task_finished("z", "dead", deferred_event_id=eid)
        assert src.get_task_lease_state(task.task_id)[0] == 2
        with pytest.raises(ValueError, match="identity conflict"):
            ctx.stage_deferred_children([event])
    finally:
        runner._close_seed_parsers()
        ctx.close()


def test_receipt_failure_parks_non_idempotent_request_and_preserves_progress():
    class Parser(Parent):
        def parse(self, request, response):
            item = Item(value=7)
            item.table_name = "items"
            yield item

    src, store, writer = InMemoryTaskSource([{"id": "1"}]), InMemoryReceiptStore(), Writer()
    runner = runner_for(Parser(), src, [], target=writer, receipt_store=store)
    queue = runner.context.queue
    try:
        (task,) = src.claim_tasks(lease_seconds=60)
        runner._dispatch_task_record(task)
        with patch.object(store, "record_receipts_batch", side_effect=TimeoutError("lost receipt")):
            consume(runner, queue.claim("worker")[0])
        assert queue.get_request_state("a") == QueueState.UNCERTAIN
        assert not queue.claim("other") and writer.writes == [{"value": 7}]
        assert not queue.get_task_progress("a")["pipelines"]
    finally:
        runner._close_seed_parsers()
        runner.context.close()


@pytest.mark.parametrize("case", ["handler", "epoch", "direct"])
def test_request_intent_recovery_preserves_registered_handler_and_optional_epoch(case):
    src, box = InMemoryTaskSource([{"id": "1"}]), InMemoryEventOutboxStore()
    epoch = 3 if case == "epoch" else None
    if epoch:
        src.reset_for_new_batch(batch_epoch=epoch)
    runner = runner_for(Parent(), src, [], event_outbox=box)
    ctx = runner.context
    try:
        (task,) = src.claim_tasks(lease_seconds=60, batch_epoch=epoch)
        runner._dispatch_task_record(task)
        did = runner.dispatch_store.get_node_owner("r", "a")[0]
        assert runner.dispatch_store.get_dispatch(did).batch_epoch == epoch
        options = {}
        if case == "handler":
            ctx.register_event_handler("custom", runner._handle_task_state_event)
            options["handler_name"] = "custom"
        event = TaskStateEvent(task.task_id, -1, dispatch_id=did, lease_token=task.lease_token, **options).bind_context(
            run_id="r", request_id="a", parser_name="Parent", scope="post_commit", logical_index=0,
        )
        if case == "direct":
            event = replace(event, event_id="", idempotency_key="", created_at=0.0)
        with patch.object(box, "stage_events", side_effect=TimeoutError()), pytest.raises(TimeoutError):
            ctx.stage_runtime_events([event])
        (lease,) = ctx.queue.claim("worker")
        assert ctx.queue.ack("a", lease.lease_token)
        assert ctx.notify_task_finished("a", "succeeded")
        runner.recover_unfinished_dispatches()
        pending, = box.iter_active_task_states()
        assert pending.event_id and pending.idempotency_key and pending.created_at > 0
        assert pending.handler_name == event.handler_name and pending.payload == event.payload
        if case != "direct":
            assert pending == event
        assert EventOutboxDispatcher(box, ctx.event_handlers).drain_once() == 1
        assert src.get_state("1") == -1
    finally:
        runner._close_seed_parsers()
        ctx.close()
