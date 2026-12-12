"""T3–T5：业务轮次身份、完整记录清理后的精确结算和事件耗尽证明。"""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
import threading
from unittest.mock import patch
import uuid

import pytest

from test_mysql8_integration import mysql_test_cfg as mysql_test_cfg, _make_db
from test_review4_intents import (
    intent_store as intent_store, local_redis_stage1 as local_redis_stage1, _drop_mysql,
)
from strider.core.base_parser import BaseParser
from strider.core.events import (
    EventOutboxDispatcher, EventStatus, InMemoryEventOutboxStore, PostCommitEvent,
    RedisEventOutboxStore, TaskStateEvent, bind_runtime_event_with_task_context,
    event_receipt_signature,
)
from strider.core.runtime import RuntimeConfig
from strider.core.serialization import ParserRegistry, safe_dumps
from strider.core.task_dispatch import (
    MysqlTaskDispatchStore, RedisTaskDispatchStore, TaskExecutionContext,
    get_task_execution_context,
)
from strider.core.task_runtime import InMemoryTaskSource, MysqlTaskSource, RedisTaskSource, TaskBatchRunner
from strider.queue.base import InMemoryLeaseQueue


@pytest.mark.parametrize("event_type", ["post_commit", "task_state"])
def test_automatic_event_identity_is_a_business_round_not_an_execution_attempt(event_type):
    ctx = TaskExecutionContext(
        run_id="run", task_id="t", lease_token="lease-a", dispatch_id="dispatch-a",
        batch_id="b", batch_epoch=1, task_stable_key="key:t", requeue_epoch=0,
    )
    def bound(context, key=""):
        raw = (TaskStateEvent("t", state=-1, idempotency_key=key) if event_type == "task_state"
               else PostCommitEvent("refresh", {"id": "t"}, idempotency_key=key))
        return bind_runtime_event_with_task_context(
            raw, run_id="run", request_id="run:task:key:t", parser_name="Parser",
            scope="task_seed:b", logical_index=0, task_ctx=context,
        )
    first = bound(ctx)
    assert first.event_id == bound(replace(ctx, lease_token="lease-b", dispatch_id="dispatch-b")).event_id
    assert first.event_id != bound(replace(ctx, requeue_epoch=1)).event_id
    assert first.event_id != bound(replace(ctx, batch_epoch=2)).event_id
    assert first.event_id != bound(replace(ctx, batch_id="other")).event_id
    assert bound(ctx, "fixed").idempotency_key == bound(replace(ctx, requeue_epoch=1), "fixed").idempotency_key == "fixed"


def _reopen(store):
    if isinstance(store, MysqlTaskDispatchStore):
        return MysqlTaskDispatchStore(
            store._db, dispatch_table=store._dispatch_table, tree_table=store._tree_table,
            requeue_epoch_table=store._requeue_epoch_table,
            task_table=store._task_table, task_state=store._task_state,
            fenced_with_task_table=store._fenced_with_task_table,
        )
    if isinstance(store, RedisTaskDispatchStore):
        return RedisTaskDispatchStore(
            store._namespace, redis_client=store._redis,
            task_leased_key=store._task_leased_key if store._fenced_with_task_source else None,
            task_meta_key=store._task_meta_key if store._fenced_with_task_source else None,
        )
    return store


def _runner(source, store, box, parser, handlers=None):
    return TaskBatchRunner(
        RuntimeConfig(spider_name="retention", thread_count=1),
        run_id="run", task_source=source, dispatch_store=store, event_outbox=box,
        queue=InMemoryLeaseQueue(), pipelines=[], parser_registry=ParserRegistry([parser]),
        event_handlers=handlers, check_task_interval=0.01,
    )


def _close(runner):
    runner._close_seed_parsers()
    runner.context.close()


def _rounds(source, store, box):
    seen, delivered = [], []
    class Parser(BaseParser):
        def start_requests(self, task):
            ctx = get_task_execution_context()
            seen.append(ctx.requeue_epoch)
            yield PostCommitEvent("refresh", {"kind": "same content"})
            if ctx.requeue_epoch == 0:
                yield TaskStateEvent(ctx.task_id, state=0)
    runner = _runner(source, store, box, Parser(), {"refresh": lambda ev: delivered.append(ev.payload)})
    runner.run_blocking()
    assert seen == [0, 1]
    assert delivered == [{"kind": "same content"}, {"kind": "same content"}]
    assert runner.result.delivery_status == "complete"
    assert runner.result.source_succeeded == 1 and runner.result.source_failed == 0


def test_each_requeue_round_delivers_its_own_identical_seed_event(intent_store):
    _rounds(InMemoryTaskSource([{"id": "t"}]), intent_store, InMemoryEventOutboxStore())


def _collected_dispatch(source, store, box, reopen_box=None, *, lost_receipt=False):
    class Parser(BaseParser):
        def start_requests(self, task):
            yield TaskStateEvent(get_task_execution_context().task_id, state=1, event_id="confirm")
    first = _runner(source, store, box, Parser())
    second = None
    try:
        task = source.claim_tasks(lease_seconds=60)[0]
        first._dispatch_task_record(task)
        record = box.claim_events(worker_id="first", lease_seconds=30)[0]
        if lost_receipt:
            with patch.object(store, "mark_intent_applied", side_effect=ConnectionError("receipt write failed")):
                with pytest.raises(ConnectionError, match="receipt write failed"):
                    first._handle_task_state_event(record.event)
            assert source.get_task_lease_state(task.task_id)[0] == 1
            assert not store.get_dispatch(record.event.payload["dispatch_id"]).source_settled
            assert store.purge_settled_dispatches(run_id="run", max_age_seconds=0) == 0
            # The compensator must write the proof as well as the settled flag.
            first.recover_unfinished_dispatches()
        else:
            first._handle_task_state_event(record.event)
        assert source.get_task_lease_state(task.task_id)[0] == 1
        did = record.event.payload["dispatch_id"]
        assert store.has_applied_intent(safe_dumps(record.event.to_dict()))
        assert store.purge_settled_dispatches(run_id="run", max_age_seconds=0) == 1
        assert store.get_dispatch(did) is None
        assert box.nack_event(record.event.event_id, record.lease_token, delay_seconds=0) == 1
        # Rebuild both consumers before replaying. Cold-start ownership checks
        # must consume the retained receipt rather than rejecting this event.
        reopened_box = reopen_box() if reopen_box else box
        second = _runner(source, _reopen(store), reopened_box, Parser())
        for key, value in {
            "state": -1, "task_id": "other", "lease_token": "other", "dispatch_id": "other",
            "batch_epoch": 100,
        }.items():
            altered = replace(record.event, payload={**record.event.payload, key: value})
            with pytest.raises((RuntimeError, PermissionError)):
                second._handle_task_state_event(altered)
        for kwargs in [
            {"run_id": "other"}, {"request_id": "other"}, {"idempotency_key": "other"},
            {"event_id": "other"}, {"handler_name": "other"}, {"max_attempts": 99},
        ]:
            with pytest.raises((RuntimeError, PermissionError)):
                second._handle_task_state_event(replace(record.event, **kwargs))
        assert source.get_task_lease_state(task.task_id)[0] == 1
        second.run_blocking()
        assert reopened_box.get_event("confirm").status == EventStatus.SUCCEEDED
        assert source.get_task_lease_state(task.task_id)[0] == 1
        assert second.result.delivery_status == "complete"
        assert store.get_dispatch(did) is None
    finally:
        _close(first)
        if second:
            _close(second)


def test_full_dispatch_is_removed_but_exact_applied_event_can_retry(intent_store):
    _collected_dispatch(InMemoryTaskSource([{"id": "t"}]), intent_store, InMemoryEventOutboxStore())


def test_source_commit_before_receipt_failure_is_compensated_before_gc(intent_store):
    _collected_dispatch(
        InMemoryTaskSource([{"id": "t"}]), intent_store, InMemoryEventOutboxStore(),
        lost_receipt=True,
    )


def _collected_dead(source, store, box, reopen_box=None):
    class Parser(BaseParser):
        def start_requests(self, task):
            yield TaskStateEvent(get_task_execution_context().task_id, state=-1, event_id="reject")
    first = _runner(source, store, box, Parser())
    second = None
    try:
        task = source.claim_tasks(lease_seconds=60)[0]
        first._dispatch_task_record(task)
        dispatcher = EventOutboxDispatcher(box, first.context.event_handlers, retry_backoff_seconds=0)
        with patch.object(source, "nack_task", side_effect=ConnectionError("source unavailable")):
            for _ in range(3):
                dispatcher.drain_once()
        event = box.get_event("reject").event
        assert box.get_event("reject").status == EventStatus.DEAD
        assert box.purge_terminal_events(dead_max_age_seconds=0)["dead"] == 1
        assert box.get_event("reject") is None
        reopened_box = reopen_box() if reopen_box else box
        assert reopened_box.get_task_state_outcome(event) == EventStatus.DEAD
        assert reopened_box.get_task_state_outcome(replace(event, payload={**event.payload, "state": 1})) is None
        second = _runner(source, _reopen(store), reopened_box, Parser())
        second.recover_unfinished_dispatches()
        assert source.get_task_lease_state(task.task_id)[0] == -1
        assert second.dispatch_store.count_unsettled_dispatches("run") == 0
        assert reopened_box.get_event("reject") is None
        # This must be a genuine source settlement, not another renewal window.
        with patch.object(source, "renew_task", side_effect=AssertionError("settled task renewed")):
            for _ in range(2):
                with patch.object(second._bg_stop_event, "wait", side_effect=[False, True]):
                    second._task_lease_renewer_loop()
                second.recover_unfinished_dispatches()
        assert source.get_task_lease_state(task.task_id)[0] == -1
    finally:
        _close(first)
        if second:
            _close(second)


def test_deleted_dead_event_keeps_exhaustion_evidence_until_source_is_settled(intent_store):
    _collected_dead(InMemoryTaskSource([{"id": "t"}]), intent_store, InMemoryEventOutboxStore())


@pytest.mark.parametrize("scenario", ["rounds", "dispatch_gc", "event_gc", "receipt_retry"])
def test_redis_retention_survives_new_store_instances(local_redis_stage1, scenario):
    client = local_redis_stage1
    ns = "r4_ret_" + uuid.uuid4().hex
    source = RedisTaskSource(ns, redis_client=client)
    source.add_tasks([{"id": "t"}])
    store = source.create_default_dispatch_store()
    def box():
        return RedisEventOutboxStore(ns + "_events", redis_client=client)
    if scenario == "rounds":
        _rounds(source, store, box())
    elif scenario in ("dispatch_gc", "receipt_retry"):
        _collected_dispatch(source, store, box(), box, lost_receipt=scenario == "receipt_retry")
    else:
        _collected_dead(source, store, box(), box)


@pytest.mark.parametrize("scenario", ["rounds", "dispatch_gc", "event_gc", "receipt_retry"])
def test_mysql8_retention_survives_new_store_instances(mysql_test_cfg, scenario, local_redis_stage1):
    db = _make_db(mysql_test_cfg)
    ns = "r4_ret_" + uuid.uuid4().hex[:10]
    tasks = ns + "_tasks"
    store = MysqlTaskDispatchStore(db, dispatch_table=ns + "_d", tree_table=ns + "_n", requeue_epoch_table=ns + "_r")
    try:
        db.execute(f"CREATE TABLE `{tasks}` (id INT PRIMARY KEY, state INT NOT NULL DEFAULT 0) ENGINE=InnoDB")
        db.execute(f"INSERT INTO `{tasks}` (id) VALUES (1)")
        source = MysqlTaskSource(tasks, ["id"], mysqldb=db)
        source.ensure_schema()
        def box():
            return RedisEventOutboxStore(ns + "_events", redis_client=local_redis_stage1)
        if scenario == "rounds":
            _rounds(source, store, box())
        elif scenario in ("dispatch_gc", "receipt_retry"):
            _collected_dispatch(source, store, box(), box, lost_receipt=scenario == "receipt_retry")
        else:
            _collected_dead(source, store, box(), box)
    finally:
        _drop_mysql(db, [tasks, ns + "_n", ns + "_d", ns + "_r", store._intent_receipts_table], source_table=tasks)
        db.close()


@pytest.mark.parametrize("terminal", ["dead", "succeeded"])
def test_redis_old_event_data_without_new_metadata_can_be_collected(local_redis_stage1, terminal):
    box = RedisEventOutboxStore("r4_old_" + uuid.uuid4().hex, redis_client=local_redis_stage1)
    event = TaskStateEvent("t", -1, reason="中文、/\\\"reason", event_id="legacy").bind_context(
        run_id="r", request_id="request", parser_name="P", scope="s", logical_index=0,
    )
    box.stage_events([event])
    claimed = box.claim_events(worker_id="w")[0]
    if terminal == "dead":
        box.nack_event(claimed.event.event_id, claimed.lease_token, force_dead=True)
    else:
        box.ack_event(claimed.event.event_id, claimed.lease_token)
    assert event_receipt_signature(claimed.event.to_dict()) == event_receipt_signature(
        replace(claimed.event, created_at=1).to_dict()
    )
    box.purge_terminal_events(succeeded_max_age_seconds=0, dead_max_age_seconds=0)
    assert box.get_event("legacy") is None
    assert box.get_task_state_outcome(event) == EventStatus(terminal)


def _concurrent_receipt_and_purge(store, other):
    from test_review4_intents import _dispatch, _event
    first = _dispatch()
    store.stage_dispatch(first)
    event = _event(store)
    store.mark_explicit_updated("run", "t", dispatch_id=first.dispatch_id, state_intent=safe_dumps(event.to_dict()))
    store.mark_published(first.dispatch_id, claim_token=first.claim_token)
    store.finish_node("run", "root", "succeeded")
    barrier = threading.Barrier(2)
    def apply():
        barrier.wait()
        assert store.mark_intent_applied(first.dispatch_id, safe_dumps(event.to_dict()))
    def purge():
        barrier.wait()
        other.purge_settled_dispatches(run_id="run", max_age_seconds=0)
    with ThreadPoolExecutor(max_workers=2) as pool:
        a, b = pool.submit(apply), pool.submit(purge)
        a.result(timeout=10)
        b.result(timeout=10)
    other.purge_settled_dispatches(run_id="run", max_age_seconds=0)
    assert other.get_dispatch(first.dispatch_id) is None
    assert other.has_applied_intent(safe_dumps(event.to_dict()))


def test_redis_applied_receipt_and_gc_are_atomic(local_redis_stage1):
    store = RedisTaskDispatchStore("r4_gc_" + uuid.uuid4().hex, redis_client=local_redis_stage1)
    _concurrent_receipt_and_purge(store, _reopen(store))


def test_mysql8_applied_receipt_and_gc_are_atomic(mysql_test_cfg):
    db = _make_db(mysql_test_cfg)
    ns = "r4_gc_" + uuid.uuid4().hex[:10]
    store = MysqlTaskDispatchStore(db, dispatch_table=ns + "_d", tree_table=ns + "_n", requeue_epoch_table=ns + "_r")
    try:
        _concurrent_receipt_and_purge(store, _reopen(store))
    finally:
        _drop_mysql(db, [ns + "_n", ns + "_d", ns + "_r", store._intent_receipts_table])
        db.close()


def test_applied_receipt_accepts_equivalent_persisted_json_without_weakening_identity(intent_store):
    import json
    from test_review4_intents import _dispatch, _event
    store = intent_store
    first = _dispatch()
    store.stage_dispatch(first)
    event = _event(store)
    stored = json.dumps(event.to_dict(), ensure_ascii=False, indent=2, sort_keys=False)
    store.mark_explicit_updated("run", "t", dispatch_id=first.dispatch_id, state_intent=stored)
    assert not store.mark_intent_applied(
        first.dispatch_id, safe_dumps(replace(event, max_attempts=100).to_dict())
    )
    assert not store.has_applied_intent(safe_dumps(event.to_dict()))
    assert store.mark_intent_applied(first.dispatch_id, safe_dumps(event.to_dict()))
    assert store.has_applied_intent(safe_dumps(replace(event, created_at=1).to_dict()))
