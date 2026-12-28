"""第四轮 T1/T2：同轮结果重放、移交中的显式意图和持久化归属。"""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import replace
import threading
from unittest.mock import patch
import uuid

import pytest

from test_mysql8_integration import mysql_test_cfg as mysql_test_cfg, _make_db
from test_review2_stage1_fixes import (
    _SqliteMysqlDispatchAdapter,
    local_redis_stage1 as local_redis_stage1,
)
from strider.core.base_parser import BaseParser
from strider.core.events import (
    EventBackpressureRetryError, EventOutboxDispatcher, InMemoryEventOutboxStore, RedisEventOutboxStore, PostCommitEvent,
    TaskStateEvent, bind_runtime_event_with_task_context,
)
from strider.core.runtime import ParserWorker, RetryConfig, RuntimeConfig
from strider.core.serialization import ParserRegistry, safe_dumps, safe_loads
from strider.core.task_dispatch import (
    InMemoryTaskDispatchStore, MysqlTaskDispatchStore, RedisTaskDispatchStore,
    TaskDispatchRecord, TaskDispatchStatus, get_task_execution_context,
)
from strider.core.task_runtime import InMemoryTaskSource, MysqlTaskSource, RedisTaskSource, TaskBatchRunner
from strider.network.item import Item
from strider.network.request import Request
from strider.pipelines import BasePipeline
from strider.pipelines.sink_router import compute_result_digest
from strider.queue.base import InMemoryLeaseQueue, QueueGovernanceConfig, QueueState
from strider.queue.redis_lease import RedisLeaseQueue


@pytest.fixture(params=["memory", "sqlite", "redis"])
def intent_store(request):
    if request.param == "memory":
        yield InMemoryTaskDispatchStore()
    elif request.param == "sqlite":
        db = _SqliteMysqlDispatchAdapter()
        try:
            yield MysqlTaskDispatchStore(db)
        finally:
            db.close()
    else:
        client = request.getfixturevalue("local_redis_stage1")
        yield RedisTaskDispatchStore("intent_" + uuid.uuid4().hex, redis_client=client)


def _dispatch(did="first", token="token-a", epoch=0):
    return TaskDispatchRecord(
        dispatch_id=did, run_id="run", batch_id="batch", batch_epoch=1,
        task_id="t", task_stable_key="key:t", claim_token=token,
        status=TaskDispatchStatus.STAGED, requeue_epoch=epoch,
        request_events=({"request_id": "root", "payload_json": "{}"},),
    )


def _event(store):
    ctx = store.get_request_context("run", "root")
    assert ctx is not None
    return bind_runtime_event_with_task_context(
        TaskStateEvent("t", state=-1), run_id="run", request_id="root",
        parser_name="Parser", scope="post_commit", logical_index=0, task_ctx=ctx,
    )


def _mark(store, event):
    return store.mark_request_intent(
        "run", "root", dispatch_id=event.payload["dispatch_id"],
        task_id="t", claim_token=event.payload["lease_token"],
        state_intent=safe_dumps(event.to_dict()),
    )


@pytest.mark.parametrize("register_first", [False, True])
def test_request_intent_is_adopted_in_either_handoff_order(intent_store, register_first):
    store = intent_store
    first = _dispatch()
    store.stage_dispatch(first)
    store.mark_published(first.dispatch_id, claim_token=first.claim_token)
    assert store.abort_dispatch(first.dispatch_id, claim_token=first.claim_token)
    # HANDOFF is still a valid business context, but not publishing authority.
    event = _event(store)
    assert not store.mark_publishing(first.dispatch_id, claim_token=first.claim_token)
    if register_first:
        assert _mark(store, event)[1]
    second = replace(first, dispatch_id="second", claim_token="token-b")
    store.stage_dispatch(second)
    if not register_first:
        adopted, newly = _mark(store, event)
        assert adopted.dispatch_id == second.dispatch_id and newly
    current = store.get_dispatch(second.dispatch_id)
    assert current.explicit_updated and safe_loads(current.state_intent) == event.to_dict()
    rebound, newly = _mark(store, _event(store))
    assert not newly and rebound.state_intent == current.state_intent
    assert store.finish_node("run", "root", "succeeded").action == "none"
    decision = store.mark_published(second.dispatch_id, claim_token=second.claim_token)
    assert decision.explicit_updated and decision.claim_token == "token-b"


def test_inherited_rejection_waits_for_successor_publication(intent_store):
    now = 100.0
    source = InMemoryTaskSource([{"id": "t"}], clock=lambda: now)
    source.reset_for_new_batch(batch_epoch=1)
    store = intent_store
    runner = TaskBatchRunner(
        RuntimeConfig(spider_name="handoff"), run_id="run", task_source=source,
        dispatch_store=store, queue=InMemoryLeaseQueue(), pipelines=[],
        parser_registry=ParserRegistry([BaseParser()]),
    )
    try:
        first = source.claim_tasks(batch_id="batch", batch_epoch=1, lease_seconds=60)[0]
        store.stage_dispatch(_dispatch(token=first.lease_token))
        event = _event(store)
        assert _mark(store, event)[1]
        now += 61
        assert source.reap_expired_tasks()[0] == 1
        token = source.claim_tasks(batch_id="batch", batch_epoch=1)[0].lease_token
        store.stage_dispatch(_dispatch("second", token))

        def assert_deferred():
            with pytest.raises(EventBackpressureRetryError):
                runner._handle_task_state_event(event)
            assert source.get_task_lease_state("t") == (2, token, 1)
            assert not store.has_applied_intent(safe_dumps(event.to_dict()))

        assert_deferred()
        assert store.mark_publishing("second", claim_token=token)
        assert_deferred()
        store.mark_published("second", claim_token=token)
        runner._handle_task_state_event(event)
        assert source.get_state("t") == -1
        assert store.get_dispatch("second").source_settled
    finally:
        runner._close_seed_parsers()
        runner.context.close()


@pytest.mark.parametrize("fault", ["token", "round", "task", "state"])
def test_request_intent_rejects_unrelated_lease_round_and_conflicting_output(intent_store, fault):
    store = intent_store
    first = _dispatch()
    store.stage_dispatch(first)
    event = _event(store)
    if fault == "token":
        event = replace(event, payload={**event.payload, "lease_token": "not-owner"})
    elif fault == "task":
        event = replace(event, payload={**event.payload, "task_id": "other"})
    elif fault == "round":
        store.stage_dispatch(_dispatch("second", "token-b", epoch=1))
    else:
        _mark(store, event)
        event = replace(event, payload={**event.payload, "state": 1})
    before = store.get_dispatch("second" if fault == "round" else "first")
    with pytest.raises(RuntimeError):
        store.mark_request_intent(
            "run", "root", dispatch_id=event.payload["dispatch_id"],
            task_id=event.payload["task_id"], claim_token=event.payload["lease_token"],
            state_intent=safe_dumps(event.to_dict()),
        )
    assert store.get_dispatch(before.dispatch_id) == before


def _replay_case(source, store, outbox, queue, expire, *, size, partial=False, legacy=False, reopen=None, notify=False):
    writes, parsed, contexts = [], [], []

    class Product(Item):
        __table_name__ = "products"

    class Parser(BaseParser):
        def start_requests(self, task):
            yield Request("https://example.invalid/a", request_id="a", auto_request=False)
            if partial:
                yield Request("https://example.invalid/b", request_id="b", auto_request=False)

        def parse(self, request, response):
            parsed.append(request.request_id)
            ctx = get_task_execution_context()
            contexts.append(ctx)
            if request.request_id == "a":
                yield Product(id=1, body="x" * size)
                if notify:
                    yield PostCommitEvent("refresh", {"same": 1})
                yield TaskStateEvent(ctx.task_id, state=-1)

    class Sink(BasePipeline):
        pipeline_id = "save"
        def save_items(self, table, items):
            writes.extend(row["id"] for row in items)
            return True

    def runner(ds):
        return TaskBatchRunner(
            RuntimeConfig(spider_name="intent", retry=RetryConfig(max_retries=2, retry_delay_seconds=0)),
            run_id="run", task_source=source, dispatch_store=ds, event_outbox=outbox,
            queue=queue, pipelines=[Sink()], parser_registry=ParserRegistry([Parser()]),
            event_handlers={"refresh": lambda ev: None},
        )

    r = runner(store)
    worker = ParserWorker("w", r.context, threading.Event())
    second = None
    second_worker = None
    try:
        task = source.claim_tasks(lease_seconds=60)[0]
        r._dispatch_task_record(task)
        if partial:
            lease = queue.claim("w")[0]
            assert lease.request_id == "a"
            worker.process_lease(lease)
            # Capacity now leaves the original claim alive. Simulate the
            # publisher actually going away before testing claim takeover.
            assert source.get_task_lease_state(task.task_id)[0] == 2
            expire()
            assert source.reap_expired_tasks()[0] == 1
        else:
            lease = queue.claim("w")[0]
            with ExitStack() as stack:
                stack.enter_context(patch.object(outbox, "stage_events", side_effect=ConnectionError("before stage")))
                if legacy:
                    def legacy_bind(raw, **kw):
                        current = bind_runtime_event_with_task_context(raw, **kw)
                        return replace(current, idempotency_key=raw.idempotency_key, event_id=raw.event_id).bind_context(
                            **{k: v for k, v in kw.items() if k != "task_ctx"}
                        )
                    stack.enter_context(patch("strider.core.delivery.bind_runtime_event_with_task_context",
                                              side_effect=legacy_bind))
                    stack.enter_context(patch("strider.core.delivery._compute_result_digest",
                                              side_effect=lambda *a, **kw: compute_result_digest(
                                                  *a, **{**kw, "include_task_credentials": True})))
                    original = worker._result_manager._build_serialized_task_result
                    def legacy_snapshot(*args, **kwargs):
                        result = safe_loads(original(*args, **kwargs), restore_bytes=True)
                        result["digest_version"] = 2
                        return safe_dumps(result, allow_bytes_envelope=True)
                    stack.enter_context(patch.object(worker._result_manager, "_build_serialized_task_result",
                                                     side_effect=legacy_snapshot))
                worker.process_lease(lease)
            assert len(queue.get_task_progress("a")["pipelines"]) == 1
            snapshot = safe_loads(queue.get_task_result("a"), restore_bytes=True)
            assert snapshot["replayable"] == (size < 512_000)
            assert snapshot["digest_version"] == (2 if legacy else 3)
            expire()
            assert source.reap_expired_tasks()[0] == 1
        second_store = reopen() if reopen else store
        second = runner(second_store)
        second_worker = ParserWorker("next", second.context, threading.Event())
        second.recover_unfinished_dispatches()
        second._dispatch_task_record(source.claim_tasks(lease_seconds=60)[0])
        for lease in queue.claim("next", count=2):
            second_worker.process_lease(lease)
        dispatcher = EventOutboxDispatcher(outbox, second.context.event_handlers, retry_backoff_seconds=0)
        for _ in range(3):
            dispatcher.drain_once()
        assert source.get_task_lease_state(task.task_id)[0] == -1
        assert queue.get_request_state("a") == QueueState.SUCCEEDED
        assert queue.stats().dead == 0
        assert outbox.stats()["succeeded"] == (2 if notify else 1) and outbox.stats()["dead"] == 0
        assert writes == [1]
        assert all(context is not None for context in contexts)
        assert parsed.count("a") == (2 if size > 512_000 and not partial else 1)
        assert ("b" in parsed) == partial
    finally:
        worker._close_owned_resources()
        r._close_seed_parsers()
        r.context.close()
        if second_worker:
            second_worker._close_owned_resources()
        if second:
            second._close_seed_parsers()
            second.context.close()


@pytest.mark.parametrize("size,partial", [(10, False), (540_000, False), (10, True)])
def test_replay_and_partial_handoff_with_persisted_dispatch(intent_store, size, partial):
    now = [100.0]
    source = InMemoryTaskSource([{"id": "t"}], clock=lambda: now[0])
    queue = InMemoryLeaseQueue(
        clock=lambda: now[0],
        governance=QueueGovernanceConfig(max_queue_size=1 if partial else None),
    )
    _replay_case(
        source, intent_store, InMemoryEventOutboxStore(), queue,
        lambda: now.__setitem__(0, now[0] + 120), size=size, partial=partial,
    )


@pytest.mark.parametrize("size,partial", [(10, False), (540_000, False), (10, True)])
def test_real_redis_reopen_preserves_request_intent(local_redis_stage1, size, partial):
    client = local_redis_stage1
    ns = "r4_" + uuid.uuid4().hex
    source = RedisTaskSource(ns, redis_client=client)
    source.add_tasks([{"id": "t"}])
    queue = RedisLeaseQueue(ns + "_q", redis_client=client,
                            governance=QueueGovernanceConfig(max_queue_size=1 if partial else None))
    outbox = RedisEventOutboxStore(ns + "_e", redis_client=client)
    store = source.create_default_dispatch_store()
    def expire():
        for tid in client.zrange(source._leased_key, 0, -1):
            client.zadd(source._leased_key, {tid: 1})
    _replay_case(source, store, outbox, queue, expire, size=size, partial=partial,
                 reopen=source.create_default_dispatch_store)


def _mysql_store(db, ns):
    return MysqlTaskDispatchStore(db, dispatch_table=ns + "_d", tree_table=ns + "_n",
                                  requeue_epoch_table=ns + "_r")


def _drop_mysql(db, tables, *, source_table=None):
    if source_table and db.find("SHOW TABLES LIKE 'strider_task_run_results'"):
        conn, cursor = db.get_connection()
        try:
            cursor.execute("DELETE FROM strider_task_run_results WHERE source_table=%s", (source_table,))
            conn.commit()
        finally:
            db.close_connection(conn, cursor)
    for table in tables:
        db.execute(f"DROP TABLE IF EXISTS `{table}`")


@pytest.mark.parametrize("size,partial", [(10, False), (540_000, False), (10, True)])
def test_mysql8_reopen_preserves_request_intent(mysql_test_cfg, size, partial):
    db = _make_db(mysql_test_cfg)
    ns = "r4_" + uuid.uuid4().hex[:10]
    tasks = ns + "_t"
    store = _mysql_store(db, ns)
    try:
        db.execute(f"CREATE TABLE `{tasks}` (id INT PRIMARY KEY, state INT NOT NULL DEFAULT 0) ENGINE=InnoDB")
        db.execute(f"INSERT INTO `{tasks}` (id) VALUES (1)")
        source = MysqlTaskSource(tasks, ["id"], mysqldb=db)
        source.ensure_schema()
        queue = InMemoryLeaseQueue(governance=QueueGovernanceConfig(max_queue_size=1 if partial else None))
        def expire():
            db.execute(f"UPDATE `{tasks}` SET claim_expires_at=1 WHERE state=2")
        _replay_case(source, store, InMemoryEventOutboxStore(), queue, expire,
                     size=size, partial=partial, reopen=lambda: _mysql_store(db, ns))
    finally:
        _drop_mysql(db, [tasks, ns + "_n", ns + "_d", ns + "_r", store._intent_receipts_table], source_table=tasks)
        db.close()


def _concurrent_handoff(store, other):
    first = _dispatch()
    store.stage_dispatch(first)
    store.mark_published(first.dispatch_id, claim_token=first.claim_token)
    event = _event(store)
    barrier = threading.Barrier(2)
    def attach():
        barrier.wait()
        _mark(store, event)
    def takeover():
        barrier.wait()
        other.stage_dispatch(_dispatch("second", "token-b"))
    with ThreadPoolExecutor(max_workers=2) as pool:
        a, b = pool.submit(attach), pool.submit(takeover)
        a.result(timeout=10)
        b.result(timeout=10)
    adopted = other.get_dispatch("second")
    assert adopted.explicit_updated and safe_loads(adopted.state_intent) == event.to_dict()


def test_redis_concurrent_intent_and_handoff(local_redis_stage1):
    ns = "r4_race_" + uuid.uuid4().hex
    _concurrent_handoff(
        RedisTaskDispatchStore(ns, redis_client=local_redis_stage1),
        RedisTaskDispatchStore(ns, redis_client=local_redis_stage1),
    )


def test_mysql8_concurrent_intent_and_handoff(mysql_test_cfg):
    db = _make_db(mysql_test_cfg)
    ns = "r4_" + uuid.uuid4().hex[:10]
    try:
        _concurrent_handoff(_mysql_store(db, ns), _mysql_store(db, ns))
    finally:
        _drop_mysql(db, [ns + "_n", ns + "_d", ns + "_r", ns + "_d_intents"])
        db.close()


def test_legacy_large_event_snapshot_retains_original_authority_and_progress():
    now = [100.0]
    _replay_case(
        InMemoryTaskSource([{"id": "t"}], clock=lambda: now[0]),
        InMemoryTaskDispatchStore(), InMemoryEventOutboxStore(),
        InMemoryLeaseQueue(clock=lambda: now[0]),
        lambda: now.__setitem__(0, now[0] + 120), size=540_000, legacy=True, notify=True,
    )


def test_context_read_failure_retries_before_parser_can_lose_task_identity():
    parsed = []
    class Parser(BaseParser):
        def start_requests(self, task):
            yield Request("https://example.invalid/a", request_id="a", auto_request=False)
        def parse(self, request, response):
            parsed.append(get_task_execution_context())
            yield TaskStateEvent("t", state=-1)
    store = InMemoryTaskDispatchStore()
    source = InMemoryTaskSource([{"id": "t"}])
    queue = InMemoryLeaseQueue()
    box = InMemoryEventOutboxStore()
    runner = TaskBatchRunner(
        RuntimeConfig(spider_name="readfail", retry=RetryConfig(retry_delay_seconds=0)),
        task_source=source, dispatch_store=store, queue=queue, event_outbox=box,
        pipelines=[], run_id="run", parser_registry=ParserRegistry([Parser()]),
    )
    worker = ParserWorker("w", runner.context, threading.Event())
    try:
        runner._dispatch_task_record(source.claim_tasks()[0])
        with patch.object(store, "get_request_context", side_effect=ConnectionError("cannot read owner")):
            worker.process_lease(queue.claim("w")[0])
        assert parsed == [] and source.get_state("t") == 2
        assert queue.stats().ready == 1 and box.stats()["pending"] == 0
        worker.process_lease(queue.claim("w")[0])
        dispatcher = EventOutboxDispatcher(box, runner.context.event_handlers)
        dispatcher.drain_once()
        assert len(parsed) == 1 and parsed[0].task_stable_key
        assert source.get_state("t") == -1 and queue.is_completed("a")
    finally:
        worker._close_owned_resources()
        runner._close_seed_parsers()
        runner.context.close()


def test_legacy_custom_marker_keeps_its_original_exact_owner_contract():
    class LegacyStore(InMemoryTaskDispatchStore):
        def mark_explicit_updated(self, run_id, task_id, *, batch_explicit=False, dispatch_id=""):
            return super().mark_explicit_updated(
                run_id, task_id, batch_explicit=batch_explicit, dispatch_id=dispatch_id
            )
    class Parser(BaseParser):
        def start_requests(self, task):
            yield Request("https://example.invalid/a", request_id="a", auto_request=False)
        def parse(self, request, response):
            yield TaskStateEvent("t", state=-1)
    source, store, box, queue = (
        InMemoryTaskSource([{"id": "t"}]), LegacyStore(),
        InMemoryEventOutboxStore(), InMemoryLeaseQueue(),
    )
    runner = TaskBatchRunner(
        RuntimeConfig(spider_name="legacy_marker"), task_source=source,
        dispatch_store=store, event_outbox=box, queue=queue, pipelines=[], run_id="run",
        parser_registry=ParserRegistry([Parser()]),
    )
    worker = ParserWorker("w", runner.context, threading.Event())
    try:
        assert not runner._supports_intent
        runner._dispatch_task_record(source.claim_tasks()[0])
        worker.process_lease(queue.claim("w")[0])
        EventOutboxDispatcher(box, runner.context.event_handlers).drain_once()
        assert source.get_state("t") == -1 and queue.is_completed("a")
        assert box.stats()["succeeded"] == 1
    finally:
        worker._close_owned_resources()
        runner._close_seed_parsers()
        runner.context.close()


@pytest.mark.parametrize("taken_over", [False, True])
def test_atomic_request_intent_uses_actual_owner_marker_and_propagates_its_failure(taken_over):
    store = InMemoryTaskDispatchStore()
    first = _dispatch()
    store.stage_dispatch(first)
    event = _event(store)
    store.abort_dispatch(first.dispatch_id, claim_token=first.claim_token)
    target_id = first.dispatch_id
    if taken_over:
        target_id = "second"
        store.stage_dispatch(_dispatch(target_id, "token-b"))
    before = store.get_dispatch(target_id)
    with patch.object(store, "mark_explicit_updated", side_effect=ConnectionError("marker unavailable")) as marker:
        with pytest.raises(ConnectionError, match="marker unavailable"):
            _mark(store, event)
        marker.assert_called_once()
        assert marker.call_args.kwargs["dispatch_id"] == target_id
    assert store.get_dispatch(target_id) == before
    with patch.object(store, "mark_explicit_updated", wraps=store.mark_explicit_updated) as marker:
        recorded, newly = _mark(store, event)
        marker.assert_called_once()
    assert newly and recorded.dispatch_id == target_id and recorded.explicit_updated


def test_unrelated_request_intent_never_enters_the_marker_write_path():
    store = InMemoryTaskDispatchStore()
    store.stage_dispatch(_dispatch())
    event = _event(store)
    with patch.object(store, "mark_explicit_updated", side_effect=AssertionError("invalid owner reached marker")) as marker:
        with pytest.raises(RuntimeError):
            _mark(store, replace(event, payload={**event.payload, "lease_token": "other"}))
        marker.assert_not_called()
    assert not store.get_dispatch("first").explicit_updated
