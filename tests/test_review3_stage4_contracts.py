"""跨后端的同轮接管、重排进度和封批合同。"""

from dataclasses import replace

import pytest
from test_review2_stage1_fixes import (
    _SqliteMysqlDispatchAdapter,
    local_redis_stage1 as local_redis_stage1,
)
from strider.core.task_dispatch import (
    InMemoryTaskDispatchStore,
    MysqlTaskDispatchStore,
    RedisTaskDispatchStore,
    TaskDispatchRecord,
    TaskDispatchStatus,
)
from strider.core.task_runtime import InMemoryTaskSource, RedisTaskSource


def check_dispatch_contract(store):
    run = "round3_contract"
    d1 = TaskDispatchRecord(
        dispatch_id="round3_a",
        run_id=run,
        batch_id="b",
        batch_epoch=1,
        task_id="t",
        task_stable_key="key:t",
        claim_token="a",
        status=TaskDispatchStatus.STAGED,
        request_events=({"request_id": "root", "payload_json": "{}"},),
    )
    intent = '{"event_type":"task_state","payload":{"state":-1},"event_id":"reject"}'
    assert store.stage_dispatch(d1)[0] == "staged"
    assert store.mark_seed_items_committed(d1.dispatch_id, claim_token="a")
    assert store.mark_published(d1.dispatch_id, claim_token="a").action == "none"
    assert store.register_child_enqueuing(run, "root", "child")
    assert store.mark_explicit_updated(
        run, "t", dispatch_id=d1.dispatch_id, state_intent=intent
    )
    assert store.finish_node(run, "root", "succeeded").action == "none"
    assert store.abort_dispatch(d1.dispatch_id, claim_token="a", reason="lost lease")
    assert store.purge_settled_dispatches(run_id=run, max_age_seconds=0) == 0
    d2 = replace(d1, dispatch_id="round3_b", claim_token="b")
    assert store.stage_dispatch(d2)[0] == "staged"
    adopted = store.get_dispatch(d2.dispatch_id)
    assert adopted.seed_items_committed and adopted.explicit_updated
    assert adopted.state_intent == intent
    assert store.purge_settled_dispatches(run_id=run, max_age_seconds=0) == 1
    assert store.get_node_owner(run, "child") == (d2.dispatch_id, "t", "PENDING")
    assert store.mark_published(d2.dispatch_id, claim_token="b").action == "none"
    decision = store.finish_node(run, "child", "dead", "failed")
    assert (decision.action, decision.claim_token) == ("nack_dead", "b")
    assert decision.explicit_updated
    assert store.bump_requeue_epoch_for_dispatch(d2.dispatch_id) == 1
    assert store.bump_requeue_epoch_for_dispatch(d2.dispatch_id) == 1
    assert store.get_requeue_epoch(run, "b", "key:t") == 1
    d3 = replace(
        d1,
        dispatch_id="round3_c",
        claim_token="c",
        requeue_epoch=1,
        request_events=({"request_id": "next", "payload_json": "{}"},),
    )
    assert store.stage_dispatch(d3)[0] == "staged"
    fresh = store.get_dispatch(d3.dispatch_id)
    assert not fresh.seed_items_committed and not fresh.explicit_updated
    assert not fresh.state_intent


def test_memory_dispatch_contract():
    check_dispatch_contract(InMemoryTaskDispatchStore())


def test_mysql_dispatch_contract():
    db = _SqliteMysqlDispatchAdapter()
    try:
        check_dispatch_contract(MysqlTaskDispatchStore(db))
    finally:
        db.close()


def test_redis_dispatch_contract(local_redis_stage1):
    check_dispatch_contract(
        RedisTaskDispatchStore("round3", redis_client=local_redis_stage1)
    )


@pytest.mark.parametrize("kind", ["memory", "redis"])
def test_batch_seal_defers_late_seed_until_next_epoch(kind, request):
    src = (
        InMemoryTaskSource()
        if kind == "memory"
        else RedisTaskSource(
            "round3_seal",
            redis_client=request.getfixturevalue("local_redis_stage1"),
            retain_seed=True,
        )
    )
    src.add_tasks([{"id": "first"}])
    src.reset_for_new_batch(batch_epoch=1)
    assert src.seal_batch(1)["todo"] == 1
    (task,) = src.claim_tasks(batch_epoch=1)
    assert src.seal_batch(1)["doing"] == 1
    assert src.ack_task(task.task_id, lease_token=task.lease_token, batch_epoch=1)
    closed = src.seal_batch(1)
    src.add_tasks([{"id": "late"}])
    assert src.claim_tasks(batch_epoch=1) == []
    assert closed == src.task_counts(batch_epoch=1) == src.seal_batch(1)
    assert closed["total"] == closed["done"] == 1
    src.reset_for_new_batch(batch_epoch=2)
    assert {t.task_id for t in src.claim_tasks(batch_epoch=2, limit=5)} == {
        "first",
        "late",
    }


@pytest.mark.parametrize("kind", ["memory", "redis"])
def test_source_and_dispatch_advance_together(kind, request):
    from strider.core.base_parser import BaseParser
    from strider.core.events import TaskStateEvent, EventOutboxDispatcher
    from strider.core.runtime import RuntimeConfig
    from strider.core.serialization import ParserRegistry
    from strider.core.task_dispatch import get_task_execution_context
    from strider.core.task_runtime import TaskBatchRunner
    from strider.queue.base import InMemoryLeaseQueue

    src = (
        InMemoryTaskSource(max_retries=4)
        if kind == "memory"
        else RedisTaskSource(
            "round3_pages",
            redis_client=request.getfixturevalue("local_redis_stage1"),
            max_attempts=5,
        )
    )
    src.add_tasks([{"id": "pages"}])
    rounds = []

    class Pages(BaseParser):
        def start_requests(self, task):
            epoch = get_task_execution_context().requeue_epoch
            rounds.append(epoch)
            if epoch < 4:
                yield TaskStateEvent("pages", state=0)

    runner = TaskBatchRunner(
        RuntimeConfig(spider_name="pages"),
        run_id="r",
        task_source=src,
        queue=InMemoryLeaseQueue(),
        pipelines=[],
        parser_registry=ParserRegistry([Pages()]),
    )
    box = runner.context.event_outbox
    sender = EventOutboxDispatcher(
        box, runner.context.event_handlers, retry_backoff_seconds=0
    )
    try:
        assert runner._atomic_requeue
        for expected in range(5):
            (rec,) = src.claim_tasks()
            runner._dispatch_task_record(rec)
            sender.drain_once()
            assert rounds[-1] == expected
            assert runner.dispatch_store.get_requeue_epoch(
                "r", "", rec.stable_key
            ) == min(expected + 1, 4)
        assert rounds == list(range(5))
        assert src.task_counts()["succeeded"] == 1
        assert box.stats()["succeeded"] == 4
    finally:
        runner._close_seed_parsers()
        runner.context.close()
        runner._close_owned_dispatch_store()
