"""源任务结算：从用户提供的 strider_review_7ec3043.py 提取故障时序，断言最终业务状态。"""

import threading
from unittest.mock import patch
import pytest
from strider.control.worker_entry import _execute_worker_detailed
from strider.core.base_parser import BaseParser
from strider.core.events import (
    EventOutboxDispatcher,
    InMemoryEventOutboxStore,
    TaskStateEvent,
)
from strider.core.runtime import ParserWorker, RuntimeConfig
from strider.core.serialization import ParserRegistry
from strider.core.task_dispatch import (
    InMemoryTaskDispatchStore,
    get_task_execution_context,
)
from strider.core.task_runtime import (
    InMemoryBatchCoordinator,
    InMemoryTaskSource,
    TaskBatchRunner,
)
from strider.network.item import Item
from strider.network.request import Request
from strider.pipelines import BasePipeline
from strider.queue.base import (
    InMemoryLeaseQueue,
    QueueConnectionError,
    QueueGovernanceConfig,
)


def requeue_seed_items():
    emitted = []
    persisted = []
    epochs = []

    class Row(Item):
        __table_name__ = "test_results"

        def __init__(self, val):
            self.row_no = val

    class SeedItems(BaseParser):
        def start_requests(self, task):
            epochs.append(get_task_execution_context().requeue_epoch)
            number = len(emitted) + 1
            emitted.append(number)
            yield Row(number)
            if number == 1:
                yield TaskStateEvent("t", state=0, reason="fetch next page")

    class Sink(BasePipeline):
        pipeline_id = "sink"

        def save_items(self, table, items):
            persisted.extend(i["row_no"] for i in items)
            return True

    src = InMemoryTaskSource([{"id": "t"}])
    store = InMemoryTaskDispatchStore()
    runner = TaskBatchRunner(
        RuntimeConfig(spider_name="seed_requeue"),
        run_id="run",
        task_source=src,
        queue=InMemoryLeaseQueue(),
        pipelines=[Sink()],
        parser_registry=ParserRegistry([SeedItems()]),
        dispatch_store=store,
        check_task_interval=0.01,
    )
    runner.run_blocking()
    return dict(
        emitted=emitted,
        persisted=persisted,
        epochs=epochs,
        source=src.get_state("t"),
        delivery=runner.result.delivery_status,
    )


def interrupted_fanout(mode="outage"):

    class Roots(BaseParser):
        def start_requests(self, task):
            for rid in ("p1", "fast", "p2"):
                yield Request(
                    "https://example.invalid/" + rid,
                    request_id=rid,
                    auto_request=False,
                    priority=200 if rid == "fast" else 10,
                )

        def parse(self, request, response):
            if request.request_id == "p1":
                yield Request(
                    "https://example.invalid/child",
                    request_id="child",
                    auto_request=False,
                    priority=300,
                )

    src = InMemoryTaskSource([{"id": "t"}])
    q = InMemoryLeaseQueue(
        governance=QueueGovernanceConfig(max_queue_size=2 if mode == "capacity" else 3)
    )
    store = InMemoryTaskDispatchStore()
    r = TaskBatchRunner(
        RuntimeConfig(spider_name="pub"),
        run_id="r",
        task_source=src,
        queue=q,
        pipelines=[],
        parser_registry=ParserRegistry([Roots()]),
        dispatch_store=store,
    )
    worker = ParserWorker("w", r.context, threading.Event())
    enqueue = q.enqueue
    seen = []

    def interleave(rid, *a, **kw):
        if rid == "fast":
            first = q.claim("w")[0]
            assert first.request_id == "p1"
            worker.process_lease(first)
            seen.append(store.get_node_owner("r", "child")[2])
        if rid == "p2":
            if mode == "outage":
                raise QueueConnectionError("temporary outage before p2")
        return enqueue(rid, *a, **kw)

    try:
        with patch.object(q, "enqueue", side_effect=interleave):
            r._dispatch_task_record(src.claim_tasks()[0])
        assert seen == ["PENDING"]
        seen.append(store.get_node_owner("r", "child")[2])

        def complete_fast():
            fast = q.claim("w")[0]
            assert fast.request_id == "fast"
            worker.process_lease(fast)

        if mode == "capacity":
            assert src.get_state("t") == 2
            complete_fast()
            r.recover_unfinished_dispatches()
        if src.get_state("t") == 0:
            r._dispatch_task_record(src.claim_tasks()[0])
        second = q.claim("w")[0]
        assert second.request_id == "p2"
        worker.process_lease(second)
        if mode != "capacity":
            complete_fast()
        seen.append(store.get_node_owner("r", "child")[2])
        state = src.get_state("t")
        pending = q.stats().ready
        child = q.claim("w")[0]
        assert child.request_id == "child"
        q.nack("child", child.lease_token, force_dead=True, error="failed")
        r.context.notify_task_finished("child", "dead", "failed")
        return dict(
            child_nodes=seen,
            still_queued=pending,
            source_before=state,
            source_after=src.get_state("t"),
        )
    finally:
        worker._close_owned_resources()
        r._close_seed_parsers()
        r.context.close()


def reclaim_during_gc(retain):

    class T3Tree(BaseParser):
        def start_requests(self, task):
            yield Request("https://example.invalid/root", auto_request=False)

        def parse(self, request, response):
            yield Request(
                "https://example.invalid/child", request_id="child", auto_request=False
            )

    now = [100.0]
    clock = lambda: now[0]
    src = InMemoryTaskSource([{"id": "t"}], clock=clock)
    queue = InMemoryLeaseQueue(clock=clock)
    tree = InMemoryTaskDispatchStore(clock=clock)
    r = TaskBatchRunner(
        RuntimeConfig(spider_name="gc"),
        run_id="r",
        queue=queue,
        pipelines=[],
        parser_registry=ParserRegistry([T3Tree()]),
        task_source=src,
        dispatch_store=tree,
        dispatch_retention_seconds=retain,
    )
    worker = ParserWorker("w", r.context, threading.Event())
    try:
        r._dispatch_task_record(src.claim_tasks(lease_seconds=5)[0])
        parent = queue.claim("w")[0]
        worker.process_lease(parent)
        assert tree.get_node_owner("r", "child")[2] == "PENDING"
        now[0] += 10
        assert src.reap_expired_tasks() == (1, 0)
        with patch.object(r._bg_stop_event, "wait", side_effect=[False, True]):
            r._task_lease_renewer_loop()
        now[0] += 5
        with patch.object(r._bg_stop_event, "wait", side_effect=[False, True]):
            r._task_source_reaper_loop()
        r._dispatch_task_record(src.claim_tasks(lease_seconds=5)[0])
        before = src.get_state("t")
        still_ready = queue.stats().ready
        owner = tree.get_node_owner("r", "child")
        child = queue.claim("w")[0]
        assert child.request_id == "child"
        queue.nack("child", child.lease_token, force_dead=True, error="child failed")
        r.context.notify_task_finished("child", "dead", "child failed")
        return dict(
            ready=still_ready,
            child_node=owner[2] if owner else None,
            source_before=before,
            source_after=src.get_state("t"),
        )
    finally:
        worker._close_owned_resources()
        r._close_seed_parsers()
        r.context.close()


class T3Reject(BaseParser):
    def start_requests(self, task):
        yield TaskStateEvent("t", state=-1, reason="explicit failure", event_id="ev")

    def parse(self, request, response):
        return []


def make_t3(src, coord=None, **options):
    return TaskBatchRunner(
        RuntimeConfig(spider_name="t3", thread_count=1),
        run_id="run",
        task_source=src,
        queue=InMemoryLeaseQueue(),
        dispatch_store=InMemoryTaskDispatchStore(),
        pipelines=[],
        check_task_interval=0.01,
        max_batches=1,
        parser_registry=ParserRegistry([T3Reject()]),
        batch_coordinator=coord,
        event_outbox=InMemoryEventOutboxStore(),
        **options,
    )


def batch_late_task():
    src = InMemoryTaskSource()
    coord = InMemoryBatchCoordinator("batch", batch_interval_seconds=60)
    r = make_t3(src, coord)
    counts = src.task_counts
    snapshots = []

    def late(**kwargs):
        data = counts(**kwargs)
        snapshots.append(data)
        if len(snapshots) == 2:
            src.add_task({"id": "t"})
        return data

    with patch.object(src, "task_counts", side_effect=late):
        r.run_blocking()
    b = r.completed_batches[0]
    return dict(
        batch_closed=b.is_done,
        total=b.total_count,
        done=b.done_count,
        failed=b.fail_count,
        todo=counts(batch_epoch=b.batch_epoch)["todo"],
        result=r.result.delivery_status,
    )


def negative_on_reclaim(crash):

    class RejectParse(BaseParser):
        def start_requests(self, task):
            yield Request("https://example.invalid/root", auto_request=False)

        def parse(self, request, response):
            yield TaskStateEvent("t", state=-1, event_id="reject")

    now = [100.0]
    clock = lambda: now[0]
    source = InMemoryTaskSource([{"id": "t"}], clock=clock)
    queue = InMemoryLeaseQueue(clock=clock)
    tree = InMemoryTaskDispatchStore(clock=clock)
    box = InMemoryEventOutboxStore(clock=clock)
    r = TaskBatchRunner(
        RuntimeConfig(spider_name="reject"),
        run_id="r",
        queue=queue,
        pipelines=[],
        parser_registry=ParserRegistry([RejectParse()]),
        task_source=source,
        dispatch_store=tree,
        event_outbox=box,
    )
    w = ParserWorker("w", r.context, threading.Event())
    try:
        r._dispatch_task_record(source.claim_tasks(lease_seconds=5)[0])
        root = queue.claim("w")[0]
        w.process_lease(root)
        assert (
            source.get_state("t") == 2
            and box.get_event("reject").status.value == "pending"
        )
        if crash:
            now[0] += 10
            assert source.reap_expired_tasks() == (1, 0)
            r.recover_unfinished_dispatches()
            r._dispatch_task_record(source.claim_tasks(lease_seconds=5)[0])
            # The successor must be self-sufficient after normal retention GC.
            assert tree.purge_settled_dispatches(run_id="r", max_age_seconds=0) == 1
        before = source.get_state("t")
        sender = EventOutboxDispatcher(
            box, r.context.event_handlers, retry_backoff_seconds=0
        )
        for _ in range(3):
            sender.drain_once()
        return dict(
            source_before=before,
            source_after=source.get_state("t"),
            queued=queue.stats().ready,
            event=box.get_event("reject").status.value,
            attempts=box.get_event("reject").attempts,
        )
    finally:
        w._close_owned_resources()
        r._close_seed_parsers()
        r.context.close()


def ctrl_task_result_target(run_id, parameters, stop_event):

    class Explicit(BaseParser):
        def start_requests(self, task):
            yield TaskStateEvent(
                "t", state=parameters["state"], reason="business decision"
            )

    return TaskBatchRunner(
        RuntimeConfig(spider_name="example", thread_count=1),
        task_source=InMemoryTaskSource([{"id": "t"}]),
        parser_registry=ParserRegistry([Explicit()]),
        queue=InMemoryLeaseQueue(),
        pipelines=[],
        check_task_interval=0.01,
        batch_coordinator=InMemoryBatchCoordinator("probe", batch_interval_seconds=3600)
        if parameters["batch"]
        else None,
        max_batches=1,
        run_id=run_id,
    )


def test_a1_new_round_items_reach_sink_once():
    result = requeue_seed_items()
    assert result["epochs"] == [0, 1]
    assert result["emitted"] == result["persisted"] == [1, 2]
    assert result["source"] == 1 and result["delivery"] == "complete"


@pytest.mark.parametrize("mode", ["normal", "capacity", "outage"])
def test_a2_child_survives_partial_root_publish(mode):
    result = interrupted_fanout(mode)
    assert result["child_nodes"] == ["PENDING"] * 3
    assert result["still_queued"] == 1
    assert (result["source_before"], result["source_after"]) == (2, -1)


@pytest.mark.parametrize("retain", [None, 3])
def test_a3_gc_waits_for_handoff(retain):
    result = reclaim_during_gc(retain)
    assert result["ready"] == 1 and result["child_node"] == "PENDING"
    assert (result["source_before"], result["source_after"]) == (2, -1)


def test_a4_late_input_drains_before_close():
    result = batch_late_task()
    assert result["batch_closed"] and result["todo"] == 0
    assert result["total"] == result["done"] == result["failed"] == 1
    assert result["result"] == "failed"


@pytest.mark.parametrize("reclaim", [False, True])
def test_e1_reclaimed_task_adopts_intent(reclaim):
    result = negative_on_reclaim(reclaim)
    assert (result["source_before"], result["source_after"]) == (2, -1)
    assert result["event"] == "succeeded" and result["attempts"] == 1
    assert result["queued"] == 0


@pytest.mark.parametrize("batch", [True, False])
@pytest.mark.parametrize("state", [1, 0, -1])
def test_e3_worker_contract(batch, state):
    code, status, error, result = _execute_worker_detailed(
        __name__ + ":ctrl_task_result_target", "r", {"batch": batch, "state": state}
    )
    if state == 1:
        assert (code, status.value, result["delivery_status"]) == (
            0,
            "succeeded",
            "complete",
        )
        assert result["source_succeeded"] == 1 and result["source_failed"] == 0
    else:
        assert (code, status.value, result["delivery_status"]) == (
            1,
            "failed",
            "failed",
        )
        assert result["source_failed"] == 1 and result["source_succeeded"] == 0
        assert "source_failed=1" in error


@pytest.mark.parametrize("failure", ["before_nack", "after_nack", "lost_ack"])
def test_a1_replay_and_lease_loss_do_not_advance_twice(failure):
    now, rounds, saved = [100.0], [], []

    class Row(Item):
        __table_name__ = "pages"

        def __init__(self, page):
            self.page = page

    class Pages(BaseParser):
        def start_requests(self, task):
            epoch = get_task_execution_context().requeue_epoch
            rounds.append(epoch)
            yield Row(epoch + 1)
            if epoch == 0:
                yield TaskStateEvent("t", state=0, event_id="more")

    class Sink(BasePipeline):
        pipeline_id = "pages"

        def save_items(self, table, items):
            saved.extend(row["page"] for row in items)
            return True

    def clock():
        return now[0]

    src = InMemoryTaskSource([{"id": "t"}], clock=clock)
    box = InMemoryEventOutboxStore(clock=clock)
    runner = TaskBatchRunner(
        RuntimeConfig(spider_name="pages"),
        run_id="run",
        task_source=src,
        queue=InMemoryLeaseQueue(clock=clock),
        pipelines=[Sink()],
        parser_registry=ParserRegistry([Pages()]),
        event_outbox=box,
        dispatch_store=InMemoryTaskDispatchStore(clock=clock),
    )
    sender = EventOutboxDispatcher(
        box, runner.context.event_handlers, retry_backoff_seconds=0
    )

    def claim():
        runner._dispatch_task_record(src.claim_tasks(lease_seconds=5)[0])

    try:
        claim()
        if failure == "lost_ack":
            runner._handle_task_state_event(box.get_event("more").event)
        else:
            original = src.nack_task

            def nack(*args, **kwargs):
                if failure == "after_nack":
                    assert original(*args, **kwargs)
                raise ConnectionError("source response unavailable")

            with patch.object(src, "nack_task", side_effect=nack):
                sender.drain_once()
        if failure == "before_nack":
            now[0] += 10
            assert src.reap_expired_tasks() == (1, 0)
            with patch.object(runner._bg_stop_event, "wait", side_effect=[False, True]):
                runner._task_lease_renewer_loop()
            runner.recover_unfinished_dispatches()
            claim()
            sender.drain_once()
        assert src.get_state("t") == 0
        claim()
        sender.drain_once()
        # 同轮重领沿用已持久化的种子计划。只有显式重排才开启下一轮。
        assert rounds == [0, 1]
        assert saved == [1, 2]
        assert box.get_event("more").status.value == "succeeded"
        assert src.get_state("t") == 1
        assert runner.dispatch_store.count_unsettled_dispatches("run") == 0
    finally:
        runner._close_seed_parsers()
        runner.context.close()


def test_a4_mysql_input_and_close_use_one_admission_fence(tmp_path):
    from test_batch_epoch_fencing import _SqliteMysqlAdapter, _create_task_table
    from strider.core.task_runtime import MysqlTaskSource, MysqlBatchCoordinator

    db = _SqliteMysqlAdapter(str(tmp_path / "tasks.sqlite"))
    _create_task_table(db, "tasks", [])
    src = MysqlTaskSource("tasks", ["id", "url"], mysqldb=db)
    coord = MysqlBatchCoordinator("batches", "job", mysqldb=db)
    batch = coord.open_batch(task_source=src)
    check_mysql_admission(src, coord, batch, "tasks")


def check_mysql_admission(src, coord, batch, table):
    runner = make_t3(src, coord)
    ep = batch.batch_epoch
    try:
        with coord.batch_input(batch, task_source=src) as cursor:
            cursor.execute(
                f"INSERT INTO `{table}` (`url`, `batch_epoch`) VALUES (%s, %s)",
                ("https://example.invalid/late", ep),
            )
        assert not runner._finish_batch(batch, ep)
        (task,) = src.claim_tasks(batch_epoch=ep)
        assert not runner._finish_batch(batch, ep)
        assert src.ack_task(task.task_id, lease_token=task.lease_token, batch_epoch=ep)
        assert runner._finish_batch(batch, ep)
        assert (
            runner.completed_batches[0].done_count
            == runner.completed_batches[0].total_count
        )
        with pytest.raises(RuntimeError, match="closed"):
            with coord.batch_input(batch, task_source=src):
                pytest.fail("late writer entered a sealed epoch")
        assert src.task_counts(batch_epoch=ep)["todo"] == 0
    finally:
        runner.context.close()
