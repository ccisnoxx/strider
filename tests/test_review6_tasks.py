"""第六轮 B1/T1–T3：关批重启、轮次隔离、清理边界和事件身份。"""

from dataclasses import replace
from threading import Timer
from unittest.mock import patch
import uuid

import pytest

from test_mysql8_integration import _make_db, mysql_test_cfg as mysql_test_cfg
from test_review2_stage1_fixes import local_redis_stage1 as local_redis_stage1
from test_review4_intent_retention import _close, _reopen, _runner
from test_review4_intents import _dispatch, _drop_mysql, _mysql_store, intent_store as intent_store
from test_review5_intent_outbox import outbox_pair as outbox_pair

from strider.core.base_parser import BaseParser
from strider.core.events import (
    EventOutboxDispatcher, EventStatus, InMemoryEventOutboxStore, PostCommitEvent,
    RedisEventOutboxStore, TaskStateConflictError, TaskStateEvent,
)
from strider.core.runtime import RuntimeConfig
from strider.core.serialization import ParserRegistry, safe_dumps
from strider.core.task_dispatch import (
    InMemoryTaskDispatchStore, TaskDispatchDuplicateConflictError, get_task_execution_context,
)
from strider.core.task_runtime import (
    InMemoryBatchCoordinator, InMemoryTaskSource, MysqlBatchCoordinator, MysqlTaskSource,
    RedisTaskSource, TaskBatchRunner,
)
from strider.network.request import Request
from strider.queue.base import InMemoryLeaseQueue


def _batch_runner(source, coord, parser, *, run_id="run", maximum=1, **kwargs):
    return TaskBatchRunner(
        RuntimeConfig(
            spider_name="closed", thread_count=1, event_outbox_poll_interval=0.01,
            event_outbox_retry_backoff_seconds=10, event_outbox_drain_timeout_seconds=0.25,
        ),
        run_id=run_id, task_source=source, batch_coordinator=coord,
        parser_registry=ParserRegistry([parser]), queue=InMemoryLeaseQueue(),
        dispatch_store=InMemoryTaskDispatchStore(), max_batches=maximum, pipelines=[],
        check_task_interval=0.01, **kwargs,
    )


def test_closed_run_waits_for_retry_then_delivers_before_next_reset():
    now = [100.0]

    def clock():
        return now[0]

    coord = InMemoryBatchCoordinator("notify", batch_interval_seconds=5, clock=clock)
    source = InMemoryTaskSource([{"id": "t"}], clock=clock)
    box = InMemoryEventOutboxStore(clock=clock)
    trace = []

    def notify(event):
        trace.append(("notify", source.current_batch_epoch()))
        if trace.count(("notify", 1)) == 1:
            raise ConnectionError("retry later")

    class Parser(BaseParser):
        def start_requests(self, task):
            epoch = source.current_batch_epoch()
            trace.append(("seed", epoch))
            if epoch == 1:
                yield PostCommitEvent("notify")

    def run(maximum):
        runner = _batch_runner(
            source, coord, Parser(), maximum=maximum, clock=clock, event_outbox=box,
            event_handlers={"notify": notify},
        )
        runner.run_blocking()
        return runner.result

    assert run(1).pending_events == 1
    for tick in (101, 106):
        now[0] = tick
        waiting = run(2)
        assert (waiting.delivery_status, waiting.pending_events) == ("incomplete", 1)
        assert waiting.source_succeeded == 1 and len(coord.history) == 1
    now[0] = 111
    result = run(2)
    assert trace == [("seed", 1), ("notify", 1), ("notify", 1), ("seed", 2)]
    assert (result.delivery_status, result.pending_events, result.source_succeeded) == ("complete", 0, 2)
    assert run(2).source_succeeded == 2 and len(trace) == 4


@pytest.fixture(params=["memory", "mysql"])
def coordinator(request):
    name = "r6_" + uuid.uuid4().hex[:12]
    if request.param == "memory":
        coord = InMemoryBatchCoordinator(name)

        def remove_receipt():
            coord._batches.clear()

        yield lambda: coord, remove_receipt
        return
    db = _make_db(request.getfixturevalue("mysql_test_cfg"))
    try:
        yield (
            lambda: MysqlBatchCoordinator(name, "closed", mysqldb=db),
            lambda: db.execute(f"DELETE FROM `{name}`"),
        )
    finally:
        if db.find("SHOW TABLES LIKE 'strider_batch_runs'"):
            db.execute(f"DELETE FROM strider_batch_runs WHERE batch_table='{name}'")
        db.execute(f"DROP TABLE IF EXISTS `{name}`")
        db.close()


def test_batch_ownership_survives_restart_not_a_different_run(coordinator):
    reopen, remove_receipt = coordinator
    source = InMemoryTaskSource([{"id": "t"}])
    seeds = []

    class Reject(BaseParser):
        def start_requests(self, task):
            seeds.append(task["id"])
            yield TaskStateEvent("t", -1)

    def run(run_id):
        runner = _batch_runner(source, reopen(), Reject(), run_id=run_id, maximum=None)
        runner.run_blocking()
        return runner

    # Crash after joining the active batch, before starting the first claim.
    initial = _batch_runner(source, reopen(), Reject())
    try:
        joined, _ = initial._open_batch_atomic()
        assert joined.batch_epoch == 1
    finally:
        _close(initial)
    first = run("run")
    assert first.completed_batches[0].fail_count == 1
    unrelated = run("Run")
    assert unrelated.result.delivery_status == "complete" and unrelated.result.source_failed == 0
    same = run("run")
    assert (same.result.delivery_status, same.result.source_failed) == ("failed", 1)
    assert same.batches_run == 1 and not same.completed_batches
    remove_receipt()
    missing = run("run")
    assert missing.result.delivery_status == "incomplete"
    assert missing.result.missing_evidence == ("batch_settlement",)
    assert seeds == ["t"]


@pytest.mark.parametrize("cleanup", ["retain", "before", "after"])
def test_dead_descendant_is_not_inherited_on_requeue(intent_store, cleanup):
    _check_dead_descendant(intent_store, cleanup)


def _check_dead_descendant(store, cleanup):
    store.stage_dispatch(_dispatch())
    store.mark_published("first", claim_token="token-a")
    assert store.register_child_enqueued("run", "root", "child")
    assert store.finish_node("run", "root", "succeeded").action == "none"
    assert store.finish_node("run", "child", "dead").action == "nack_dead"
    store.mark_source_settled("first")
    if cleanup == "before":
        assert store.purge_settled_dispatches(max_age_seconds=0) == 1
    second = replace(_dispatch("second", "token-b", epoch=1),
                     request_events=({"request_id": "next", "payload_json": "{}"},))
    store.stage_dispatch(second)
    store.mark_published("second", claim_token="token-b")
    if cleanup == "after":
        assert store.purge_settled_dispatches(max_age_seconds=0) == 1
    if cleanup == "retain":
        assert store.get_node_owner("run", "child")[0] == "first"
        with pytest.raises(TaskDispatchDuplicateConflictError):
            store.register_child_enqueuing("run", "next", "child")
    assert store.finish_node("run", "next", "succeeded").action == "ack"


@pytest.fixture
def mysql_requeue(mysql_test_cfg):
    name = "round_" + uuid.uuid4().hex[:12]
    db = _make_db(mysql_test_cfg)
    store = _mysql_store(db, name)
    try:
        db.execute(f"CREATE TABLE `{name}` (id INT PRIMARY KEY, state INT NOT NULL DEFAULT 0) ENGINE=InnoDB")
        db.execute(f"INSERT INTO `{name}` (id) VALUES (1)")
        source = MysqlTaskSource(name, ["id"], mysqldb=db)
        source.ensure_schema()
        yield source, store, InMemoryEventOutboxStore()
    finally:
        _drop_mysql(db, [name, name + "_d", name + "_n", name + "_r", store._intent_receipts_table],
                    source_table=name)
        db.close()

def test_mysql_dead_descendant_stays_in_previous_round(mysql_requeue):
    _check_dead_descendant(mysql_requeue[1], "retain")


@pytest.fixture(params=["memory", "redis", "mysql"])
def requeue_backend(request):
    if request.param == "mysql":
        yield request.getfixturevalue("mysql_requeue")
    elif request.param == "redis":
        name = "round_" + uuid.uuid4().hex[:12]
        client = request.getfixturevalue("local_redis_stage1")
        source = RedisTaskSource(name, redis_client=client)
        source.add_tasks([{"id": "t"}])
        yield source, source.create_default_dispatch_store(), RedisEventOutboxStore(name + "_box", redis_client=client)
    else:
        yield InMemoryTaskSource([{"id": "t"}]), InMemoryTaskDispatchStore(), InMemoryEventOutboxStore()


def test_requeue_receipt_survives_successor_gc_and_cold_redelivery(requeue_backend):
    source, store, box = requeue_backend
    epochs = []

    class Parser(BaseParser):
        def start_requests(self, task):
            ctx = get_task_execution_context()
            epochs.append(ctx.requeue_epoch)
            if not ctx.requeue_epoch:
                yield TaskStateEvent(ctx.task_id, 0, event_id="again")

    runner = _runner(source, store, box, Parser())
    try:
        runner._prepare_run_settlement()
        task, = source.claim_tasks(owner_id="run:runner")
        runner._dispatch_task_record(task)
        sender = EventOutboxDispatcher(box, runner.context.event_handlers, retry_backoff_seconds=0)
        with patch.object(store, "mark_intent_applied", side_effect=ConnectionError("lost reply")):
            sender.drain_once()
        event = box.get_event("again")
        assert event.status == EventStatus.PENDING and event.attempts == 1
        assert store.has_applied_intent(safe_dumps(event.event.to_dict()))
        next_task, = source.claim_tasks(owner_id="run:runner")
        runner._dispatch_task_record(next_task)
        assert epochs == [0, 1] and source.get_task_lease_state(task.task_id)[0] == 1
        runner.recover_unfinished_dispatches()
        assert store.purge_settled_dispatches(max_age_seconds=0) == 2
        assert store.get_dispatch(event.event.payload["dispatch_id"]) is None
    finally:
        _close(runner)
    resumed = _runner(source, _reopen(store), box, Parser())
    with patch.object(source, "nack_task", side_effect=AssertionError("second requeue")):
        resumed.run_blocking()
    assert box.get_event("again").status == EventStatus.SUCCEEDED
    assert resumed.result.delivery_status == "complete" and resumed.result.source_succeeded == 1
    assert epochs == [0, 1] and box.stats()["dead"] == 0


@pytest.mark.parametrize("identity", ["event_id", "idempotency_key"])
def test_conflicting_state_is_atomic_across_calls_and_within_one_call(outbox_pair, identity):
    first, second = outbox_pair
    event = TaskStateEvent("a", event_id="eid", idempotency_key="key").bind_context(
        run_id="run", request_id="req", parser_name="P", scope="s", logical_index=0,
    )
    other = TaskStateEvent("b", **{identity: getattr(event, identity)})
    notice = PostCommitEvent("notify", event_id="notice")
    with pytest.raises(TaskStateConflictError):
        first.stage_events([notice, event, other])
    assert second.stats()["pending"] == 0
    assert first.stage_events([event]) == (1, ["eid"])
    with pytest.raises(TaskStateConflictError):
        second.stage_events([notice, other])
    assert first.get_event("notice") is None
    assert second.stage_events([replace(event, created_at=100)]) == (0, ["eid"])
    assert second.stage_events([notice, notice]) == (1, ["notice", "notice"])


@pytest.mark.parametrize("stage", ["seed", "request"])
@pytest.mark.parametrize("identity", ["event_id", "idempotency_key"])
def test_conflicting_task_ends_without_overwriting_owner(outbox_pair, stage, identity):
    box, _ = outbox_pair
    source = InMemoryTaskSource([{"id": "a"}, {"id": "b"}])
    store = InMemoryTaskDispatchStore()

    class Parser(BaseParser):
        def start_requests(self, task):
            if stage == "seed":
                yield TaskStateEvent(task["id"], **{identity: "same"})
            else:
                yield Request("https://example.invalid/" + task["id"], auto_request=False)

        def parse(self, request, response):
            yield TaskStateEvent(get_task_execution_context().task_id, **{identity: "same"})

    runner = _runner(source, store, box, Parser())
    watchdog = Timer(5, runner.stop)
    watchdog.start()
    try:
        runner.run_blocking()
    finally:
        watchdog.cancel()
    assert (source.get_state("a"), source.get_state("b")) == (1, -1)
    assert store.count_active_dispatches("run") == 0
    assert box.stats()["succeeded"] == 1
    assert (runner.result.delivery_status, runner.result.source_failed) == ("partial_failure", 1)


def test_purged_notification_alias_cannot_swallow_state_event(outbox_pair):
    first, second = outbox_pair
    notices = [PostCommitEvent("notify", event_id="n", idempotency_key=k) for k in ("k1", "k2")]
    assert first.stage_events(notices) == (1, ["n", "n"])
    lease, = first.claim_events(worker_id="first")
    assert first.ack_event("n", lease.lease_token)
    assert first.purge_terminal_events(succeeded_max_age_seconds=0)["succeeded"] == 1
    state = TaskStateEvent("task", idempotency_key="k2", event_id="apply")
    assert second.stage_events([state]) == (1, ["apply"])
    assert first.get_event("apply").status == EventStatus.PENDING


def test_previously_coalesced_task_conflict_settles_on_restart(outbox_pair):
    first, second = outbox_pair
    source = InMemoryTaskSource([{"id": "a"}, {"id": "b"}])
    store = InMemoryTaskDispatchStore()

    class Parser(BaseParser):
        def start_requests(self, task):
            yield TaskStateEvent(task["id"], event_id="same")

    original = _runner(source, store, first, Parser())
    try:
        a, b = source.claim_tasks(owner_id="run:runner")
        original._dispatch_task_record(a)
        with patch.object(first, "stage_events", return_value=(0, ["same"])):
            original._dispatch_task_record(b)
        assert store.count_unsettled_dispatches("run") == 2
    finally:
        _close(original)
    resumed = _runner(source, store, second, Parser())
    resumed.recover_unfinished_dispatches()
    assert source.get_state("b") == -1
    resumed.run_blocking()
    assert source.get_state("a") == 1
    assert resumed.result.delivery_status == "partial_failure"
    assert not store.count_active_dispatches("run")


def test_closed_recovery_refuses_foreign_outbox_before_claim(outbox_pair):
    from strider.core.exceptions import MigrationError

    box, other = outbox_pair
    coord = InMemoryBatchCoordinator("scope")
    source = InMemoryTaskSource()
    first = _batch_runner(source, coord, BaseParser(), event_outbox=box)
    first.run_blocking()
    assert first.result.delivery_status == "complete"
    event = PostCommitEvent("foreign", event_id="foreign").bind_context(
        run_id="other", request_id="r", parser_name="P", scope="s", logical_index=0,
    )
    other.stage_events([event])
    with pytest.raises(MigrationError, match="separate Outbox"):
        _batch_runner(source, coord, BaseParser(), event_outbox=box).run_blocking()
    assert other.get_event("foreign").attempts == 0
