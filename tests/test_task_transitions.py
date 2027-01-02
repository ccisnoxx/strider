"""用受控交错检查队列、任务源、批次和派发恢复的状态边界。"""

import uuid
from contextlib import contextmanager
from unittest.mock import Mock, patch

import pytest

from strider.core.base_parser import BaseParser
from strider.core.exceptions import TaskResultConflictError
from strider.core.runtime import RuntimeConfig
from strider.core.serialization import ParserRegistry
from strider.core.task_dispatch import TaskDispatchStatus
from strider.core.task_runtime import (
    InMemoryBatchCoordinator,
    InMemoryTaskSource,
    MysqlTaskSource,
    RedisTaskSource,
    TaskBatchRunner,
)
from strider.network.request import Request
from strider.queue.base import InMemoryLeaseQueue, QueueState
from test_batch_epoch_fencing import _SqliteMysqlAdapter, _create_task_table
from test_review3_stage1_queue import queue_redis  # noqa: F401


@pytest.fixture(params=["memory", "redis"])
def source(request):
    if request.param == "memory":
        return InMemoryTaskSource()
    return RedisTaskSource(
        "transitions_" + uuid.uuid4().hex, redis_client=request.getfixturevalue("queue_redis"), retain_seed=True,
    )


class EmptyParser(BaseParser):
    def start_requests(self, task):
        return []


class RootParser(BaseParser):
    def start_requests(self, task):
        yield Request("https://example.invalid", request_id="root", auto_request=False)


@contextmanager
def running_source(source, parser=None, *, queue=None, **options):
    runner = TaskBatchRunner(
        RuntimeConfig(spider_name="transitions", thread_count=1),
        parser_registry=ParserRegistry([parser or EmptyParser()]),
        task_source=source, queue=queue if queue is not None else InMemoryLeaseQueue(), pipelines=[], run_id="progress",
        check_task_interval=0.01, **options,
    )
    try:
        yield runner
    finally:
        runner.context.close()


def test_claim_is_not_the_queues_mutable_authority():
    queue = InMemoryLeaseQueue()
    assert queue.enqueue("job", "{}")
    first, = queue.claim("parser")
    original = first.lease_token
    first.lease_token = "local-copy"
    assert not queue.ack("job", first.lease_token)
    assert queue.verify_lease("job", original)
    first.lease_token = original
    queue._meta["job"]["attempts"] += 1
    with pytest.raises(TaskResultConflictError):
        queue.read_task_recovery(first)


@pytest.mark.parametrize("target", ["claim", "renew", "source"])
def test_lease_budget_begins_after_lock_acquisition(target):
    now = [10.]
    if target == "source":
        owner = InMemoryTaskSource([{"id": "job"}], clock=lambda: now[0])
    else:
        owner = InMemoryLeaseQueue(clock=lambda: now[0])
        owner.enqueue("job", "{}")
    if target == "renew":
        original, = owner.claim("worker", lease_seconds=30)
    lock = owner._lock

    @contextmanager
    def contended():
        with lock:
            now[0] = 20.
            yield

    with patch.object(owner, "_lock", contended()):
        if target == "source":
            lease, = owner.claim_tasks(lease_seconds=5)
        elif target == "claim":
            lease, = owner.claim("worker", lease_seconds=5)
        else:
            assert owner.renew("job", original.lease_token, lease_seconds=15)
    if target == "renew":
        now[0] = 30.
        assert owner.reap_expired() == (0, 0)
    else:
        assert lease.lease_expires_at == 25


def test_duplicate_admission_keeps_a_single_claim_and_preserves_retries(source):
    task = {"id": "t", "value": 1}
    source.add_tasks([task])
    first, = source.claim_tasks()
    source.add_tasks([task])
    assert not source.claim_tasks()
    assert source.get_task_lease_state("t")[:2] == (2, first.lease_token)
    with pytest.raises(ValueError):
        source.add_tasks([dict(task, value=2)])
    assert source.nack_task("t", lease_token=first.lease_token)
    source.add_tasks([task])
    again, = source.claim_tasks()
    assert again.attempt == 2 and again.data["value"] == 1


@pytest.mark.parametrize("failed", [True, False])
def test_new_input_after_terminal_has_only_one_inventory_state(source, failed):
    source.add_tasks([{"id": "t"}])
    first, = source.claim_tasks()
    if failed:
        assert source.nack_task("t", lease_token=first.lease_token, permanent=True)
    else:
        assert source.ack_task("t", lease_token=first.lease_token)
    source.add_tasks([{"id": "t", "revision": 2}])
    counts = source.task_counts()
    assert counts["todo"] == counts["total"] == 1 and counts["done"] == 0
    second, = source.claim_tasks()
    assert second.attempt == 1 and second.data["revision"] == 2


def check_reset(source):
    assert source.reset_for_new_batch(batch_epoch=1) == 3
    active, success, failure = source.claim_tasks(batch_epoch=1)
    assert source.ack_task(success.task_id, lease_token=success.lease_token, batch_epoch=1)
    assert source.nack_task(failure.task_id, lease_token=failure.lease_token, batch_epoch=1, permanent=True)
    assert source.reset_for_new_batch(batch_epoch=1) == 0
    counts = source.task_counts(batch_epoch=1)
    assert counts["doing"] == counts["failed"] == counts["succeeded"] == 1
    assert source.ack_task(active.task_id, lease_token=active.lease_token, batch_epoch=1)
    assert source.reset_for_new_batch(batch_epoch=2) == 3
    assert source.task_counts(batch_epoch=2)["todo"] == 3


def test_repeated_batch_reset_does_not_rewind_progress(source):
    source.add_tasks([{"id": str(i)} for i in range(3)])
    check_reset(source)


def test_sql_reset_fences_rows_that_already_belong_to_current_epoch(tmp_path):
    db = _SqliteMysqlAdapter(str(tmp_path / "task.sqlite"), host="local", port=3306, db="crawl")
    _create_task_table(db, "tasks", ["one", "two", "three"])
    source = MysqlTaskSource("tasks", ["id", "url"], mysqldb=db)
    check_reset(source)
    first, = source.claim_tasks(limit=1, batch_epoch=2)
    assert source.nack_task(first.task_id, batch_epoch=2, lease_token=first.lease_token)
    again, = source.claim_tasks(limit=1, batch_epoch=2)
    assert source._claim_attempt(first.task_id, first.lease_token) == 0
    assert source._claim_attempt(again.task_id, again.lease_token) == again.attempt == 2


@pytest.mark.parametrize("malformed", ["{", '{"payload":"{}","score":"nan"}'])
def test_interrupted_redis_reset_preserves_the_live_batch(queue_redis, malformed):
    source = RedisTaskSource("reset_" + uuid.uuid4().hex, redis_client=queue_redis, retain_seed=True)
    source.add_tasks([{"id": "one"}])
    assert source.reset_for_new_batch(batch_epoch=1) == 1
    task, = source.claim_tasks(batch_epoch=1)
    queue_redis.hset(source._seed_key, "broken", malformed)
    from redis.exceptions import ResponseError
    with pytest.raises(ResponseError):
        source.reset_for_new_batch(batch_epoch=2)
    assert source.current_batch_epoch() == 1
    assert source.ack_task("one", lease_token=task.lease_token, batch_epoch=1)


def test_ack_outage_after_publication_keeps_the_original_terminal_decision(source):
    source.add_tasks([{"id": "one"}])
    task, = source.claim_tasks(owner_id="progress:runner")
    with running_source(source, max_dispatch_retries=1) as runner:
        with patch.object(source, "ack_task", side_effect=ConnectionError("ack offline")), \
                patch.object(source, "nack_task", wraps=source.nack_task) as nack:
            with pytest.raises(ConnectionError, match="ack offline"):
                runner._dispatch_task_record(task)
            nack.assert_not_called()
        unfinished, = runner.dispatch_store.list_unsettled_dispatches("progress")
        assert unfinished.status == TaskDispatchStatus.COMPLETED
        assert source.get_task_lease_state("one")[:2] == (2, task.lease_token)
        assert runner.recover_unfinished_dispatches() == 1
        assert runner.recover_unfinished_dispatches() == 0
        assert source.get_task_lease_state("one")[0] == 1


def test_permanent_publication_failure_retries_only_source_settlement(source):
    source.add_tasks([{"id": "one"}])
    task, = source.claim_tasks(owner_id="progress:runner")
    with running_source(source, RootParser(), max_dispatch_retries=1) as runner:
        with patch.object(runner.context.queue, "enqueue", side_effect=ValueError("bad request")), \
                patch.object(source, "nack_task", side_effect=ConnectionError("nack offline")):
            with pytest.raises(ConnectionError, match="nack offline"):
                runner._dispatch_task_record(task)
        assert runner.dispatch_store.count_unsettled_dispatches("progress") == 1
        assert runner.recover_unfinished_dispatches() == 1
        assert source.get_task_lease_state("one")[0] == -1
        assert runner.recover_unfinished_dispatches() == 0


def test_interrupted_dispatch_returns_only_the_unvisited_claims(source):
    source.add_tasks([{"id": str(i)} for i in range(3)])
    tasks = source.claim_tasks()
    with running_source(source) as runner:
        with patch.object(runner, "_dispatch_task_record", side_effect=KeyboardInterrupt):
            with pytest.raises(KeyboardInterrupt):
                runner._publish_claimed_batch(tasks, batch_id=None, batch_epoch=None)
        assert source.get_task_lease_state(tasks[0].task_id)[:2] == (2, tasks[0].lease_token)
        remaining = source.claim_tasks()
        assert {row.task_id for row in remaining} == {row.task_id for row in tasks[1:]}
        assert all(row.attempt == 1 for row in remaining)


@pytest.mark.parametrize("limit", [1, 3])
def test_late_publisher_failure_cannot_revoke_published_roots(source, limit):
    source.add_tasks([{"id": "one"}])
    task, = source.claim_tasks(owner_id="progress:runner")
    with running_source(source, RootParser(), max_dispatch_retries=limit) as runner:
        store = runner.dispatch_store
        queue = runner.context.queue
        enqueue = queue.enqueue

        def peer_publishes(*args, **kwargs):
            assert enqueue(*args, **kwargs)
            dispatch, = store.list_active_dispatches("progress")
            store.mark_published(dispatch.dispatch_id, claim_token=task.lease_token)
            raise ConnectionError("late publisher lost the reply")

        with patch.object(queue, "enqueue", side_effect=peer_publishes):
            runner._dispatch_task_record(task)
        assert source.get_task_lease_state("one")[:2] == (2, task.lease_token)
        dispatch, = store.list_active_dispatches("progress")
        assert dispatch.status == TaskDispatchStatus.PUBLISHED
        assert not runner._dispatch_failures
        root, = queue.claim("worker")
        assert queue.ack("root", root.lease_token)
        runner._on_request_finished("root", "succeeded")
        assert source.get_task_lease_state("one")[0] == 1


def test_completion_reply_lost_does_not_republish_or_nack(source):
    source.add_tasks([{"id": "one"}])
    task, = source.claim_tasks(owner_id="progress:runner")
    with running_source(source, max_dispatch_retries=1) as runner:
        publish = runner.dispatch_store.mark_published

        def lost(*args, **kwargs):
            publish(*args, **kwargs)
            raise ConnectionError("published but disconnected")

        with patch.object(runner.dispatch_store, "mark_published", lost):
            with pytest.raises(ConnectionError, match="published but disconnected"):
                runner._dispatch_task_record(task)
        assert source.get_task_lease_state("one")[0] == 2
        assert runner.recover_unfinished_dispatches() == 1
        assert source.get_task_lease_state("one")[0] == 1


def test_interrupted_recovery_cannot_advance_the_batch():
    from strider.queue.base import QueueConnectionError

    source = InMemoryTaskSource()
    coordinator = InMemoryBatchCoordinator("recover")
    with running_source(source, batch_coordinator=coordinator) as runner:
        batch = coordinator.open_batch(task_source=source)
        attempts = []

        def recover():
            attempts.append(1)
            if len(attempts) == 1:
                raise QueueConnectionError("unknown publication status")
            runner._stop_event.set()

        runner.context.queue.recover_pending_publishes = recover
        runner.executor.is_idle = lambda: True
        runner._run_single_cycle(batch, batch_reset_done=True)
        assert coordinator.closed_batch(batch) is None
        assert not runner.batches_run and len(attempts) == 2


def test_count_failure_is_not_retried_without_the_batch_epoch():
    source = InMemoryTaskSource()
    coordinator = InMemoryBatchCoordinator("count")
    with running_source(source, batch_coordinator=coordinator) as runner:
        batch = coordinator.open_batch(task_source=source)
        runner.executor.is_idle = lambda: True
        count = Mock(side_effect=[TypeError("broken count"), 0])
        runner.dispatch_store.count_active_dispatches = count
        with pytest.raises(TypeError, match="broken count"):
            runner._run_single_cycle(batch, batch_reset_done=True)
        count.assert_called_once_with("progress", batch_epoch=batch.batch_epoch)
        assert coordinator.closed_batch(batch) is None


@pytest.mark.parametrize("expire_first", [True, False])
def test_queue_retry_budget_and_replay_share_the_original_generation(expire_first):
    now = [10.]
    q = InMemoryLeaseQueue(clock=lambda: now[0])
    assert q.enqueue("job", "{}", max_retries=1)
    first, = q.claim("worker", lease_seconds=1)
    now[0] += 1
    if expire_first:
        assert q.reap_expired(retry_delay_seconds=3) == (1, 0)
    else:
        assert q.nack("job", first.lease_token, delay_seconds=3) == 1
    assert q.get_request_state("job") == QueueState.DELAYED
    assert not q.claim("worker")
    now[0] += 3
    second, = q.claim("worker", lease_seconds=1)
    assert second.generation == first.generation and second.attempt == 2
    assert not q.ack("job", first.lease_token)
    if expire_first:
        assert q.nack("job", second.lease_token) == 2
    else:
        now[0] += 1
        assert q.reap_expired() == (0, 1)
    assert q.get_request_state("job") == QueueState.DEAD
    assert q.replay_dead_letter("job", reset_attempts=False)
    third, = q.claim("worker")
    assert third.generation == first.generation and third.attempt == 3
    assert q.ack("job", third.lease_token)


def test_lost_staging_response_keeps_the_durable_cursor(source):
    source.add_tasks([{"id": "one"}])
    task, = source.claim_tasks()
    with running_source(source, max_dispatch_retries=1) as runner:
        stage = runner.dispatch_store.stage_dispatch

        def lost(*args, **kwargs):
            stage(*args, **kwargs)
            raise ConnectionError("staging reply lost")

        with patch.object(runner.dispatch_store, "stage_dispatch", side_effect=lost):
            with pytest.raises(ConnectionError, match="staging reply lost"):
                runner._dispatch_task_record(task)
        assert source.get_task_lease_state("one")[:2] == (2, task.lease_token)
        assert runner.recover_unfinished_dispatches() == 1
        assert source.get_task_lease_state("one")[0] == 1


@pytest.mark.parametrize("state", [0, 1])
def test_delayed_seed_intent_cannot_reverse_a_permanent_publish_failure(source, state):
    from strider.core.events import RuntimeEvent, TaskStateEvent
    from strider.core.serialization import safe_loads

    class WithIntent(BaseParser):
        def start_requests(self, task):
            yield TaskStateEvent("one", state=state)

    source.add_tasks([{"id": "one"}])
    task, = source.claim_tasks()
    with running_source(source, WithIntent(), max_dispatch_retries=1) as runner:
        stage = runner.context.stage_runtime_events

        def lost(*args, **kwargs):
            stage(*args, **kwargs)
            raise ConnectionError("event staging reply lost")

        with patch.object(runner.context, "stage_runtime_events", side_effect=lost), \
                patch.object(source, "nack_task", side_effect=ConnectionError("nack offline")):
            with pytest.raises(ConnectionError, match="nack offline"):
                runner._dispatch_task_record(task)
        disp, = runner.dispatch_store.list_unsettled_dispatches("progress")
        event = RuntimeEvent.from_dict(safe_loads(disp.state_intent))
        with pytest.raises(RuntimeError, match="publication failed"):
            runner._handle_task_state_event(event)
        assert runner.recover_unfinished_dispatches() == 1
        assert source.get_task_lease_state("one")[0] == -1
        with pytest.raises(RuntimeError, match="publication failed"):
            runner._handle_task_state_event(event)
        assert not runner.dispatch_store.has_applied_intent(disp.state_intent)


def test_recovering_an_opening_batch_preserves_identity_and_progress(source):
    source.add_tasks([{"id": "one"}])
    batches = InMemoryBatchCoordinator("resume", batch_interval_seconds=0)
    reset = source.reset_for_new_batch

    def interrupted(*, batch_epoch):
        reset(batch_epoch=batch_epoch)
        task, = source.claim_tasks(batch_epoch=batch_epoch)
        assert source.ack_task("one", batch_epoch=batch_epoch, lease_token=task.lease_token)
        raise ConnectionError("reset reply lost")

    with patch.object(source, "reset_for_new_batch", side_effect=interrupted):
        with pytest.raises(ConnectionError, match="reset reply lost"):
            batches.open_batch(task_source=source)
    opening, = batches.history
    assert batches.open_batch() is None
    resumed = batches.open_batch(task_source=source)
    assert not resumed.is_new and resumed.batch_id == opening.batch_id
    assert source.task_counts(batch_epoch=resumed.batch_epoch)["succeeded"] == 1
    assert batches.close_batch(resumed.batch_id, done_count=1, total_count=1)
    assert batches.closed_batch(resumed).done_count == 1
    assert batches.open_batch(task_source=source).batch_epoch == resumed.batch_epoch + 1


@pytest.mark.parametrize("permanent", [False, True])
@pytest.mark.parametrize("published", [False, True])
def test_sql_publication_failure_is_token_and_status_fenced(permanent, published):
    from strider.core.task_dispatch import MysqlTaskDispatchStore
    from test_review2_stage1_fixes import _SqliteMysqlDispatchAdapter
    from test_review4_intents import _dispatch

    db = _SqliteMysqlDispatchAdapter()
    try:
        store = MysqlTaskDispatchStore(db)
        _, dispatch = store.stage_dispatch(_dispatch())
        did, token = dispatch.dispatch_id, dispatch.claim_token
        reject = store.mark_dispatch_failed if permanent else store.abort_dispatch
        assert store.mark_publishing(did, claim_token=token)
        assert not reject(did, claim_token="stale", _publishing_only=True)
        if published:
            store.mark_published(did, claim_token=token)
            assert not reject(did, claim_token=token, _publishing_only=True)
            assert store.get_dispatch(did).status == TaskDispatchStatus.PUBLISHED
        else:
            assert reject(did, claim_token=token, _publishing_only=True)
            assert store.get_dispatch(did).status == (TaskDispatchStatus.FAILED if permanent else TaskDispatchStatus.ABORTED)
            assert store.count_unsettled_dispatches("run") == int(permanent)
    finally:
        db.close()


@pytest.mark.parametrize("state", [0, 1])
def test_aborted_event_waits_for_the_new_owner_and_its_tree(source, state):
    from strider.core.events import EventBackpressureRetryError, TaskStateEvent

    class WithIntent(RootParser):
        def start_requests(self, task):
            yield from super().start_requests(task)
            yield TaskStateEvent("one", state=state, event_id="intent")

    source.add_tasks([{"id": "one"}])
    task, = source.claim_tasks()
    with running_source(source, WithIntent(), max_dispatch_retries=3) as runner:
        stage = runner.context.stage_runtime_events

        def lost(*args, **kwargs):
            stage(*args, **kwargs)
            raise ConnectionError("event reply lost")

        with patch.object(runner.context, "stage_runtime_events", side_effect=lost), \
                patch.object(source, "nack_task", side_effect=ConnectionError("nack offline")):
            with pytest.raises(ConnectionError, match="nack offline"):
                runner._dispatch_task_record(task)
        event = runner.context.event_outbox.get_event("intent").event
        with pytest.raises(EventBackpressureRetryError):
            runner._handle_task_state_event(event)
        assert source.nack_task("one", lease_token=task.lease_token)
        second, = source.claim_tasks()
        runner._dispatch_task_record(second)
        with pytest.raises(EventBackpressureRetryError):
            runner._handle_task_state_event(event)
        root, = runner.context.queue.claim("worker")
        assert runner.context.queue.ack("root", root.lease_token)
        runner._on_request_finished("root", "succeeded")
        runner._handle_task_state_event(event)
        assert source.get_task_lease_state("one")[0] == state


@pytest.fixture(params=["memory", "redis", "separate_sql"])
def publishing_pair(request):
    if request.param == "separate_sql":
        from strider.core.task_dispatch import MysqlTaskDispatchStore
        from test_review2_stage1_fixes import _SqliteMysqlDispatchAdapter

        db = _SqliteMysqlDispatchAdapter()
        try:
            yield InMemoryTaskSource(), MysqlTaskDispatchStore(db)
        finally:
            db.close()
    elif request.param == "redis":
        yield RedisTaskSource(
            "stop_" + uuid.uuid4().hex, redis_client=request.getfixturevalue("queue_redis")
        ), None
    else:
        yield InMemoryTaskSource(), None


@pytest.mark.parametrize("published_first", [True, False])
def test_stop_and_publication_have_only_one_winner(publishing_pair, published_first):
    source, dispatch_store = publishing_pair
    source.add_tasks([{"id": "one"}])
    task, = source.claim_tasks()
    with running_source(source, RootParser(), dispatch_store=dispatch_store) as runner:
        store, queue = runner.dispatch_store, runner.context.queue
        enqueue = queue.enqueue
        ids = []

        def stop(*args, **kwargs):
            assert enqueue(*args, **kwargs)
            dispatch, = store.list_active_dispatches("progress")
            ids.append(dispatch.dispatch_id)
            if published_first:
                store.mark_published(dispatch.dispatch_id, claim_token=task.lease_token)
            runner._stop_event.set()
            return True

        with patch.object(queue, "enqueue", side_effect=stop):
            runner._dispatch_task_record(task)
        if not published_first:
            store.mark_published(ids[0], claim_token=task.lease_token)
        assert (store.get_dispatch(ids[0]).status == TaskDispatchStatus.PUBLISHED) is published_first
        assert source.get_task_lease_state("one")[0] == (2 if published_first else 0)
        if not published_first:
            again, = source.claim_tasks()
            assert again.attempt == 1
            with running_source(source, RootParser(), dispatch_store=store, queue=queue) as successor:
                successor._dispatch_task_record(again)
                root, = queue.claim("worker")
                assert queue.ack("root", root.lease_token)
                successor._on_request_finished("root", "succeeded")
                assert source.get_task_lease_state("one")[0] == 1
                assert not store.count_active_dispatches("progress")


def test_resumed_dispatch_uses_the_claim_attempt_before_restart(source):
    from strider.queue.base import QueueFullError
    source.add_tasks([{"id": "one"}])
    first, = source.claim_tasks()
    assert source.nack_task("one", lease_token=first.lease_token)
    second, = source.claim_tasks()
    assert second.attempt == 2
    with running_source(source, RootParser(), max_dispatch_retries=2) as runner:
        with patch.object(runner.context.queue, "enqueue", side_effect=QueueFullError("full")):
            runner._dispatch_task_record(second)
    with running_source(source, RootParser(), max_dispatch_retries=2) as restart:
        with patch.object(restart.context.queue, "enqueue", side_effect=ValueError("bad request")):
            assert restart.recover_unfinished_dispatches() == 1
        assert source.get_task_lease_state("one")[0] == -1


@pytest.mark.parametrize("reclaimed", [True, False])
def test_pending_permanent_failure_is_inherited_without_running_the_parser(source, reclaimed):
    source.add_tasks([{"id": "one"}])
    task, = source.claim_tasks(lease_seconds=60)
    with running_source(source, RootParser(), max_dispatch_retries=1) as runner:
        with patch.object(runner.context.queue, "enqueue", side_effect=ValueError("bad request")), \
                patch.object(source, "nack_task", side_effect=ConnectionError("nack offline")):
            with pytest.raises(ConnectionError, match="nack offline"):
                runner._dispatch_task_record(task)
        if isinstance(source, RedisTaskSource):
            source._redis.zadd(source._leased_key, {"one": 0})
        else:
            source._clock = lambda: task.lease_expires_at + 1
        assert source.reap_expired_tasks() == (1, 0)
        if reclaimed:
            next_task, = source.claim_tasks()
        runner.recover_unfinished_dispatches()
        assert runner.dispatch_store.count_unsettled_dispatches("progress") == 1
        if not reclaimed:
            next_task, = source.claim_tasks()
        with patch.object(RootParser, "start_requests", side_effect=AssertionError("must not run")) as start:
            runner._dispatch_task_record(next_task)
        start.assert_not_called()
        assert source.get_task_lease_state("one")[0] == -1
        assert runner.dispatch_store.count_unsettled_dispatches("progress") == 0


def test_terminal_readmission_does_not_reuse_a_seed_receipt(source):
    from test_review6_leases import Product, runner_for

    class Revision(BaseParser):
        def start_requests(self, task):
            yield Product(value=task.revision)

    writes = []
    runner = runner_for(Revision(), source, writes)
    try:
        for revision in (1, 2, 1):
            source.add_tasks([{"id": "one", "revision": revision}])
            task, = source.claim_tasks()
            runner._dispatch_task_record(task)
            assert source.get_task_lease_state("one")[0] == 1
        assert writes == [1, 2, 1]
    finally:
        runner.context.close()


def test_returning_a_claim_refunds_the_budget_but_does_not_unfreeze_input(source):
    source.add_tasks([{"id": "one", "version": 1}])
    task, = source.claim_tasks()
    with running_source(source) as runner:
        runner._return_unpublished(task.task_id, task.lease_token, None)
    with pytest.raises(ValueError):
        source.add_tasks([{"id": "one", "version": 2}])
    again, = source.claim_tasks()
    assert again.stable_key == task.stable_key and again.attempt == 1


def test_redis_missing_lease_metadata_is_not_proof_of_handoff(queue_redis):
    from redis.exceptions import ResponseError
    source = RedisTaskSource("missing_" + uuid.uuid4().hex, redis_client=queue_redis)
    source.add_tasks([{"id": "one"}])
    task, = source.claim_tasks()
    queue_redis.hdel(source._meta_key, task.task_id)
    with pytest.raises(ResponseError, match="Missing task claim token"):
        source.get_task_lease_state(task.task_id)


def test_redis_done_eviction_does_not_revive_an_old_seed_receipt(queue_redis):
    from test_review6_leases import Product, runner_for

    class Seed(BaseParser):
        def start_requests(self, task):
            yield Product(value=task.id)

    source = RedisTaskSource("evict_" + uuid.uuid4().hex, redis_client=queue_redis, max_done_entries=1)
    writes = []
    runner = runner_for(Seed(), source, writes)
    try:
        for tid in ("a", "b", "a"):
            assert source.get_task_lease_state(tid) is None
            source.add_tasks([{"id": tid}])
            task, = source.claim_tasks()
            runner._dispatch_task_record(task)
            assert source.get_task_lease_state(tid)[0] == 1
        assert writes == ["a", "b", "a"]
    finally:
        runner.context.close()


@pytest.mark.parametrize("returned_first", [True, False])
def test_stop_and_permanent_failure_have_only_one_winner(source, returned_first):
    source.add_tasks([{"id": "one"}])
    first, = source.claim_tasks()
    assert source.nack_task("one", lease_token=first.lease_token)
    task, = source.claim_tasks()
    with running_source(source, RootParser(), max_dispatch_retries=2) as runner:
        store = runner.dispatch_store
        ids = []

        def stop():
            runner._return_unpublished(task.task_id, task.lease_token, None, dispatch_id=ids[0])

        def fail(*args, **kwargs):
            dispatch, = store.list_active_dispatches("progress")
            ids.append(dispatch.dispatch_id)
            if returned_first:
                stop()
            raise ValueError("cannot enqueue")

        with patch.object(runner.context.queue, "enqueue", side_effect=fail):
            runner._dispatch_task_record(task)
        if not returned_first:
            stop()
        if returned_first:
            assert store.get_dispatch(ids[0]).status == TaskDispatchStatus.PUBLISHING
            again, = source.claim_tasks()
            assert again.attempt == 2 and runner._dispatch_task_record(again) == 1
        else:
            assert store.get_dispatch(ids[0]).status == TaskDispatchStatus.FAILED
            assert source.get_task_lease_state("one")[0] == -1


@pytest.mark.parametrize("handoff", [False, True])
def test_unpublished_failure_during_event_read_is_not_requeue_exhaustion(handoff):
    from strider.core.events import TaskStateEvent
    from strider.core.serialization import safe_dumps

    class Requeue(BaseParser):
        def start_requests(self, task):
            yield TaskStateEvent("one", state=0, event_id="next")

    source = InMemoryTaskSource([{"id": "one"}])
    with running_source(source, Requeue()) as runner:
        store = runner.dispatch_store
        stage = runner.context.stage_runtime_events

        def pause(*args, **kwargs):
            stage(*args, **kwargs)
            raise KeyboardInterrupt

        def publish_until_event():
            task, = source.claim_tasks()
            with patch.object(runner.context, "stage_runtime_events", side_effect=pause):
                with pytest.raises(KeyboardInterrupt):
                    runner._dispatch_task_record(task)
            dispatch, = store.list_active_dispatches("progress")
            return dispatch

        current = publish_until_event()
        event = runner.context.event_outbox.get_event("next").event
        if handoff:
            assert store.abort_dispatch(current.dispatch_id, claim_token=current.claim_token)
            assert source.nack_task("one", lease_token=current.claim_token)
            current = publish_until_event()
        read = source.get_task_lease_state

        def fail_then_read(tid):
            assert store.mark_dispatch_failed(current.dispatch_id, claim_token=current.claim_token, _publishing_only=True)
            assert source.nack_task(tid, lease_token=current.claim_token, permanent=True)
            return read(tid)

        with patch.object(source, "get_task_lease_state", side_effect=fail_then_read):
            with pytest.raises(RuntimeError):
                runner._handle_task_state_event(event)
        assert not store.has_applied_intent(safe_dumps(event.to_dict()))


@pytest.mark.parametrize("recover_first", [True, False])
def test_real_requeue_exhaustion_can_recover_a_lost_receipt(recover_first):
    from strider.core.events import TaskStateEvent
    from strider.core.serialization import safe_dumps

    class Requeue(BaseParser):
        def start_requests(self, task):
            yield TaskStateEvent("one", state=0, event_id="next")

    source = InMemoryTaskSource([{"id": "one"}], max_retries=0)
    with running_source(source, Requeue()) as runner:
        store = runner.dispatch_store
        runner._dispatch_task_record(source.claim_tasks()[0])
        event = runner.context.event_outbox.get_event("next").event
        with patch.object(store, "mark_intent_applied", side_effect=ConnectionError("receipt failed")):
            with pytest.raises(ConnectionError, match="receipt failed"):
                runner._handle_task_state_event(event)
        assert source.get_state("one") == -1
        if recover_first:
            runner.recover_unfinished_dispatches()
        runner._handle_task_state_event(event)
        assert store.has_applied_intent(safe_dumps(event.to_dict()))
