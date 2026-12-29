"""B1/B2: batch results outlive reset; inventories never become per-run totals."""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from unittest.mock import patch
import uuid

import pytest
from test_mysql8_integration import (
    _make_db,
    _wait_for_batch_lock,
    mysql_test_cfg as mysql_test_cfg,
)
from test_review2_stage1_fixes import local_redis_stage1 as local_redis_stage1
from test_review3_stage1_tasks import make_t3

from strider.control.worker_entry import _execute_worker_detailed
from strider.core.base_parser import BaseParser
from strider.core.events import (
    InMemoryEventOutboxStore,
    PostCommitEvent,
    TaskStateEvent,
)
from strider.core.runtime import RuntimeConfig, RuntimeContext, RuntimeExecutor
from strider.core.serialization import ParserRegistry
from strider.core.task_dispatch import (
    InMemoryTaskDispatchStore,
    get_task_execution_context,
)
from strider.core.task_runtime import (
    InMemoryBatchCoordinator,
    InMemoryTaskSource,
    MysqlBatchCoordinator,
    MysqlTaskSource,
    RedisTaskSource,
    TaskBatchRunner,
)
from strider.queue.base import InMemoryLeaseQueue


@pytest.fixture(params=["memory", "redis", "mysql"])
def stores(request):
    name = "settle_" + uuid.uuid4().hex[:10]
    if request.param == "mysql":
        db = _make_db(request.getfixturevalue("mysql_test_cfg"))
        batches = name + "_batches"

        def pair():
            return (
                MysqlTaskSource(name, ["id"], mysqldb=db, auto_migrate_schema=True),
                MysqlBatchCoordinator(
                    batches, "close", batch_interval_days=0, mysqldb=db
                ),
            )

        def add(tid):
            db.execute(f"INSERT INTO `{name}` (id) VALUES ({int(tid)})")

        try:
            db.execute(
                f"CREATE TABLE `{name}` (id INT PRIMARY KEY, state INT NOT NULL DEFAULT 0) ENGINE=InnoDB"
            )
            yield pair, add, batches
        finally:
            if db.find("SHOW TABLES LIKE 'strider_task_run_results'"):
                db.execute(f"DELETE FROM strider_task_run_results WHERE source_table='{name}'")
            for table in (name, batches):
                db.execute(f"DROP TABLE IF EXISTS `{table}`")
            db.close()
    else:
        coord = InMemoryBatchCoordinator(name, batch_interval_seconds=0)
        memory = InMemoryTaskSource()
        if request.param == "redis":
            client = request.getfixturevalue("local_redis_stage1")

        def pair():
            source = (
                memory
                if request.param == "memory"
                else RedisTaskSource(name, redis_client=client, retain_seed=True)
            )
            return source, coord

        yield pair, lambda tid: pair()[0].add_tasks([{"id": tid}]), None


def test_other_closer_wins_and_next_epoch_already_reset(stores):
    pair, add, _ = stores
    add("1")
    src, coord = pair()
    batch = coord.open_batch(task_source=src)
    epoch = batch.batch_epoch
    stale = make_t3(src, coord)
    other_src, other_coord = pair()
    winner = make_t3(other_src, other_coord)
    try:
        (task,) = other_src.claim_tasks(batch_epoch=epoch)
        assert other_src.nack_task(
            task.task_id,
            lease_token=task.lease_token,
            permanent=True,
            batch_epoch=epoch,
        )
        assert winner._finish_batch(batch, epoch)
        following = other_coord.open_batch(task_source=other_src)
        assert following.batch_epoch == epoch + 1
        assert stale._finish_batch(batch, epoch)
        assert winner.completed_batches == [coord.closed_batch(batch)]
        assert stale.completed_batches == []
        assert stale.batches_run == 1
        assert stale.context.source_failed == 1 and not stale.context.source_succeeded
        assert (
            stale.executor._compute_run_result("succeeded")[0].delivery_status
            == "failed"
        )
        assert not coord.closed_batch(replace(batch, batch_epoch=epoch + 1))
        assert src.task_counts(batch_epoch=epoch + 1)["todo"] == 1
    finally:
        stale.context.close()
        winner.context.close()


def test_mysql_competing_closers_share_one_commit(mysql_test_cfg):
    name = "closer_" + uuid.uuid4().hex[:10]
    batches = name + "_batch"
    db = _make_db(mysql_test_cfg)
    runners = []
    try:
        db.execute(
            f"CREATE TABLE `{name}` (id INT PRIMARY KEY, state INT NOT NULL DEFAULT 0) ENGINE=InnoDB"
        )
        db.execute(f"INSERT INTO `{name}` (id) VALUES (1)")
        for _ in range(2):
            src = MysqlTaskSource(name, ["id"], mysqldb=db, auto_migrate_schema=True)
            coord = MysqlBatchCoordinator(batches, "race", mysqldb=db)
            runners.append(make_t3(src, coord))
        batch = coord.open_batch(task_source=src)
        epoch = batch.batch_epoch
        (task,) = src.claim_tasks(batch_epoch=epoch)
        assert src.nack_task(
            task.task_id,
            lease_token=task.lease_token,
            permanent=True,
            batch_epoch=epoch,
        )
        close = coord._close_on_cursor
        with ThreadPoolExecutor(max_workers=1) as pool:

            def wait_for_peer(cur, *args, **kwargs):
                nonlocal peer
                assert close(cur, *args, **kwargs)
                peer = pool.submit(runners[0]._finish_batch, batch, epoch)
                _wait_for_batch_lock(cur, batches, peer)
                return True

            peer = None
            with patch.object(coord, "_close_on_cursor", side_effect=wait_for_peer):
                assert runners[1]._finish_batch(batch, epoch)
            assert peer.result(timeout=5)
        assert [r.context.source_failed for r in runners] == [1, 1]
        assert list(
            db.find(f"SELECT is_done, done_count, fail_count FROM `{batches}`")
        ) == [(1, 1, 1)]
    finally:
        for runner in runners:
            runner.context.close()
        for table in (name, batches):
            db.execute(f"DROP TABLE IF EXISTS `{table}`")
        db.close()


def test_lost_close_without_receipt_is_not_success():
    source = InMemoryTaskSource()
    coord = InMemoryBatchCoordinator("missing")
    runner = make_t3(source, coord)
    with patch.object(coord, "close_batch", return_value=False):
        runner.run_blocking()
    assert runner.result.missing_evidence == ("batch_settlement",)
    assert runner.result.delivery_status == "incomplete"
    assert not runner.completed_batches


@pytest.mark.parametrize("loader", ["_load_target", "load_target"])
def test_shared_source_attributes_terminal_tasks_to_original_run(stores, loader):
    pair, add, _ = stores
    source, _ = pair()
    other, _ = pair()
    add("1")
    (prior,) = other.claim_tasks(owner_id="Run:runner")
    assert other.ack_task(prior.task_id, lease_token=prior.lease_token)
    add("2")
    rounds = []

    class RequeueThenReject(BaseParser):
        def start_requests(self, task):
            rounds.append(get_task_execution_context().requeue_epoch)
            yield TaskStateEvent(task["id"], state=0 if len(rounds) == 1 else -1)

    def target(run_id, parameters, stop_event):
        return TaskBatchRunner(
            RuntimeConfig(
                spider_name="distinct", thread_count=1, allow_partial_success=True
            ),
            run_id=run_id,
            task_source=source,
            parser_registry=ParserRegistry([RequeueThenReject()]),
            dispatch_store=InMemoryTaskDispatchStore(),
            queue=InMemoryLeaseQueue(),
            pipelines=[],
            check_task_interval=0.01,
        )

    with patch(f"strider.control.worker_entry.{loader}", return_value=target):
        rc, _, _, result = _execute_worker_detailed("test:job", "run", {})
    assert rounds == [0, 1]
    assert (rc, result["delivery_status"]) == (1, "failed")
    assert (result["source_succeeded"], result["source_failed"]) == (0, 1)
    assert other.run_counts("run:runner")["failed"] == 1
    assert other.run_counts("Run:runner")["succeeded"] == 1
    assert source.task_counts()["done"] == 2


def test_reaping_another_runs_failure_does_not_fail_this_worker():
    now = [0.0]
    src = InMemoryTaskSource([{"id": "expired"}], max_retries=0, clock=lambda: now[0])
    src.claim_tasks(owner_id="earlier:runner", lease_seconds=1)
    now[0] += 2
    runner = make_t3(src)
    runner.run_blocking()
    assert src.run_counts("earlier:runner")["failed"] == 1
    assert runner.result.delivery_status == "complete"
    assert not runner.result.dead and not runner.result.source_failed


@pytest.mark.parametrize("leased", [False, True])
def test_r2_unfinished_outbox_overrides_otherwise_permitted_partial_success(leased):
    box = InMemoryEventOutboxStore()
    box.for_run("pending").stage_events([PostCommitEvent("publish", event_id="pending")])
    if leased:
        assert len(box.claim_events(worker_id="other")) == 1
    ctx = RuntimeContext(
        RuntimeConfig(spider_name="pending", allow_partial_success=True),
        run_id="pending",
        queue=InMemoryLeaseQueue(),
        parser_registry=ParserRegistry([]),
        pipelines=[],
        event_outbox=box,
    )
    try:
        ctx.record_success()
        ctx.source_succeeded = ctx.source_failed = 1
        result, status = RuntimeExecutor(ctx)._compute_run_result("succeeded")
        assert result.pending_events == 1
        assert result.delivery_status == status == "incomplete"
    finally:
        ctx.close()


def test_next_owner_reuses_id_before_first_worker_collects_failure(stores):
    pair, add, _ = stores
    source, _ = pair()
    add("1")
    counts = source.run_counts

    def reset_and_reuse(owner):
        next_source, _ = pair()
        if isinstance(next_source, MysqlTaskSource):
            next_source.reset_for_new_batch()
        else:
            add("1")
        (again,) = next_source.claim_tasks(owner_id="other:runner")
        assert next_source.ack_task(again.task_id, lease_token=again.lease_token)
        assert (counts if next_source is source else next_source.run_counts)(
            "other:runner"
        )["succeeded"] == 1
        return counts(owner)

    class Reject(BaseParser):
        def start_requests(self, task):
            yield TaskStateEvent(task["id"], state=-1)

    runner = TaskBatchRunner(
        RuntimeConfig(spider_name="reuse", thread_count=1, allow_partial_success=True),
        run_id="first",
        task_source=source,
        parser_registry=ParserRegistry([Reject()]),
        dispatch_store=InMemoryTaskDispatchStore(),
        queue=InMemoryLeaseQueue(),
        pipelines=[],
        check_task_interval=0.01,
    )
    with patch.object(source, "run_counts", side_effect=reset_and_reuse):
        runner.run_blocking()
    assert runner.result.source_failed == 1 and not runner.result.source_succeeded
    assert runner.result.delivery_status == "failed"


def test_redis_old_lease_without_mode_and_retried_nack(local_redis_stage1):
    import json

    src = RedisTaskSource("older_lease", redis_client=local_redis_stage1)
    src.add_tasks([{"id": "a"}])
    (task,) = src.claim_tasks(owner_id="old:runner")
    meta = json.loads(local_redis_stage1.hget(src._meta_key, "a"))
    del meta["unbatched"]
    local_redis_stage1.hset(src._meta_key, "a", json.dumps(meta))
    assert src.nack_task("a", lease_token=task.lease_token, permanent=True)
    assert not src.nack_task("a", lease_token=task.lease_token, permanent=True)
    assert src.run_counts("old:runner") == {"succeeded": 0, "failed": 1}


def test_mysql_receipt_and_task_state_roll_back_together(mysql_test_cfg):
    db = _make_db(mysql_test_cfg)
    name = "rollback_" + uuid.uuid4().hex[:10]
    try:
        db.execute(f"CREATE TABLE `{name}` (id INT PRIMARY KEY, state INT NOT NULL DEFAULT 0) ENGINE=InnoDB")
        db.execute(f"INSERT INTO `{name}` (id) VALUES (1)")
        src = MysqlTaskSource(name, ["id"], mysqldb=db, auto_migrate_schema=True)
        src.prepare_run_results()
        (task,) = src.claim_tasks(owner_id="same:runner")
        record = src._record_terminal_rows

        def fail_after_insert(cursor, ids):
            record(cursor, ids)
            raise RuntimeError("interrupt receipt transaction")

        with patch.object(src, "_record_terminal_rows", side_effect=fail_after_insert):
            with pytest.raises(RuntimeError, match="interrupt receipt"):
                src.ack_task("1", lease_token=task.lease_token)
        assert src.get_task_lease_state("1")[:2] == (2, task.lease_token)
        assert not src.run_counts("same:runner")["succeeded"]
        assert src.ack_task("1", lease_token=task.lease_token)
        assert src.run_counts("same:runner")["succeeded"] == 1
    finally:
        db.execute(f"DROP TABLE IF EXISTS `{name}`")
        db.execute(f"DELETE FROM strider_task_run_results WHERE source_table='{name}'")
        db.close()


def test_pre_ledger_redis_settlement_does_not_become_zero_success(local_redis_stage1):
    import json
    from test_review3_stage1_tasks import T3Reject

    client = local_redis_stage1
    src = RedisTaskSource("old_results", redis_client=client)

    def run(run_id):
        runner = TaskBatchRunner(
            RuntimeConfig(spider_name="old_results", thread_count=1),
            run_id=run_id, task_source=src, queue=InMemoryLeaseQueue(),
            event_outbox=InMemoryEventOutboxStore(), pipelines=[], check_task_interval=0.01,
            parser_registry=ParserRegistry([T3Reject()]),
        )
        runner.run_blocking()
        return runner.result

    src.add_tasks([{"id": "t"}])
    assert run("old").source_failed == 1
    store = src.create_default_dispatch_store()
    [(key, raw)] = client.hgetall(store._dispatches_key).items()
    meta = json.loads(raw)
    del meta["run_receipt_version"]
    client.hset(store._dispatches_key, key, json.dumps(meta))
    assert run("old").source_failed == 1
    client.delete(src._results_key)
    result = run("old")
    assert result.delivery_status == "incomplete"
    assert "source_settlement" in result.missing_evidence
    assert run("new").delivery_status == "complete"


def test_custom_source_recovered_intent_is_counted_without_a_new_claim():
    from test_review3_stage1_tasks import T3Reject
    from strider.core.task_runtime import TaskSource

    class PerTaskSource(InMemoryTaskSource):
        run_counts = TaskSource.run_counts

    src = PerTaskSource([{"id": "history"}])
    (old,) = src.claim_tasks(owner_id="old:runner")
    assert src.ack_task(old.task_id, lease_token=old.lease_token)
    src.add_tasks([{"id": "t"}])
    tree, box = InMemoryTaskDispatchStore(), InMemoryEventOutboxStore()

    def new_runner():
        return TaskBatchRunner(
            RuntimeConfig(spider_name="custom", thread_count=1, allow_partial_success=True),
            run_id="now", task_source=src, queue=InMemoryLeaseQueue(),
            event_outbox=box, dispatch_store=tree,
            parser_registry=ParserRegistry([T3Reject()]), pipelines=[], check_task_interval=0.01,
        )

    first = new_runner()
    try:
        first._dispatch_task_record(src.claim_tasks(owner_id="now:runner")[0])
        assert src.get_state("t") == 2 and box.stats()["pending"] == 1
    finally:
        first._close_seed_parsers()
        first.context.close()
    resumed = new_runner()
    resumed.run_blocking()
    assert resumed.tasks_claimed == 0 and box.stats()["succeeded"] == 1
    assert src.get_state("t") == -1
    assert (resumed.result.source_failed, resumed.result.source_succeeded) == (1, 0)
    assert resumed.result.delivery_status == "failed"
