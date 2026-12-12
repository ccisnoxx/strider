"""Run explicitly with full Git history, disposable MySQL 8 and local Redis."""

from pathlib import Path
import subprocess
import sys
import threading
from unittest.mock import patch
import uuid
import zipfile

import pytest
import redis

if __name__ == "__main__":
    sys.path[:0] = [sys.argv[1], str(Path(__file__).resolve().parent)]

from review3_cutover import ROOT, _test_db, isolated_redis as isolated_redis


@pytest.fixture(scope="module")
def prior(tmp_path_factory):
    folder = tmp_path_factory.mktemp("pre_plan")
    archive = folder / "old.zip"
    subprocess.run(["git", "archive", "--format=zip", "-o", str(archive), "7bd66bc3775b9b49b5985d5795030dcdb4ac876f",
                    "strider"], cwd=ROOT, check=True)
    with zipfile.ZipFile(archive) as src:
        src.extractall(folder)
    return folder


def _native(port, ns, mode, old):
    from strider.core.base_parser import BaseParser
    from strider.core.runtime import ParserWorker, PipelineConfig, RetryConfig, RuntimeConfig, RuntimeContext
    from strider.core.serialization import ParserRegistry
    from strider.network.item import UpdateItem
    from strider.network.request import Request
    from strider.pipelines import BasePipeline
    from strider.pipelines.receipt import InMemoryReceiptStore
    from strider.queue.base import QueueConnectionError
    from strider.queue.redis_lease import RedisLeaseQueue

    client = redis.Redis(host="127.0.0.1", port=int(port), decode_responses=True)
    queue = RedisLeaseQueue(ns, redis_client=client)
    writes = ns + ":writes"

    class Parser(BaseParser):
        def parse(self, request, response):
            row = UpdateItem(price=10)
            row.table_name = "products"
            row.update_key = ("long_column_" * 4,)
            if "large" in mode:
                row.body = "x" * 540000
            yield row

    class Native(BasePipeline):
        pipeline_id = "p"

        def save_items(self, table, items):
            raise AssertionError("expected native hook")

        def write_with_idempotency_keys(self, table, items, *, idempotency_keys, **kwargs):
            for key in idempotency_keys:
                client.rpush(ns + ":calls", key)
                client.sadd(writes, key)
            return True

    cfg = RuntimeConfig(spider_name=ns, thread_count=1, retry=RetryConfig(retry_delay_seconds=0),
                        pipeline=PipelineConfig(batch_max_size=1 if old else 3, progress_persist_retries=0))
    ctx = RuntimeContext(cfg, queue=queue, run_id="run", parser_registry=ParserRegistry([Parser()]),
                         pipelines=[Native()], receipt_store=InMemoryReceiptStore() if "wrapped" in mode else None)
    worker = ParserWorker("w", ctx, threading.Event())
    try:
        if old:
            assert queue.enqueue_request(Request("https://example.invalid", parser_name="Parser", auto_request=False),
                                         request_id="x", run_id="run")
            fail_at = "ack" if mode == "progress" else "record_pipeline_committed"
            with patch.object(queue, fail_at, side_effect=QueueConnectionError("lost before persistence")):
                worker.process_lease(queue.claim("w")[0])
            assert len(queue.get_task_progress("x")["pipelines"]) == int(mode == "progress")
            assert queue.get_task_result("x")
        else:
            worker.process_lease(queue.claim("w")[0])
            assert queue.is_completed("x") and queue.stats().dead == 0
            assert client.llen(ns + ":calls") == (1 if mode == "progress" else 2)
        assert client.scard(writes) == 1
    finally:
        worker._close_owned_resources()
        ctx.close()
        client.close()


def _seeds(ns, mode, old):
    from strider.core.base_parser import BaseParser
    from strider.core.runtime import PipelineConfig, RuntimeConfig, RuntimeContext, RuntimeExecutor
    from strider.core.serialization import ParserRegistry
    from strider.network.item import Item, UpdateItem
    from strider.pipelines import InsertPolicy
    from strider.pipelines.mysql_pipeline import MysqlPipeline
    from strider.pipelines.receipt import MysqlReceiptStore
    from strider.queue.base import InMemoryLeaseQueue

    db = _test_db()
    store = MysqlReceiptStore(db, receipt_table=ns + "_r", fence_table=ns + "_f")
    store.ensure_schema()

    class Parser(BaseParser):
        def start_requests(self):
            for number in range(1, 6):
                if old and number == 5:
                    raise RuntimeError("interrupted after two flushes")
                row = (UpdateItem if mode == "update" else Item)(id=number, price=10)
                row.table_name = ns
                if mode == "named":
                    row.pipeline_routes = ("archive",)
                yield row

    pipe = MysqlPipeline(db=db, pipeline_id="p",
                         insert_policy=InsertPolicy.UPSERT if mode == "upsert" else InsertPolicy.IGNORE_DUPLICATE)
    sinks = [pipe, MysqlPipeline(db=db, pipeline_id="q")] if mode == "multi" else [pipe]
    cfg = RuntimeConfig(spider_name=ns, pipeline=PipelineConfig(batch_max_size=2 if old else 3))
    ctx = RuntimeContext(cfg, run_id="run", queue=InMemoryLeaseQueue(), receipt_store=store,
                         pipelines=[] if mode == "named" else sinks,
                         pipeline_routes={"archive": sinks} if mode == "named" else None,
                         parser_registry=ParserRegistry([Parser()]))
    ex = RuntimeExecutor(ctx)
    try:
        if old:
            with pytest.raises(RuntimeError, match="interrupted after two flushes"):
                ex.seed_start_requests()
        else:
            ex.seed_start_requests()
    finally:
        ctx.close()
        db.close()


@pytest.mark.parametrize("mode", ["native", "wrapped", "large", "large-wrapped", "progress"])
def test_prior_native_replay_and_recorded_progress(prior, isolated_redis, mode):
    ns = "op_" + uuid.uuid4().hex
    port = str(isolated_redis.connection_pool.connection_kwargs["port"])
    subprocess.run([sys.executable, "-IB", __file__, str(prior), port, ns, mode], check=True, timeout=30)
    _native(port, ns, mode, False)


@pytest.mark.parametrize("mode", ["update", "upsert", "named", "multi"])
def test_mysql8_resume_prior_seed_layout_without_rewriting(prior, mode):
    db = _test_db()
    ns = "seed_" + uuid.uuid4().hex[:16]
    try:
        db.execute(f"CREATE TABLE `{ns}` (id INT PRIMARY KEY, price INT) ENGINE=InnoDB")
        subprocess.run([sys.executable, "-IB", __file__, str(prior), "seed", ns, mode], check=True, timeout=30)
        assert db.find(f"SELECT COUNT(*) FROM `{ns}`") == [(4,)]
        db.execute(f"UPDATE `{ns}` SET price=99")
        _seeds(ns, mode, False)
        assert db.find(f"SELECT price FROM `{ns}` ORDER BY id") == [(99,)] * 4 + [(10,)]
        assert db.find(f"SELECT COUNT(*) FROM `{ns}_r`") == [(10 if mode == "multi" else 5,)]
    finally:
        for suffix in ("", "_r", "_f"):
            db.execute(f"DROP TABLE IF EXISTS `{ns}{suffix}`")
        db.close()


def _closed_batch(port, ns, mode, old):
    from strider.core.base_parser import BaseParser
    from strider.core.events import PostCommitEvent, RedisEventOutboxStore, TaskStateEvent
    from strider.core.runtime import RuntimeConfig
    from strider.core.serialization import ParserRegistry
    from strider.core.task_runtime import MysqlBatchCoordinator, RedisTaskSource, TaskBatchRunner
    from strider.queue.base import InMemoryLeaseQueue

    class Parser(BaseParser):
        def start_requests(self, task):
            assert old
            if mode == "reject":
                yield TaskStateEvent(task["id"], state=-1)
            else:
                yield PostCommitEvent("notify")

    def notify(event):
        if old:
            raise ConnectionError("leave delivery pending")
        client.incr(ns + ":notified")

    db = _test_db()
    client = redis.Redis(host="127.0.0.1", port=int(port), decode_responses=True)
    try:
        coord = MysqlBatchCoordinator(ns, "batch", mysqldb=db)
        source = RedisTaskSource(ns, redis_client=client, retain_seed=True)
        if old:
            source.add_tasks([{"id": "t"}])
        box = RedisEventOutboxStore(ns + "_box", redis_client=client)

        def run(run_id):
            runner = TaskBatchRunner(
                RuntimeConfig(spider_name=ns, event_outbox_retry_backoff_seconds=60),
                task_source=source, batch_coordinator=coord, parser_registry=ParserRegistry([Parser()]),
                queue=InMemoryLeaseQueue(), event_outbox=box, event_handlers={"notify": notify},
                run_id=run_id, pipelines=[], check_task_interval=0.01, max_batches=1,
            )
            runner.run_blocking()
            return runner.result

        if old:
            result = run("old")
            assert result.source_failed == int(mode == "reject")
            assert result.pending_events == int(mode == "pending")
        else:
            assert run("unrelated").delivery_status == "complete"
            assert not client.exists(ns + ":notified")
            result = run("old")
            assert result.delivery_status == "incomplete"
            assert "batch_settlement" in result.missing_evidence
            assert result.pending_events == int(mode == "pending")
    finally:
        db.close()
        client.close()


@pytest.mark.parametrize("mode", ["reject", "pending"])
def test_prior_closed_batch_without_participation_ledger(prior, isolated_redis, mode):
    ns = "prior_batch_" + uuid.uuid4().hex[:12]
    port = str(isolated_redis.connection_pool.connection_kwargs["port"])
    db = _test_db()
    try:
        subprocess.run([sys.executable, "-IB", __file__, str(prior), port, ns, mode], check=True, timeout=30)
        _closed_batch(port, ns, mode, False)
    finally:
        db.execute(f"DROP TABLE IF EXISTS `{ns}`")
        db.close()


def _legacy_replay(port, ns, mode, old):
    from strider.queue.base import QueueFullError, QueueGovernanceConfig
    from strider.queue.partitioned import PartitionedQueueBackend
    from test_review5_queue_recovery import park_uncertainty

    client = redis.Redis(host="127.0.0.1", port=int(port))
    try:
        q = PartitionedQueueBackend.redis(
            ns, redis_client=client, num_partitions=1, enable_priority_fairness=False,
            capacity_mode="per_partition", governance=QueueGovernanceConfig(max_queue_size=1),
        )
        shard = q._partitions[0]["all"]
        if old:
            park_uncertainty(q)
            # The old tree reader already consumed its receipt. Only the physical
            # metadata can prove the original publication; L need not be P + 1.
            assert q.release_delivery_receipt("x", q.get_delivery_receipt("x"))
            assert q.enqueue("other", "{}")
            if mode == "inactive_L":
                with pytest.raises(QueueFullError):
                    q.resolve_uncertainty("x")
            else:
                with patch.object(shard, "resolve_uncertainty", side_effect=KeyboardInterrupt):
                    with pytest.raises(KeyboardInterrupt):
                        q.resolve_uncertainty("x")
            assert q.ack("other", q.claim("w")[0].lease_token)
            assert q.coordinator.inspect_route("x")[1:] == ("L", 3, mode == "active_L")
        else:
            q._orphan_grace_seconds = 0
            q.recover_pending_publishes()
            if mode == "active_L":
                assert q.coordinator.inspect_route("x")[1:] == ("P", 1, False)
            assert q.resolve_uncertainty("x", action="mark_completed")
            assert q.is_completed("x") and not q.has_unfinished_publications()
    finally:
        client.close()


@pytest.mark.parametrize("mode", ["inactive_L", "active_L"])
def test_prior_replay_reservation(prior, isolated_redis, mode):
    ns = "prior_replay_" + uuid.uuid4().hex
    port = str(isolated_redis.connection_pool.connection_kwargs["port"])
    subprocess.run([sys.executable, "-IB", __file__, str(prior), port, ns, mode], check=True, timeout=30)
    _legacy_replay(port, ns, mode, False)


def _drained_writer(port, ns, step):
    """Each version gets a fresh run, not an in-flight plan from the other version."""
    from strider.pipelines.receipt import MysqlReceiptStore
    from strider.queue.partitioned import PartitionedQueueBackend

    db = _test_db()
    client = redis.Redis(host="127.0.0.1", port=int(port))
    queue = PartitionedQueueBackend.redis(ns, redis_client=client, num_partitions=1, high_priority_burst_limit=1)
    try:
        store = MysqlReceiptStore(db, receipt_table=ns + "_r", fence_table=ns + "_f")
        store.ensure_schema()
        for i in range(step):
            assert queue.is_completed(f"req{i}")
            assert store.is_committed(f"run{i}", f"req{i}", "item", "sink")
        run, rid = f"run{step}", f"req{step}"
        assert store.get_or_create_seed_batch_size(run, run + ":seed", step + 1) == step + 1
        assert queue.enqueue(rid, "{}", priority=10 if step % 2 == 0 else 300)
        lease, = queue.claim("worker")
        assert lease.request_id == rid

        def write(conn, cursor):
            cursor.execute(f"INSERT INTO `{ns}` (id) VALUES (%s)", (step,))

        assert store.execute_in_transaction(
            run_id=run, request_id=rid, item_key="item", pipeline_name="sink",
            fencing_token=lease.fencing_token, business_fn=write,
        ) == "recorded"
        assert queue.ack(rid, lease.lease_token) and queue.is_completed(rid)
        assert queue.stats().active == 0 and not queue.has_unfinished_publications()
    finally:
        queue.close()
        client.close()
        db.close()


def test_mysql8_redis_drained_upgrade_rollback_and_reupgrade(prior, isolated_redis):
    port = str(isolated_redis.connection_pool.connection_kwargs["port"])
    ns = "cycle_" + uuid.uuid4().hex[:16]
    db = _test_db()
    try:
        db.execute(f"CREATE TABLE `{ns}` (id INT PRIMARY KEY) ENGINE=InnoDB")
        for step, root in enumerate((prior, ROOT, prior, ROOT)):
            subprocess.run([sys.executable, "-IB", __file__, str(root), port, ns, "drained", str(step)],
                           check=True, timeout=30)
        assert db.find(f"SELECT id FROM `{ns}` ORDER BY id") == [(0,), (1,), (2,), (3,)]
        assert db.find(f"SELECT COUNT(*) FROM `{ns}_r`") == [(4,)]
        # The rollback must retain the upgraded column without adopting new plan semantics.
        assert db.find(f"SELECT run_id, seed_batch_size, seed_plan_version FROM `{ns}_f` "
                       "WHERE seed_batch_size IS NOT NULL ORDER BY run_id") == [
            ("run0", 1, None), ("run1", 2, 1), ("run2", 3, None), ("run3", 4, 1),
        ]
    finally:
        for suffix in ("", "_r", "_f"):
            db.execute(f"DROP TABLE IF EXISTS `{ns}{suffix}`")
        db.close()


if __name__ == "__main__":
    import strider
    assert Path(strider.__file__).resolve().parent.parent == Path(sys.argv[1]).resolve()
    if sys.argv[2] == "seed":
        _seeds(*sys.argv[3:], old=True)
    elif sys.argv[4] == "drained":
        _drained_writer(sys.argv[2], sys.argv[3], int(sys.argv[5]))
    elif sys.argv[4] in ("inactive_L", "active_L"):
        _legacy_replay(*sys.argv[2:], old=True)
    elif sys.argv[4] in ("pending", "reject"):
        _closed_batch(*sys.argv[2:], old=True)
    else:
        _native(*sys.argv[2:], old=True)
