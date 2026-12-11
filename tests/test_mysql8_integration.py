# -*- coding: utf-8 -*-
"""
Real MySQL 8 integration tests for transactional receipts, fencing contention,
MysqlTaskSource (FOR UPDATE SKIP LOCKED), and MysqlBatchCoordinator.

Runs automatically in CI with the MySQL 8 service container (`STRIDER_MYSQL_TEST_HOST`);
skips cleanly on developer machines where MySQL test env vars are not configured.
"""

from concurrent.futures import ThreadPoolExecutor
import os
import signal
import subprocess
import sys
import time
import uuid

import pytest

from strider import BaseParser, BatchSpider, MigrationError, Request, Response
from strider.core.runtime import (
    PipelineConfig,
    RetryConfig,
    RuntimeConfig,
    RuntimeContext,
    RuntimeExecutor,
    MysqlConfig,
)
from strider.core.serialization import ParserRegistry
from strider.core.task_runtime import MysqlBatchCoordinator, MysqlTaskSource
from strider.db.mysqldb import MysqlDB
from strider.network.item import Item
from strider.pipelines.mysql_pipeline import MysqlPipeline
from strider.pipelines.receipt import (
    IdempotentPipelineWrapper,
    MysqlReceiptStore,
    SinkExecutionContext,
    StaleFencingTokenError,
    sink_execution_context,
)
from strider.queue.base import InMemoryLeaseQueue, QueueState


@pytest.fixture(scope="module")
def mysql_test_cfg():
    host = os.environ.get("STRIDER_MYSQL_TEST_HOST")
    if not host:
        pytest.skip("STRIDER_MYSQL_TEST_HOST not set; skipping real MySQL 8 integration tests")
    return MysqlConfig(
        host=host,
        port=int(os.environ.get("STRIDER_MYSQL_TEST_PORT", "3306")),
        database=os.environ.get("STRIDER_MYSQL_TEST_DB", "strider_test"),
        username=os.environ.get("STRIDER_MYSQL_TEST_USER", "root"),
        password=os.environ.get("STRIDER_MYSQL_TEST_PASS", "strider_test_pw"),
    )


def _make_db(cfg: MysqlConfig) -> MysqlDB:
    return MysqlDB(
        ip=cfg.host,
        port=cfg.port,
        db=cfg.database,
        user_name=cfg.username,
        user_pass=cfg.password,
        charset=cfg.charset,
    )


def test_mysql8_transactional_receipt_commit_idempotency_and_stale_fence_rollback(mysql_test_cfg):
    suffix = uuid.uuid4().hex[:8]
    biz_table = f"it_orders_{suffix}"
    receipt_table = f"it_receipts_{suffix}"
    fence_table = f"it_fences_{suffix}"
    db = _make_db(mysql_test_cfg)
    store = MysqlReceiptStore(
        mysqldb=db, receipt_table=receipt_table, fence_table=fence_table
    )
    store.ensure_schema()
    pipe = MysqlPipeline(mysql_config=mysql_test_cfg, db=db)

    try:
        db.execute(
            f"CREATE TABLE `{biz_table}` ("
            "`id` INT AUTO_INCREMENT PRIMARY KEY,"
            "`order_no` VARCHAR(64) NOT NULL,"
            "`amount` INT NOT NULL"
            ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4"
        )

        # 1. Single-transaction commit succeeds with fencing_token=1
        ctx1 = SinkExecutionContext(
            run_id=f"run_{suffix}", request_id="req_1", fencing_token=1
        )
        res1 = pipe.commit_with_receipts(
            biz_table,
            [{"order_no": "ORD-1", "amount": 100}, {"order_no": "ORD-2", "amount": 200}],
            operation="add",
            execution_context=ctx1,
            receipt_store=store,
            pipeline_name="mysql_main",
            item_keys=["k1", "k2"],
        )
        assert res1.ok is True
        assert res1.committed_count == 2

        # 2. Replay same batch with higher token=2 -> 0 new inserts, 2 duplicates skipped!
        ctx2 = SinkExecutionContext(
            run_id=f"run_{suffix}", request_id="req_1", fencing_token=2
        )
        res2 = pipe.commit_with_receipts(
            biz_table,
            [{"order_no": "ORD-1", "amount": 100}, {"order_no": "ORD-2", "amount": 200}],
            operation="add",
            execution_context=ctx2,
            receipt_store=store,
            pipeline_name="mysql_main",
            item_keys=["k1", "k2"],
        )
        assert res2.ok is True
        assert res2.committed_count == 0
        assert res2.duplicate_count == 2

        # 3. Stale fencing_token=1 is rejected atomically and writes ZERO rows!
        ctx_stale = SinkExecutionContext(
            run_id=f"run_{suffix}", request_id="req_1", fencing_token=1
        )
        res_stale = pipe.commit_with_receipts(
            biz_table,
            [{"order_no": "ORD-STALE", "amount": 999}],
            operation="add",
            execution_context=ctx_stale,
            receipt_store=store,
            pipeline_name="mysql_main",
            item_keys=["k_stale"],
        )
        assert res_stale.ok is False
        assert res_stale.status == "stale_fence"

        # Via IdempotentPipelineWrapper, stale fencing_token raises StaleFencingTokenError
        wrapped = IdempotentPipelineWrapper(pipe, store, pipeline_name="mysql_main")
        with sink_execution_context(
            run_id=f"run_{suffix}", request_id="req_1", fencing_token=1
        ):
            with pytest.raises(StaleFencingTokenError):
                wrapped.save_items(biz_table, [{"order_no": "ORD-STALE-2", "amount": 888}])

        # 4. Concurrent InnoDB fencing contention resolves cleanly without deadlock failure
        def _contend(tok: int):
            return store.advance_fence(f"run_{suffix}", "req_contend", tok)

        with ThreadPoolExecutor(max_workers=4) as pool:
            futs = [pool.submit(_contend, t) for t in (1, 2, 3, 4)]
            results = [f.result() for f in futs]
        assert any(results)

        rows = db.find(f"SELECT order_no, amount FROM `{biz_table}` ORDER BY order_no")
        assert rows == [("ORD-1", 100), ("ORD-2", 200)]
    finally:
        for tbl in (biz_table, receipt_table, fence_table):
            try:
                db.execute(f"DROP TABLE IF EXISTS `{tbl}`")
            except Exception:
                pass
        pipe.close()


def test_mysql8_task_source_skip_locked_and_batch_coordinator_end_to_end(mysql_test_cfg):
    suffix = uuid.uuid4().hex[:8]
    task_table = f"it_tasks_{suffix}"
    batch_table = f"it_batches_{suffix}"
    db = _make_db(mysql_test_cfg)

    try:
        db.execute(
            f"CREATE TABLE `{task_table}` ("
            "`id` INT AUTO_INCREMENT PRIMARY KEY,"
            "`url` VARCHAR(255) NOT NULL,"
            "`state` INT NOT NULL DEFAULT 0"
            ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4"
        )
        for i in range(6):
            db.execute(
                f"INSERT INTO `{task_table}` (`url`, `state`) VALUES ('https://example.com/m/{i}', 0)"
            )

        # 1. Bare legacy table without lease columns fails fast with MigrationError
        src_bare = MysqlTaskSource(task_table, ["id", "url"], mysql_config=mysql_test_cfg)
        try:
            with pytest.raises(MigrationError, match="ALTER TABLE"):
                src_bare.claim_tasks(1)
            # Idempotent ensure_schema() adds the 6 durable lease columns + index
            src_bare.ensure_schema()
            src_bare.ensure_schema()
        finally:
            src_bare.close()

        # 2. Concurrent FOR UPDATE SKIP LOCKED claims must never double-claim a task!
        src1 = MysqlTaskSource(
            task_table, ["id", "url"], mysql_config=mysql_test_cfg, lease_seconds=60.0
        )
        src2 = MysqlTaskSource(
            task_table, ["id", "url"], mysql_config=mysql_test_cfg, lease_seconds=60.0
        )
        try:
            with ThreadPoolExecutor(max_workers=2) as pool:
                f1 = pool.submit(src1.claim_tasks, 3)
                f2 = pool.submit(src2.claim_tasks, 3)
                c1 = f1.result()
                c2 = f2.result()
            ids1 = {r.task_id for r in c1}
            ids2 = {r.task_id for r in c2}
            assert ids1.isdisjoint(ids2)
            assert len(ids1 | ids2) == 6
            # Stale / empty lease tokens are strictly rejected on ack/nack
            sample = c1[0]
            assert src1.ack_task(sample.task_id) is False
            assert src1.ack_task(sample.task_id, lease_token="wrong_token") is False
            assert src1.renew_task(sample.task_id, lease_token=sample.lease_token, lease_seconds=120.0) is True
            assert src1.ack_task(sample.task_id, lease_token=sample.lease_token) is True
            assert src1.reset_for_new_batch() == 6
        finally:
            src1.close()
            src2.close()

        # 3. SK-04: Real subprocess SIGKILL right after MysqlTaskSource claim -> reaper recovers row
        worker_code = (
            "import os, sys\n"
            "from strider.core.runtime import MysqlConfig\n"
            "from strider.core.task_runtime import MysqlTaskSource\n"
            "cfg = MysqlConfig(host=os.environ['STRIDER_MYSQL_TEST_HOST'], "
            "port=int(os.environ.get('STRIDER_MYSQL_TEST_PORT', '3306')), "
            "database=os.environ.get('STRIDER_MYSQL_TEST_DB', 'strider_test'), "
            "username=os.environ.get('STRIDER_MYSQL_TEST_USER', 'root'), "
            "password=os.environ.get('STRIDER_MYSQL_TEST_PASS', 'strider_test_pw'))\n"
            f"src = MysqlTaskSource({task_table!r}, ['id', 'url'], mysql_config=cfg, lease_seconds=0.4)\n"
            "recs = src.claim_tasks(limit=1)\n"
            "assert len(recs) == 1\n"
            "print(f'CLAIMED:{recs[0].task_id}:{recs[0].lease_token}', flush=True)\n"
            "time_mod = __import__('time')\n"
            "time_mod.sleep(30)\n"
        )
        proc = subprocess.Popen(
            [sys.executable, "-c", worker_code],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=os.environ.copy(),
        )
        try:
            line = proc.stdout.readline().strip()
            assert line.startswith("CLAIMED:"), f"Unexpected subprocess output: {line!r}"
            _, killed_tid, killed_tok = line.split(":", 2)
            os.kill(proc.pid, signal.SIGKILL)
            proc.wait(timeout=5)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait(timeout=5)

        src_reap = MysqlTaskSource(
            task_table, ["id", "url"], mysql_config=mysql_test_cfg, lease_seconds=30.0
        )
        try:
            assert src_reap.task_counts()["doing"] == 1
            time.sleep(0.6)
            requeued, dead = src_reap.reap_expired_tasks(limit=10)
            assert requeued == 1 and dead == 0
            assert src_reap.ack_task(killed_tid, lease_token=killed_tok) is False
            assert src_reap.reset_for_new_batch() >= 0
        finally:
            src_reap.close()

        # 4. SK-05: Two MysqlBatchCoordinators sharing ONE batch_record_table with distinct batch_name
        coord_a = MysqlBatchCoordinator(
            batch_table, "product_a", batch_interval_days=1.0, mysql_config=mysql_test_cfg
        )
        coord_b = MysqlBatchCoordinator(
            batch_table, "product_b", batch_interval_days=1.0, mysql_config=mysql_test_cfg
        )
        try:
            ba = coord_a.open_batch()
            bb = coord_b.open_batch()
            assert ba is not None and bb is not None
            assert ba.batch_id != bb.batch_id
            assert coord_a.close_batch(ba.batch_id, total_count=10, done_count=10, fail_count=0) is True
            # Closing product_a MUST NOT close or block product_b!
            bb_again = coord_b.open_batch()
            assert bb_again is not None and bb_again.batch_id == bb.batch_id and bb_again.is_done is False
            assert coord_a.open_batch() is None  # product_a waits for interval
            assert coord_b.close_batch(bb.batch_id, total_count=5, done_count=5, fail_count=0) is True
        finally:
            coord_a.close()
            coord_b.close()

        # 5. End-to-end BatchSpider on real MySQL 8 TaskSource + BatchCoordinator + MysqlTaskDispatchStore
        seen = []

        class _StubDL:
            manages_transport_defaults = True

            def open(self, ctx=None):
                pass

            def download(self, request):
                return Response(url=request.url, status_code=200, content=b"ok")

            def close(self, response=None):
                pass

        class RealMysqlBatchSpider(BatchSpider):
            __custom_setting__ = dict(ITEM_PIPELINES=[])

            def start_requests(self, task):
                yield Request(task["url"], tid=task["id"])

            def parse(self, request, response):
                seen.append((self.batch_date, request.tid))

        src = MysqlTaskSource(task_table, ["id", "url"], mysql_config=mysql_test_cfg)
        coord = MysqlBatchCoordinator(
            batch_table, "mysql8_it_batch", batch_interval_days=1.0, mysql_config=mysql_test_cfg
        )
        try:
            sp = RealMysqlBatchSpider(
                task_table=task_table,
                batch_record_table=batch_table,
                batch_name="mysql8_it_batch",
                batch_interval=1,
                task_keys=["id", "url"],
                task_source=src,
                batch_coordinator=coord,
                queue_backend="memory",
                thread_count=2,
                check_task_interval=0.02,
                pipelines=[],
                downloader_factory=lambda use_session: _StubDL(),
            )
            sp.run()

            assert len(seen) == 6
            counts = src.task_counts()
            assert counts["done"] == 6
            assert counts["todo"] == 0
            assert coord.next_batch_at() is not None
        finally:
            src.close()
            coord.close()
    finally:
        for tbl in (
            task_table,
            batch_table,
            "strider_task_dispatches",
            "strider_task_tree_nodes",
            "strider_task_requeue_epochs",
        ):
            try:
                db.execute(f"DROP TABLE IF EXISTS `{tbl}`")
            except Exception:
                pass
        db.close()


def test_mysql8_sk06_transactional_sink_in_flight_timeout_and_progress_failure_zero_duplicates(
    mysql_test_cfg,
):
    """
    SK-06: Real MySQL 8 MysqlPipeline + MysqlReceiptStore end-to-end under BOTH
    in-flight write timeout (late DB commit) AND Queue progress persistence failure.
    Because delivery_guarantee == 'transactional', Runtime safely NACK-retries and
    InnoDB transactional receipts guarantee EXACTLY ONE business row with zero duplicates.
    """
    import threading

    suffix = uuid.uuid4().hex[:8]
    biz_table = f"it_sk06_orders_{suffix}"
    receipt_table = f"it_sk06_receipts_{suffix}"
    fence_table = f"it_sk06_fences_{suffix}"
    db = _make_db(mysql_test_cfg)
    store = MysqlReceiptStore(
        mysqldb=db, receipt_table=receipt_table, fence_table=fence_table
    )
    store.ensure_schema()

    try:
        db.execute(
            f"CREATE TABLE `{biz_table}` ("
            "`id` INT AUTO_INCREMENT PRIMARY KEY,"
            "`order_no` VARCHAR(64) NOT NULL,"
            "`amount` INT NOT NULL"
            ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4"
        )

        first_entered = threading.Event()
        release_first = threading.Event()
        commit_calls = [0]

        class DelayedFirstMysqlPipeline(MysqlPipeline):
            pipeline_id = "sk06_mysql_tx"

            def commit_with_receipts(self, *args, **kwargs):
                commit_calls[0] += 1
                if commit_calls[0] == 1:
                    first_entered.set()
                    release_first.wait(timeout=3.0)
                return super().commit_with_receipts(*args, **kwargs)

        class FlakyProgressQueue(InMemoryLeaseQueue):
            def __init__(self):
                super().__init__()
                self.prog_calls = 0

            def record_pipeline_committed(
                self, request_id, pipeline_id, *, lease_token=None
            ):
                self.prog_calls += 1
                if self.prog_calls <= 3:
                    raise RuntimeError("Simulated Redis progress outage")
                return super().record_pipeline_committed(
                    request_id, pipeline_id, lease_token=lease_token
                )

        class Sk06OrderItem(Item):
            __table_name__ = biz_table

            def __init__(self, order_no, amount):
                self.order_no = order_no
                self.amount = amount

        class Sk06StubDL:
            manages_transport_defaults = True

            def open(self, ctx=None):
                pass

            def download(self, request):
                return Response(url=request.url, status_code=200, content=b"ok")

            def close(self, response=None):
                pass

        class Sk06Parser(BaseParser):
            def start_requests(self):
                yield Request("https://example.com/sk06", request_id=f"req_sk06_{suffix}")

            def parse(self, request, response):
                yield Sk06OrderItem("ORD-SK06-1", 500)

        q = FlakyProgressQueue()
        pipe = DelayedFirstMysqlPipeline(mysql_config=mysql_test_cfg, db=db)
        ctx = RuntimeContext(
            RuntimeConfig(
                spider_name=f"sk06_{suffix}",
                thread_count=1,
                retry=RetryConfig(
                    max_retries=4, retry_delay_seconds=0.02, lease_seconds=30.0
                ),
                pipeline=PipelineConfig(
                    sink_timeout_seconds=0.12,
                    circuit_breaker_failure_threshold=10,
                    progress_persist_retries=1,
                    progress_persist_backoff_seconds=0.01,
                ),
                require_idempotent_sinks=True,
            ),
            queue=q,
            parser_registry=ParserRegistry([Sk06Parser()]),
            pipelines=[pipe],
            receipt_store=store,
            downloader_factory=lambda use_session: Sk06StubDL(),
            run_id=f"run_sk06_{suffix}",
        )

        def _release():
            assert first_entered.wait(timeout=3.0)
            time.sleep(0.20)  # allow caller to time out in-flight BEFORE DB tx executes
            release_first.set()

        t_rel = threading.Thread(target=_release)
        t_rel.start()
        RuntimeExecutor(ctx).run_blocking(seed=True)
        t_rel.join(timeout=3.0)

        assert q.get_request_state(f"req_sk06_{suffix}") == QueueState.SUCCEEDED
        assert q.stats().uncertain == 0
        assert q.stats().dead == 0
        rows = db.find(f"SELECT order_no, amount FROM `{biz_table}`")
        assert rows == [("ORD-SK06-1", 500)]
    finally:
        for tbl in (biz_table, receipt_table, fence_table):
            try:
                db.execute(f"DROP TABLE IF EXISTS `{tbl}`")
            except Exception:
                pass
        db.close()
