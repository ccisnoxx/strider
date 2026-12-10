# -*- coding: utf-8 -*-
"""
Real MySQL 8 integration tests for transactional receipts, fencing contention,
MysqlTaskSource (FOR UPDATE SKIP LOCKED), and MysqlBatchCoordinator.

Runs automatically in CI with the MySQL 8 service container (`FEAPDER_MYSQL_TEST_HOST`);
skips cleanly on developer machines where MySQL test env vars are not configured.
"""

from concurrent.futures import ThreadPoolExecutor
import os
import uuid

import pytest

from feapder import BatchSpider, Request, Response
from feapder.core.runtime import MysqlConfig
from feapder.core.task_runtime import MysqlBatchCoordinator, MysqlTaskSource
from feapder.db.mysqldb import MysqlDB
from feapder.pipelines.mysql_pipeline import MysqlPipeline
from feapder.pipelines.receipt import (
    IdempotentPipelineWrapper,
    MysqlReceiptStore,
    SinkExecutionContext,
    StaleFencingTokenError,
    sink_execution_context,
)


@pytest.fixture(scope="module")
def mysql_test_cfg():
    host = os.environ.get("FEAPDER_MYSQL_TEST_HOST")
    if not host:
        pytest.skip("FEAPDER_MYSQL_TEST_HOST not set; skipping real MySQL 8 integration tests")
    return MysqlConfig(
        host=host,
        port=int(os.environ.get("FEAPDER_MYSQL_TEST_PORT", "3306")),
        database=os.environ.get("FEAPDER_MYSQL_TEST_DB", "feapder_test"),
        username=os.environ.get("FEAPDER_MYSQL_TEST_USER", "root"),
        password=os.environ.get("FEAPDER_MYSQL_TEST_PASS", "feapder_test_pw"),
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

        # Concurrent FOR UPDATE SKIP LOCKED claims must never double-claim a task!
        src1 = MysqlTaskSource(task_table, ["id", "url"], mysql_config=mysql_test_cfg)
        src2 = MysqlTaskSource(task_table, ["id", "url"], mysql_config=mysql_test_cfg)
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
            assert src1.reset_for_new_batch() == 6
        finally:
            src1.close()
            src2.close()

        # End-to-end BatchSpider on real MySQL 8 TaskSource + BatchCoordinator
        seen = []

        class _StubDL:
            manages_transport_defaults = True

            def open(self, ctx=None):
                pass

            def download(self, request):
                return Response(url=request.url, status_code=200, content=b"ok")

            def close(self, response=None):
                pass

        class _RealMysqlBatchSpider(BatchSpider):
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
            sp = _RealMysqlBatchSpider(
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
        for tbl in (task_table, batch_table):
            try:
                db.execute(f"DROP TABLE IF EXISTS `{tbl}`")
            except Exception:
                pass
        db.close()
