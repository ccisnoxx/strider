# -*- coding: utf-8 -*-
"""
Real MySQL 8 integration tests for transactional receipts, fencing contention,
MysqlTaskSource (FOR UPDATE SKIP LOCKED), and MysqlBatchCoordinator.

Runs automatically in CI with the MySQL 8 service container (`STRIDER_MYSQL_TEST_HOST`);
skips cleanly on developer machines where MySQL test env vars are not configured.
"""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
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


def test_mysql8_lazy_receipt_binding_matches_selected_database(mysql_test_cfg, monkeypatch):
    db = _make_db(mysql_test_cfg)
    pipe = MysqlPipeline(mysql_config=replace(mysql_test_cfg, database="unused_default"))
    try:
        store = MysqlReceiptStore(db)
        monkeypatch.setattr("strider.setting.MYSQL_KWARGS", {"database": mysql_test_cfg.database, "password": ""})
        assert pipe.supports_receipt_store(store)
        assert pipe.to_db.find("SELECT DATABASE()", limit=1) == (mysql_test_cfg.database,)
        assert pipe.supports_receipt_store(store)
    finally:
        pipe.close()
        db.close()


def test_mysql8_init_command_cannot_rebind_receipts(mysql_test_cfg, monkeypatch):
    cfg = mysql_test_cfg
    regular = _make_db(cfg)
    monkeypatch.setattr("strider.setting.MYSQL_KWARGS", {"init_command": "USE information_schema"})
    try:
        switched = _make_db(cfg)
        try:
            assert switched.find("SELECT DATABASE()", limit=1) == ("information_schema",)
            store = MysqlReceiptStore(switched)
            assert not MysqlPipeline(db=regular).supports_receipt_store(store)
            assert not MysqlPipeline(mysql_config=cfg)._evidence_binding(MysqlReceiptStore(regular))
        finally:
            switched.close()
    finally:
        regular.close()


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


def test_mysql8_concurrent_sibling_finish_under_repeatable_read_and_event_events_migration(
    mysql_test_cfg,
):
    """
    Real MySQL 8 verification for:
    1. 9.1: Two InnoDB REPEATABLE READ connections concurrently finishing the last two
       sibling nodes of a dispatch after BOTH establish pre-commit ReadViews. With
       locking current reads (`FOR UPDATE`), strictly ONE connection emits the terminal
       completion decision (ack / nack_dead) and ZERO dispatches hang in PUBLISHED.
    2. P0-2: Legacy dispatch table lacking `event_events_json` migrates cleanly via
       `ensure_schema()` and round-trips `event_events` intact.
    """
    import threading
    from strider.core.task_dispatch import (
        MysqlTaskDispatchStore,
        TaskDispatchRecord,
        TaskDispatchStatus,
    )

    suffix = uuid.uuid4().hex[:8]
    dispatch_tbl = f"it_disp_{suffix}"
    tree_tbl = f"it_tree_{suffix}"
    epoch_tbl = f"it_epoch_{suffix}"
    db = _make_db(mysql_test_cfg)

    try:
        # 1. Legacy dispatch table missing `event_events_json`
        db.execute(
            f"""
            CREATE TABLE `{dispatch_tbl}` (
                `dispatch_id` VARCHAR(96) PRIMARY KEY,
                `run_id` VARCHAR(96) NOT NULL,
                `batch_id` VARCHAR(64) NOT NULL DEFAULT '',
                `task_table` VARCHAR(64) NOT NULL DEFAULT '',
                `task_id` VARCHAR(128) NOT NULL,
                `task_stable_key` VARCHAR(128) NOT NULL,
                `user_task_id` VARCHAR(128) NULL DEFAULT NULL,
                `claim_token` VARCHAR(96) NOT NULL,
                `status` VARCHAR(24) NOT NULL,
                `request_events_json` MEDIUMTEXT NOT NULL,
                `item_events_json` MEDIUMTEXT NOT NULL,
                `seed_items_committed` TINYINT NOT NULL DEFAULT 0,
                `explicit_updated` TINYINT NOT NULL DEFAULT 0,
                `batch_explicit_updated` TINYINT NOT NULL DEFAULT 0,
                `source_settled` TINYINT NOT NULL DEFAULT 0,
                `superseded_prior` TINYINT NOT NULL DEFAULT 0,
                `last_error` VARCHAR(1024) NULL DEFAULT NULL,
                `created_at` DOUBLE NOT NULL,
                `updated_at` DOUBLE NOT NULL
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4
            """
        )
        store = MysqlTaskDispatchStore(
            db,
            dispatch_table=dispatch_tbl,
            tree_table=tree_tbl,
            requeue_epoch_table=epoch_tbl,
        )
        store.ensure_schema()

        # Verify event_events round-trip on real MySQL 8
        ev_rec = TaskDispatchRecord(
            dispatch_id=f"dsp_ev_{suffix}",
            run_id=f"run_{suffix}",
            batch_id="",
            task_id="t_ev",
            task_stable_key="mysql:t_ev",
            claim_token="tok_ev",
            status=TaskDispatchStatus.STAGED,
            request_events=(),
            event_events=(
                {"event_type": "task_state", "payload": {"state": -1}},
                {"event_type": "post_commit", "handler_name": "h", "payload": {"id": 7}},
            ),
        )
        st, _ = store.stage_dispatch(ev_rec)
        assert st == "staged"
        loaded = store.get_dispatch(ev_rec.dispatch_id)
        assert loaded is not None and loaded.event_events == ev_rec.event_events
        from test_review3_stage4_contracts import check_dispatch_contract

        check_dispatch_contract(store)

        # 2. Real MySQL 8 REPEATABLE READ dual-connection barrier test for 9.1
        for case_label, outcomes, expected_action, expected_status in (
            ("both_succeeded", ("succeeded", "succeeded"), "ack", TaskDispatchStatus.COMPLETED),
            ("one_dead", ("dead", "succeeded"), "nack_dead", TaskDispatchStatus.FAILED),
        ):
            dsp_id = f"dsp_{case_label}_{suffix}"
            req_a = f"req_a_{case_label}_{suffix}"
            req_b = f"req_b_{case_label}_{suffix}"
            rec = TaskDispatchRecord(
                dispatch_id=dsp_id,
                run_id=f"run_{suffix}",
                batch_id="",
                task_id=f"t_{case_label}",
                task_stable_key=f"mysql:t_{case_label}",
                claim_token=f"tok_{case_label}",
                status=TaskDispatchStatus.STAGED,
                request_events=(
                    {"request_id": req_a, "payload_json": "{}", "priority": 1, "explicit_id": True},
                    {"request_id": req_b, "payload_json": "{}", "priority": 1, "explicit_id": True},
                ),
            )
            assert store.stage_dispatch(rec)[0] == "staged"
            assert store.mark_published(dsp_id, claim_token=rec.claim_token).action == "none"

            # Synchronize two independent connections right after their initial non-locking
            # SELECT (establishing REPEATABLE READ snapshots BEFORE either acquires FOR UPDATE!)
            barrier = threading.Barrier(2)

            class _BarrierDB:
                def get_connection(self_inner):
                    conn, cur = db.get_connection()

                    class _BarrierCursor:
                        def execute(self_c, sql, params=()):
                            res = cur.execute(sql, params)
                            if (
                                f"FROM `{tree_tbl}`" in sql
                                and "SELECT `dispatch_id`" in sql
                            ):
                                barrier.wait(timeout=5.0)
                            return res

                        def __getattr__(self_c, name):
                            return getattr(cur, name)

                    return conn, _BarrierCursor()

                def close_connection(self_inner, conn, cur):
                    db.close_connection(conn, cur)

                def execute(self_inner, sql):
                    return db.execute(sql)

            barrier_store = MysqlTaskDispatchStore(
                _BarrierDB(),
                dispatch_table=dispatch_tbl,
                tree_table=tree_tbl,
                requeue_epoch_table=epoch_tbl,
            )
            barrier_store._schema_ensured = True

            with ThreadPoolExecutor(max_workers=2) as pool:
                f1 = pool.submit(
                    barrier_store.finish_node, f"run_{suffix}", req_a, outcomes[0], "boom" if outcomes[0] == "dead" else None
                )
                f2 = pool.submit(
                    barrier_store.finish_node, f"run_{suffix}", req_b, outcomes[1], "boom" if outcomes[1] == "dead" else None
                )
                d1, d2 = f1.result(), f2.result()

            actions = [d.action for d in (d1, d2) if d.action != "none"]
            assert actions == [expected_action], f"{case_label}: got actions={actions}"
            final_disp = store.get_dispatch(dsp_id)
            assert final_disp is not None and final_disp.status == expected_status
    finally:
        for tbl in (dispatch_tbl, tree_tbl, epoch_tbl):
            try:
                db.execute(f"DROP TABLE IF EXISTS `{tbl}`")
            except Exception:
                pass
        db.close()


def test_mysql8_batch_epoch_fencing_and_atomic_open(mysql_test_cfg):
    """
    Section 9.2 real MySQL 8 integration check:
    - Same-DB `MysqlBatchCoordinator.open_batch(task_source=...)` atomically inserts the batch
      row and resets `MysqlTaskSource` rows with `batch_epoch = N` in ONE InnoDB transaction.
    - A paused old executor holding `batch_epoch = 1` claims 0 rows after Batch 2 (`batch_epoch = 2`)
      opens, and stale `renew_task` / `ack_task` / `nack_task` / `close_batch` all return False.
    """
    suffix = uuid.uuid4().hex[:8]
    task_table = f"strider_it_ep_tasks_{suffix}"
    batch_table = f"strider_it_ep_batches_{suffix}"
    db = MysqlDB(
        ip=mysql_test_cfg.host,
        port=mysql_test_cfg.port,
        db=mysql_test_cfg.database,
        user_name=mysql_test_cfg.username,
        user_pass=mysql_test_cfg.password,
    )
    try:
        db.execute(
            f"CREATE TABLE `{task_table}` ("
            "`id` INT UNSIGNED NOT NULL AUTO_INCREMENT PRIMARY KEY,"
            "`url` VARCHAR(255) NOT NULL,"
            "`state` TINYINT NOT NULL DEFAULT 0"
            ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4"
        )
        for i in range(4):
            db.execute(
                f"INSERT INTO `{task_table}` (`url`, `state`) VALUES ('https://example.com/ep/{i}', 0)"
            )

        src = MysqlTaskSource(
            task_table,
            ["id", "url"],
            mysql_config=mysql_test_cfg,
            lease_seconds=60.0,
            auto_migrate_schema=True,
        )
        coord = MysqlBatchCoordinator(
            batch_table,
            "mysql8_epoch_job",
            batch_interval_days=1e-6,
            mysql_config=mysql_test_cfg,
            auto_migrate_schema=True,
        )
        try:
            assert coord.shares_database(src) is True
            b1 = coord.open_batch(task_source=src)
            assert b1 is not None and b1.batch_epoch == 1 and b1.opening_stage == "ready"
            # Old executor claims 1 task in Batch 1 and pauses
            c1 = src.claim_tasks(limit=1, batch_id=b1.batch_id, batch_epoch=1)
            assert len(c1) == 1 and c1[0].batch_epoch == 1
            stale_tid, stale_tok = c1[0].task_id, c1[0].lease_token

            # Second executor closes Batch 1 and opens Batch 2 (same-DB atomic TX -> epoch=2)
            assert coord.close_batch(b1.batch_id, total_count=4, done_count=0, fail_count=0) is True
            time.sleep(0.15)
            b2 = coord.open_batch(task_source=src)
            assert b2 is not None and b2.batch_epoch == 2 and b2.opening_stage == "ready"

            # Paused old executor resumes with batch_epoch=1 -> 0 claims, stale ops rejected!
            assert src.claim_tasks(limit=10, batch_id=b1.batch_id, batch_epoch=1) == []
            assert src.renew_task(stale_tid, lease_token=stale_tok, batch_epoch=1) is False
            assert src.ack_task(stale_tid, lease_token=stale_tok, batch_epoch=1) is False
            assert src.nack_task(stale_tid, lease_token=stale_tok, batch_epoch=1, permanent=True) is False
            assert src.reset_for_new_batch(batch_epoch=1) == 0
            assert coord.close_batch(b1.batch_id, total_count=99, done_count=0, fail_count=99) is False

            # Batch 2 executor claims & ACKs all 4 tasks with batch_epoch=2
            c2 = src.claim_tasks(limit=10, batch_id=b2.batch_id, batch_epoch=2)
            assert len(c2) == 4 and all(r.batch_epoch == 2 for r in c2)
            for rec in c2:
                assert src.ack_task(rec.task_id, lease_token=rec.lease_token, batch_epoch=2) is True
            assert src.task_counts(batch_epoch=2)["done"] == 4
            from test_review3_stage1_tasks import check_mysql_admission

            check_mysql_admission(src, coord, b2, task_table)
            assert src.task_counts(batch_epoch=2)["done"] == 5
            assert not coord.close_batch(b2.batch_id, total_count=4, done_count=4, fail_count=0)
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


def _wait_for_batch_lock(cursor, batch_table, contender):
    """Prove the second transaction is blocked on the batch row, not just unscheduled."""
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        cursor.execute(
            "SELECT l.INDEX_NAME, l.LOCK_TYPE, l.LOCK_MODE "
            "FROM performance_schema.data_lock_waits w "
            "JOIN performance_schema.data_locks l ON l.ENGINE_LOCK_ID=w.REQUESTING_ENGINE_LOCK_ID "
            "JOIN performance_schema.threads t ON t.THREAD_ID=w.BLOCKING_THREAD_ID "
            "WHERE l.OBJECT_SCHEMA=DATABASE() AND l.OBJECT_NAME=%s "
            "AND t.PROCESSLIST_ID=CONNECTION_ID()",
            (batch_table,),
        )
        waits = cursor.fetchall()
        if any(
            index == "PRIMARY" and kind == "RECORD" and mode.startswith("X")
            for index, kind, mode in waits
        ):
            return
        if contender.done():
            pytest.fail(
                f"Contender did not wait for the admission fence: {contender.result()!r}"
            )
        time.sleep(0.01)
    pytest.fail("No exclusive InnoDB waiter on the batch primary key")


def test_mysql8_review3_lock_append_and_close_in_both_orders(mysql_test_cfg):
    """A4: hold the admission lock before inserting and again before committing closure."""
    from unittest.mock import patch
    from test_review3_stage1_tasks import make_t3

    suffix = uuid.uuid4().hex[:10]
    tasks, batches = f"it_tasks_{suffix}", f"it_batches_{suffix}"
    db = _make_db(mysql_test_cfg)
    runner = None
    try:
        db.execute(
            f"CREATE TABLE `{tasks}` (id INT PRIMARY KEY AUTO_INCREMENT, "
            "url VARCHAR(255) NOT NULL, state INT NOT NULL DEFAULT 0) ENGINE=InnoDB"
        )
        src = MysqlTaskSource(
            tasks, ["id", "url"], mysqldb=db, auto_migrate_schema=True
        )
        coord = MysqlBatchCoordinator(batches, "cutover", mysqldb=db)
        batch = coord.open_batch(task_source=src)
        epoch = batch.batch_epoch
        runner = make_t3(src, coord)
        insert_sql = f"INSERT INTO `{tasks}` (url, batch_epoch) VALUES (%s,%s)"

        def append():
            with coord.batch_input(batch, task_source=src) as cur:
                cur.execute(insert_sql, ("late", epoch))

        with ThreadPoolExecutor(max_workers=1) as pool:
            # No task exists yet. An unlocked empty check would falsely close the batch.
            with coord.batch_input(batch, task_source=src) as cur:
                closing = pool.submit(runner._finish_batch, batch, epoch)
                _wait_for_batch_lock(cur, batches, closing)
                cur.execute(insert_sql, ("admitted", epoch))
            assert closing.result(timeout=5) is False
            assert src.task_counts(batch_epoch=epoch)["todo"] == 1

            with pytest.raises(RuntimeError, match="abort input"):
                with coord.batch_input(batch, task_source=src) as cur:
                    cur.execute(insert_sql, ("rollback", epoch))
                    raise RuntimeError("abort input")
            (task,) = src.claim_tasks(batch_epoch=epoch)
            assert task.data["url"] == "admitted"
            assert src.ack_task(
                task.task_id, lease_token=task.lease_token, batch_epoch=epoch
            )

            # Reverse the order. A writer already waiting at COMMIT must re-read is_done.
            close_on_cursor = coord._close_on_cursor
            writers = []

            def hold_commit(cur, *args, **kwargs):
                assert close_on_cursor(cur, *args, **kwargs)
                writers.append(pool.submit(append))
                _wait_for_batch_lock(cur, batches, writers[0])
                return True

            with patch.object(coord, "_close_on_cursor", side_effect=hold_commit):
                assert runner._finish_batch(batch, epoch)
            with pytest.raises(RuntimeError, match="closed"):
                writers[0].result(timeout=5)

        assert db.find(
            f"SELECT is_done,total_count,done_count,fail_count FROM `{batches}`",
            limit=1,
        ) == (1, 1, 1, 0)
        assert list(db.find(f"SELECT url,state FROM `{tasks}`")) == [("admitted", 1)]
    finally:
        if runner:
            runner.context.close()
        for table in (tasks, batches):
            db.execute(f"DROP TABLE IF EXISTS `{table}`")
        db.close()


def test_mysql8_review3_round_source_and_intent_rollback(mysql_test_cfg):
    """A1/E1: an exception after both SQL updates must roll both back, not just the task."""
    from unittest.mock import patch
    from strider.core.events import TaskStateEvent
    from strider.core.task_dispatch import MysqlTaskDispatchStore
    from strider.core.task_runtime import TaskBatchRunner

    class NextPage(BaseParser):
        def start_requests(self, task):
            yield TaskStateEvent(task["id"], state=0, event_id="advance")

    suffix = uuid.uuid4().hex[:10]
    tasks, dispatch, tree, rounds = (
        f"it_{key}_{suffix}" for key in ("tasks", "dispatch", "tree", "rounds")
    )
    db = _make_db(mysql_test_cfg)
    runner = None
    try:
        db.execute(
            f"CREATE TABLE `{tasks}` (id INT PRIMARY KEY AUTO_INCREMENT, "
            "url VARCHAR(255) NOT NULL, state INT NOT NULL DEFAULT 0) ENGINE=InnoDB"
        )
        db.execute(f"INSERT INTO `{tasks}` (url) VALUES ('first')")
        src = MysqlTaskSource(
            tasks, ["id", "url"], mysqldb=db, auto_migrate_schema=True
        )
        store = MysqlTaskDispatchStore(
            db,
            task_table=tasks,
            fenced_with_task_table=True,
            dispatch_table=dispatch,
            tree_table=tree,
            requeue_epoch_table=rounds,
        )
        runner = TaskBatchRunner(
            RuntimeConfig(spider_name="requeue"),
            run_id="r",
            task_source=src,
            dispatch_store=store,
            queue=InMemoryLeaseQueue(),
            pipelines=[],
            parser_registry=ParserRegistry([NextPage()]),
        )
        (task,) = src.claim_tasks()
        runner._dispatch_task_record(task)
        event = runner.context.event_outbox.get_event("advance").event
        dispatch_id = event.payload["dispatch_id"]
        intent = store.get_dispatch(dispatch_id).state_intent
        assert intent
        advance = store.advance_round_on_cursor

        def fail_after_sql(cursor, did):
            assert advance(cursor, did) == 1
            raise RuntimeError("abort before commit")

        with patch.object(store, "advance_round_on_cursor", side_effect=fail_after_sql):
            with pytest.raises(RuntimeError, match="abort before commit"):
                runner._handle_task_state_event(event)
        assert src.get_task_lease_state(task.task_id)[:2] == (2, task.lease_token)
        assert store.get_requeue_epoch("r", "", task.stable_key) == 0
        rolled_back = store.get_dispatch(dispatch_id)
        assert not rolled_back.source_settled and rolled_back.state_intent == intent
        runner._handle_task_state_event(event)
        runner._handle_task_state_event(event)
        assert src.get_task_lease_state(task.task_id)[0] == 0
        assert store.get_requeue_epoch("r", "", task.stable_key) == 1
        assert store.get_dispatch(dispatch_id).source_settled
    finally:
        if runner:
            runner._close_seed_parsers()
            runner.context.close()
        for table in (tasks, dispatch, tree, rounds):
            db.execute(f"DROP TABLE IF EXISTS `{table}`")
        db.close()
