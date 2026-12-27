"""F10 在真实 MySQL 上验证运行关联、结算读取和调用者的事务边界。"""
from dataclasses import asdict
from uuid import uuid4

import pytest
from test_mysql8_integration import _make_db, mysql_test_cfg  # noqa: F401

from strider.core.base_parser import BaseParser
from strider.core.events import InMemoryEventOutboxStore
from strider.core.runtime import RuntimeConfig
from strider.core.serialization import ParserRegistry
from strider.core.task_dispatch import MysqlTaskDispatchStore, TaskDispatchRecord, TaskDispatchStatus
from strider.core.task_runtime import MysqlBatchCoordinator, MysqlTaskSource, TaskBatchRunner
from strider.diagnostics import batch_settlement, dispatch_inventory, run_settlement, task_inventory
from strider.pipelines.receipt import MysqlReceiptStore
from strider.queue.base import InMemoryLeaseQueue


def sql(db, statement, params=()):
    conn, cursor = db.get_connection()
    try:
        cursor.execute(statement, params)
        rows = cursor.fetchall() if cursor.description else ()
        conn.commit()
        return rows
    finally:
        db.close_connection(conn, cursor)


@pytest.fixture
def source_db(mysql_test_cfg):
    db = _make_db(mysql_test_cfg)
    table = "f10_" + uuid4().hex[:12]
    sql(db, f"CREATE TABLE `{table}` (id INT PRIMARY KEY,state INT NOT NULL DEFAULT 0) ENGINE=InnoDB")
    source = MysqlTaskSource(table, ["id"], mysqldb=db, auto_migrate_schema=True)
    coord = MysqlBatchCoordinator(table + "_b", "Batch", mysqldb=db)
    try:
        source.ensure_schema()
        source.prepare_run_results()
        coord.ensure_schema()
        yield source, coord, db
    finally:
        for name in (table, coord._table):
            sql(db, f"DROP TABLE IF EXISTS `{name}`")
        for name in ("strider_batch_runs", "strider_task_run_results", "strider_task_run_settlements"):
            sql(db, f"DELETE FROM `{name}` WHERE source_table=%s", (table,))
        db.close()


def opening(db, coord, run):
    rows = sql(db,
        f"SELECT origin,batch_id,batch_epoch,closed_by FROM `{coord.batch_runs_table}` "
        "WHERE BINARY runtime_run_id=%s AND BINARY coordinator=%s AND BINARY batch_name=%s LIMIT 2",
        (run, coord._table, coord.batch_name),
    )
    assert len(rows) <= 1
    return tuple(rows[0]) if rows else None


def test_mysql8_source_and_drain(source_db):
    src, _, db = source_db
    assert task_inventory(src).counts == dict(total=0, todo=0, doing=0, succeeded=0, failed=0, done=0)
    assert run_settlement(src, "Run").missing == "no_run_receipts"
    owner = "Run:runner"
    src.restore_run_results(owner)
    sql(db, f"INSERT INTO `{src.task_table}`(id) VALUES (1),(2),(3)")
    a, b = src.claim_tasks(limit=2, owner_id=owner)
    assert task_inventory(src).counts == dict(total=3, todo=1, doing=2, succeeded=0, failed=0, done=0)
    assert not src.ack_task(a.task_id, lease_token="stale")
    assert src.ack_task(a.task_id, lease_token=a.lease_token)
    assert src.finish_run_results(owner) is None
    assert run_settlement(src, "Run").missing == "unsettled_run"
    assert src.nack_task(b.task_id, lease_token=b.lease_token, permanent=True)
    c, = src.claim_tasks(owner_id="run:runner")
    assert src.ack_task(c.task_id, lease_token=c.lease_token)
    assert src.finish_run_results(owner)["done"] == 2
    assert task_inventory(src).counts == dict(total=3, done=3, succeeded=2, failed=1, todo=0, doing=0)
    expected = dict(done=2, succeeded=1, failed=1)
    assert asdict(run_settlement(src, "Run")) == {"counts": expected, "missing": None}
    assert run_settlement(src, "run").counts is None
    src.restore_run_results(owner)
    assert run_settlement(src, "Run").counts == expected
    assert src.finish_run_results(owner)["done"] == 2
    assert run_settlement(src, "Run").counts == expected
    sql(db, "DELETE FROM strider_task_run_results WHERE source_table=%s AND claim_owner=%s LIMIT 1",
               (src.task_table, owner))
    assert run_settlement(src, "Run").missing == "invalid_run_receipts"
    sql(db, f"UPDATE `{src.task_table}` SET state=7 LIMIT 1")
    assert task_inventory(src).missing == "invalid_state"
    assert task_inventory(MysqlTaskSource(src.task_table, ["id"], mysqldb=db, task_condition="id=1")).missing


@pytest.mark.parametrize("outcome", ["succeeded", "dead"])
def test_mysql8_dispatch_states_and_orphans(source_db, outcome):
    src, _, db = source_db
    store = src.create_default_dispatch_store()
    run = uuid4().hex
    sql(db, f"INSERT INTO `{src.task_table}`(id) VALUES (1)")
    src.restore_run_results(run + ":runner")
    task, = src.claim_tasks(owner_id=run + ":runner")
    record = TaskDispatchRecord(
        uuid4().hex, run, "", task.task_id, task.stable_key, task.lease_token, TaskDispatchStatus.STAGED,
        request_events=({"request_id": "root"},),
    )
    key, token = record.dispatch_id, record.claim_token
    try:
        store.stage_dispatch(record)
        assert dispatch_inventory(store, run).counts == dict(active=1, unsettled=0, pending_nodes=1)
        assert dispatch_inventory(store, run.upper()).counts == dict(active=0, unsettled=0, pending_nodes=0)
        assert dispatch_inventory(MysqlTaskDispatchStore(db, task_table="other"), run).missing
        sql(db, f"UPDATE `{src.task_table}` SET claim_token='next' WHERE id=1")
        assert dispatch_inventory(store, run).missing == "dispatch_lease_mismatch"
        sql(db, f"UPDATE `{src.task_table}` SET claim_token=%s WHERE id=1", (token,))
        assert store.mark_publishing(key, claim_token=token)
        assert store.mark_published(key, claim_token=token).action == "none"
        decision = store.finish_node(run, "root", outcome, expected_dispatch_id=key)
        assert decision.action == ("ack" if outcome == "succeeded" else "nack_dead")
        assert dispatch_inventory(store, run).counts == dict(active=0, unsettled=1, pending_nodes=0)
        if outcome == "succeeded":
            assert src.ack_task(task.task_id, lease_token=token)
        else:
            assert src.nack_task(task.task_id, lease_token=token, permanent=True)
        assert store.mark_source_settled(key)
        assert dispatch_inventory(store, run).counts == dict(active=0, unsettled=0, pending_nodes=0)
        sql(db, "UPDATE strider_task_dispatches SET batch_id='1',batch_epoch=2 WHERE run_id=%s", (run,))
        assert dispatch_inventory(store, run).missing == "dispatch_batch_mismatch"
        sql(db, "UPDATE strider_task_dispatches SET batch_id='',batch_epoch=NULL WHERE run_id=%s", (run,))
        sql(db, "UPDATE strider_task_tree_nodes SET claim_token='old' WHERE run_id=%s", (run,))
        assert dispatch_inventory(store, run).missing == "dispatch_identity_mismatch"
        sql(db, "DELETE FROM strider_task_dispatches WHERE run_id=%s", (run,))
        assert dispatch_inventory(store, run).counts is None
    finally:
        sql(db, "DELETE FROM strider_task_dispatches WHERE run_id=%s", (run,))
        sql(db, "DELETE FROM strider_task_tree_nodes WHERE run_id=%s", (run,))


def test_mysql8_open_takeover_peer_close_and_not_due(source_db):
    src, coord, db = source_db
    assert opening(db, coord, "R") is None
    sql(db, f"INSERT INTO `{src.task_table}`(id,state) VALUES (1,1)")
    batch = coord.open_batch(task_source=src, runtime_run_id="R")
    key = dict(batch_id=batch.batch_id, batch_epoch=batch.batch_epoch)
    pair = (int(batch.batch_id), batch.batch_epoch)
    assert opening(db, coord, "R") == ("new", *pair, None)
    with pytest.raises(ValueError, match="必须由同代运行关闭"):
        coord.close_batch(batch.batch_id, expected_batch_epoch=batch.batch_epoch)
    assert not coord.closed_batch(batch) and opening(db, coord, "R")[-1] is None
    task, = src.claim_tasks(batch_epoch=batch.batch_epoch)
    assert not coord.open_batch(task_source=src, runtime_run_id="R").is_new
    assert not coord.open_batch(task_source=src, runtime_run_id="r").is_new
    assert opening(db, coord, "r") == ("takeover", *pair, None)
    assert task_inventory(src).counts["doing"] == 1
    assert batch_settlement(coord, **key).missing == "batch_not_closed"
    assert src.nack_task(task.task_id, lease_token=task.lease_token, permanent=True, batch_epoch=batch.batch_epoch)
    with pytest.raises(ValueError):
        coord.close_batch(batch.batch_id, runtime_run_id="wrong", expected_batch_epoch=batch.batch_epoch)
    assert coord.close_batch(batch.batch_id, total_count=1, done_count=1, fail_count=1,
                             runtime_run_id="r", expected_batch_epoch=batch.batch_epoch)
    assert opening(db, coord, "R") == ("new", *pair, "peer")
    assert opening(db, coord, "r") == ("takeover", *pair, "local")
    assert batch_settlement(coord, **key).counts == dict(total=1, done=1, failed=1, succeeded=0)
    assert batch_settlement(coord, batch_id=batch.batch_id, batch_epoch=batch.batch_epoch + 1).missing
    assert batch_settlement(MysqlBatchCoordinator(coord._table, "batch", mysqldb=db), **key).missing
    assert coord.open_batch(task_source=src, runtime_run_id="later") is None
    assert opening(db, coord, "later") == ("not_due", None, None, None)
    assert coord.open_batch(task_source=src, runtime_run_id="later", now=batch.started_at + 90000) is None
    with pytest.raises(ValueError):
        coord.open_batch(task_source=src, runtime_run_id="R", now=batch.started_at + 90000)
    following = coord.open_batch(task_source=src, runtime_run_id="next", now=batch.started_at + 90000)
    assert following.batch_epoch == batch.batch_epoch + 1
    assert batch_settlement(coord, **key).counts["failed"] == 1
    sql(db, f"UPDATE `{coord._table}` SET fail_count=2 WHERE id=%s", (batch.batch_id,))
    assert batch_settlement(coord, **key).missing == "invalid_batch_counts"


def test_mysql8_open_and_close_interruption(source_db, monkeypatch):
    src, coord, db = source_db
    sql(db, f"INSERT INTO `{src.task_table}`(id,state) VALUES (1,1)")
    original = coord._record_opening

    def crash(*args):
        original(*args)
        raise RuntimeError("after opening")

    with monkeypatch.context() as patch:
        patch.setattr(coord, "_record_opening", crash)
        with pytest.raises(RuntimeError, match="after opening"):
            coord.open_batch(task_source=src, runtime_run_id="run")
    assert opening(db, coord, "run") is None
    assert not db.find(f"SELECT id FROM `{coord._table}`")
    assert task_inventory(src).counts["done"] == 1
    batch = coord.open_batch(task_source=src, runtime_run_id="run")
    task, = src.claim_tasks(batch_epoch=batch.batch_epoch)
    assert src.ack_task(task.task_id, lease_token=task.lease_token, batch_epoch=batch.batch_epoch)
    original_close = coord._close_on_cursor

    def close_then_fail(*args):
        assert original_close(*args)
        raise RuntimeError("after close")

    with monkeypatch.context() as patch:
        patch.setattr(coord, "_close_on_cursor", close_then_fail)
        with pytest.raises(RuntimeError, match="after close"):
            coord.close_batch(batch.batch_id, total_count=1, done_count=1,
                              expected_batch_epoch=batch.batch_epoch, runtime_run_id="run")
    assert opening(db, coord, "run")[-1] is None
    assert not coord.closed_batch(batch)


class NoRequests(BaseParser):
    def start_requests(self, task):
        return []

    def parse(self, request, response):
        return []


@pytest.mark.parametrize("mode", ["empty", "task", "batch", "not_due"])
def test_mysql8_worker_records_decision_and_drain(source_db, mode):
    src, coord, db = source_db
    run = uuid4().hex
    if mode != "empty":
        sql(db, f"INSERT INTO `{src.task_table}`(id) VALUES (1)")
    if mode == "not_due":
        b = coord.open_batch(task_source=src)
        assert coord.close_batch(b.batch_id, expected_batch_epoch=b.batch_epoch)
    is_batch = mode in ("batch", "not_due")
    runner = TaskBatchRunner(
        RuntimeConfig(spider_name="f10", thread_count=1), run_id=run, task_source=src,
        queue=InMemoryLeaseQueue(), pipelines=[], check_task_interval=0.01, max_batches=1,
        parser_registry=ParserRegistry([NoRequests()]), batch_coordinator=coord if is_batch else None,
        event_outbox=InMemoryEventOutboxStore(),
    )
    try:
        runner.run_blocking()
        assert runner.result.execution_status == "succeeded"
        assert dispatch_inventory(runner.dispatch_store, run).counts == dict(active=0, unsettled=0, pending_nodes=0)
        assert dispatch_inventory(MysqlTaskDispatchStore(db), run) == dispatch_inventory(runner.dispatch_store, run)
        if is_batch:
            assert runner.batch_runs_table == coord.batch_runs_table
            origin, bid, epoch, closer = opening(db, coord, run)
            if mode == "not_due":
                assert (origin, bid, epoch, closer) == ("not_due", None, None, None)
                assert runner.tasks_claimed == 0
            else:
                assert (origin, closer) == ("new", "local")
                assert batch_settlement(coord, batch_id=str(bid), batch_epoch=epoch).counts["succeeded"] == 1
                sql(db, "UPDATE strider_task_dispatches SET batch_epoch=batch_epoch+1 WHERE run_id=%s", (run,))
                assert dispatch_inventory(runner.dispatch_store, run).missing == "dispatch_batch_mismatch"
                sql(db, "UPDATE strider_task_dispatches SET batch_id='',batch_epoch=NULL WHERE run_id=%s", (run,))
                assert dispatch_inventory(runner.dispatch_store, run).missing == "dispatch_source_missing"
                sql(db, "DELETE FROM strider_batch_runs WHERE runtime_run_id=%s", (run,))
                assert batch_settlement(coord, batch_id=str(bid), batch_epoch=epoch).missing == "no_opening"
        else:
            n = int(mode == "task")
            assert run_settlement(src, run).counts == dict(done=n, succeeded=n, failed=0)
    finally:
        runner.context.close()
        sql(db, "DELETE FROM strider_task_dispatches WHERE run_id=%s", (run,))
        sql(db, "DELETE FROM strider_task_tree_nodes WHERE run_id=%s", (run,))


def test_mysql8_borrowed_read_only_snapshot(source_db):
    src, coord, db = source_db
    src.create_default_dispatch_store()
    MysqlReceiptStore(db).ensure_schema()
    conn, cur = db.get_connection()
    queries = []

    class Reader:
        def get_connection(self):
            cursor = conn.cursor()
            execute = cursor.execute

            def select(sql, *args):
                queries.append(sql.split()[0])
                return execute(sql, *args)

            cursor.execute = select
            return conn, cursor

        def close_connection(self, conn, cursor):
            cursor.close()

    reader = Reader()
    try:
        cur.execute("START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY")
        source = MysqlTaskSource(src.task_table, ["id"], mysqldb=reader)
        store = MysqlTaskDispatchStore(reader)
        batch = MysqlBatchCoordinator(coord._table, coord.batch_name, mysqldb=reader)
        for _ in range(2):
            assert task_inventory(source).counts["total"] == 0
            assert run_settlement(source, "new").missing == "no_run_receipts"
            assert dispatch_inventory(store, "new").counts == dict(active=0, unsettled=0, pending_nodes=0)
            assert batch_settlement(batch, batch_id="1", batch_epoch=1).missing == "missing_batch"
            assert MysqlReceiptStore(reader).read_commits("new", "sink") == []
            assert task_inventory(MysqlTaskSource("absent_f10", ["id"], mysqldb=reader)).missing == "missing_schema"
            if not _:
                sql(db, f"INSERT INTO `{src.task_table}`(id) VALUES (1)")
        assert set(queries) == {"SELECT"}
        assert cur.connection.server_status & 1  # SERVER_STATUS_IN_TRANS
    finally:
        conn.rollback()
        db.close_connection(conn, cur)
    assert task_inventory(src).counts["total"] == 1


def test_mysql8_takeover_requires_original_source_and_epoch(source_db):
    src, coord, db = source_db
    sql(db, f"INSERT INTO `{src.task_table}`(id,batch_epoch) VALUES (1,2)")
    with pytest.raises(ValueError, match="代次"):
        coord.open_batch(task_source=src, runtime_run_id="wrong")
    assert not db.find(f"SELECT id FROM `{coord._table}`")
    sql(db, f"UPDATE `{src.task_table}` SET batch_epoch=0")
    b = coord.open_batch(task_source=src, runtime_run_id="new")
    second = src.task_table + "_other"
    sql(db, f"CREATE TABLE `{second}` LIKE `{src.task_table}`")
    try:
        other = MysqlTaskSource(second, ["id"], mysqldb=db)
        with pytest.raises(ValueError, match="来源"):
            coord.open_batch(task_source=other, runtime_run_id="wrong")
        sql(db, "DELETE FROM strider_batch_runs WHERE coordinator=%s", (coord._table,))
        for source in (src, other):
            with pytest.raises(ValueError, match="来源"):
                coord.open_batch(task_source=source, runtime_run_id="wrong")
        assert not coord.closed_batch(b)
        assert task_inventory(src).counts["todo"] == 1
    finally:
        sql(db, f"DROP TABLE `{second}`")


def test_mysql8_missing_lease_columns_and_non_transactional_source(source_db):
    from strider.core.exceptions import MigrationError

    src, coord, db = source_db
    sql(db, f"ALTER TABLE `{src.task_table}` ENGINE=MyISAM")
    with pytest.raises(MigrationError, match="InnoDB"):
        coord.open_batch(task_source=src, runtime_run_id="rejected")
    assert opening(db, coord, "rejected") is None
    sql(db, f"ALTER TABLE `{src.task_table}` DROP COLUMN last_error")
    assert task_inventory(src).missing == "missing_schema"
    from strider.db.mysqldb import MysqlConnectionError

    class Offline:
        def get_connection(self):
            raise MysqlConnectionError("offline")

    other = MysqlTaskSource(src.task_table, ["id"], mysqldb=Offline())
    assert task_inventory(other).missing == "unavailable"


def test_mysql8_open_reply_lost_and_not_due_keeps_independent_dml(source_db, monkeypatch):
    from strider.pipelines.mysql_pipeline import MysqlPipeline
    from strider.pipelines.receipt import SinkExecutionContext

    src, coord, db = source_db
    run = uuid4().hex
    connect = db.get_connection

    def drop_reply():
        conn, cursor = connect()
        commit = conn.commit

        def committed():
            commit()
            raise ConnectionError("lost opening reply")

        conn.commit = committed
        return conn, cursor

    with monkeypatch.context() as patch:
        patch.setattr(db, "get_connection", drop_reply)
        with pytest.raises(ConnectionError, match="lost opening reply"):
            coord.open_batch(task_source=src, runtime_run_id=run)
    first = opening(db, coord, run)
    replay = coord.open_batch(task_source=src, runtime_run_id=run)
    assert first == ("new", int(replay.batch_id), replay.batch_epoch, None)
    assert not replay.is_new and len(db.find(f"SELECT id FROM `{coord._table}`")) == 1
    assert coord.close_batch(replay.batch_id, expected_batch_epoch=replay.batch_epoch, runtime_run_id=run)

    # 与开批前钩子相同的时序。有业务提交时，未到期事实不能被消费方当作零写入。
    later = uuid4().hex
    target = src.task_table + "_output"
    store = MysqlReceiptStore(db, receipt_table=target + "_receipts", fence_table=target + "_fences")
    try:
        store.ensure_schema()
        sql(db, f"CREATE TABLE `{target}` (id INT PRIMARY KEY) ENGINE=InnoDB")
        result = MysqlPipeline(db=db, target_table=target).commit_with_receipts(
            target, [{"id": 1}], operation="save", item_keys=["1"], receipt_store=store,
            pipeline_name="sink", execution_context=SinkExecutionContext(later, "pre", 1),
        )
        assert result.ok
        assert coord.open_batch(task_source=src, runtime_run_id=later) is None
        assert opening(db, coord, later) == ("not_due", None, None, None)
        assert store.read_commits(later, "sink")[0]["committed_count"] == 1
    finally:
        for name in (target, store._receipt_table, store._fence_table, store.commit_table):
            sql(db, f"DROP TABLE IF EXISTS `{name}`")
