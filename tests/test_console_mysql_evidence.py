"""F06 真实 MySQL。用另一个连接池查提交结果，避免读取事务内暂态。"""
from concurrent.futures import ThreadPoolExecutor
from uuid import uuid4

import pymysql
import pytest

from test_mysql8_integration import _make_db, mysql_test_cfg  # noqa: F401
from strider.pipelines import mysql_pipeline, resolve_commit_evidence
from strider.pipelines.commit_evidence import CommitEvidenceError, DmlCursor
from strider.pipelines.mysql_pipeline import MysqlPipeline
from strider.pipelines.receipt import IdempotentPipelineWrapper, MysqlReceiptStore, SinkExecutionContext


@pytest.fixture
def ledger(mysql_test_cfg):
    db, reader = _make_db(mysql_test_cfg), _make_db(mysql_test_cfg)
    suffix = uuid4().hex[:10]
    target = "biz_" + suffix
    tables = dict(receipt_table="receipts_" + suffix, fence_table="fences_" + suffix)
    store, other = (MysqlReceiptStore(pool, **tables) for pool in (db, reader))
    try:
        store.ensure_schema()
        db.execute(f"CREATE TABLE `{target}` (id INT PRIMARY KEY, v INT NOT NULL) ENGINE=InnoDB")
        yield db, store, other, target
    finally:
        for table in (target, *tables.values(), store.commit_table):
            db.execute(f"DROP TABLE IF EXISTS `{table}`")
        reader.close()
        db.close()


def write(ledger, rows, keys, *, run="Run", sink="default:sink", token=3, policy="strict", operation="save"):
    db, store, _, table = ledger
    return MysqlPipeline(db=db, target_table=table, pipeline_id="sink", insert_policy=policy).commit_with_receipts(
        table, [dict(id=i, v=v) for i, v in rows], item_keys=keys, operation=operation,
        receipt_store=store, pipeline_name=sink, execution_context=SinkExecutionContext(run, "request", token),
    )


@pytest.mark.parametrize("point", ["receipts", "business", "evidence", "reply"])
def test_mysql8_interruptions(ledger, monkeypatch, point):
    db, store, reader, table = ledger
    hit = []

    def interrupt():
        hit.append(point)
        raise ConnectionError("模拟连接中断")

    def counts():
        return [reader._db.find(f"SELECT COUNT(*) FROM `{name}`")[0][0] for name in
                (table, store._receipt_table, store.commit_table, store._fence_table)]

    with monkeypatch.context() as patch:
        if point in ("receipts", "business"):
            execute = DmlCursor.executemany

            def dml(self, sql, args):
                if point == "business":
                    execute(self, sql, args)
                interrupt()

            patch.setattr(DmlCursor, "executemany", dml)
        elif point == "evidence":
            save = mysql_pipeline.record_commit

            def record(*args):
                save(*args)
                interrupt()

            patch.setattr(mysql_pipeline, "record_commit", record)
        else:
            connect = db.get_connection

            def drop_response():
                conn, cursor = connect()
                commit = conn.commit

                def commit_then_disconnect():
                    commit()
                    interrupt()

                conn.commit = commit_then_disconnect
                return conn, cursor

            patch.setattr(db, "get_connection", drop_response)
        assert not write(ledger, [(1, 11)], ["a"]).ok
        assert hit == [point]
    assert counts() == [int(point == "reply")] * 4
    before = reader.read_commits("Run", "default:sink")
    retry = write(ledger, [(1, 11)], ["a"])
    assert retry.ok and retry.duplicate_count == int(point == "reply")
    assert counts() == [1] * 4
    after = reader.read_commits("Run", "default:sink")
    assert len(after) == 1 and after[0]["committed_count"] == 1
    assert before == (after if point == "reply" else [])
    assert write(ledger, [(1, 11)], ["a"]).status == "duplicate"
    assert reader.read_commits("Run", "default:sink") == after


def test_mysql8_resolver_and_transactional_engines(ledger):
    db, store, reader, target = ledger
    pipe = MysqlPipeline(db=db, pipeline_id="sink", target_table=target)
    assert resolve_commit_evidence(pipe, store)
    wrapped = IdempotentPipelineWrapper(pipe, store, pipeline_name="default:sink")
    assert resolve_commit_evidence(wrapped, store)
    assert not resolve_commit_evidence(wrapped, reader)
    assert not resolve_commit_evidence(IdempotentPipelineWrapper(pipe, store, pipeline_name="wrong"), store)
    assert not resolve_commit_evidence(MysqlPipeline(db=db), store)
    assert not resolve_commit_evidence(object(), store)
    db.execute(f"ALTER TABLE `{target}` ENGINE=MyISAM")
    assert not resolve_commit_evidence(pipe, store)
    assert not write(ledger, [(1, 1)], ["a"]).ok
    assert reader.read_commits("Run", "default:sink") == []
    assert db.find(f"SELECT COUNT(*) FROM `{target}`")[0][0] == 0


def test_mysql8_concurrent_replay_partial_split_and_old_fence(ledger):
    _, _, reader, _ = ledger
    with ThreadPoolExecutor(4) as pool:
        results = list(pool.map(lambda _: write(ledger, [(1, 1)], ["a"]), range(4)))
    assert all(r.ok for r in results) and sum(r.committed_count for r in results) == 1
    for token in (2, 0):
        assert write(ledger, [(2, 2)], ["b"], token=token).status == "stale_fence"
    partial = write(ledger, [(1, 1), (2, 2), (2, 2)], ["a", "b", "b"])
    assert partial.ok and partial.committed_count == 1 and partial.duplicate_count == 2
    assert write(ledger, [(3, 3)], ["a"], run="run").ok
    assert write(ledger, [(4, 4)], ["a"], sink="default:Sink").ok
    rows = reader.read_commits("Run", "default:sink")
    assert len(rows) == 2 and sorted(r["duplicate_count"] for r in rows) == [0, 2]
    assert {r["request_id"] for r in rows} == {"request"}
    assert len({r["first_receipt_id"] for r in rows}) == 2
    assert len(reader.read_commits("run", "default:sink")) == len(reader.read_commits("Run", "default:Sink")) == 1


def test_mysql8_actual_update_ignore_and_driver_splits(ledger, monkeypatch):
    db, _, reader, table = ledger
    assert write(ledger, [(1, 1), (2, 2)], ["a", "b"]).ok
    mixed = write(ledger, [(1, 10), (2, 2)], ["c", "d"], operation="update")
    assert (mixed.affected_rows, mixed.inserted_count, mixed.updated_count, mixed.ignored_count) == (2, 0, 1, 1)
    assert mixed.committed_count == 1 and mixed.status == "partial_ignored"
    monkeypatch.setattr(DmlCursor, "max_stmt_length", 1)
    ignored = write(ledger, [(1, 2), (2, 3), (3, 3)], ["e", "f", "g"], policy="ignore_duplicate")
    assert ignored.warning_count == 2 and ignored.inserted_count == 1 and ignored.ignored_count == 2
    assert write(ledger, [(1, 2)], ["h"], policy="ignore_duplicate").status == "ignored"
    assert [tuple(row) for row in db.find(f"SELECT id,v FROM `{table}` ORDER BY id")] == [(1, 10), (2, 2), (3, 3)]
    rows = reader.read_commits("Run", "default:sink")
    assert {r["write_policy"] for r in rows} == {"strict", "upsert", "ignore_duplicate"}
    assert all(r["evidence_source"] == "sink_commit" and r["target_table"] == table for r in rows)
    assert next(r for r in rows if r["statement_sizes"] == [1, 1, 1])["warning_count"] == 2


def test_mysql8_paging_missing_tail_and_schema(ledger):
    db, store, reader, _ = ledger
    for i in range(501):
        assert write(ledger, [(i, i)], [str(i)]).ok
    rows = reader.read_commits("Run", "default:sink")
    ids = [r["commit_id"] for r in rows]
    assert len(ids) == 501 and ids == sorted(set(ids))
    db.execute(f"UPDATE `{store.commit_table}` SET result=JSON_REMOVE(result,'$.warning_count') LIMIT 1")
    with pytest.raises(CommitEvidenceError):
        reader.read_commits("Run", "default:sink")
    db.execute(f"UPDATE `{store.commit_table}` SET result=JSON_SET(result,'$.warning_count',0)")
    db.execute(f"UPDATE `{store.commit_table}` SET result=JSON_SET(result,'$.statement_sizes',JSON_ARRAY(2)) LIMIT 1")
    with pytest.raises(CommitEvidenceError, match="分段"):
        reader.read_commits("Run", "default:sink")
    db.execute(f"UPDATE `{store.commit_table}` SET result=JSON_SET(result,'$.statement_sizes',JSON_ARRAY(1))")
    db.execute(f"DELETE FROM `{store.commit_table}` ORDER BY commit_id DESC LIMIT 1")
    with pytest.raises(CommitEvidenceError):
        reader.read_commits("Run", "default:sink")
    db.execute(f"DELETE FROM `{store.commit_table}`")
    with pytest.raises(CommitEvidenceError):
        reader.read_commits("Run", "default:sink")
    db.execute(f"DROP TABLE `{store.commit_table}`")
    with pytest.raises(pymysql.MySQLError):
        reader.read_commits("Run", "default:sink")


def test_mysql8_unverified_paths_and_old_tables(ledger):
    db, store, reader, target = ledger

    class Override(MysqlPipeline):
        def _build_batch_sql(self, *args, **kwargs):
            raise AssertionError("改写 SQL 的子类不能通过证据预检")

    assert not resolve_commit_evidence(Override(db=db, target_table=target), store)
    other_db = reader._db
    pipe = MysqlPipeline(db=other_db, target_table=target)
    assert resolve_commit_evidence(pipe, store)
    other_db._receipt_endpoint = None
    assert not resolve_commit_evidence(pipe, store)
    other_db._receipt_endpoint = (*db._receipt_endpoint[:3], "/other.sock")
    assert not resolve_commit_evidence(pipe, store)
    assert write(ledger, [(1, 11)], ["a"]).ok
    for table in (store._receipt_table, store.commit_table):
        db.execute(f"ALTER TABLE `{table}` CONVERT TO CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci")
    assert not resolve_commit_evidence(MysqlPipeline(db=db, target_table=target), store)
    assert reader.read_commits("run", "default:sink") == []
    assert reader.read_commits("Run", "default:Sink") == []
    assert len(reader.read_commits("Run", "default:sink")) == 1
    db.execute(f"DROP TABLE `{store.commit_table}`")
    status, indices = store.execute_batch_in_transaction(
        run_id="legacy", request_id="request", item_keys=["k"], pipeline_name="custom",
        business_fn=lambda conn, cur, items: cur.execute(f"INSERT INTO `{target}` VALUES (2,12)"),
    )
    assert (status, indices) == ("recorded", [0])
    assert db.find(f"SELECT v FROM `{target}` WHERE id=2")[0][0] == 12


def test_long_legacy_receipt_table_and_standard_name():
    assert MysqlReceiptStore(None).commit_table == "strider_sink_commits"
    names = [MysqlReceiptStore(None, receipt_table="s" * 63 + end).commit_table for end in "ab"]
    assert names[0] != names[1] and all(len(name) <= 64 for name in names)


def test_missing_affected_rows_never_prove_insertions():
    from strider.pipelines import InsertPolicy
    from test_review2_stage3_fixes import _make_mock_mysql_env

    pipe, store, ctx = _make_mock_mysql_env(
        executemany_side_effect=[2, None], insert_policy=InsertPolicy.IGNORE_DUPLICATE,
    )
    result = pipe.commit_with_receipts(
        "orders", [{"id": 1}, {"id": 2}], operation="save", item_keys=["a", "b"],
        receipt_store=store, pipeline_name="orders", execution_context=ctx,
    )
    assert result.breakdown_ambiguous and result.affected_rows is None
    assert result.inserted_count is result.updated_count is result.ignored_count is None
    assert not resolve_commit_evidence(pipe, store)


@pytest.mark.parametrize("reuse", ["same_request", "other_run"])
def test_mysql8_wrong_first_receipt_is_missing_evidence(ledger, reuse):
    db, store, reader, _ = ledger
    assert write(ledger, [(1, 10)], ["a"]).ok
    run = "Run" if reuse == "same_request" else "other"
    assert write(ledger, [(2, 20)], ["b"], run=run).ok
    rows = reader.read_commits("Run", "default:sink")
    borrowed = reader.read_commits(run, "default:sink")[-1]["first_receipt_id"]
    conn, cursor = db.get_connection()
    try:
        cursor.execute(
            f"UPDATE `{store.commit_table}` SET result=JSON_SET(result,'$.first_receipt_id',%s) "
            "WHERE commit_id=%s", (borrowed, rows[0]["commit_id"]),
        )
        conn.commit()
    finally:
        db.close_connection(conn, cursor)
    with pytest.raises(CommitEvidenceError, match="首收据"):
        reader.read_commits("Run", "default:sink")
