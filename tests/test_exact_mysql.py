"""F11 使用 F06 原生业务写端与独占 MySQL 一致性读连接。"""

import pytest

from strider.diagnostics import InventoryUnavailable
from strider.exact_view import ReadBudget, exact_view
from test_review3_stage1_queue import queue_redis  # noqa: F401
from test_console_exact_view import consume
from test_console_mysql_evidence import ledger, mysql_test_cfg, write  # noqa: F401


def mysql_view(ledger, **options):
    return exact_view("Run", receipt_store=ledger[2], sink_ids=("default:sink",), page_size=1, **options)


def test_mysql_snapshot_and_split(ledger):
    db, _, reader, _ = ledger
    for i in range(3):
        assert write(ledger, [(2*i, 1), (2*i+1, 2)], [f"key{i}", f"other{i}"]).ok
    assert write(ledger, [(10, 1)], ["key"], run="run").ok
    assert write(ledger, [(11, 1)], ["key"], sink="default:Sink").ok
    prior = reader.read_commits("Run", "default:sink")
    with mysql_view(ledger) as view:
        assert view.total == 9
        first = view.read(None, budget=ReadBudget(max_rows=1))
        assert first.cursor.offset == 1
        db.execute(f"UPDATE `{reader._receipt_table}` SET item_key='replaced' WHERE item_key='key1'")
        assert write(ledger, [(12, 1)], ["next"]).ok
        rest, old = consume(view, first.cursor)
        rows = [*first.rows, *rest]
        assert {r["item_key"] for r in rows[3:]} == {f"{p}{i}" for p in ("key", "other") for i in range(3)}
        assert rows[:3] == [dict(c, kind="commit") for c in prior]
    with pytest.raises(InventoryUnavailable, match="seal_changed"), mysql_view(ledger, expected_seal=old) as view:
        consume(view)


@pytest.mark.parametrize("fault", ["receipt", "commit", "missing_table", "duplicate_start"])
def test_mysql_missing_is_not_zero(ledger, fault):
    db, _, reader, _ = ledger
    for i in (1, 2):
        assert write(ledger, [(i, i)], [str(i)]).ok
    commits = reader.commit_table
    if fault == "receipt":
        db.execute(f"DELETE FROM `{reader._receipt_table}` LIMIT 1")
    elif fault == "commit":
        db.execute(f"DELETE FROM `{commits}` LIMIT 1")
    elif fault == "duplicate_start":
        db.execute(f"UPDATE `{commits}` SET result=JSON_SET(result,'$.first_receipt_id',1)")
    else:
        db.execute(f"DROP TABLE `{commits}`")
    with pytest.raises(InventoryUnavailable), mysql_view(ledger) as view:
        consume(view)


def test_mysql_equal_replacement_and_deadline(ledger, monkeypatch):
    from pymysql.cursors import SSCursor

    db, _, store, _ = ledger
    for i in range(4):
        assert write(ledger, [(i, i)], [f"item{i}"]).ok
    with mysql_view(ledger) as view:
        prior, seal = consume(view)
    with mysql_view(ledger) as view:
        original = SSCursor.execute
        budget = ReadBudget()
        statements = []

        def slow(cursor, sql, *args, **kwargs):
            result = original(cursor, sql, *args, **kwargs)
            statements.append(sql)
            budget._deadline = 0
            return result

        with monkeypatch.context() as m:
            m.setattr(SSCursor, "execute", slow)
            paused = view.read(None, budget=budget)
        assert paused.reason == "time" and paused.cursor is None and not paused.complete
        assert len(statements) == 1 and "OCTET_LENGTH" in statements[0]
        db.add_batch(f"UPDATE `{store.commit_table}` SET target_table='changed' WHERE commit_id=%s",
                     [(prior[1]["commit_id"],)])
        assert consume(view) == (prior, seal)
    with pytest.raises(InventoryUnavailable, match="seal_changed"), mysql_view(ledger, expected_seal=seal) as view:
        consume(view)


def test_mysql_lost_snapshot_is_not_reconnected(ledger, monkeypatch):
    store = ledger[2]
    assert write(ledger, [(1, 1)], ["a"]).ok
    opened = []
    original = store._db.get_connection

    def own_connection():
        connection, cursor = original()
        opened.append(cursor.connection)
        return connection, cursor

    monkeypatch.setattr(store._db, "get_connection", own_connection)
    with pytest.raises(InventoryUnavailable), mysql_view(ledger) as view:
        first = view.read(None, budget=ReadBudget())
        assert first.cursor and len(opened) == 1
        opened[0].close()
        consume(view, first.cursor)
    with mysql_view(ledger) as view:
        assert len(consume(view)[0]) == 2


@pytest.mark.parametrize("fault", ["none", "missing_sink", "uncovered", "orphan", "queue_changed"])
def test_combined_snapshot(ledger, queue_redis, fault):
    from strider.queue import RedisLeaseQueue
    from test_console_exact_view import payload
    from uuid import uuid4

    q = RedisLeaseQueue(uuid4().hex + ":Run", redis_client=queue_redis)
    for i, sink in enumerate(("left", "right")):
        if i and fault == "missing_sink":
            continue
        assert write(ledger, [(i, 1)], ["a"], sink=sink).ok
    key = "other" if fault == "orphan" else "request"
    assert q.enqueue(key, payload(key, "Run"))
    if fault != "orphan":
        lease, = q.claim("w")
        assert q.ack(key, lease.lease_token)
    if fault == "uncovered":
        assert q.enqueue("other", payload("other", "Run"))
        lease, = q.claim("w")
        assert q.ack("other", lease.lease_token)

    def read():
        with exact_view("Run", queue=q, receipt_store=ledger[2], sink_ids=("left", "right"), page_size=1) as v:
            first = v.read(None, budget=ReadBudget())
            if fault == "queue_changed":
                q._redis.delete(q.key_completed)
            rows, _ = consume(v, first.cursor)
            return len(rows) + 1
    if fault == "none":
        assert read() == 5
    else:
        with pytest.raises(InventoryUnavailable):
            read()


def test_mysql_pool_default_is_not_snapshot_contract(ledger, monkeypatch):
    import pymysql

    store = ledger[2]
    assert write(ledger, [(1, 1)], ["before"]).ok
    borrowed = []
    original = store._db.get_connection

    def default_read_committed():
        connection, cursor = original()
        cursor.execute("SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED")
        borrowed.append(cursor)
        return connection, cursor

    monkeypatch.setattr(store._db, "get_connection", default_read_committed)
    with mysql_view(ledger) as view:
        ledger[0].execute(f"UPDATE `{store._receipt_table}` SET item_key='after'")
        assert consume(view)[0][-1]["item_key"] == "before"
    assert len(borrowed) == 1

    # 独立验证只读。DBUtils 可在语句出错后替换物理连接，这种情况下旧视图不能继续。
    with mysql_view(ledger) as view:
        before = borrowed[-1].connection
        with pytest.raises(pymysql.MySQLError) as denied:
            borrowed[-1].execute(f"UPDATE `{store.commit_table}` SET target_table=target_table WHERE 0")
        assert denied.value.args[0] == 1792
        if before is not borrowed[-1].connection:
            with pytest.raises(InventoryUnavailable):
                consume(view)
        else:
            assert consume(view)[0][-1]["item_key"] == "after"
    assert len(borrowed) == 2


def test_pause_between_coverage_checks(ledger, queue_redis):
    from uuid import uuid4

    from strider.queue import RedisLeaseQueue
    from test_console_exact_view import payload

    q = RedisLeaseQueue(uuid4().hex + ":Run", redis_client=queue_redis)
    assert q.enqueue("request", payload("request", "Run"))
    for i, name in enumerate(("one", "two")):
        assert write(ledger, [(i, 2)], ["a"], sink=name).ok
    options = dict(queue=q, receipt_store=ledger[2], sink_ids=("one", "two"))
    with exact_view("Run", **options) as view:
        _, seal = consume(view)
    with exact_view("Run", **options) as view:
        pos, budget = None, ReadBudget()
        while pos is None or pos.offset < view.total:
            pos = view.read(pos, budget=budget).cursor
        statements = []

        def trace(sql):
            statements.append(sql)
            if "balances WHERE remaining" in sql:
                budget._deadline = 0

        view._coverage.db.set_trace_callback(trace)
        paused = view.read(pos, budget=budget)
        assert paused.reason == "time" and paused.cursor == pos and not paused.complete
        assert len(statements) == 2 and "balances WHERE remaining" in statements[-1]
        assert consume(view, pos) == ([], seal)
        assert sum("balances WHERE remaining" in s for s in statements) == 1
        assert any("COUNT(DISTINCT sink)" in s for s in statements)


@pytest.mark.parametrize("second, reason", [(3, None), (2, "overlapping_batch"), (1, "invalid_batch"),
                                            (4, "orphan_receipt")])
def test_caller_snapshot_split(ledger, second, reason):
    from strider.exact_view import verify_receipt_batches
    from strider.pipelines.receipt_progress import ReceiptProgress

    db, _, store, _ = ledger
    assert write(ledger, [(1, 1), (2, 1)], ["a", "b"]).ok
    assert write(ledger, [(3, 1)], ["c"]).ok
    with mysql_view(ledger) as view:
        rows, _ = consume(view)
    commits = [r for r in rows if r["kind"] == "commit"]
    receipts = [r for r in rows if r["kind"] == "receipt"]
    next(r for r in commits if r["receipt_reserved_count"] == 1)["first_receipt_id"] = second

    def resume(commits, receipts):
        rows = [(r["receipt_id"], r["request_id"], r["fencing_token"], r["item_key"]) for r in receipts]
        state = ReceiptProgress(commits, scope=["Run"], total=len(rows))
        state.consume(rows[:1])
        state = ReceiptProgress(commits, scope=["Run"], total=len(rows), prior=state.checkpoint())
        state.consume(rows[1:])
        assert state.seen == 3 and not state.open

    if reason:
        with pytest.raises(InventoryUnavailable, match=reason):
            verify_receipt_batches("Run", "default:sink", commits, receipts)
        with pytest.raises(InventoryUnavailable, match="duplicate_start" if second == 1 else reason):
            resume(commits, receipts)
    else:
        resume(commits, receipts)
        verify_receipt_batches("Run", "default:sink", reversed(commits), iter(receipts))
        for change in ({"request_id": "wrong"}, {"fencing_token": receipts[0]["fencing_token"] + 1}):
            wrong = [dict(receipts[0], **change), *receipts[1:]]
            with pytest.raises(InventoryUnavailable, match="wrong_first_receipt"):
                resume(commits, wrong)
            with pytest.raises(InventoryUnavailable, match="wrong_first_receipt"):
                verify_receipt_batches("Run", "default:sink", commits, wrong)
        # 第二个请求在第一个请求的两条收据之间完成，首批余额跨轮保留。
        mixed = [dict(c, first_receipt_id=2, request_id="other") if c["first_receipt_id"] == 3 else c
                 for c in commits]
        interleaved = [receipts[0], dict(receipts[1], request_id="other"), receipts[2]]
        resume(mixed, interleaved)
        verify_receipt_batches("Run", "default:sink", mixed, interleaved)
        # 跨轮入口已知收据总数，可在消费前发现总量不符。F11 在最后核对余额。
        with pytest.raises(InventoryUnavailable, match="receipt_mismatch"):
            resume(mixed, interleaved[:-1])
        with pytest.raises(InventoryUnavailable, match="missing_receipts"):
            verify_receipt_batches("Run", "default:sink", mixed, interleaved[:-1])
        with pytest.raises(InventoryUnavailable, match="invalid_identity"):
            verify_receipt_batches("run", "default:sink", commits, receipts)
        with pytest.raises(InventoryUnavailable):
            verify_receipt_batches("Run", "default:sink", commits, reversed(receipts))


@pytest.mark.parametrize("fault", ["none", "missing", "partial", "foreign_fence", "false_empty"])
def test_proven_sparse_routes(ledger, queue_redis, fault):
    from strider.runtime_bindings import bind_output_routes
    from test_console_exact_view import payload
    from strider.queue import RedisLeaseQueue
    from uuid import uuid4

    q = RedisLeaseQueue(uuid4().hex + ":Run", redis_client=queue_redis)
    bind_output_routes(q, ["dataset:1"])
    for rid, kind in [("empty", "empty"), ("skipped", "validation_skipped"), ("request", "routed")]:
        assert q.enqueue(rid, payload(rid, "Run"))
        lease, = q.claim("w")
        counts = {"left": 2 if fault == "partial" else 1} if kind == "routed" else {}
        if kind == "routed" and fault == "false_empty":
            kind, counts = "empty", {}
        assert q.freeze_output(lease, "Run", kind, "digest", counts)
        if rid == "request" and fault != "missing":
            token = lease.fencing_token + int(fault == "foreign_fence")
            assert write(ledger, [(1, 2)], ["a"], sink="left", token=token).ok
        assert q.ack(rid, lease.lease_token)
    with exact_view("Run", queue=q, receipt_store=ledger[2], sink_ids=("left", "right")) as view:
        if fault == "none":
            assert len(consume(view)[0]) == 5
        else:
            with pytest.raises(InventoryUnavailable, match="output_mismatch"):
                consume(view)


def test_receipt_checkpoint_interleaved_split_and_restart():
    from strider.pipelines.receipt_progress import ReceiptProgress

    commits = [dict(first_receipt_id=first, request_id=rid, fencing_token=1, receipt_reserved_count=n)
               for first, rid, n in [(1, "a", 2), (2, "b", 1), (5, "a", 1)]]
    scope = ["server", "db", "run", "sink", "v1"]
    state = ReceiptProgress(commits, scope=scope, total=4)
    state.consume([(1, "a", 1, "i"), (2, "b", 1, "j")])
    saved = state.checkpoint()
    assert saved["open"] == [["a", 1, 1]]
    assert ReceiptProgress(commits, scope=scope + [2], total=4, prior=saved).seen == 0
    assert ReceiptProgress(commits, scope=scope, total=4, prior=dict(saved, after=5)).seen == 0
    resumed = ReceiptProgress(commits, scope=scope, total=4, prior=saved)
    with pytest.raises(InventoryUnavailable):
        resumed.consume([(2, "b", 1, "j")])
    with pytest.raises(InventoryUnavailable):
        resumed.consume([(5, "a", 1, "k")])
    resumed.consume([(4, "a", 1, "k"), (5, "a", 1, "l")])
    assert resumed.seen == 4 and not resumed.open


def test_guarded_send_holds_ledger_only_until_exit(ledger, queue_redis):
    from pymysql import MySQLError
    from strider.queue import RedisLeaseQueue
    from test_console_exact_view import payload
    from uuid import uuid4

    db, _, reader, _ = ledger
    assert write(ledger, [(1, 1)], ["key"]).ok
    q = RedisLeaseQueue(uuid4().hex + ":Run", redis_client=queue_redis)
    assert q.enqueue("request", payload("request", "Run"))
    lease, = q.claim("w")
    assert q.ack("request", lease.lease_token)
    with mysql_view(ledger, queue=q, send_keys=()) as view:
        consume(view)
        view.verify_send()
        conn, cur = db.get_connection()
        try:
            conn.begin()
            for table in (reader._receipt_table, reader.commit_table):
                with pytest.raises(MySQLError) as blocked:
                    cur.execute(f"SELECT * FROM `{table}` FORCE INDEX (PRIMARY) WHERE run_id='Run' FOR UPDATE NOWAIT")
                    cur.fetchall()
                assert blocked.value.args[0] == 3572
        finally:
            conn.rollback()
            db.close_connection(conn, cur)
        view.verify_send()
    db.execute(f"UPDATE `{reader._receipt_table}` SET item_key='changed' WHERE item_key='key'")
    assert reader._db.find(f"SELECT item_key FROM `{reader._receipt_table}`")[0][0] == "changed"
