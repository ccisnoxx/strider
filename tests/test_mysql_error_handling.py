# -*- coding: utf-8 -*-
"""Tests for P0-4: MysqlDB fail-fast, redaction, transient-only retries, rollback & pipeline contract."""

import logging
from unittest.mock import MagicMock

import pymysql
from pymysql import err
import pytest

import strider.setting as setting
from strider.buffer.item_buffer import ItemBuffer
from strider.core.runtime_config import MysqlConfig
from strider.db.mysqldb import (
    MysqlConnectionError,
    MysqlDB,
    is_transient_mysql_error,
)
from strider.network.item import Item
from strider.pipelines.mysql_pipeline import MysqlPipeline
from strider.pipelines.receipt import MysqlReceiptStore


class FakeCursor:
    def __init__(self, events, *, execute_side_effect=None, executemany_side_effect=None, rows=()):
        self._events = events
        self._execute_side_effect = execute_side_effect
        self._executemany_side_effect = executemany_side_effect
        self._rows = rows
        self.description = [("id",), ("name",)]

    def execute(self, sql):
        self._events.append(("execute", sql))
        if self._execute_side_effect is not None:
            res = self._execute_side_effect(sql)
            if isinstance(res, Exception):
                raise res
            return res
        return 1

    def executemany(self, sql, datas):
        self._events.append(("executemany", sql, list(datas)))
        if self._executemany_side_effect is not None:
            res = self._executemany_side_effect(sql, datas)
            if isinstance(res, Exception):
                raise res
            return res
        return len(datas)

    def fetchall(self):
        return self._rows

    def fetchone(self):
        return self._rows[0] if self._rows else None

    def fetchmany(self, n):
        return self._rows[:n]

    def close(self):
        self._events.append("cursor.close")


class FakeConnection:
    def __init__(self, events, cursor_factory):
        self._events = events
        self._cursor_factory = cursor_factory

    def cursor(self):
        return self._cursor_factory()

    def commit(self):
        self._events.append("conn.commit")

    def rollback(self):
        self._events.append("conn.rollback")

    def close(self):
        self._events.append("conn.close")


class FakePool:
    def __init__(self, events, cursor_factory):
        self._events = events
        self._cursor_factory = cursor_factory
        self.closed = False

    def connection(self, shareable=False):
        return FakeConnection(self._events, self._cursor_factory)

    def close(self):
        self.closed = True
        self._events.append("pool.close")


def _make_fake_db(events, *, execute_side_effect=None, executemany_side_effect=None, rows=(), max_retries=3):
    db = object.__new__(MysqlDB)
    db._host = "127.0.0.1"
    db._port = 3306
    db._db = "test_db"
    db._user_name = "tester"
    db._max_retries = max_retries
    db._retry_backoff = 0.0
    db.connect_pool = FakePool(
        events,
        lambda: FakeCursor(
            events,
            execute_side_effect=execute_side_effect,
            executemany_side_effect=executemany_side_effect,
            rows=rows,
        ),
    )
    return db


def test_init_fail_fast_and_never_logs_password(monkeypatch, caplog):
    secret_pw = "S3cr3t_MySQL_Pass!"

    def fake_pooled_db(**kwargs):
        raise err.OperationalError(1045, "Access denied for user 'root'@'127.0.0.1'")

    monkeypatch.setattr("strider.db.mysqldb.PooledDB", fake_pooled_db)
    original_kwargs = {"connect_timeout": 5}
    monkeypatch.setattr(setting, "MYSQL_KWARGS", original_kwargs)

    with caplog.at_level(logging.ERROR):
        with pytest.raises(MysqlConnectionError) as exc_info:
            MysqlDB(
                ip="10.0.0.5",
                port=3306,
                db="prod_db",
                user_name="root",
                user_pass=secret_pw,
            )

    assert "10.0.0.5:3306/prod_db" in str(exc_info.value)
    assert isinstance(exc_info.value.__cause__, err.OperationalError)
    # Password must NEVER appear in logs or exception message
    assert secret_pw not in caplog.text
    assert secret_pw not in str(exc_info.value)
    # Actual error type & message must appear (not charset!)
    assert "OperationalError" in caplog.text
    assert "Access denied" in caplog.text
    # Global MYSQL_KWARGS must not be mutated
    assert setting.MYSQL_KWARGS == {"connect_timeout": 5}


def test_from_url_redacts_password_on_error_and_handles_missing_password(monkeypatch):
    with pytest.raises(ValueError) as exc_info:
        MysqlDB.from_url("http://alice:my_secret_pw@127.0.0.1:3306/app")
    assert "my_secret_pw" not in str(exc_info.value)
    assert "***" in str(exc_info.value)

    captured = {}

    def fake_pooled_db(**kwargs):
        captured.update(kwargs)
        return MagicMock()

    monkeypatch.setattr("strider.db.mysqldb.PooledDB", fake_pooled_db)
    db = MysqlDB.from_url("mysql://alice@127.0.0.1/app?charset=utf8")
    assert captured["host"] == "127.0.0.1"
    assert captured["port"] == 3306
    assert captured["user"] == "alice"
    assert captured["password"] == ""
    assert captured["database"] == "app"
    assert not {"db", "passwd"} & captured.keys()
    assert captured["charset"] == "utf8"
    db.close()


def test_pool_uses_effective_driver_options_for_connection_and_receipt_binding(monkeypatch):
    pool = MagicMock()
    monkeypatch.setattr("strider.db.mysqldb.PooledDB", pool)
    defaults = {"database": "configured", "unix_socket": "/tmp/fixture.sock"}
    monkeypatch.setattr(setting, "MYSQL_KWARGS", defaults)
    db = MysqlDB(ip="localhost", port=3306, db="fallback", user_pass="original",
                 database="selected", password="override")
    options = pool.call_args.kwargs
    assert not {"db", "passwd"} & options.keys()
    assert options["database"] == "selected"
    assert options["password"] == "override"
    assert db._receipt_endpoint == ("localhost", 3306, "selected", "/tmp/fixture.sock")
    assert defaults == {"database": "configured", "unix_socket": "/tmp/fixture.sock"}
    db.close()


@pytest.mark.parametrize("configured", [False, True])
def test_lazy_pipeline_matches_actual_receipt_database_before_and_after_connect(monkeypatch, configured):
    pool = MagicMock()
    monkeypatch.setattr("strider.db.mysqldb.PooledDB", pool)
    monkeypatch.setattr(setting, "MYSQL_IP", "localhost")
    monkeypatch.setattr(setting, "MYSQL_USER_NAME", "writer")
    monkeypatch.setattr(setting, "MYSQL_PORT", 3306)
    monkeypatch.setattr(setting, "MYSQL_DB", "fallback")
    monkeypatch.setattr(setting, "MYSQL_KWARGS", {"database": "selected"})
    cfg = MysqlConfig(host="localhost", username="writer", database="fallback") if configured else None
    pipe = MysqlPipeline(mysql_config=cfg)
    same = MysqlReceiptStore(MysqlDB())
    other = MysqlReceiptStore(MysqlDB(database="fallback"))
    pool.reset_mock()

    def check_binding():
        assert pipe.supports_receipt_store(same)
        assert pipe._evidence_binding(same)
        assert not pipe.supports_receipt_store(other)
        assert not pipe._evidence_binding(other)

    check_binding()
    pool.assert_not_called()
    assert pipe.to_db._db == "selected"
    check_binding()
    pipe.close()


@pytest.mark.parametrize("options", [
    {"init_command": "USE other_db"},
    {"read_default_file": "client.cnf"},
    {"read_default_group": "client"},
])
def test_implicit_connection_options_limit_receipts_to_the_same_pool(monkeypatch, options):
    pool = MagicMock()
    monkeypatch.setattr("strider.db.mysqldb.PooledDB", pool)
    monkeypatch.setattr(setting, "MYSQL_KWARGS", {"database": "selected"})
    monkeypatch.setattr(setting, "MYSQL_IP", "localhost")
    regular = MysqlDB(db="fallback")
    switched = MysqlDB(db="selected", **options)
    normal_store, other_store = MysqlReceiptStore(regular), MysqlReceiptStore(switched)
    assert not MysqlPipeline(db=regular)._evidence_binding(other_store)
    assert not MysqlPipeline(db=switched).supports_receipt_store(normal_store)
    assert MysqlPipeline(db=switched)._evidence_binding(other_store)
    assert other_store.receipt_scope != MysqlReceiptStore(switched).receipt_scope

    monkeypatch.setattr(setting, "MYSQL_KWARGS", {"database": "selected", **options})
    lazy = MysqlPipeline()
    pool.reset_mock()
    assert not lazy.supports_receipt_store(normal_store)
    assert not lazy._evidence_binding(normal_store)
    pool.assert_not_called()
    regular.close()
    switched.close()


@pytest.mark.parametrize("key", ["db", "passwd"])
def test_duplicate_legacy_pool_options_still_fail_before_connect(monkeypatch, key):
    pool = MagicMock()
    monkeypatch.setattr("strider.db.mysqldb.PooledDB", pool)
    monkeypatch.setattr(setting, "MYSQL_KWARGS", {key: "duplicate"})
    with pytest.raises(MysqlConnectionError) as exc:
        MysqlDB(db="app", user_pass="")
    assert isinstance(exc.value.__cause__, TypeError)
    pool.assert_not_called()


def test_transient_error_classification():
    # Retryable transient errors
    assert is_transient_mysql_error(err.OperationalError(1213, "Deadlock found")) is True
    assert is_transient_mysql_error(err.OperationalError(1205, "Lock wait timeout")) is True
    assert is_transient_mysql_error(err.OperationalError(2006, "MySQL server has gone away")) is True
    assert is_transient_mysql_error(err.OperationalError(2013, "Lost connection")) is True
    assert is_transient_mysql_error(err.InterfaceError(0, "Connection closed")) is True

    # Non-retryable permanent errors
    assert is_transient_mysql_error(err.OperationalError(1045, "Access denied")) is False
    assert is_transient_mysql_error(err.OperationalError(1049, "Unknown database")) is False
    assert is_transient_mysql_error(err.ProgrammingError(1064, "You have an error in your SQL syntax")) is False
    assert is_transient_mysql_error(err.ProgrammingError(1146, "Table doesn't exist")) is False
    assert is_transient_mysql_error(err.OperationalError(1054, "Unknown column")) is False
    assert is_transient_mysql_error(err.IntegrityError(1062, "Duplicate entry")) is False


def test_non_transient_error_fails_immediately_with_rollback_and_close_order():
    events = []
    attempts = 0

    def fail_syntax(sql):
        nonlocal attempts
        attempts += 1
        return err.ProgrammingError(1064, "SQL syntax error")

    db = _make_fake_db(events, execute_side_effect=fail_syntax, max_retries=3)

    with pytest.raises(err.ProgrammingError):
        db.add("BAD SQL")

    assert attempts == 1  # NEVER retried
    assert events == [
        ("execute", "BAD SQL"),
        "conn.rollback",
        "cursor.close",
        "conn.close",
    ]


def test_transient_deadlock_recovers_and_exhaustion_raises_instead_of_none():
    # 1. Deadlock on attempt 1, recovers on attempt 2
    events = []
    attempts = 0

    def flaky_deadlock(sql):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return err.OperationalError(1213, "Deadlock found when trying to get lock")
        return 1

    db = _make_fake_db(events, execute_side_effect=flaky_deadlock, max_retries=3)
    assert db.update("UPDATE items SET state=1 WHERE id=1") == 1
    assert attempts == 2
    assert "conn.rollback" in events
    assert "conn.commit" in events

    # 2. Persistent lock timeout exhausts retries and MUST raise (never return None)
    events2 = []
    attempts2 = 0

    def always_timeout(sql):
        nonlocal attempts2
        attempts2 += 1
        return err.OperationalError(1205, "Lock wait timeout exceeded")

    db2 = _make_fake_db(events2, execute_side_effect=always_timeout, max_retries=3)
    with pytest.raises(err.OperationalError) as exc_info:
        db2.find("SELECT 1")
    assert exc_info.value.args[0] == 1205
    assert attempts2 == 3
    # Every failed find() attempt must close cursor BEFORE conn (zero connection leak)
    assert events2.count("cursor.close") == 3
    assert events2.count("conn.close") == 3
    for i in range(0, len(events2), 3):
        assert events2[i + 1] == "cursor.close"
        assert events2[i + 2] == "conn.close"


def test_mysql_pipeline_and_item_buffer_contract_on_db_error_and_idempotent_retry(monkeypatch):
    # 1. Pipeline catches MysqlDB exception and returns False so ItemBuffer does not ack request
    events = []
    db_fail = _make_fake_db(
        events,
        executemany_side_effect=lambda sql, datas: err.OperationalError(
            2006, "MySQL server has gone away"
        ),
        max_retries=2,
    )
    pipeline = MysqlPipeline()
    pipeline._to_db = db_fail

    ok = pipeline.save_items("products", [{"site_id": "s1", "product_id": "p1", "title": "A"}])
    assert ok is False

    # Verify ItemBuffer keeps request un-acked on failure and eventually records failed_items
    removed_reqs = []
    failed_batches = []
    fake_redis = MagicMock()
    fake_redis.zexists.return_value = [1]
    fake_redis.zrem.side_effect = lambda table, reqs: removed_reqs.extend(reqs)
    fake_redis.sadd.side_effect = lambda table, val: failed_batches.append(val)

    monkeypatch.setattr(setting, "ITEM_PIPELINES", [])
    monkeypatch.setattr(setting, "ITEM_FILTER_ENABLE", False)
    monkeypatch.setattr(setting, "EXPORT_DATA_MAX_RETRY_TIMES", 1)
    monkeypatch.setattr(setting, "EXPORT_DATA_MAX_FAILED_TIMES", 100)
    monkeypatch.setattr(ItemBuffer, "_ItemBuffer__redis_db", fake_redis)

    buf = ItemBuffer(redis_key="test_mysql_pipe")
    buf._pipelines = [pipeline]

    class ProductItem(Item):
        __table_name__ = "products"

        def __init__(self, site_id, product_id, title):
            self.site_id = site_id
            self.product_id = product_id
            self.title = title

    buf.put_item(ProductItem("s1", "p1", "A"))
    buf.put_item("parent_req_1")
    buf.flush()
    assert removed_reqs == []  # First failure: request NOT deleted

    # 2. Idempotent upsert retry simulation: transient failure -> retry -> single business record
    store = {}
    write_attempts = 0

    def idempotent_upsert(sql, datas):
        nonlocal write_attempts
        write_attempts += 1
        if write_attempts == 1:
            return err.OperationalError(1213, "Deadlock")
        for row in datas:
            # Unique key (site_id, product_id)
            store[(row[0], row[1])] = row
        return len(datas)

    events_ok = []
    db_idempotent = _make_fake_db(events_ok, executemany_side_effect=idempotent_upsert, max_retries=3)
    pipe_ok = MysqlPipeline()
    pipe_ok._to_db = db_idempotent

    item_row = {"site_id": "s1", "product_id": "p1", "title": "Widget"}
    assert pipe_ok.update_items("products", [item_row], update_keys=("title",)) is True
    # Retrying the exact same item again keeps exactly 1 record
    assert pipe_ok.update_items("products", [item_row], update_keys=("title",)) is True
    assert len(store) == 1
    pipe_ok.close()
    assert db_idempotent.connect_pool is None
