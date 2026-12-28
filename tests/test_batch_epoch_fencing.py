"""
Section 9.2 regression & fault-injection tests for BatchSpider `batch_epoch` fencing:

1. InMemoryTaskSource + InMemoryBatchCoordinator + TaskBatchRunner:
   - Old executor reads batch_id & batch_epoch=1, pauses; new executor finishes Batch 1
     and opens Batch 2 (batch_epoch=2, resetting tasks).
   - Resumed old executor claims 0 tasks from Batch 2; stale renew/ack/nack/update_progress/
     close_batch are strictly rejected and leave Batch 2 intact.
2. Same-DB MySQL (real transactional SQLite dialect adapter):
   - `MysqlBatchCoordinator.shares_database()` matches shared DB instances AND distinct
     instances pointing to the same (host, port, database).
   - `open_batch(task_source=...)` combines batch row INSERT + task reset into ONE atomic
     transaction (`commit_count == 1`), rolling back BOTH on reset error (no orphan batch).
   - Paused old executor with `batch_epoch=1` claims 0 rows after Batch 2 opens, stale
     renew/ack/nack return False, and stale `reset_for_new_batch(batch_epoch=1)` cannot
     downgrade `batch_epoch=2` rows (`AND batch_epoch <= %s`).
3. Cross-DB explicit `opening` stage (MySQL coordinator + separate MySQL/InMemory/Redis source):
   - Crash mid-reset leaves durable `opening_stage='opening'` row.
   - Passive `open_batch()` returns None (dispatch forbidden) and `TaskBatchRunner._run_single_cycle`
     refuses non-ready `BatchInfo`.
   - Recovery `open_batch(task_source=...)` resumes reset for the exact same `batch_epoch`,
     transitions `opening_stage` to `'ready'`, and permits normal dispatch.
4. Real local `redis-server` `RedisTaskSource` Lua `batch_epoch` fencing:
   - Stale epoch `claim_tasks` returns `[]` without popping pending ZSET; stale `renew`/`ack`/
     `nack` return False; stale `reset_for_new_batch` refuses epoch downgrade; cross-DB
     `MysqlBatchCoordinator` + `RedisTaskSource` runs end-to-end across Batch 1 -> Batch 2.
"""

from __future__ import annotations

import re
import shutil
import socket
import sqlite3
import subprocess
import tempfile
import threading
import time
import uuid

import pytest
import redis

from strider import (
    BaseParser,
    BatchOpeningStage,
    InMemoryBatchCoordinator,
    InMemoryTaskSource,
    Request,
    Response,
)
from strider.core.runtime import RuntimeConfig
from strider.core.serialization import ParserRegistry
from strider.core.task_runtime import (
    BatchInfo,
    MysqlBatchCoordinator,
    MysqlTaskSource,
    RedisTaskSource,
    TaskBatchRunner,
)
from strider.queue.base import InMemoryLeaseQueue


class _StubDownloader:
    manages_transport_defaults = True

    def open(self, ctx=None):
        pass

    def download(self, request):
        return Response(url=request.url, status_code=200, content=b"ok")

    def close(self, response=None):
        pass


class _SqliteTxConn:
    """Thin wrapper around sqlite3.Connection that tracks explicit commits & rollbacks."""

    def __init__(self, raw: sqlite3.Connection, db: "_SqliteMysqlAdapter"):
        self._raw = raw
        self._db = db
        self._in_tx = False

    def ensure_tx(self) -> None:
        if not self._in_tx:
            self._raw.execute("BEGIN")
            self._in_tx = True

    def begin(self) -> None:
        self.ensure_tx()

    def commit(self) -> None:
        if self._in_tx:
            self._raw.execute("COMMIT")
            self._in_tx = False
            self._db.commit_count += 1

    def rollback(self) -> None:
        if self._in_tx:
            self._raw.execute("ROLLBACK")
            self._in_tx = False
            self._db.rollback_count += 1

    def close(self) -> None:
        if self._in_tx:
            try:
                self._raw.execute("ROLLBACK")
            except Exception:
                pass
            self._in_tx = False
        self._raw.close()


class _SqliteMysqlCursor:
    """Minimal MySQL-to-SQLite dialect cursor executing real SQLite transactions."""

    def __init__(self, tx_conn: _SqliteTxConn, db: "_SqliteMysqlAdapter"):
        self._tx = tx_conn
        self._db = db
        self._cur = tx_conn._raw.cursor()
        self._rows = []
        self._idx = 0
        self.lastrowid = 0
        self.rowcount = 0

    def _translate_sql(self, sql: str, params):
        s = sql.strip()
        # Strip MySQL-only row locking clauses while keeping WHERE / ORDER BY / LIMIT intact
        s = re.sub(r"\s+FOR\s+UPDATE\s+SKIP\s+LOCKED\b", "", s, flags=re.I)
        s = re.sub(r"\s+FOR\s+UPDATE\b", "", s, flags=re.I)
        s = re.sub(r"\bNOW\(6\)", str(float(self._db.server_now)), s, flags=re.I)
        s = re.sub(
            r"DATE_ADD\(([^,]+),\s*INTERVAL\s+%s\s+MICROSECOND\)",
            r"(\1 + (%s / 1000000.0))",
            s,
            flags=re.I,
        )
        s = re.sub(r"UNIX_TIMESTAMP\(`([^`]+)`\)", r"`\1`", s, flags=re.I)
        if params is not None:
            s = s.replace("%%", "%")
            s = s.replace("%s", "?")
        return s

    def execute(self, sql: str, params=None):
        self._db.executed.append((sql, params))
        self._rows = []
        self._idx = 0
        self.rowcount = 0
        upper = sql.strip().upper()

        if "FROM INFORMATION_SCHEMA.COLUMNS" in upper:
            tbl = params[0]
            self._cur.execute(f"PRAGMA table_info(`{tbl}`)")
            self._rows = [(row[1],) for row in self._cur.fetchall()]
            self.rowcount = len(self._rows)
            return self.rowcount

        if "FROM INFORMATION_SCHEMA.STATISTICS" in upper:
            tbl = params[0]
            self._cur.execute(f"PRAGMA index_list(`{tbl}`)")
            self._rows = [(row[1],) for row in self._cur.fetchall()]
            self.rowcount = len(self._rows)
            return self.rowcount

        if upper.startswith("SELECT GET_LOCK"):
            self._db.locks_acquired.append(params[0])
            self._rows = [(1,)]
            self.rowcount = 1
            return 1

        if upper.startswith("SELECT RELEASE_LOCK"):
            self._rows = [(1,)]
            self.rowcount = 1
            return 1

        if upper == "SELECT UNIX_TIMESTAMP(NOW(6))":
            self._rows = [(float(self._db.server_now),)]
            self.rowcount = 1
            return 1

        if upper.startswith("CREATE INDEX") or upper.startswith("CREATE UNIQUE INDEX"):
            return 0

        if upper.startswith("ALTER TABLE"):
            tbl = sql.split("`")[1]
            if "ADD COLUMN `" in sql:
                col_part = sql.split("ADD COLUMN ", 1)[1].strip()
                col_part = re.sub(r"\bUNSIGNED\b", "", col_part, flags=re.I)
                col_part = re.sub(r"\bDATETIME\(6\)", "REAL", col_part, flags=re.I)
                self._cur.execute(f"ALTER TABLE `{tbl}` ADD COLUMN {col_part}")
            return 0

        if self._db.fail_on_sql_predicate is not None and self._db.fail_on_sql_predicate(
            sql, params
        ):
            raise RuntimeError("injected SQL failure")

        # Mutating statements start an explicit SQLite transaction (no autocommit)
        if upper.startswith(("INSERT", "UPDATE", "DELETE")):
            self._tx.ensure_tx()
            # Stamp create_time = server_now on batch inserts so server clock checks match
            if upper.startswith("INSERT INTO `") and "`create_time`" not in sql and "`batch_date`" in sql:
                sql = sql.replace("(`", "(`create_time`, `", 1).replace(
                    "VALUES (", f"VALUES ({float(self._db.server_now)}, ", 1
                )

        sqlite_sql = self._translate_sql(sql, params)
        if params is None:
            self._cur.execute(sqlite_sql)
        else:
            self._cur.execute(sqlite_sql, tuple(params))

        if upper.startswith("SELECT"):
            self._rows = self._cur.fetchall()
            self.rowcount = len(self._rows)
            return self.rowcount

        self.lastrowid = self._cur.lastrowid or 0
        self.rowcount = max(0, int(self._cur.rowcount))
        return self.rowcount

    def fetchone(self):
        if self._idx >= len(self._rows):
            return None
        row = self._rows[self._idx]
        self._idx += 1
        return row

    def fetchall(self):
        rem = self._rows[self._idx :]
        self._idx = len(self._rows)
        return list(rem)


class _SqliteMysqlAdapter:
    """Real transactional SQLite-backed adapter mimicking MysqlDB for Section 9.2 tests."""

    def __init__(
        self,
        db_path: str,
        *,
        host: str = "127.0.0.1",
        port: int = 3306,
        db: str = "strider_test",
        server_now: float = 1_700_000_000.0,
    ):
        self._path = db_path
        self._host = host
        self._port = port
        self._db = db
        self.server_now = server_now
        self.commit_count = 0
        self.rollback_count = 0
        self.executed = []
        self.locks_acquired = []
        self.fail_on_sql_predicate = None

    def _raw_connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self._path, isolation_level=None, check_same_thread=False)
        conn.create_function("UNIX_TIMESTAMP", 1, lambda x: x)
        return conn

    def execute(self, sql: str, params=None):
        self.executed.append((sql, params))
        upper = sql.strip().upper()
        conn = self._raw_connect()
        try:
            if upper.startswith("CREATE TABLE IF NOT EXISTS"):
                tbl = sql.split("`")[1]
                if tbl == "strider_batch_runs":
                    # 保留实际列及复合主键，把 MySQL 表内二级索引拆为 SQLite 独立索引。
                    columns, secondary = sql.split(", KEY by_batch ", 1)
                    index_columns = secondary.split(") ENGINE=", 1)[0]
                    conn.execute(columns + ")")
                    conn.execute(f"CREATE INDEX IF NOT EXISTS by_batch ON `{tbl}` {index_columns}")
                    return 1
                if "batch_date" in sql:
                    conn.execute(
                        f"CREATE TABLE IF NOT EXISTS `{tbl}` ("
                        "`id` INTEGER PRIMARY KEY AUTOINCREMENT,"
                        "`batch_name` TEXT NOT NULL DEFAULT '',"
                        "`batch_date` TEXT NOT NULL,"
                        "`batch_epoch` INTEGER NOT NULL DEFAULT 0,"
                        "`opening_stage` TEXT NOT NULL DEFAULT 'ready',"
                        "`total_count` INTEGER NOT NULL DEFAULT 0,"
                        "`done_count` INTEGER NOT NULL DEFAULT 0,"
                        "`fail_count` INTEGER NOT NULL DEFAULT 0,"
                        "`interval` REAL NOT NULL DEFAULT 1,"
                        "`interval_unit` TEXT NOT NULL DEFAULT 'day',"
                        "`create_time` REAL NOT NULL DEFAULT 0,"
                        "`update_time` REAL NOT NULL DEFAULT 0,"
                        "`finished_at` REAL NULL DEFAULT NULL,"
                        "`is_done` INTEGER NOT NULL DEFAULT 0"
                        ")"
                    )
                    return 1
            if params is None:
                conn.execute(sql)
            else:
                conn.execute(sql.replace("%s", "?"), tuple(params))
            return 1
        finally:
            conn.close()

    def get_connection(self):
        tx_conn = _SqliteTxConn(self._raw_connect(), self)
        return tx_conn, _SqliteMysqlCursor(tx_conn, self)

    def close_connection(self, conn: _SqliteTxConn, cur: _SqliteMysqlCursor):
        conn.close()

    def query_all(self, sql: str, params=()):
        conn = self._raw_connect()
        try:
            cur = conn.execute(sql, params)
            return cur.fetchall()
        finally:
            conn.close()


def _create_task_table(adapter: _SqliteMysqlAdapter, table: str, urls: list[str]) -> None:
    adapter.execute(
        f"CREATE TABLE IF NOT EXISTS `{table}` ("
        "`id` INTEGER PRIMARY KEY AUTOINCREMENT,"
        "`url` TEXT NOT NULL,"
        "`state` INTEGER NOT NULL DEFAULT 0,"
        "`claim_token` TEXT NOT NULL DEFAULT '',"
        "`claim_owner` TEXT NOT NULL DEFAULT '',"
        "`claim_attempt` INTEGER NOT NULL DEFAULT 0,"
        "`claimed_at` REAL NULL,"
        "`claim_expires_at` REAL NULL,"
        "`last_error` TEXT NULL,"
        "`batch_epoch` INTEGER NOT NULL DEFAULT 0"
        ")"
    )
    for u in urls:
        adapter.execute(f"INSERT INTO `{table}` (`url`, `state`, `batch_epoch`) VALUES (%s, 0, 0)", (u,))


@pytest.fixture
def local_redis_epoch():
    redis_bin = shutil.which("redis-server")
    if not redis_bin:
        pytest.skip("redis-server not installed")
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()

    tmpdir = tempfile.mkdtemp(prefix="strider_epoch_redis_")
    proc = subprocess.Popen(
        [
            redis_bin,
            "--port",
            str(port),
            "--bind",
            "127.0.0.1",
            "--save",
            "",
            "--appendonly",
            "no",
            "--dir",
            tmpdir,
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    client = redis.Redis(host="127.0.0.1", port=port, decode_responses=True)
    deadline = time.time() + 5.0
    while time.time() < deadline:
        try:
            if client.ping():
                break
        except Exception:
            time.sleep(0.05)
    else:
        proc.terminate()
        pytest.fail("Failed starting local redis-server for batch_epoch tests")

    try:
        yield port, client
    finally:
        try:
            client.close()
        except Exception:
            pass
        proc.terminate()
        try:
            proc.wait(timeout=3)
        except Exception:
            proc.kill()
        shutil.rmtree(tmpdir, ignore_errors=True)


# ===========================================================================
# 1. InMemory: paused old executor resumes after batch switch -> claims 0 tasks
# ===========================================================================


def test_inmemory_paused_old_executor_claims_zero_after_batch_switch():
    now = [1_700_000_000.0]
    src = InMemoryTaskSource(
        [{"id": f"t{i}", "url": f"https://example.com/{i}"} for i in range(4)],
        clock=lambda: now[0],
    )
    coord = InMemoryBatchCoordinator(
        "epoch_mem", batch_interval_days=1.0, clock=lambda: now[0]
    )

    # Batch 1 opens with batch_epoch=1; old executor A reads b1 and claims t0 then pauses.
    b1 = coord.open_batch(task_source=src)
    assert b1 is not None and b1.batch_epoch == 1 and b1.opening_stage == "ready"
    claimed_a = src.claim_tasks(limit=1, batch_id=b1.batch_id, batch_epoch=b1.batch_epoch)
    assert len(claimed_a) == 1 and claimed_a[0].batch_epoch == 1
    stale_tid, stale_tok = claimed_a[0].task_id, claimed_a[0].lease_token

    # Executor B finishes remaining tasks of Batch 1 and switches to Batch 2 (batch_epoch=2).
    for rec in src.claim_tasks(limit=10, batch_id=b1.batch_id, batch_epoch=b1.batch_epoch):
        assert src.ack_task(rec.task_id, lease_token=rec.lease_token, batch_epoch=1) is True
    assert coord.close_batch(b1.batch_id, total_count=4, done_count=3, fail_count=0) is True

    now[0] += 86401.0
    b2 = coord.open_batch(task_source=src)
    assert b2 is not None and b2.batch_epoch == 2 and b2.opening_stage == "ready"
    assert src.current_batch_epoch() == 2

    # Paused old executor A resumes with stale batch_epoch=1:
    # - claims 0 tasks from Batch 2
    assert src.claim_tasks(limit=10, batch_id=b1.batch_id, batch_epoch=1) == []
    # - stale renew / ack / nack are all rejected
    assert src.renew_task(stale_tid, lease_token=stale_tok, batch_epoch=1) is False
    assert src.ack_task(stale_tid, lease_token=stale_tok, batch_epoch=1) is False
    assert src.nack_task(stale_tid, lease_token=stale_tok, batch_epoch=1, permanent=True) is False
    # - stale downgrade reset is ignored
    assert src.reset_for_new_batch(batch_epoch=1) == 0
    assert src.current_batch_epoch() == 2
    # - stale close_batch / update_progress cannot re-close Batch 1 or touch Batch 2
    coord.update_progress(b1.batch_id, total_count=99, done_count=0, fail_count=99)
    assert coord.close_batch(b1.batch_id, total_count=99, done_count=0, fail_count=99) is False
    assert coord.history[0].done_count == 3 and coord.history[0].is_done is True

    # Batch 2 executor B still owns all 4 reset tasks in state=0, batch_epoch=2
    assert src.task_counts(batch_epoch=1)["todo"] == 0
    assert src.task_counts(batch_epoch=2)["todo"] == 4
    claimed_b2 = src.claim_tasks(limit=10, batch_id=b2.batch_id, batch_epoch=2)
    assert len(claimed_b2) == 4
    assert all(r.batch_epoch == 2 for r in claimed_b2)


def test_task_batch_runner_two_executors_paused_old_runner_claims_zero():
    """End-to-end TaskBatchRunner: Runner A reads Batch 1 and pauses before claiming;
    Runner B finishes Batch 1 and opens Batch 2; Runner A resumes -> claims 0 Batch 2 tasks."""
    now = [1_700_000_000.0]
    src = InMemoryTaskSource(
        [{"id": f"r{i}", "url": f"https://example.com/r/{i}"} for i in range(3)],
        clock=lambda: now[0],
    )
    coord = InMemoryBatchCoordinator(
        "two_runner_epoch", batch_interval_days=1.0, clock=lambda: now[0]
    )

    seen_a = []
    seen_b = []

    class ParserA(BaseParser):
        def start_requests(self, task):
            yield Request(task["url"], tid=task["id"])

        def parse(self, request, response):
            seen_a.append((getattr(self, "_v2_batch_date", None), request.tid))

    class ParserB(BaseParser):
        def start_requests(self, task):
            yield Request(task["url"], tid=task["id"])

        def parse(self, request, response):
            seen_b.append((getattr(self, "_v2_batch_date", None), request.tid))

    a_read_b1 = threading.Event()
    b_opened_b2 = threading.Event()

    runner_a = TaskBatchRunner(
        RuntimeConfig(spider_name="runner_a_old", thread_count=1),
        parser_registry=ParserRegistry([ParserA()]),
        task_source=src,
        batch_coordinator=coord,
        queue=InMemoryLeaseQueue(),
        pipelines=[],
        downloader_factory=lambda use_session: _StubDownloader(),
        check_task_interval=0.01,
        auto_start_next_batch=False,
        clock=lambda: now[0],
    )
    orig_open_a = runner_a._open_batch_atomic

    def _paused_open_a():
        batch, reset_done = orig_open_a()
        a_read_b1.set()
        # Pause old executor A AFTER reading batch_1 (batch_epoch=1) until Runner B
        # has finished Batch 1 AND switched coordinator + task_source to Batch 2!
        assert b_opened_b2.wait(timeout=5.0)
        return batch, reset_done

    runner_a._open_batch_atomic = _paused_open_a  # type: ignore[method-assign]

    runner_b = TaskBatchRunner(
        RuntimeConfig(spider_name="runner_b_new", thread_count=1),
        parser_registry=ParserRegistry([ParserB()]),
        task_source=src,
        batch_coordinator=coord,
        queue=InMemoryLeaseQueue(),
        pipelines=[],
        downloader_factory=lambda use_session: _StubDownloader(),
        check_task_interval=0.01,
        auto_start_next_batch=False,
        clock=lambda: now[0],
    )

    t_a = threading.Thread(target=runner_a.run_blocking)
    t_a.start()
    assert a_read_b1.wait(timeout=5.0)

    # Runner B completes Batch 1 completely
    runner_b.run_blocking()
    assert len(seen_b) == 3
    assert len(runner_b.completed_batches) == 1
    assert runner_b.completed_batches[0].batch_epoch == 1

    # Advance clock & switch to Batch 2 (tasks reset to state=0, batch_epoch=2)
    now[0] += 86401.0
    b2 = coord.open_batch(task_source=src)
    assert b2 is not None and b2.batch_epoch == 2
    assert src.task_counts(batch_epoch=2)["todo"] == 3

    # Unpause old executor A (still holding batch_1 with batch_epoch=1)
    b_opened_b2.set()
    t_a.join(timeout=10.0)
    assert not t_a.is_alive()

    # Old executor A MUST claim 0 tasks from Batch 2 and MUST NOT close Batch 2!
    assert runner_a.tasks_claimed == 0
    assert seen_a == []
    assert runner_a.completed_batches == []
    assert src.task_counts(batch_epoch=2)["todo"] == 3
    # Batch 2 is still open & ready for a real Batch 2 executor
    b2_still = coord.open_batch()
    assert b2_still is not None and b2_still.batch_id == b2.batch_id and b2_still.is_done is False


# ===========================================================================
# 2. Same-DB MySQL: single atomic TX open+reset, rollback on error, epoch fencing
# ===========================================================================


def test_mysql_same_db_atomic_open_rollback_and_epoch_fencing(tmp_path):
    db_file = str(tmp_path / "same_db.sqlite")
    db_a = _SqliteMysqlAdapter(db_file, host="10.0.0.1", port=3306, db="crawl_db")
    db_b = _SqliteMysqlAdapter(db_file, host="10.0.0.1", port=3306, db="crawl_db")
    db_other = _SqliteMysqlAdapter(
        str(tmp_path / "other_db.sqlite"), host="10.0.0.2", port=3306, db="other_db"
    )
    _create_task_table(
        db_a, "tasks_same", ["https://example.com/1", "https://example.com/2", "https://example.com/3"]
    )
    _create_task_table(db_other, "tasks_other", ["https://example.com/x"])

    src_shared = MysqlTaskSource("tasks_same", ["id", "url"], mysqldb=db_a, lease_seconds=60.0)
    src_same_endpoint = MysqlTaskSource("tasks_same", ["id", "url"], mysqldb=db_b, lease_seconds=60.0)
    src_other_db = MysqlTaskSource("tasks_other", ["id", "url"], mysqldb=db_other, lease_seconds=60.0)
    coord = MysqlBatchCoordinator("batches_same", "same_job", batch_interval_days=1.0, mysqldb=db_a)

    # shares_database detects both shared object and distinct MysqlDB pointing to same endpoint
    assert coord.shares_database(src_shared) is True
    assert coord.shares_database(src_same_endpoint) is True
    assert coord.shares_database(src_other_db) is False
    assert coord.shares_database(InMemoryTaskSource()) is False

    # Pre-warm schema checks outside transaction count measurement
    coord._ensure_table()
    src_shared.ensure_batch_epoch_ready()

    # 1. Inject failure inside task reset -> SINGLE transaction rolls back BOTH batch row & task updates!
    db_a.commit_count = 0
    db_a.rollback_count = 0
    db_a.fail_on_sql_predicate = lambda sql, _p: "UPDATE `tasks_same`" in sql
    with pytest.raises(RuntimeError, match="injected SQL failure"):
        coord.open_batch(task_source=src_shared)
    db_a.fail_on_sql_predicate = None
    assert db_a.commit_count == 0
    assert db_a.rollback_count == 1
    assert db_a.query_all("SELECT id FROM `batches_same`") == []
    assert [r[0] for r in db_a.query_all("SELECT batch_epoch FROM `tasks_same`")] == [0, 0, 0]

    # 2. Healthy same-DB open_batch commits INSERT batch + UPDATE tasks in ONE single commit!
    db_a.commit_count = 0
    b1 = coord.open_batch(task_source=src_shared)
    assert b1 is not None and b1.is_new is True and b1.batch_epoch == 1 and b1.opening_stage == "ready"
    assert db_a.commit_count == 1
    assert [r[0] for r in db_a.query_all("SELECT batch_epoch FROM `tasks_same`")] == [1, 1, 1]

    # 3. Old executor claims task 1 in Batch 1 (epoch=1) and pauses
    c1 = src_shared.claim_tasks(limit=1, batch_id=b1.batch_id, batch_epoch=1)
    assert len(c1) == 1 and c1[0].batch_epoch == 1
    stale_tid, stale_tok = c1[0].task_id, c1[0].lease_token

    # Another executor finishes remaining Batch 1 tasks, closes Batch 1, advances server time, opens Batch 2
    for rec in src_same_endpoint.claim_tasks(limit=10, batch_id=b1.batch_id, batch_epoch=1):
        assert src_same_endpoint.ack_task(rec.task_id, lease_token=rec.lease_token, batch_epoch=1) is True
    assert coord.close_batch(b1.batch_id, total_count=3, done_count=2, fail_count=0) is True

    db_a.server_now += 86401.0
    db_b.server_now = db_a.server_now
    db_a.commit_count = 0
    b2 = coord.open_batch(task_source=src_shared)
    assert b2 is not None and b2.batch_epoch == 2 and b2.opening_stage == "ready"
    assert db_a.commit_count == 1
    assert [r[0] for r in db_a.query_all("SELECT batch_epoch FROM `tasks_same`")] == [2, 2, 2]

    # 4. Paused old executor resumes with batch_epoch=1 -> 0 claims, stale renew/ack/nack/reset rejected!
    assert src_shared.claim_tasks(limit=10, batch_id=b1.batch_id, batch_epoch=1) == []
    assert src_shared.renew_task(stale_tid, lease_token=stale_tok, batch_epoch=1) is False
    assert src_shared.ack_task(stale_tid, lease_token=stale_tok, batch_epoch=1) is False
    assert src_shared.nack_task(stale_tid, lease_token=stale_tok, batch_epoch=1, permanent=True) is False
    assert src_shared.reset_for_new_batch(batch_epoch=1) == 0
    assert [r[0] for r in db_a.query_all("SELECT batch_epoch FROM `tasks_same`")] == [2, 2, 2]
    assert coord.close_batch(b1.batch_id, total_count=99, done_count=0, fail_count=99) is False

    # 5. Batch 2 executor claims all 3 tasks cleanly and ACKs with batch_epoch=2
    c2 = src_same_endpoint.claim_tasks(limit=10, batch_id=b2.batch_id, batch_epoch=2)
    assert len(c2) == 3 and all(r.batch_epoch == 2 for r in c2)
    for rec in c2:
        assert src_same_endpoint.ack_task(rec.task_id, lease_token=rec.lease_token, batch_epoch=2) is True
    assert src_same_endpoint.task_counts(batch_epoch=2)["done"] == 3


# ===========================================================================
# 3. Cross-DB explicit `opening` stage: crash -> forbid dispatch -> resume to `ready`
# ===========================================================================


def test_cross_db_opening_stage_forbids_dispatch_and_recovers(tmp_path):
    coord_db = _SqliteMysqlAdapter(
        str(tmp_path / "coord.sqlite"), host="10.0.0.10", port=3306, db="coord_db"
    )
    task_db = _SqliteMysqlAdapter(
        str(tmp_path / "tasks.sqlite"), host="10.0.0.20", port=3306, db="remote_task_db"
    )
    _create_task_table(task_db, "remote_tasks", ["https://example.com/a", "https://example.com/b"])

    coord = MysqlBatchCoordinator(
        "remote_batches", "cross_job", batch_interval_days=1.0, mysqldb=coord_db
    )
    remote_src = MysqlTaskSource("remote_tasks", ["id", "url"], mysqldb=task_db, lease_seconds=60.0)
    assert coord.shares_database(remote_src) is False

    # 1. Crash during cross-DB reset -> durable `opening_stage='opening'` row remains committed
    task_db.fail_on_sql_predicate = lambda sql, _p: "UPDATE `remote_tasks`" in sql
    with pytest.raises(RuntimeError, match="injected SQL failure"):
        coord.open_batch(task_source=remote_src)
    task_db.fail_on_sql_predicate = None

    rows = coord_db.query_all("SELECT id, batch_epoch, opening_stage, is_done FROM `remote_batches`")
    assert len(rows) == 1
    bid_opening, ep_opening, stage_opening, is_done_opening = rows[0]
    assert ep_opening == 1
    assert stage_opening == BatchOpeningStage.OPENING.value
    assert is_done_opening == 0
    # Remote tasks were NOT reset yet
    assert [r[0] for r in task_db.query_all("SELECT batch_epoch FROM `remote_tasks`")] == [0, 0]

    # 2. Passive observer MUST NOT dispatch while opening_stage == 'opening'
    assert coord.open_batch() is None

    # 3. TaskBatchRunner refuses to dispatch any non-ready BatchInfo directly
    dummy_runner = TaskBatchRunner(
        RuntimeConfig(spider_name="guard_opening", thread_count=1),
        parser_registry=ParserRegistry([BaseParser()]),
        task_source=InMemoryTaskSource(),
        batch_coordinator=InMemoryBatchCoordinator("g"),
        queue=InMemoryLeaseQueue(),
        pipelines=[],
        downloader_factory=lambda use_session: _StubDownloader(),
    )
    try:
        opening_batch = BatchInfo(
            batch_id=str(bid_opening),
            batch_date="2023-11-14",
            started_at=coord_db.server_now,
            interval_seconds=86400.0,
            batch_epoch=1,
            opening_stage=BatchOpeningStage.OPENING.value,
        )
        with pytest.raises(RuntimeError, match="opening_stage"):
            dummy_runner._run_single_cycle(opening_batch)
    finally:
        dummy_runner.context.close()

    # 4. Recovery call with task_source resumes the EXACT same batch row & epoch=1 -> transitions to `ready`
    recovered = coord.open_batch(task_source=remote_src)
    assert recovered is not None
    assert recovered.batch_id == str(bid_opening)
    assert recovered.batch_epoch == 1
    assert recovered.opening_stage == BatchOpeningStage.READY.value

    rows_after = coord_db.query_all("SELECT id, batch_epoch, opening_stage, is_done FROM `remote_batches`")
    assert len(rows_after) == 1
    assert rows_after[0] == (bid_opening, 1, BatchOpeningStage.READY.value, 0)
    assert [r[0] for r in task_db.query_all("SELECT batch_epoch FROM `remote_tasks`")] == [1, 1]

    # Passive observer now sees the ready batch
    ready_seen = coord.open_batch()
    assert ready_seen is not None and ready_seen.batch_id == str(bid_opening) and ready_seen.opening_stage == "ready"

    # 5. Also verify InMemoryBatchCoordinator staged opening -> crash -> passive None -> resume
    mem_src = InMemoryTaskSource([{"id": "m1", "url": "https://example.com/m1"}])
    mem_coord = InMemoryBatchCoordinator("mem_staged", batch_interval_days=1.0)
    orig_reset = mem_src.reset_for_new_batch
    fail_once = [True]

    def _flaky_reset(*, batch_epoch=None):
        if fail_once[0]:
            fail_once[0] = False
            raise RuntimeError("transient reset error")
        return orig_reset(batch_epoch=batch_epoch)

    mem_src.reset_for_new_batch = _flaky_reset  # type: ignore[method-assign]
    with pytest.raises(RuntimeError, match="transient reset error"):
        mem_coord.open_batch(task_source=mem_src)
    assert mem_coord.open_batch() is None  # Forbidden while opening!
    resumed_mem = mem_coord.open_batch(task_source=mem_src)
    assert resumed_mem is not None and resumed_mem.batch_epoch == 1 and resumed_mem.opening_stage == "ready"
    assert mem_src.current_batch_epoch() == 1


# ===========================================================================
# 4. Real RedisTaskSource Lua `batch_epoch` fencing & cross-DB Mysql+Redis
# ===========================================================================


def test_redis_task_source_lua_batch_epoch_fencing_and_cross_db_runner(
    local_redis_epoch, tmp_path
):
    _port, client = local_redis_epoch
    key = f"strider_epoch_tasks_{uuid.uuid4().hex[:8]}"
    rsrc = RedisTaskSource(
        key,
        redis_client=client,
        lease_seconds=30.0,
        retain_seed=True,
    )
    rsrc.add_tasks(
        [
            {"id": "rt1", "url": "https://example.com/rt/1"},
            {"id": "rt2", "url": "https://example.com/rt/2"},
        ]
    )

    # Batch 1: reset_for_new_batch(batch_epoch=1) sets Lua epoch key to 1
    assert rsrc.reset_for_new_batch(batch_epoch=1) == 2
    assert rsrc.current_batch_epoch() == 1

    # Old executor claims rt1 in epoch 1 and pauses
    c1 = rsrc.claim_tasks(limit=1, batch_id="b1", batch_epoch=1)
    assert len(c1) == 1 and c1[0].batch_epoch == 1
    stale_tid, stale_tok = c1[0].task_id, c1[0].lease_token

    # Another executor finishes Batch 1 and switches RedisTaskSource to Batch 2 (epoch=2)
    assert rsrc.reset_for_new_batch(batch_epoch=2) == 2
    assert rsrc.current_batch_epoch() == 2

    # Paused old executor resumes with batch_epoch=1:
    # - claim_tasks returns [] and DOES NOT remove items from pending ZSET!
    assert rsrc.claim_tasks(limit=10, batch_id="b1", batch_epoch=1) == []
    assert client.zcard(rsrc._zset_key) == 2
    # - renew / ack / nack with stale batch_epoch=1 all return False
    assert rsrc.renew_task(stale_tid, lease_token=stale_tok, batch_epoch=1) is False
    assert rsrc.ack_task(stale_tid, lease_token=stale_tok, batch_epoch=1) is False
    assert rsrc.nack_task(stale_tid, lease_token=stale_tok, batch_epoch=1, permanent=True) is False
    # - downgrade reset_for_new_batch(batch_epoch=1) is refused
    assert rsrc.reset_for_new_batch(batch_epoch=1) == 0
    assert rsrc.current_batch_epoch() == 2
    # - task_counts(batch_epoch=1) returns zeros so old runner exits cleanly
    stale_counts = rsrc.task_counts(batch_epoch=1)
    assert all(stale_counts[k] == 0 for k in ("total", "done", "failed", "doing", "todo"))
    assert rsrc.task_counts(batch_epoch=2)["todo"] == 2

    # Active Batch 2 executor claims & ACKs all tasks cleanly with batch_epoch=2
    c2 = rsrc.claim_tasks(limit=10, batch_id="b2", batch_epoch=2)
    assert len(c2) == 2 and all(r.batch_epoch == 2 for r in c2)
    for rec in c2:
        assert rsrc.ack_task(rec.task_id, lease_token=rec.lease_token, batch_epoch=2) is True
    assert rsrc.task_counts(batch_epoch=2)["done"] == 2

    # Cross-DB end-to-end: MysqlBatchCoordinator (SQLite) + real RedisTaskSource across 2 batches
    coord_db = _SqliteMysqlAdapter(
        str(tmp_path / "redis_coord.sqlite"), server_now=1_700_000_000.0
    )
    coord = MysqlBatchCoordinator(
        "redis_batches", "redis_job", batch_interval_days=1.0, mysqldb=coord_db
    )
    key2 = f"strider_epoch_e2e_{uuid.uuid4().hex[:8]}"
    rsrc2 = RedisTaskSource(key2, redis_client=client, lease_seconds=30.0, retain_seed=True)
    rsrc2.add_tasks([{"id": "e1", "url": "https://example.com/e/1"}])

    seen = []

    class RedisParser(BaseParser):
        def start_requests(self, task):
            yield Request(task["url"], tid=task["id"])

        def parse(self, request, response):
            seen.append((getattr(self, "_v2_batch_date", None), request.tid))

    runner = TaskBatchRunner(
        RuntimeConfig(spider_name="redis_epoch_e2e", thread_count=1),
        parser_registry=ParserRegistry([RedisParser()]),
        task_source=rsrc2,
        batch_coordinator=coord,
        queue=InMemoryLeaseQueue(),
        pipelines=[],
        downloader_factory=lambda use_session: _StubDownloader(),
        check_task_interval=0.01,
        auto_start_next_batch=False,
    )
    runner.run_blocking()
    assert len(seen) == 1
    assert rsrc2.current_batch_epoch() == 1
    assert runner.completed_batches[0].batch_epoch == 1

    # Advance server time by 1 day -> Batch 2 runs with batch_epoch=2
    coord_db.server_now += 86401.0
    runner2 = TaskBatchRunner(
        RuntimeConfig(spider_name="redis_epoch_e2e_b2", thread_count=1),
        parser_registry=ParserRegistry([RedisParser()]),
        task_source=rsrc2,
        batch_coordinator=coord,
        queue=InMemoryLeaseQueue(),
        pipelines=[],
        downloader_factory=lambda use_session: _StubDownloader(),
        check_task_interval=0.01,
        auto_start_next_batch=False,
    )
    runner2.run_blocking()
    assert len(seen) == 2
    assert rsrc2.current_batch_epoch() == 2
    assert runner2.completed_batches[0].batch_epoch == 2
