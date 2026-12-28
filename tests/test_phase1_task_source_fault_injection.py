# -*- coding: utf-8 -*-
"""
Phase 1 data-correctness, compatibility, and deterministic fault-injection tests:
- Durable TaskSource lease state machine (InMemory, MySQL SQL/schema/compat, Redis 5-state Lua)
- MysqlBatchCoordinator batch_name isolation, advisory lock scoping & MySQL server-time
- TaskDispatch Outbox & persistent Request-Tree across crash windows A/B/C/D (FI-01 .. FI-06)
- Shared schema_limits (MAX_RUN_ID=64, MAX_REQUEST_ID=128, MAX_PIPELINE_ID=255)
"""

import shutil
import socket
import subprocess
import tempfile
import time
import warnings
from unittest.mock import MagicMock

import pytest
import redis

from strider import (
    BaseParser,
    BatchSpider,
    InMemoryBatchCoordinator,
    InMemoryTaskSource,
    Item,
    MigrationError,
    Request,
    Response,
    TaskParser,
    TaskSpider,
)
from strider.core.runtime import RuntimeConfig, RuntimeContext
from strider.core.schema_limits import (
    MAX_BATCH_NAME_LENGTH,
    MAX_PIPELINE_ID_LENGTH,
    MAX_REQUEST_ID_LENGTH,
    MAX_RUN_ID_LENGTH,
)
from strider.core.serialization import ParserRegistry
from strider.core.task_dispatch import (
    InMemoryTaskDispatchStore,
    MysqlTaskDispatchStore,
    RedisTaskDispatchStore,
    TaskDispatchRecord,
    TaskDispatchStatus,
    compute_deterministic_dispatch_id,
    compute_deterministic_seed_request_id,
    compute_deterministic_task_request_id,
    make_bounded_stable_key,
)
from strider.core.task_runtime import (
    MysqlBatchCoordinator,
    MysqlTaskSource,
    RedisTaskSource,
    TaskBatchRunner,
)
from strider.pipelines import BasePipeline
from strider.pipelines.receipt import (
    InMemoryReceiptStore,
    MysqlReceiptStore,
)
from strider.queue.base import InMemoryLeaseQueue, QueueGovernanceConfig


class StubDownloader:
    manages_transport_defaults = True

    def __init__(self, delay: float = 0.0):
        self._delay = delay

    def open(self, ctx=None):
        pass

    def download(self, request):
        if self._delay > 0:
            time.sleep(self._delay)
        return Response(url=request.url, status_code=200, content=b"ok")

    def close(self, response=None):
        pass


class RecordingPipeline(BasePipeline):
    pipeline_id = "recording_pipe"

    def __init__(self):
        self.rows = []

    def save_items(self, table, items):
        for row in items:
            self.rows.append((table, dict(row)))
        return True


class SeedOrderItem(Item):
    __table_name__ = "seed_orders"

    def __init__(self, tid, tag):
        self.tid = tid
        self.tag = tag


@pytest.fixture(scope="module")
def local_redis_p1():
    redis_bin = shutil.which("redis-server")
    if not redis_bin:
        pytest.skip("redis-server not installed")
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()

    tmpdir = tempfile.mkdtemp(prefix="strider_p1_redis_")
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
        pytest.fail("Failed starting local redis-server for Phase 1 tests")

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
# 1. Shared Schema Limits (D9)
# ===========================================================================


def test_shared_schema_limits_and_runtime_startup_validation():
    assert MAX_RUN_ID_LENGTH == 64
    assert MAX_REQUEST_ID_LENGTH == 128
    assert MAX_PIPELINE_ID_LENGTH == 255
    assert MAX_BATCH_NAME_LENGTH == 128
    assert QueueGovernanceConfig().max_id_length == 128

    # run_id > 64 fails fast at RuntimeContext startup
    with pytest.raises(ValueError, match="run_id length"):
        RuntimeContext(
            RuntimeConfig(spider_name="limits_test"),
            queue=InMemoryLeaseQueue(),
            pipelines=[],
            run_id="r" * 65,
        )

    # Queue max_id_length > MysqlReceiptStore.max_request_id_length fails fast at startup
    fake_db = MagicMock()
    receipt_store = MysqlReceiptStore(mysqldb=fake_db)
    wide_queue = InMemoryLeaseQueue(governance=QueueGovernanceConfig(max_id_length=256))
    with pytest.raises(ValueError, match="exceeds receipt_store"):
        RuntimeContext(
            RuntimeConfig(spider_name="limits_mismatch"),
            queue=wide_queue,
            pipelines=[],
            receipt_store=receipt_store,
        )


# ===========================================================================
# 2. FI-01: InMemoryTaskSource durable lease fencing, renewal & expiry reaping
# ===========================================================================


def test_fi01_inmemory_task_source_lease_fencing_renew_and_reap():
    now = [1000.0]
    src = InMemoryTaskSource(
        [{"id": "t1", "url": "https://example.com/1"}],
        max_retries=1,
        lease_seconds=10.0,
        clock=lambda: now[0],
    )

    claimed = src.claim_tasks(limit=1, owner_id="worker_A")
    assert len(claimed) == 1
    tok_a = claimed[0].lease_token
    assert claimed[0].claim_owner == "worker_A"
    assert claimed[0].attempt == 1
    assert claimed[0].lease_expires_at == pytest.approx(1010.0)

    # Empty or wrong lease_token MUST be rejected by default
    assert src.ack_task("t1") is False
    assert src.ack_task("t1", lease_token="wrong") is False
    assert src.nack_task("t1", lease_token="wrong") is False
    assert src.get_state("t1") == 2

    # Renew extends lease cleanly
    now[0] = 1008.0
    assert src.renew_task("t1", lease_token=tok_a, lease_seconds=10.0) is True
    assert src.reap_expired_tasks() == (0, 0)

    # Advance past renewed expiry -> reaper reclaims to pending (attempt=1 <= max_retries=1)
    now[0] = 1019.0
    assert src.reap_expired_tasks() == (1, 0)
    assert src.get_state("t1") == 0

    # Worker B claims attempt 2; Worker A wakes up and tries stale ACK/NACK -> rejected!
    claimed_b = src.claim_tasks(limit=1, owner_id="worker_B")
    assert len(claimed_b) == 1
    tok_b = claimed_b[0].lease_token
    assert claimed_b[0].attempt == 2
    assert tok_b != tok_a
    assert src.ack_task("t1", lease_token=tok_a) is False
    assert src.nack_task("t1", lease_token=tok_a, permanent=True) is False
    assert src.renew_task("t1", lease_token=tok_a) is False
    assert src.get_state("t1") == 2

    # Attempt 2 also expires -> attempt=2 > max_retries=1 -> reaper moves to dead (-1)
    now[0] = 1030.0
    assert src.reap_expired_tasks() == (0, 1)
    assert src.get_state("t1") == -1

    # Explicit allow_unguarded=True emits DeprecationWarning
    src.reset_for_new_batch()
    src.claim_tasks(limit=1)
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        assert src.ack_task("t1", allow_unguarded=True) is True
    assert any(issubclass(w.category, DeprecationWarning) for w in caught)


# ===========================================================================
# 3. MysqlTaskSource & MysqlBatchCoordinator schema migration, compat & SQL fencing
# ===========================================================================


class FakeMysqlDB:
    """In-memory SQL recorder & simulator for MysqlTaskSource, MysqlBatchCoordinator & MysqlTaskDispatchStore."""

    def __init__(self, *, columns_by_table=None, server_now=1700000000.0):
        self.columns_by_table = {
            k: set(v) for k, v in (columns_by_table or {}).items()
        }
        self.server_now = server_now
        self.executed = []
        self.task_rows = {}
        self.batch_rows = []
        self.linked_batches = set()
        self.last_batch_id = 0
        self.locks_acquired = []

    def execute(self, sql, params=None):
        self.executed.append((sql, params))
        if sql.strip().upper().startswith("CREATE TABLE IF NOT EXISTS"):
            tbl = sql.split("`")[1]
            if tbl not in self.columns_by_table:
                cols = set()
                for line in sql.split(","):
                    stripped = line.strip()
                    if stripped.startswith("`"):
                        cols.add(stripped.split("`")[1])
                self.columns_by_table[tbl] = cols
        return 1

    def find(self, sql):
        self.executed.append((sql, None))
        counts = {}
        for row in self.task_rows.values():
            st = row["state"]
            counts[st] = counts.get(st, 0) + 1
        return list(counts.items())

    def get_connection(self):
        return MagicMock(), FakeMysqlCursor(self)

    def close_connection(self, conn, cur):
        pass


class FakeMysqlCursor:
    def __init__(self, db: FakeMysqlDB):
        self.db = db
        self._rows = []
        self._idx = 0
        self.lastrowid = 0

    def execute(self, sql, params=None):
        self.db.executed.append((sql, params))
        self._rows = []
        self._idx = 0
        upper = sql.strip().upper()

        if "FROM INFORMATION_SCHEMA.COLUMNS" in upper:
            tbl = params[0]
            self._rows = [(c,) for c in sorted(self.db.columns_by_table.get(tbl, set()))]
            return len(self._rows)

        if "FROM INFORMATION_SCHEMA.STATISTICS" in upper:
            self._rows = []
            return 0

        if upper.startswith("ALTER TABLE"):
            tbl = sql.split("`")[1]
            if "ADD COLUMN `" in sql:
                col = sql.split("ADD COLUMN `", 1)[1].split("`", 1)[0]
                self.db.columns_by_table.setdefault(tbl, set()).add(col)
            return 0

        if upper.startswith("CREATE INDEX") or upper.startswith("CREATE UNIQUE INDEX"):
            return 0

        if upper.startswith("SELECT GET_LOCK"):
            self.db.locks_acquired.append(params[0])
            self._rows = [(1,)]
            return 1

        if upper.startswith("SELECT RELEASE_LOCK"):
            self._rows = [(1,)]
            return 1

        if upper == "SELECT UNIX_TIMESTAMP(NOW(6))":
            self._rows = [(self.db.server_now,)]
            return 1

        # MysqlBatchCoordinator queries
        if "FROM `shared_batches`" in sql and upper.startswith("SELECT `ID`, `BATCH_DATE`"):
            bname = params[0] if params else None
            matches = [
                r for r in self.db.batch_rows if bname is None or r["batch_name"] == bname
            ]
            if matches:
                r = matches[-1]
                self._rows = [
                    (
                        r["id"],
                        r["batch_date"],
                        r["is_done"],
                        r["total_count"],
                        r["done_count"],
                        r["fail_count"],
                        r["create_time"],
                        r.get("batch_epoch", r["id"]),
                        r.get("opening_stage", "ready"),
                    )
                ]
            return len(self._rows)

        if upper.startswith("INSERT INTO `SHARED_BATCHES`"):
            self.db.last_batch_id += 1
            self.lastrowid = self.db.last_batch_id
            idx = 0
            bname = ""
            if "`batch_name`" in sql:
                bname = params[idx]
                idx += 1
            bdate = params[idx]
            idx += 1
            bepoch = self.lastrowid
            if "`batch_epoch`" in sql:
                bepoch = params[idx]
                idx += 1
            bstage = "ready"
            if "`opening_stage`" in sql:
                bstage = params[idx]
                idx += 1
            self.db.batch_rows.append(
                {
                    "id": self.lastrowid,
                    "batch_name": bname,
                    "batch_date": bdate,
                    "batch_epoch": bepoch,
                    "opening_stage": bstage,
                    "is_done": 0,
                    "total_count": 0,
                    "done_count": 0,
                    "fail_count": 0,
                    "create_time": self.db.server_now,
                }
            )
            return 1

        if upper.startswith("SELECT 1 FROM `STRIDER_BATCH_RUNS`"):
            if tuple(params) in self.db.linked_batches:
                self._rows = [(1,)]
            return len(self._rows)

        # 封批前的锁定读和更新使用相同的名称、代次与开批状态谓词。
        lock_batch = upper.startswith("SELECT ID FROM `SHARED_BATCHES`")
        if lock_batch or upper.startswith("UPDATE `SHARED_BATCHES`"):
            if "SET `opening_stage` = %s" in sql:
                stage = params[0]
                bid = params[1]
                bname = params[2] if len(params) > 2 else None
                affected = 0
                for r in self.db.batch_rows:
                    if r["id"] == bid and (bname is None or r["batch_name"] == bname):
                        r["opening_stage"] = stage
                        affected += 1
                return affected
            is_close = "`is_done` = 1" in sql
            idx = 0 if lock_batch else 3
            bid = params[idx]
            idx += 1
            bname = None
            if "HEX(`batch_name`) = HEX(%s)" in sql or "`batch_name` = %s" in sql:
                bname = params[idx]
                idx += 1
            expected_epoch = None
            if "COALESCE(`batch_epoch`, 0) = %s" in sql:
                expected_epoch = params[idx]
                idx += 2  # expected_batch_epoch, batch_id
            expected_stage = None
            if "`opening_stage` = %s" in sql:
                expected_stage = params[idx]
                idx += 1
            affected = 0
            for r in self.db.batch_rows:
                row_epoch = int(r.get("batch_epoch") or 0)
                epoch_ok = expected_epoch is None or (
                    row_epoch == int(expected_epoch)
                    or (row_epoch == 0 and r["id"] == int(expected_epoch))
                )
                row_stage = r.get("opening_stage")
                stage_ok = expected_stage is None or (
                    row_stage is None or row_stage == expected_stage
                )
                if (
                    r["id"] == bid
                    and (bname is None or r["batch_name"] == bname)
                    and (not r["is_done"] or "`is_done` = 0" not in sql)
                    and epoch_ok
                    and stage_ok
                ):
                    if lock_batch:
                        self._rows.append((r["id"],))
                        return 1
                    r["total_count"], r["done_count"], r["fail_count"] = params[:3]
                    if is_close:
                        r["is_done"] = 1
                    affected += 1
            return affected

        # MysqlTaskSource queries
        if "FROM `t_tasks`" in sql and upper.startswith("SELECT") and "`claim_expires_at` <=" in sql:
            cap = params[-1]
            expired = [
                (r["id"], r["claim_attempt"])
                for r in self.db.task_rows.values()
                if r["state"] == 2
                and r["claim_expires_at"] is not None
                and r["claim_expires_at"] <= self.db.server_now
            ][:cap]
            self._rows = expired
            return len(self._rows)

        if "FROM `t_tasks`" in sql and upper.startswith("SELECT") and "FOR UPDATE" in upper:
            cap = params[-1]
            pending = [r for r in self.db.task_rows.values() if r["state"] == 0][:cap]
            self._rows = [
                (r["id"], r["url"], r["claim_attempt"], self.db.server_now)
                for r in pending
            ]
            return len(self._rows)

        if upper.startswith("UPDATE `T_TASKS`"):
            if "`claim_token` = %s, `claim_owner` = %s" in sql:
                token, owner, lease_s, rid = params
                row = self.db.task_rows.get(rid)
                if row and row["state"] == 0:
                    row["state"] = 2
                    row["claim_token"] = token
                    row["claim_owner"] = owner
                    row["claim_attempt"] += 1
                    row["claimed_at"] = self.db.server_now
                    row["claim_expires_at"] = self.db.server_now + lease_s
                    return 1
                return 0
            if "SET `claim_expires_at` = UNIX_TIMESTAMP(NOW(6)) + %s" in sql:
                lease_s, rid, token = params
                row = self.db.task_rows.get(int(rid))
                if row and row["state"] == 2 and row["claim_token"] == token:
                    row["claim_expires_at"] = self.db.server_now + lease_s
                    return 1
                return 0
            if "SET `state` = 1, `claim_token` = ''" in sql:
                rid, token = params
                row = self.db.task_rows.get(int(rid))
                if row and row["state"] == 2 and row["claim_token"] == token:
                    row["state"] = 1
                    row["claim_token"] = ""
                    row["claim_expires_at"] = None
                    return 1
                return 0
            if "CASE WHEN %s = 1 OR COALESCE(`claim_attempt`, 0) >= %s" in sql:
                perm, max_att, err, rid, token = params
                row = self.db.task_rows.get(int(rid))
                if row and row["state"] == 2 and row["claim_token"] == token:
                    row["state"] = -1 if (perm == 1 or row["claim_attempt"] >= max_att) else 0
                    row["claim_token"] = ""
                    row["claim_expires_at"] = None
                    if err is not None:
                        row["last_error"] = err
                    return 1
                return 0
            if "task lease expired" in sql:
                new_state = -1 if "SET `state` = -1" in sql else 0
                affected = 0
                for rid in params:
                    row = self.db.task_rows.get(rid)
                    if row and row["state"] == 2 and row["claim_expires_at"] <= self.db.server_now:
                        row["state"] = new_state
                        row["claim_token"] = ""
                        row["claim_expires_at"] = None
                        affected += 1
                return affected
            if "SET `state` = 0, `claim_token` = ''" in sql:
                affected = 0
                for row in self.db.task_rows.values():
                    if row["state"] != 0 or row["claim_token"] or row["claim_attempt"]:
                        row["state"] = 0
                        row["claim_token"] = ""
                        row["claim_owner"] = ""
                        row["claim_attempt"] = 0
                        row["claimed_at"] = None
                        row["claim_expires_at"] = None
                        row["last_error"] = None
                        affected += 1
                return affected

        return 0

    def fetchall(self):
        rest = self._rows[self._idx :]
        self._idx = len(self._rows)
        return rest

    def fetchone(self):
        if self._idx >= len(self._rows):
            return None
        row = self._rows[self._idx]
        self._idx += 1
        return row


def test_mysql_task_source_schema_validation_auto_migrate_legacy_compat_and_lease_reap():
    # 1. Missing lease columns fails fast with MigrationError & exact ALTER TABLE SQL
    bare_db = FakeMysqlDB(columns_by_table={"t_tasks": {"id", "url", "state"}})
    src_fail = MysqlTaskSource("t_tasks", ["id", "url"], mysqldb=bare_db)
    with pytest.raises(MigrationError, match="ALTER TABLE `t_tasks`"):
        src_fail.claim_tasks(1)

    # 2. legacy_unleased_mode=True emits DeprecationWarning
    src_legacy = MysqlTaskSource(
        "t_tasks", ["id", "url"], mysqldb=bare_db, legacy_unleased_mode=True
    )
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        assert src_legacy.reap_expired_tasks() == (0, 0)
    assert any(issubclass(w.category, DeprecationWarning) for w in caught)

    # 3. auto_migrate_schema=True idempotently adds all 6 lease columns and runs full lease lifecycle
    bare_db.task_rows[1] = {
        "id": 1,
        "url": "https://example.com/m1",
        "state": 0,
        "claim_token": "",
        "claim_owner": "",
        "claim_attempt": 0,
        "claimed_at": None,
        "claim_expires_at": None,
        "last_error": None,
    }
    src = MysqlTaskSource(
        "t_tasks",
        ["id", "url"],
        mysqldb=bare_db,
        lease_seconds=10.0,
        max_attempts=2,
        auto_migrate_schema=True,
    )
    recs = src.claim_tasks(limit=1, owner_id="w_mysql_1")
    assert len(recs) == 1
    assert set(MysqlTaskSource.LEASE_COLUMNS).issubset(bare_db.columns_by_table["t_tasks"])
    tok1 = recs[0].lease_token
    assert bare_db.task_rows[1]["state"] == 2
    assert bare_db.task_rows[1]["claim_token"] == tok1
    assert bare_db.task_rows[1]["claim_attempt"] == 1

    # Wrong/empty token rejected; renew & reap work with MySQL server_now
    assert src.ack_task("1") is False
    assert src.ack_task("1", lease_token="stale") is False
    assert src.renew_task("1", lease_token=tok1, lease_seconds=20.0) is True
    assert bare_db.task_rows[1]["claim_expires_at"] == pytest.approx(bare_db.server_now + 20.0)

    # Simulate crash + server time advance past expiry -> reaped back to state=0
    bare_db.server_now += 25.0
    assert src.reap_expired_tasks(limit=10) == (1, 0)
    assert bare_db.task_rows[1]["state"] == 0
    assert bare_db.task_rows[1]["claim_token"] == ""

    # Second claim (attempt=2 == max_attempts) -> stale tok1 still rejected; expiry moves to dead (-1)
    recs2 = src.claim_tasks(limit=1, owner_id="w_mysql_2")
    assert recs2[0].attempt == 2
    assert src.ack_task("1", lease_token=tok1) is False
    bare_db.server_now += 15.0
    assert src.reap_expired_tasks(limit=10) == (0, 1)
    assert bare_db.task_rows[1]["state"] == -1

    # Batch reset clears all lease fields
    assert src.reset_for_new_batch() == 1
    assert bare_db.task_rows[1]["state"] == 0
    assert bare_db.task_rows[1]["claim_attempt"] == 0


def test_mysql_batch_coordinator_batch_name_isolation_schema_gate_and_server_time():
    # 1. Legacy batch table without batch_name column fails fast with MigrationError
    legacy_db = FakeMysqlDB(columns_by_table={"shared_batches": {"id", "batch_date", "is_done"}})
    coord_fail = MysqlBatchCoordinator("shared_batches", "product_a", mysqldb=legacy_db)
    with pytest.raises(MigrationError, match="batch_name"):
        coord_fail.open_batch()

    # 2. legacy_unscoped_batch_table=True emits DeprecationWarning
    coord_legacy = MysqlBatchCoordinator(
        "shared_batches", "product_a", mysqldb=legacy_db, legacy_unscoped_batch_table=True
    )
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        assert coord_legacy.open_batch() is not None
    assert any(issubclass(w.category, DeprecationWarning) for w in caught)

    # 3. Two coordinators sharing ONE table with different batch_name are completely isolated
    db = FakeMysqlDB(server_now=1_700_000_000.0)
    coord_a = MysqlBatchCoordinator(
        "shared_batches", "product_a", batch_interval_days=1.0, mysqldb=db
    )
    coord_b = MysqlBatchCoordinator(
        "shared_batches", "product_b", batch_interval_days=1.0, mysqldb=db
    )

    ba = coord_a.open_batch()
    bb = coord_b.open_batch()
    assert ba is not None and bb is not None
    assert ba.batch_id != bb.batch_id
    # Distinct advisory lock names, both <= 64 chars
    assert len(db.locks_acquired) == 2
    assert db.locks_acquired[0] != db.locks_acquired[1]
    assert all(len(lock_n) <= 64 for lock_n in db.locks_acquired)

    # 锁定读必须命中同名同代批次。有关联的批次不能通过无运行身份的入口关闭。
    assert not coord_a.close_batch(bb.batch_id)
    assert not coord_a.close_batch(ba.batch_id, expected_batch_epoch=ba.batch_epoch + 1)
    link = ("shared_batches", "product_a", ba.batch_id)
    db.linked_batches.add(link)
    with pytest.raises(ValueError, match="必须由同代运行关闭"):
        coord_a.close_batch(ba.batch_id, expected_batch_epoch=ba.batch_epoch)
    db.linked_batches.remove(link)

    # Closing product_a MUST NOT affect product_b!
    assert coord_a.close_batch(ba.batch_id, total_count=10, done_count=10, fail_count=0) is True
    assert not coord_a.close_batch(ba.batch_id)
    assert coord_a.open_batch() is None  # product_a within 1-day interval (using MySQL server_now!)
    bb_reopened = coord_b.open_batch()
    assert bb_reopened is not None and bb_reopened.batch_id == bb.batch_id and bb_reopened.is_new is False
    assert coord_b.close_batch(bb.batch_id, total_count=3, done_count=3, fail_count=0) is True

    # Advance MySQL server_now (NOT Python local time!) past 1 day -> both eligible for Batch 2
    db.server_now += 86401.0
    ba2 = coord_a.open_batch()
    assert ba2 is not None and ba2.is_new is True and ba2.batch_id != ba.batch_id


# ===========================================================================
# 4. RedisTaskSource 5-state Lua, cross-instance lease ACK, reap & Batch 2 reset
# ===========================================================================


def test_redis_task_source_five_state_lease_reap_and_batch_reset(local_redis_p1):
    _, client = local_redis_p1
    client.flushdb()

    # A. TaskSpider mode (retain_seed=False): durable lease, cross-instance ACK (no _id_aliases), reap
    src1 = RedisTaskSource(
        "p1:stream_tasks",
        redis_client=client,
        lease_seconds=0.35,
        max_attempts=2,
        retain_seed=False,
    )
    src2 = RedisTaskSource(
        "p1:stream_tasks",
        redis_client=client,
        lease_seconds=0.35,
        max_attempts=2,
        retain_seed=False,
    )
    src1.add_tasks(
        [
            {"id": "job_1", "url": "https://example.com/1"},
            {"id": "job_2", "url": "https://example.com/2"},
        ]
    )
    # Streaming mode refuses reset_for_new_batch()
    with pytest.raises(RuntimeError, match="retain_seed=True"):
        src1.reset_for_new_batch()

    claimed = src1.claim_tasks(limit=2, owner_id="proc_1")
    assert len(claimed) == 2
    rec1, rec2 = claimed[0], claimed[1]

    # Separate RedisTaskSource instance (simulating restart / other worker) ACKs job_1 with valid token
    assert src2.ack_task(rec1.task_id) is False
    assert src2.ack_task(rec1.task_id, lease_token="wrong") is False
    assert src2.ack_task(rec1.task_id, lease_token=rec1.lease_token) is True
    tc = src2.task_counts()
    assert tc["succeeded"] == 1 and tc["done"] == 1 and tc["doing"] == 1 and tc["total"] == 2

    # Renew job_2 once, then let it expire -> reaped back to pending -> attempt 2 expires -> dead
    assert src2.renew_task(rec2.task_id, lease_token=rec2.lease_token, lease_seconds=0.3) is True
    time.sleep(0.45)
    assert src2.reap_expired_tasks(limit=10) == (1, 0)
    # Stale token from attempt 1 is rejected after reap
    assert src2.ack_task(rec2.task_id, lease_token=rec2.lease_token) is False

    claimed2 = src2.claim_tasks(limit=1, owner_id="proc_2")
    assert len(claimed2) == 1 and claimed2[0].attempt == 2
    time.sleep(0.45)
    assert src2.reap_expired_tasks(limit=10) == (0, 1)
    tc_end = src2.task_counts()
    assert tc_end["succeeded"] == 1 and tc_end["failed"] == 1 and tc_end["done"] == 2 and tc_end["total"] == 2

    # B. BatchSpider mode (retain_seed=True): Batch 1 & Batch 2 both execute full seed set
    b_src = RedisTaskSource(
        "p1:batch_tasks",
        redis_client=client,
        lease_seconds=30.0,
        retain_seed=True,
    )
    b_src.add_tasks(
        [
            {"id": "rb1", "url": "https://example.com/rb/1"},
            {"id": "rb2", "url": "https://example.com/rb/2"},
        ]
    )
    fake_now = [1_700_000_000.0]
    coord = InMemoryBatchCoordinator("redis_batch", batch_interval_days=1.0, clock=lambda: fake_now[0])
    seen = []

    class RedisMultiBatchSpider(BatchSpider):
        __custom_setting__ = dict(ITEM_PIPELINES=[])

        def start_requests(self, task):
            yield Request(task["url"], tid=task["id"])

        def parse(self, request, response):
            seen.append((self.batch_date, request.tid))

    sp1 = RedisMultiBatchSpider(
        task_source=b_src,
        batch_coordinator=coord,
        queue_backend="memory",
        thread_count=2,
        check_task_interval=0.01,
        pipelines=[],
        downloader_factory=lambda use_session: StubDownloader(),
        clock=lambda: fake_now[0],
    )
    sp1.run()
    tc1 = b_src.task_counts()
    assert tc1["total"] == 2 and tc1["done"] == 2 and tc1["succeeded"] == 2 and tc1["todo"] == 0

    # Advance 1 day -> Batch 2 calls reset_for_new_batch() and replays rb1, rb2 cleanly!
    fake_now[0] += 86401.0
    sp2 = RedisMultiBatchSpider(
        task_source=b_src,
        batch_coordinator=coord,
        queue_backend="memory",
        thread_count=2,
        check_task_interval=0.01,
        pipelines=[],
        downloader_factory=lambda use_session: StubDownloader(),
        clock=lambda: fake_now[0],
    )
    sp2.run()
    assert len(coord.history) == 2
    assert len(seen) == 4
    tc2 = b_src.task_counts()
    assert tc2["total"] == 2 and tc2["done"] == 2 and tc2["succeeded"] == 2


# ===========================================================================
# 5. FI-02 (Window A): Crash after seed Item commit, before Request enqueue
# ===========================================================================


def test_fi02_crash_after_seed_item_before_request_enqueue_no_dup_no_loss():
    clock_now = [2000.0]
    src = InMemoryTaskSource(
        [{"id": "seed_t1", "url": "https://example.com/after_seed"}],
        max_retries=3,
        lease_seconds=1.0,
        clock=lambda: clock_now[0],
    )
    dispatch_store = InMemoryTaskDispatchStore(clock=lambda: clock_now[0])
    receipt_store = InMemoryReceiptStore()
    pipe = RecordingPipeline()
    parsed = []

    class CrashOnFirstEnqueueQueue(InMemoryLeaseQueue):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.enqueue_calls = 0

        def enqueue(self, request_id, payload_json, **kwargs):
            self.enqueue_calls += 1
            if self.enqueue_calls == 1:
                raise RuntimeError("Simulated process crash right after seed Item commit!")
            return super().enqueue(request_id, payload_json, **kwargs)

    q = CrashOnFirstEnqueueQueue()

    class SeedAndReqParser(BaseParser):
        def start_requests(self, task):
            yield SeedOrderItem(task["id"], "seed_phase")
            yield Request(task["url"], tid=task["id"])

        def parse(self, request, response):
            parsed.append(request.tid)

    runner = TaskBatchRunner(
        RuntimeConfig(spider_name="fi02_seed_crash", thread_count=1),
        parser_registry=ParserRegistry([SeedAndReqParser()]),
        task_source=src,
        dispatch_store=dispatch_store,
        queue=q,
        pipelines=[pipe],
        receipt_store=receipt_store,
        downloader_factory=lambda use_session: StubDownloader(),
        check_task_interval=0.01,
        run_id="run_fi02",
        clock=lambda: clock_now[0],
    )
    runner.run_blocking()

    # Seed Item MUST be written EXACTLY ONCE (not duplicated across retry), and Request MUST complete!
    assert pipe.rows == [("seed_orders", {"tid": "seed_t1", "tag": "seed_phase"})]
    assert parsed == ["seed_t1"]
    assert src.get_state("seed_t1") == 1


# ===========================================================================
# 6. FI-03 (Window B): start_requests(task) callable governance
# ===========================================================================


def test_fi03_start_requests_callable_rejected_by_default_and_safe_under_compat_flag():
    cb_calls = []

    class CallableSeedSpider(TaskSpider):
        __custom_setting__ = dict(ITEM_PIPELINES=[])

        def start_requests(self, task):
            yield Request(task["url"])
            yield lambda: cb_calls.append(task["id"])

        def parse(self, request, response):
            return []

    # 1. Default mode rejects non-durable callable -> task permanently failed after retries, callback NEVER runs
    src1 = InMemoryTaskSource([{"id": "cb1", "url": "https://example.com/cb1"}], max_retries=5)
    sp1 = CallableSeedSpider(
        task_source=src1,
        queue_backend="memory",
        max_dispatch_retries=1,
        check_task_interval=0.01,
        pipelines=[],
        downloader_factory=lambda use_session: StubDownloader(),
    )
    sp1.run()
    assert cb_calls == []
    assert src1.get_state("cb1") == -1

    # 2. allow_non_durable_callbacks=True: if queue enqueue fails on attempt 1, callback does NOT run twice!
    class FailFirstQueue(InMemoryLeaseQueue):
        def __init__(self):
            super().__init__()
            self.calls = 0

        def enqueue(self, request_id, payload_json, **kwargs):
            self.calls += 1
            if self.calls == 1:
                raise RuntimeError("enqueue failure before callback")
            return super().enqueue(request_id, payload_json, **kwargs)

    src2 = InMemoryTaskSource([{"id": "cb2", "url": "https://example.com/cb2"}], max_retries=3)
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        sp2 = CallableSeedSpider(
            task_source=src2,
            queue=FailFirstQueue(),
            allow_non_durable_callbacks=True,
            max_dispatch_retries=3,
            check_task_interval=0.01,
            pipelines=[],
            downloader_factory=lambda use_session: StubDownloader(),
        )
        sp2.run()
    assert cb_calls == ["cb2"]  # Executed EXACTLY once (only after PUBLISHED!)
    assert src2.get_state("cb2") == 1
    assert any(issubclass(w.category, DeprecationWarning) for w in caught)


# ===========================================================================
# 7. FI-04 (Window C): Partial Request enqueue crash -> deterministic recovery
# ===========================================================================


def test_fi04_partial_request_enqueue_crash_recovers_complete_tree_without_duplicates():
    src = InMemoryTaskSource([{"id": "part1", "url": "https://example.com/base"}], max_retries=3)
    dispatch_store = InMemoryTaskDispatchStore()
    seen_urls = []

    class CrashOnSecondEnqueueQueue(InMemoryLeaseQueue):
        def __init__(self):
            super().__init__()
            self.calls = 0

        def enqueue(self, request_id, payload_json, **kwargs):
            self.calls += 1
            if self.calls == 2:
                raise RuntimeError("Crash between request 1 and request 2!")
            return super().enqueue(request_id, payload_json, **kwargs)

    q = CrashOnSecondEnqueueQueue()

    class TwoRequestSpider(TaskSpider):
        __custom_setting__ = dict(ITEM_PIPELINES=[])

        def start_requests(self, task):
            yield Request(f"{task['url']}/r1")
            yield Request(f"{task['url']}/r2")

        def parse(self, request, response):
            seen_urls.append(request.url)

    sp = TwoRequestSpider(
        task_source=src,
        dispatch_store=dispatch_store,
        queue=q,
        run_id="run_fi04",
        check_task_interval=0.01,
        max_dispatch_retries=3,
        pipelines=[],
        downloader_factory=lambda use_session: StubDownloader(),
    )
    sp.run()

    # R1 was NOT duplicated when retry re-computed deterministic request IDs, and R2 was enqueued!
    assert sorted(seen_urls) == [
        "https://example.com/base/r1",
        "https://example.com/base/r2",
    ]
    assert src.get_state("part1") == 1


# ===========================================================================
# 8. FI-05 (Window D): Duplicate explicit request_id never falsely ACKs another task
# ===========================================================================


def test_fi05_duplicate_explicit_request_id_conflict_never_falsely_acks():
    src = InMemoryTaskSource(
        [
            {"id": "task_owner", "url": "https://example.com/dup"},
            {"id": "task_collider", "url": "https://example.com/dup"},
        ]
    )
    parsed = []

    class ExplicitDupSpider(TaskSpider):
        __custom_setting__ = dict(ITEM_PIPELINES=[])

        def start_requests(self, task):
            yield Request(task["url"], request_id="fixed_shared_req_id", tid=task["id"])

        def parse(self, request, response):
            parsed.append(request.tid)

    sp = ExplicitDupSpider(
        task_source=src,
        queue_backend="memory",
        thread_count=1,
        check_task_interval=0.01,
        pipelines=[],
        downloader_factory=lambda use_session: StubDownloader(),
    )
    sp.run()

    # Owner succeeds (state=1), colliding task is PERMANENTLY FAILED (state=-1), NEVER falsely ACKed!
    assert parsed == ["task_owner"]
    assert src.get_state("task_owner") == 1
    assert src.get_state("task_collider") == -1


# ===========================================================================
# 9. FI-06: TaskLeaseRenewer, update_task_state context fencing & MysqlTaskDispatchStore
# ===========================================================================


def test_fi06_task_lease_renewer_keeps_long_tree_alive_and_update_task_state_is_fenced():
    # A. Long-running task (> task_lease_seconds) stays alive via background TaskLeaseRenewer
    src = InMemoryTaskSource(
        [{"id": "long1", "url": "https://example.com/slow"}],
        lease_seconds=0.25,
    )
    seen = []

    class SlowTreeSpider(TaskSpider):
        __custom_setting__ = dict(ITEM_PIPELINES=[])

        def start_requests(self, task):
            yield Request(task["url"], tid=task["id"])

        def parse(self, request, response):
            seen.append(request.tid)

    sp = SlowTreeSpider(
        task_source=src,
        queue_backend="memory",
        task_lease_seconds=0.25,
        task_renew_interval_seconds=0.05,
        task_reap_interval_seconds=0.08,
        check_task_interval=0.01,
        pipelines=[],
        downloader_factory=lambda use_session: StubDownloader(delay=0.55),
    )
    sp.run()
    assert seen == ["long1"]
    assert src.get_state("long1") == 1
    assert src.get_entry("long1")["attempt"] == 1  # Never prematurely reaped!

    # B. TaskParser.update_task_state() outside task execution context fails by default,
    #    and succeeds with DeprecationWarning under allow_unguarded_task_state_update=True
    src_u = InMemoryTaskSource([{"id": "u1", "url": "https://example.com/u1"}])
    src_u.claim_tasks(limit=1)
    parser = TaskParser("t_u", "state", mysqldb=MagicMock())
    parser._v2_task_source = src_u
    with pytest.raises(PermissionError, match="active leased task execution context"):
        parser.update_task_state("u1", 1)
    assert src_u.get_state("u1") == 2

    parser._v2_allow_unguarded_task_state_update = True
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        parser.update_task_state("u1", 1)
    assert src_u.get_state("u1") == 1
    assert any(issubclass(w.category, DeprecationWarning) for w in caught)

    # C. MysqlTaskDispatchStore rejects stale claim_token when fenced with task_table
    class StaleTaskCheckCursor:
        def execute(self, sql, params=None):
            # 夹具模拟已迁移的派发表和请求树，零行查询也有列元数据。
            if "WHERE 1 = 0" in sql:
                columns = {
                    "strider_task_dispatches": ("event_events_json", "state_intent", "batch_epoch",
                                                "requeue_epoch", "seed_cursor"),
                    "strider_task_tree_nodes": ("child_identity", "child_fence", "child_reserved"),
                }
                self.description = tuple((name,) for name in columns[sql.split("`")[1]])
            return 1

        def fetchone(self):
            # Simulate task table already taken over by another token!
            return (2, "newer_token_xyz")

        def fetchall(self):
            return []

    class StaleTaskCheckDB:
        def execute(self, sql):
            return 1

        def get_connection(self):
            return MagicMock(), StaleTaskCheckCursor()

        def close_connection(self, conn, cur):
            pass

    ms_store = MysqlTaskDispatchStore(
        StaleTaskCheckDB(),
        task_table="t_tasks",
        fenced_with_task_table=True,
    )
    rec = TaskDispatchRecord(
        dispatch_id=compute_deterministic_dispatch_id("r1", "", "mysql:t_tasks:1", "old_tok"),
        run_id="r1",
        batch_id="",
        task_id="1",
        task_stable_key="mysql:t_tasks:1",
        claim_token="old_tok",
        status=TaskDispatchStatus.STAGED,
        request_events=(),
        item_events=(),
    )
    status, _ = ms_store.stage_dispatch(rec)
    assert status == "stale"

    # D. Deterministic ID helpers remain strictly bounded within schema_limits
    req_id = compute_deterministic_task_request_id(
        "run_1", "batch_1", "mysql:t_tasks:999", "MyParser", Request("https://example.com/x"), 0
    )
    seed_id = compute_deterministic_seed_request_id("run_1", "batch_1", "mysql:t_tasks:999")
    assert len(req_id) <= MAX_REQUEST_ID_LENGTH
    assert len(seed_id) <= MAX_REQUEST_ID_LENGTH
    assert req_id == compute_deterministic_task_request_id(
        "run_1", "batch_1", "mysql:t_tasks:999", "MyParser", Request("https://example.com/x"), 0
    )


# ===========================================================================
# 10. Risk-Review Regression Suite (P0-1, P1-1..P1-8, P2-1..P2-6)
# ===========================================================================


def test_review_p0_lease_takeover_migrates_descendant_children_inmemory_and_redis(
    local_redis_p1,
):
    _, client = local_redis_p1
    client.flushdb()

    def _verify_store(store, run_id: str) -> None:
        # Case A: PENDING descendant child C1 MUST migrate from D1 -> D2 on takeover
        d1 = TaskDispatchRecord(
            dispatch_id="dsp_takeover_1",
            run_id=run_id,
            batch_id="b1",
            task_id="t_child",
            task_stable_key="mem:t_child",
            claim_token="tok_1",
            status=TaskDispatchStatus.STAGED,
            request_events=(
                {
                    "request_id": "req_root_1",
                    "payload_json": "{}",
                    "priority": 0,
                    "explicit_id": False,
                },
            ),
            item_events=(),
        )
        assert store.stage_dispatch(d1)[0] == "staged"
        assert store.mark_published(d1.dispatch_id, claim_token="tok_1").action == "none"
        assert store.register_child_enqueuing(run_id, "req_root_1", "req_child_1") is True
        # Root finishes while child is still PENDING -> D1 stays PUBLISHED
        assert store.finish_node(run_id, "req_root_1", "succeeded").action == "none"

        # Worker B takes over expired lease with D2 -> D1 ABORTED, C1 migrated to D2
        d2 = TaskDispatchRecord(
            dispatch_id="dsp_takeover_2",
            run_id=run_id,
            batch_id="b1",
            task_id="t_child",
            task_stable_key="mem:t_child",
            claim_token="tok_2",
            status=TaskDispatchStatus.STAGED,
            request_events=(
                {
                    "request_id": "req_root_1",
                    "payload_json": "{}",
                    "priority": 0,
                    "explicit_id": False,
                },
            ),
            item_events=(),
        )
        st2, stored_d2 = store.stage_dispatch(d2)
        assert st2 == "staged"
        assert stored_d2.superseded_prior is True
        assert store.get_dispatch(d1.dispatch_id).status == TaskDispatchStatus.ABORTED
        assert store.get_node_owner(run_id, "req_child_1") == (
            "dsp_takeover_2",
            "t_child",
            "PENDING",
        )
        ctx_c1 = store.get_request_context(run_id, "req_child_1")
        assert (
            ctx_c1 is not None
            and ctx_c1.dispatch_id == "dsp_takeover_2"
            and ctx_c1.lease_token == "tok_2"
        )
        # Marking D2 PUBLISHED MUST NOT prematurely ACK while req_child_1 is PENDING!
        assert store.mark_published(d2.dispatch_id, claim_token="tok_2").action == "none"
        # Completing req_child_1 now converges D2 with tok_2
        dec = store.finish_node(run_id, "req_child_1", "succeeded")
        assert (
            dec.action == "ack"
            and dec.dispatch_id == "dsp_takeover_2"
            and dec.claim_token == "tok_2"
        )

        # Case B: DEAD descendant child C2 MUST migrate from D3 -> D4 and force nack_dead
        d3 = TaskDispatchRecord(
            dispatch_id="dsp_dead_1",
            run_id=run_id,
            batch_id="b1",
            task_id="t_dead",
            task_stable_key="mem:t_dead",
            claim_token="tok_3",
            status=TaskDispatchStatus.STAGED,
            request_events=(
                {
                    "request_id": "req_root_2",
                    "payload_json": "{}",
                    "priority": 0,
                    "explicit_id": False,
                },
            ),
            item_events=(),
        )
        assert store.stage_dispatch(d3)[0] == "staged"
        assert store.mark_published(d3.dispatch_id, claim_token="tok_3").action == "none"
        assert store.register_child_enqueuing(run_id, "req_root_2", "req_child_2") is True
        # Child dies while root is still PENDING
        assert (
            store.finish_node(run_id, "req_child_2", "dead", "child boom").action
            == "none"
        )

        d4 = TaskDispatchRecord(
            dispatch_id="dsp_dead_2",
            run_id=run_id,
            batch_id="b1",
            task_id="t_dead",
            task_stable_key="mem:t_dead",
            claim_token="tok_4",
            status=TaskDispatchStatus.STAGED,
            request_events=(
                {
                    "request_id": "req_root_2",
                    "payload_json": "{}",
                    "priority": 0,
                    "explicit_id": False,
                },
            ),
            item_events=(),
        )
        assert store.stage_dispatch(d4)[0] == "staged"
        assert store.get_node_owner(run_id, "req_child_2") == (
            "dsp_dead_2",
            "t_dead",
            "DEAD",
        )
        assert store.mark_published(d4.dispatch_id, claim_token="tok_4").action == "none"
        dec_dead = store.finish_node(run_id, "req_root_2", "succeeded")
        assert (
            dec_dead.action == "nack_dead"
            and dec_dead.dispatch_id == "dsp_dead_2"
            and dec_dead.claim_token == "tok_4"
            and "child boom" in (dec_dead.error or "")
        )

    _verify_store(InMemoryTaskDispatchStore(), "run_p0_mem")
    _verify_store(
        RedisTaskDispatchStore("p1:p0_takeover", redis_client=client), "run_p0_redis"
    )


def test_review_p1_redis_payload_empty_list_and_task_source_lease_fencing(
    local_redis_p1,
):
    _, client = local_redis_p1
    client.flushdb()

    # P1-7: Empty hash-tag '{}' rejected on both RedisTaskSource and RedisTaskDispatchStore
    with pytest.raises(ValueError, match="empty hash-tag"):
        RedisTaskSource("{}:bad_src", redis_client=client)
    with pytest.raises(ValueError, match="empty hash-tag"):
        RedisTaskDispatchStore("{}:bad_disp", redis_client=client)

    # P1-1: Immutable payload separation preserves empty JSON arrays [] across Lua transitions
    rstore = RedisTaskDispatchStore("p1:p1_empty_arr", redis_client=client)
    d_empty = TaskDispatchRecord(
        dispatch_id="dsp_empty_arr",
        run_id="run_arr",
        batch_id="",
        task_id="t_arr",
        task_stable_key="redis:t_arr",
        claim_token="tok_arr",
        status=TaskDispatchStatus.STAGED,
        request_events=(),
        item_events=(
            {
                "table": "orders",
                "operation": "add",
                "data": {"tags": [], "nested": {"arr": []}},
            },
        ),
    )
    assert rstore.stage_dispatch(d_empty)[0] == "staged"
    assert rstore.mark_publishing(d_empty.dispatch_id, claim_token="tok_arr") is True
    assert rstore.mark_seed_items_committed(d_empty.dispatch_id, claim_token="tok_arr") is True
    dec = rstore.mark_published(d_empty.dispatch_id, claim_token="tok_arr")
    assert dec.action == "ack"
    loaded = rstore.get_dispatch(d_empty.dispatch_id)
    assert loaded is not None
    assert loaded.status == TaskDispatchStatus.COMPLETED
    assert loaded.item_events[0]["data"]["tags"] == []
    assert isinstance(loaded.item_events[0]["data"]["tags"], list)
    assert loaded.item_events[0]["data"]["nested"]["arr"] == []
    assert isinstance(loaded.item_events[0]["data"]["nested"]["arr"], list)

    # P1-6: Co-located RedisTaskSource lease fencing inside _REDIS_DISPATCH_STAGE_LUA
    rsrc = RedisTaskSource(
        "p1:p1_fenced_src", redis_client=client, lease_seconds=0.25, max_attempts=3
    )
    fenced_store = rsrc.create_default_dispatch_store()
    rsrc.add_tasks([{"id": "f1", "url": "https://example.com/f1"}])
    c1 = rsrc.claim_tasks(limit=1, owner_id="w1")
    tok1 = c1[0].lease_token
    time.sleep(0.35)
    assert rsrc.reap_expired_tasks(limit=10) == (1, 0)
    c2 = rsrc.claim_tasks(limit=1, owner_id="w2")
    tok2 = c2[0].lease_token
    assert tok2 != tok1

    d_valid = TaskDispatchRecord(
        dispatch_id="dsp_valid_f1",
        run_id="run_fence",
        batch_id="",
        task_id=c2[0].task_id,
        task_stable_key=c2[0].stable_key,
        claim_token=tok2,
        status=TaskDispatchStatus.STAGED,
        request_events=(
            {
                "request_id": "req_f1",
                "payload_json": "{}",
                "priority": 0,
                "explicit_id": False,
            },
        ),
        item_events=(),
    )
    assert fenced_store.stage_dispatch(d_valid)[0] == "staged"

    # Stale Worker 1 attempts stage_dispatch with expired tok1 -> MUST return "stale"
    # and MUST NOT abort valid d_valid!
    d_stale = TaskDispatchRecord(
        dispatch_id="dsp_stale_f1",
        run_id="run_fence",
        batch_id="",
        task_id=c1[0].task_id,
        task_stable_key=c1[0].stable_key,
        claim_token=tok1,
        status=TaskDispatchStatus.STAGED,
        request_events=(
            {
                "request_id": "req_f1",
                "payload_json": "{}",
                "priority": 0,
                "explicit_id": False,
            },
        ),
        item_events=(),
    )
    st_stale, _ = fenced_store.stage_dispatch(d_stale)
    assert st_stale == "stale"
    assert fenced_store.get_dispatch(d_valid.dispatch_id).status == TaskDispatchStatus.STAGED

    # P1-7: ACK cleans up attempt hash entry for the succeeded task
    assert rsrc.ack_task(c2[0].task_id, lease_token=tok2) is True
    assert client.hexists(rsrc._attempt_key, c2[0].task_id) == 0


def test_review_p1_batch_open_atomic_on_new_batch_hook_and_server_time_clock():
    # P1-4: Failing on_new_batch aborts batch creation (no empty batch row committed)
    db = FakeMysqlDB(server_now=1_700_000_000.0)
    coord = MysqlBatchCoordinator(
        "shared_batches", "atomic_b", batch_interval_days=1.0, mysqldb=db
    )

    def _boom():
        raise RuntimeError("task source reset failed")

    with pytest.raises(RuntimeError, match="task source reset failed"):
        coord.open_batch(on_new_batch=_boom)
    assert db.batch_rows == []

    # When on_new_batch succeeds, it runs inside GET_LOCK BEFORE inserting the batch row
    hook_snapshots = []

    def _record_reset():
        hook_snapshots.append((len(db.locks_acquired), len(db.batch_rows)))

    b1 = coord.open_batch(on_new_batch=_record_reset)
    assert b1 is not None and b1.is_new is True
    assert hook_snapshots == [(2, 0)]
    assert len(db.batch_rows) == 1

    # Same atomicity for InMemoryBatchCoordinator
    mem_coord = InMemoryBatchCoordinator("atomic_mem", batch_interval_days=1.0)
    with pytest.raises(RuntimeError, match="task source reset failed"):
        mem_coord.open_batch(on_new_batch=_boom)
    assert mem_coord.history == []

    # P2-1: TaskBatchRunner with default clock=None passes now=None so MySQL server_now is queried
    db_srv = FakeMysqlDB(server_now=1_700_500_000.0)
    coord_srv = MysqlBatchCoordinator(
        "shared_batches", "srv_clock_b", batch_interval_days=1.0, mysqldb=db_srv
    )
    src_srv = InMemoryTaskSource([{"id": "s1", "url": "https://example.com/s1"}])

    class ServerClockParser(BaseParser):
        def start_requests(self, task):
            yield Request(task["url"])

        def parse(self, request, response):
            return []

    runner = TaskBatchRunner(
        RuntimeConfig(spider_name="p2_1_srv_clock", thread_count=1),
        parser_registry=ParserRegistry([ServerClockParser()]),
        task_source=src_srv,
        batch_coordinator=coord_srv,
        queue=InMemoryLeaseQueue(),
        pipelines=[],
        downloader_factory=lambda use_session: StubDownloader(),
        check_task_interval=0.01,
    )
    runner.run_blocking()
    assert any(
        sql.strip().upper() == "SELECT UNIX_TIMESTAMP(NOW(6))"
        for sql, _ in db_srv.executed
    )

    # P2-1: Sub-second batch interval formats microsecond batch_date cleanly
    db_fast = FakeMysqlDB(server_now=1_700_000_000.123456)
    coord_fast = MysqlBatchCoordinator(
        "shared_batches", "fast_b", batch_interval_days=1e-6, mysqldb=db_fast
    )
    bf1 = coord_fast.open_batch()
    assert bf1 is not None and "." in bf1.batch_date
    assert coord_fast.close_batch(bf1.batch_id, total_count=1, done_count=1, fail_count=0) is True
    db_fast.server_now += 0.25
    bf2 = coord_fast.open_batch()
    assert bf2 is not None and bf2.batch_date != bf1.batch_date and "." in bf2.batch_date


def test_review_p1_window_c_unsettled_tail_recovery_and_list_pending_nodes_filter():
    store = InMemoryTaskDispatchStore()
    d = TaskDispatchRecord(
        dispatch_id="dsp_tail_1",
        run_id="run_tail",
        batch_id="",
        task_id="t_tail",
        task_stable_key="mem:t_tail",
        claim_token="tok_tail",
        status=TaskDispatchStatus.STAGED,
        request_events=(
            {
                "request_id": "req_tail_1",
                "payload_json": "{}",
                "priority": 0,
                "explicit_id": False,
            },
        ),
        item_events=(),
    )
    assert store.stage_dispatch(d)[0] == "staged"
    # P1-8: list_pending_nodes MUST NOT expose STAGED or PUBLISHING nodes to orphan reconciliation
    assert store.list_pending_nodes("run_tail") == []
    assert store.mark_publishing(d.dispatch_id, claim_token="tok_tail") is True
    assert store.list_pending_nodes("run_tail") == []
    assert store.mark_published(d.dispatch_id, claim_token="tok_tail").action == "none"
    assert store.list_pending_nodes("run_tail") == [("req_tail_1", "dsp_tail_1")]

    # Window C tail compensation: transient ack_task failure leaves dispatch unsettled;
    # recover_unfinished_dispatches() retries ACK and marks source_settled=True.
    class FlakyAckTaskSource(InMemoryTaskSource):
        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.ack_attempts = 0

        def ack_task(self, task_id, *, lease_token=None, allow_unguarded=False):
            self.ack_attempts += 1
            if self.ack_attempts == 1:
                raise RuntimeError("Simulated DB disconnect during TaskSource ACK")
            return super().ack_task(
                task_id, lease_token=lease_token, allow_unguarded=allow_unguarded
            )

    src = FlakyAckTaskSource([{"id": "tail_1", "url": "https://example.com/tail"}])
    claimed = src.claim_tasks(limit=1)
    tok = claimed[0].lease_token
    d_tail = TaskDispatchRecord(
        dispatch_id="dsp_tail_real",
        run_id="run_tail_real",
        batch_id="",
        task_id="tail_1",
        task_stable_key=claimed[0].stable_key,
        claim_token=tok,
        status=TaskDispatchStatus.STAGED,
        request_events=(
            {
                "request_id": "req_tail_real",
                "root_identity": "tail-origin",
                "payload_json": "{}",
                "priority": 0,
                "explicit_id": False,
            },
        ),
        item_events=(),
    )
    dstore = InMemoryTaskDispatchStore()
    assert dstore.stage_dispatch(d_tail)[0] == "staged"
    assert dstore.mark_published(d_tail.dispatch_id, claim_token=tok).action == "none"

    class DummyTailParser(BaseParser):
        def start_requests(self, task):
            yield Request(task["url"])

        def parse(self, request, response):
            return []

    runner = TaskBatchRunner(
        RuntimeConfig(spider_name="p1_8_tail", thread_count=1),
        parser_registry=ParserRegistry([DummyTailParser()]),
        task_source=src,
        dispatch_store=dstore,
        queue=InMemoryLeaseQueue(),
        pipelines=[],
        downloader_factory=lambda use_session: StubDownloader(),
        run_id="run_tail_real",
    )

    queue = runner.context.queue
    assert queue.enqueue("req_tail_real", "{}", _root_identity="tail-origin")
    assert queue.ack("req_tail_real", queue.claim("w")[0].lease_token)
    # First finish_node raises inside ack_task -> TaskSource still state=2, dispatch stays unsettled
    with pytest.raises(RuntimeError, match="Simulated DB disconnect"):
        runner._on_request_finished("req_tail_real", "succeeded")
    assert src.get_state("tail_1") == 2
    unsettled = dstore.list_unsettled_dispatches("run_tail_real")
    assert len(unsettled) == 1 and unsettled[0].dispatch_id == "dsp_tail_real"
    assert dstore.count_active_dispatches("run_tail_real") == 1

    # Recovery settles the unsettled dispatch cleanly!
    recovered = runner.recover_unfinished_dispatches()
    assert recovered == 1
    assert src.get_state("tail_1") == 1
    assert dstore.list_unsettled_dispatches("run_tail_real") == []
    assert dstore.count_active_dispatches("run_tail_real") == 0


def test_review_p1_p2_exception_request_context_scoped_explicit_and_bounded_keys():
    # P2-5: make_bounded_stable_key always respects MAX_TASK_ID_LENGTH (128)
    long_key = make_bounded_stable_key("mysql", "t_" + "a" * 60, "id_" + "b" * 100)
    assert len(long_key) <= 128
    assert long_key == make_bounded_stable_key("mysql", "t_" + "a" * 60, "id_" + "b" * 100)

    # P1-5: dispatch_id-scoped mark_explicit_updated & bump_requeue_epoch_for_dispatch
    dstore = InMemoryTaskDispatchStore()
    d_old = TaskDispatchRecord(
        dispatch_id="dsp_old",
        run_id="r_exp",
        batch_id="",
        task_id="t1",
        task_stable_key="mem:t1",
        claim_token="tok_old",
        status=TaskDispatchStatus.STAGED,
        request_events=(
            {
                "request_id": "req_e1",
                "payload_json": "{}",
                "priority": 0,
                "explicit_id": False,
            },
        ),
        item_events=(),
    )
    assert dstore.stage_dispatch(d_old)[0] == "staged"
    assert dstore.mark_published("dsp_old", claim_token="tok_old").action == "none"

    d_new = TaskDispatchRecord(
        dispatch_id="dsp_new",
        run_id="r_exp",
        batch_id="",
        task_id="t1",
        task_stable_key="mem:t1",
        claim_token="tok_new",
        status=TaskDispatchStatus.STAGED,
        request_events=(
            {
                "request_id": "req_e1",
                "payload_json": "{}",
                "priority": 0,
                "explicit_id": False,
            },
        ),
        item_events=(),
    )
    assert dstore.stage_dispatch(d_new)[0] == "staged"
    assert dstore.mark_published("dsp_new", claim_token="tok_new").action == "none"

    # Stale worker marking explicit_updated with dsp_old MUST NOT clobber dsp_new!
    dstore.mark_explicit_updated("r_exp", "t1", dispatch_id="dsp_old")
    assert dstore.get_dispatch("dsp_new").explicit_updated is False
    # Valid worker with dsp_new DOES mark dsp_new
    dstore.mark_explicit_updated("r_exp", "t1", dispatch_id="dsp_new")
    assert dstore.get_dispatch("dsp_new").explicit_updated is True
    assert dstore.bump_requeue_epoch_for_dispatch("dsp_new") == 1
    assert dstore.get_requeue_epoch("r_exp", "", "mem:t1") == 1

    # P1-3 + P2-4: TaskParser.update_task_state works inside BOTH start_requests AND exception_request
    src_exc = InMemoryTaskSource(
        [
            {"id": "exc_1", "url": "https://example.com/fail"},
            {"id": "seed_early", "url": "https://example.com/early"},
        ],
        max_retries=1,
    )
    exc_hook_called = []

    class FailingDownloader:
        manages_transport_defaults = True

        def open(self, ctx=None):
            pass

        def download(self, request):
            raise RuntimeError("network 503")

        def close(self, response=None):
            pass

    class ContextAwareTaskSpider(TaskSpider):
        __custom_setting__ = dict(ITEM_PIPELINES=[], SPIDER_MAX_RETRY_TIMES=0)

        def start_requests(self, task):
            if task["id"] == "seed_early":
                # P2-4: update_task_state inside start_requests has active task_execution_context
                self.update_task_state(task["id"], 1)
                return
            yield Request(task["url"], tid=task["id"])

        def parse(self, request, response):
            return []

        def exception_request(self, request, response, e):
            # P1-3: update_task_state inside exception_request has active task_execution_context
            exc_hook_called.append(request.tid)
            self.update_task_state(request.tid, -1)

    sp = ContextAwareTaskSpider(
        task_source=src_exc,
        queue_backend="memory",
        thread_count=1,
        check_task_interval=0.01,
        pipelines=[],
        downloader_factory=lambda use_session: FailingDownloader(),
    )
    sp.run()
    assert exc_hook_called == ["exc_1"]
    assert src_exc.get_state("seed_early") == 1
    assert src_exc.get_state("exc_1") == -1

    # P2-6: Explicit request_id already SUCCEEDED in Queue V2 during lease takeover
    # (superseded_prior=True) converges cleanly instead of falsely raising duplicate conflict!
    q = InMemoryLeaseQueue()
    src_takeover = InMemoryTaskSource(
        [{"id": "tk_1", "url": "https://example.com/ok"}],
        lease_seconds=0.1,
    )
    dstore_tk = InMemoryTaskDispatchStore()
    c_first = src_takeover.claim_tasks(limit=1)
    class ExplicitTakeoverParser(BaseParser):
        def start_requests(self, task):
            yield Request(task["url"], request_id="explicit_shared_1")

        def parse(self, request, response):
            return []

    runner_tk = TaskBatchRunner(
        RuntimeConfig(spider_name="p2_6_takeover", thread_count=1),
        parser_registry=ParserRegistry([ExplicitTakeoverParser()]),
        task_source=src_takeover,
        dispatch_store=dstore_tk,
        queue=q,
        pipelines=[],
        downloader_factory=lambda use_session: StubDownloader(),
        check_task_interval=0.01,
        run_id="run_tk_p2_6",
    )
    # Complete the actual first publication but lose its tree notification.
    runner_tk._dispatch_task_record(c_first[0])
    leased = q.claim("w1", lease_seconds=10.0, count=1)[0]
    assert q.ack(leased.request_id, leased.lease_token)
    time.sleep(0.15)
    assert src_takeover.reap_expired_tasks() == (1, 0)
    runner_tk.run_blocking()
    assert src_takeover.get_state("tk_1") == 1
