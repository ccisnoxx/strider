"""
Second-round core review Stage 1 (P0 + C1/C2) regression & fault-injection suite:

- D1: Task-scoped filtered child request IDs isolate independent business tasks while
      preserving within-task deduplication and crash-recovery idempotency; explicit
      cross-task child request_id collisions raise TaskDispatchDuplicateConflictError
      across InMemory, MySQL (SQLite adapter), and real local Redis backends.
- T1: TaskSource lease expiration revokes old dispatch publisher authority without
      marking PENDING child request-tree nodes ABORTED, so lease reclaim migrates
      already-enqueued children identically regardless of renewer timing (Memory/MySQL/Redis).
- T2: Explicit TaskStateEvent(state=-1) suppresses auto-ACK durably at stage_dispatch
      time (seed stage) and fails closed if mark_explicit_updated fails (parse stage).
- B1: MysqlBatchCoordinator preserves persisted batch_epoch on reopen in a shared batch
      table (never overwritten by auto-increment id) and enforces epoch + opening_stage
      guards in close_batch().
- B2: batch_epoch propagates end-to-end across TaskRecord, TaskDispatchRecord,
      DispatchLeaseRef, TaskExecutionContext, TreeCompletionDecision, and TaskStateEvent;
      stale-epoch runners skip foreign-batch dispatches and never mark source_settled
      while the exact same claim_token still holds an active lease in TaskSource.
- Q1/Q2: PartitionedQueueBackend re-reads coordinator state after concurrent dead-letter
      purge and fails closed with QueueConnectionError when contention exhausts bounded
      retries instead of writing false parent child-progress.
- C1/C2: Clean TaskBatchRunner exhaustion reports execution_status='succeeded' and
      delivery_status='complete' (exit 0), user stop reports 'stopped'/'incomplete',
      and V2 Spider classes (AirSpider/Spider/TaskSpider/BatchSpider) forward `.result`
      and `.executor` to worker_entry.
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
from unittest.mock import patch

import pytest
import redis

from strider import (
    AirSpider,
    BaseParser,
    BatchSpider,
    InMemoryBatchCoordinator,
    InMemoryTaskSource,
    Request,
    Response,
    TaskSpider,
)
from strider.control.models import RunStatus
from strider.control.worker_entry import _execute_worker_detailed
from strider.core.events import (
    EventOutboxDispatcher,
    InMemoryEventOutboxStore,
    TaskStateEvent,
)
from strider.core.runtime import (
    ParserWorker,
    RetryConfig,
    RuntimeConfig,
)
from strider.core.serialization import ParserRegistry
from strider.core.task_dispatch import (
    InMemoryTaskDispatchStore,
    MysqlTaskDispatchStore,
    RedisTaskDispatchStore,
    TaskDispatchDuplicateConflictError,
    TaskDispatchRecord,
    TaskDispatchStatus,
    TreeCompletionDecision,
    TreeNodeStatus,
)
from strider.core.task_runtime import MysqlBatchCoordinator, TaskBatchRunner
from strider.queue.base import InMemoryLeaseQueue, QueueConnectionError, QueueState
from strider.queue.partitioned import PartitionedQueueBackend


class _StubDownloader:
    manages_transport_defaults = True

    def open(self, ctx=None):
        pass

    def download(self, request):
        return Response(url=request.url, status_code=200, content=b"ok")

    def close(self, response=None):
        pass


class _SqliteMysqlDispatchAdapter:
    """Minimal MySQL-to-SQLite adapter exercising real SQL for MysqlTaskDispatchStore."""

    def __init__(self):
        self._conn = sqlite3.connect(":memory:", check_same_thread=False)
        # 不同游标仍共享同一事务，借出连接期间必须独占到提交或回滚完成。
        self._transaction_lock = threading.Lock()

    @staticmethod
    def _translate(sql: str) -> str:
        s = sql.strip()
        s = re.sub(r"\bENGINE\s*=\s*\w+", "", s, flags=re.I)
        s = re.sub(r"\bDEFAULT\s+CHARSET\s*=\s*\w+", "", s, flags=re.I)
        s = re.sub(r"\bMEDIUMTEXT\b", "TEXT", s, flags=re.I)
        s = re.sub(r"\bTINYINT\b", "INTEGER", s, flags=re.I)
        s = re.sub(r"\bDOUBLE\b", "REAL", s, flags=re.I)
        s = re.sub(r"\bFOR\s+UPDATE\b", "", s, flags=re.I)
        s = re.sub(r"\bINSERT\s+IGNORE\s+INTO\b", "INSERT OR IGNORE INTO", s, flags=re.I)
        # Strip inline MySQL secondary INDEX / UNIQUE KEY definitions inside CREATE TABLE
        if s.upper().startswith("CREATE TABLE"):
            s = re.sub(r",\s*(?:UNIQUE\s+)?(?:KEY|INDEX)\s+`[^`]+`\s*\([^)]+\)", "", s, flags=re.I)
        # Translate ON DUPLICATE KEY UPDATE for tree_table root upserts
        if "ON DUPLICATE KEY UPDATE" in s.upper():
            prefix = s.split("ON DUPLICATE KEY UPDATE", 1)[0].rstrip()
            s = (
                prefix
                + " ON CONFLICT(`run_id`, `request_id`) DO UPDATE SET "
                "`dispatch_id` = excluded.`dispatch_id`, "
                "`task_id` = excluded.`task_id`, "
                "`claim_token` = excluded.`claim_token`, "
                "`status` = CASE WHEN `status` IN ('SUCCEEDED', 'DEAD') THEN `status` ELSE excluded.`status` END, "
                "`last_error` = COALESCE(`last_error`, excluded.`last_error`), "
                "`updated_at` = excluded.`updated_at`"
            )
        return s.replace("%s", "?")

    def execute(self, sql: str, params=()):
        conn, cur = self.get_connection()
        try:
            with conn:
                return cur.execute(sql, params)
        finally:
            self.close_connection(conn, cur)

    def get_connection(self):
        adapter = self

        class _Cursor(sqlite3.Cursor):
            def execute(self, sql, args=()):
                super().execute(adapter._translate(sql), args)
                return self.rowcount

        self._transaction_lock.acquire()
        try:
            return self._conn, self._conn.cursor(factory=_Cursor)
        except BaseException:
            self._transaction_lock.release()
            raise

    def close_connection(self, conn, cursor):
        try:
            cursor.close()
        finally:
            self._transaction_lock.release()

    def close(self):
        self._conn.close()


class _SqliteBatchTableDB:
    """In-memory SQLite table mapping MysqlBatchCoordinator queries."""

    def __init__(self, *, server_now: float = 100.0):
        self.server_now = server_now
        self.conn = sqlite3.connect(":memory:", check_same_thread=False)
        self.conn.create_function("UNIX_TIMESTAMP", 1, lambda ts: ts)
        self.conn.create_function("GET_LOCK", 2, lambda name, timeout: 1)
        self.conn.create_function("RELEASE_LOCK", 1, lambda name: 1)
        self.conn.create_function("NOW", 1, lambda n: float(self.server_now))
        self.conn.execute(
            """CREATE TABLE batch (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                batch_name TEXT,
                batch_date TEXT,
                batch_epoch INTEGER,
                opening_stage TEXT,
                is_done INTEGER,
                total_count INTEGER,
                done_count INTEGER,
                fail_count INTEGER,
                interval REAL,
                interval_unit TEXT,
                create_time REAL DEFAULT 100,
                finished_at REAL
            )"""
        )

    def get_connection(self):
        class _Cur(sqlite3.Cursor):
            def execute(self, sql, args=()):
                super().execute(sql.replace("%s", "?"), args)
                return self.rowcount

        return self.conn, self.conn.cursor(factory=_Cur)

    def close_connection(self, conn, cur):
        cur.close()

    def close(self):
        self.conn.close()


@pytest.fixture(scope="module")
def local_redis_stage1():
    redis_bin = shutil.which("redis-server")
    if not redis_bin:
        pytest.skip("redis-server not installed")
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    tmpdir = tempfile.mkdtemp(prefix="strider_stage1_redis_")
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
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline:
        try:
            if client.ping():
                break
        except Exception:
            time.sleep(0.05)
    else:
        proc.terminate()
        shutil.rmtree(tmpdir, ignore_errors=True)
        pytest.fail("Failed starting local redis-server for Stage 1 tests")
    try:
        yield client
    finally:
        client.close()
        proc.terminate()
        try:
            proc.wait(timeout=3)
        except subprocess.TimeoutExpired:
            proc.kill()
        shutil.rmtree(tmpdir, ignore_errors=True)


# ---------------------------------------------------------------------------
# D1: Task-scoped filtered child IDs & cross-task explicit child conflict
# ---------------------------------------------------------------------------


def test_d1_filtered_child_scoped_per_task_and_dedups_within_same_task():
    class SharedDetailParser(BaseParser):
        def start_requests(self, task):
            yield Request("https://example.invalid/parent", auto_request=False, priority=1)

        def parse(self, request, response):
            # Yield the same URL twice from the same parent: should deduplicate WITHIN
            # this task, but NOT across two different tasks t1 and t2!
            yield Request("https://example.invalid/shared", auto_request=False, priority=500)
            yield Request("https://example.invalid/shared", auto_request=False, priority=500)

    tree = InMemoryTaskDispatchStore()
    q = InMemoryLeaseQueue()
    src = InMemoryTaskSource([{"id": "t1"}, {"id": "t2"}])
    runner = TaskBatchRunner(
        RuntimeConfig(spider_name="d1_scope", enable_request_filter=True),
        run_id="run_d1",
        queue=q,
        pipelines=[],
        parser_registry=ParserRegistry([SharedDetailParser()]),
        task_source=src,
        dispatch_store=tree,
    )
    worker = ParserWorker("w", runner.context, threading.Event())
    try:
        for task in src.claim_tasks(limit=2, owner_id="o", lease_seconds=60):
            runner._dispatch_task_record(task)
        parents = q.claim("w", count=2)
        assert len(parents) == 2
        for p in parents:
            worker.process_lease(p)

        # Neither task may prematurely succeed while its child is still queued!
        assert [src.get_state("t1"), src.get_state("t2")] == [2, 2]
        children = q.claim("w", count=4)
        # Each of the 2 tasks deduplicated its 2 identical child yields -> 1 child per task (total 2)
        assert len(children) == 2
        assert children[0].request_id != children[1].request_id

        for ch in children:
            q.nack(ch.request_id, ch.lease_token, force_dead=True, error="detail failed")
            runner.context.notify_task_finished(ch.request_id, "dead", "detail failed")

        assert [src.get_state("t1"), src.get_state("t2")] == [-1, -1]
    finally:
        worker._close_owned_resources()
        runner._close_seed_parsers()
        runner.context.close()


def test_d1_cross_task_explicit_child_id_raises_conflict_across_all_backends(
    local_redis_stage1,
):
    local_redis_stage1.flushdb()
    sql_db = _SqliteMysqlDispatchAdapter()
    stores = [
        ("memory", InMemoryTaskDispatchStore()),
        ("mysql", MysqlTaskDispatchStore(sql_db)),
        ("redis", RedisTaskDispatchStore("d1_conflict_ns", redis_client=local_redis_stage1)),
    ]
    try:
        for name, store in stores:
            run_id = f"run_d1_conflict_{name}"
            d1 = TaskDispatchRecord(
                dispatch_id=f"dsp_{name}_1",
                run_id=run_id,
                batch_id="b1",
                batch_epoch=1,
                task_id="t1",
                task_stable_key="key:t1",
                claim_token="tok_1",
                status=TaskDispatchStatus.STAGED,
                request_events=({"request_id": "p1", "payload_json": "{}"},),
            )
            d2 = TaskDispatchRecord(
                dispatch_id=f"dsp_{name}_2",
                run_id=run_id,
                batch_id="b1",
                batch_epoch=1,
                task_id="t2",
                task_stable_key="key:t2",
                claim_token="tok_2",
                status=TaskDispatchStatus.STAGED,
                request_events=({"request_id": "p2", "payload_json": "{}"},),
            )
            assert store.stage_dispatch(d1)[0] == "staged"
            assert store.stage_dispatch(d2)[0] == "staged"
            assert store.mark_published(d1.dispatch_id, claim_token="tok_1").action == "none"
            assert store.mark_published(d2.dispatch_id, claim_token="tok_2").action == "none"

            assert store.register_child_enqueuing(run_id, "p1", "explicit_shared_child") is True
            # Same-task duplicate registration is idempotent (returns False, does not raise)
            assert store.register_child_enqueuing(run_id, "p1", "explicit_shared_child") is False
            # Cross-task registration MUST raise TaskDispatchDuplicateConflictError
            with pytest.raises(TaskDispatchDuplicateConflictError):
                store.register_child_enqueuing(run_id, "p2", "explicit_shared_child")
            with pytest.raises(TaskDispatchDuplicateConflictError):
                store.register_child_enqueued(run_id, "p2", "explicit_shared_child")
    finally:
        sql_db.close()


# ---------------------------------------------------------------------------
# T1: Lease loss preserves PENDING children across abort -> reclaim
# ---------------------------------------------------------------------------


def test_t1_lease_loss_renewer_preserves_enqueued_children_on_reclaim():
    class TreeParser(BaseParser):
        def start_requests(self, task):
            yield Request("https://example.invalid/parent", request_id="parent", auto_request=False)

        def parse(self, request, response):
            yield Request("https://example.invalid/child", request_id="child", auto_request=False)

    def _run_case(trigger_renewer: bool):
        now = [100.0]
        src = InMemoryTaskSource([{"id": "t"}], clock=lambda: now[0])
        q = InMemoryLeaseQueue()
        tree = InMemoryTaskDispatchStore()
        runner = TaskBatchRunner(
            RuntimeConfig(spider_name="t1_probe", retry=RetryConfig(retry_delay_seconds=0)),
            run_id="r_t1",
            queue=q,
            pipelines=[],
            parser_registry=ParserRegistry([TreeParser()]),
            task_source=src,
            dispatch_store=tree,
        )
        worker = ParserWorker("w", runner.context, threading.Event())
        try:
            runner._dispatch_task_record(src.claim_tasks(lease_seconds=5)[0])
            parent = q.claim("w")[0]
            worker.process_lease(parent)
            assert q.stats().ready == 1
            assert tree.get_node_owner("r_t1", "child")[2] == TreeNodeStatus.PENDING.value

            now[0] += 10.0
            assert src.reap_expired_tasks() == (1, 0)
            if trigger_renewer:
                with patch.object(runner._bg_stop_event, "wait", side_effect=[False, True]):
                    runner._task_lease_renewer_loop()

            runner._dispatch_task_record(src.claim_tasks(lease_seconds=5)[0])
            before = src.get_state("t")
            child_status = tree.get_node_owner("r_t1", "child")[2]
            child = q.claim("w")[0]
            assert child.request_id == "child"
            q.nack("child", child.lease_token, force_dead=True, error="child failed")
            runner.context.notify_task_finished("child", "dead", "child failed")
            return child_status, before, src.get_state("t")
        finally:
            worker._close_owned_resources()
            runner._close_seed_parsers()
            runner.context.close()

    control = _run_case(False)
    fault = _run_case(True)
    assert control == ("PENDING", 2, -1)
    assert fault == control


def test_t1_abort_dispatch_preserves_pending_nodes_across_all_backends(local_redis_stage1):
    local_redis_stage1.flushdb()
    sql_db = _SqliteMysqlDispatchAdapter()
    stores = [
        ("memory", InMemoryTaskDispatchStore()),
        ("mysql", MysqlTaskDispatchStore(sql_db)),
        ("redis", RedisTaskDispatchStore("t1_ns", redis_client=local_redis_stage1)),
    ]
    try:
        for name, store in stores:
            run_id = f"run_t1_{name}"
            d1 = TaskDispatchRecord(
                dispatch_id=f"dsp_{name}_1",
                run_id=run_id,
                batch_id="b1",
                batch_epoch=1,
                task_id="t1",
                task_stable_key="key:t1",
                claim_token="tok_1",
                status=TaskDispatchStatus.STAGED,
                request_events=({"request_id": "parent", "payload_json": "{}"},),
            )
            assert store.stage_dispatch(d1)[0] == "staged"
            assert store.mark_published(d1.dispatch_id, claim_token="tok_1").action == "none"
            assert store.register_child_enqueuing(run_id, "parent", "child") is True
            assert store.finish_node(run_id, "parent", "succeeded").action == "none"

            # Abort old dispatch on lease loss -> dispatch ABORTED, child remains PENDING
            assert store.abort_dispatch(d1.dispatch_id, claim_token="tok_1", reason="lease lost") is True
            assert store.get_dispatch(d1.dispatch_id).status == TaskDispatchStatus.ABORTED
            assert store.get_node_owner(run_id, "child")[2] == "PENDING"

            # Reclaim stages d2 -> migrates BOTH parent (SUCCEEDED) and child (PENDING)
            d2 = TaskDispatchRecord(
                dispatch_id=f"dsp_{name}_2",
                run_id=run_id,
                batch_id="b1",
                batch_epoch=1,
                task_id="t1",
                task_stable_key="key:t1",
                claim_token="tok_2",
                status=TaskDispatchStatus.STAGED,
                request_events=({"request_id": "parent", "payload_json": "{}"},),
            )
            assert store.stage_dispatch(d2)[0] == "staged"
            assert store.get_node_owner(run_id, "child") == (d2.dispatch_id, "t1", "PENDING")
            assert store.mark_published(d2.dispatch_id, claim_token="tok_2").action == "none"

            dec = store.finish_node(run_id, "child", "dead", "boom")
            assert dec.action == "nack_dead"
            assert dec.dispatch_id == d2.dispatch_id
            assert dec.claim_token == "tok_2"
            assert dec.batch_epoch == 1
    finally:
        sql_db.close()


# ---------------------------------------------------------------------------
# T2: Explicit TaskStateEvent prevents auto-ACK at seed & parse stages
# ---------------------------------------------------------------------------


def test_t2_seed_task_state_event_persists_explicit_intent_despite_marker_fault():
    class RejectAtSeed(BaseParser):
        def start_requests(self, task):
            yield TaskStateEvent("t", state=-1, reason="reject", event_id="ev_seed")

        def parse(self, request, response):
            return []

    src = InMemoryTaskSource([{"id": "t"}])
    tree = InMemoryTaskDispatchStore()
    box = InMemoryEventOutboxStore()
    runner = TaskBatchRunner(
        RuntimeConfig(spider_name="t2_seed"),
        run_id="r_t2_seed",
        parser_registry=ParserRegistry([RejectAtSeed()]),
        task_source=src,
        dispatch_store=tree,
        queue=InMemoryLeaseQueue(),
        pipelines=[],
        event_outbox=box,
    )
    try:
        task = src.claim_tasks()[0]
        with patch.object(
            tree,
            "mark_explicit_updated",
            side_effect=ConnectionError("temporary write error"),
        ):
            runner._dispatch_task_record(task)
        assert src.get_state("t") == 2
        dispatcher = EventOutboxDispatcher(
            box, runner.context.event_handlers, retry_backoff_seconds=0
        )
        dispatcher.drain_once()
        assert src.get_state("t") == -1
        assert box.get_event("ev_seed").status.value == "succeeded"
        assert box.get_event("ev_seed").attempts == 1
    finally:
        runner._close_seed_parsers()
        runner.context.close()


def test_t2_parse_task_state_event_fails_closed_when_explicit_marker_fails():
    class RejectAtParse(BaseParser):
        def start_requests(self, task):
            yield Request("https://example.invalid/p", request_id="p_req", auto_request=False)

        def parse(self, request, response):
            yield TaskStateEvent("t", state=-1, reason="parse_reject", event_id="ev_parse")

    src = InMemoryTaskSource([{"id": "t"}])
    tree = InMemoryTaskDispatchStore()
    box = InMemoryEventOutboxStore()
    q = InMemoryLeaseQueue()
    runner = TaskBatchRunner(
        RuntimeConfig(
            spider_name="t2_parse",
            retry=RetryConfig(max_retries=2, retry_delay_seconds=0),
        ),
        run_id="r_t2_parse",
        parser_registry=ParserRegistry([RejectAtParse()]),
        task_source=src,
        dispatch_store=tree,
        queue=q,
        pipelines=[],
        event_outbox=box,
    )
    worker = ParserWorker("w", runner.context, threading.Event())
    try:
        runner._dispatch_task_record(src.claim_tasks()[0])
        lease1 = q.claim("w")[0]
        # Inject transient failure in mark_explicit_updated -> must fail closed and NOT auto-ACK!
        with patch.object(
            tree,
            "mark_explicit_updated",
            side_effect=ConnectionError("transient dispatch store outage"),
        ):
            worker.process_lease(lease1)
        assert src.get_state("t") == 2
        assert q.stats().ready == 1

        # Transient error recovers -> retry succeeds, explicit_updated suppresses auto-ACK
        lease2 = q.claim("w")[0]
        worker.process_lease(lease2)
        assert src.get_state("t") == 2
        assert box.get_event("ev_parse") is not None

        dispatcher = EventOutboxDispatcher(
            box, runner.context.event_handlers, retry_backoff_seconds=0
        )
        dispatcher.drain_once()
        assert src.get_state("t") == -1
        assert box.get_event("ev_parse").status.value == "succeeded"
    finally:
        worker._close_owned_resources()
        runner._close_seed_parsers()
        runner.context.close()


# ---------------------------------------------------------------------------
# B1: Shared MySQL batch table recovery & close_batch epoch/stage fencing
# ---------------------------------------------------------------------------


def test_b1_shared_mysql_batch_table_recovery_and_close_batch_fencing():
    db = _SqliteBatchTableDB(server_now=100.0)
    try:
        def _coord(name: str) -> MysqlBatchCoordinator:
            c = MysqlBatchCoordinator("batch", name, mysqldb=db)
            c._table_ensured = True
            return c

        a = _coord("A").open_batch(now=100, task_source=InMemoryTaskSource())
        assert a is not None and a.batch_id == "1" and a.batch_epoch == 1

        src_b = InMemoryTaskSource([{"id": "tb1"}])
        b1 = _coord("B").open_batch(now=100, task_source=src_b)
        assert b1 is not None and b1.batch_id == "2" and b1.batch_epoch == 1

        # Restarted coordinator for B must recover epoch 1 (NOT auto-increment id 2!)
        restarted_b = _coord("B")
        resumed = restarted_b.open_batch(now=101, task_source=src_b)
        assert resumed is not None
        assert resumed.batch_id == "2"
        assert resumed.batch_epoch == 1

        # close_batch MUST reject mismatched expected_batch_epoch
        assert (
            restarted_b.close_batch(
                resumed.batch_id,
                total_count=0,
                done_count=0,
                fail_count=0,
                expected_batch_epoch=2,
            )
            is False
        )
        # close_batch MUST reject batches still in `opening` stage
        db.conn.execute(
            "UPDATE batch SET opening_stage = 'opening' WHERE id = 2"
        )
        db.conn.commit()
        assert (
            restarted_b.close_batch(
                resumed.batch_id,
                total_count=1,
                done_count=1,
                fail_count=0,
                expected_batch_epoch=1,
            )
            is False
        )
        db.conn.execute("UPDATE batch SET opening_stage = 'ready' WHERE id = 2")
        db.conn.commit()

        # Matching epoch + ready stage succeeds
        assert (
            restarted_b.close_batch(
                resumed.batch_id,
                total_count=1,
                done_count=1,
                fail_count=0,
                expected_batch_epoch=1,
            )
            is True
        )
    finally:
        db.close()


def test_b1_inmemory_batch_coordinator_close_batch_epoch_guard():
    coord = InMemoryBatchCoordinator("mem_b", batch_interval_seconds=1)
    b1 = coord.open_batch(now=100.0)
    assert b1 is not None and b1.batch_epoch == 1
    assert coord.close_batch(b1.batch_id, expected_batch_epoch=2) is False
    assert coord.close_batch(b1.batch_id, expected_batch_epoch=1) is True


# ---------------------------------------------------------------------------
# B2: Full batch_epoch propagation & verified source settlement
# ---------------------------------------------------------------------------


def test_b2_stale_runner_cannot_abort_or_falsely_settle_newer_batch():
    class SimpleParser(BaseParser):
        def start_requests(self, task):
            yield Request("https://example.invalid/p", request_id="p_b2", auto_request=False)

        def parse(self, request, response):
            return []

    coord = InMemoryBatchCoordinator("b2_test", batch_interval_seconds=1)
    src = InMemoryTaskSource()
    q = InMemoryLeaseQueue()
    tree = InMemoryTaskDispatchStore()

    def _mk_runner():
        return TaskBatchRunner(
            RuntimeConfig(spider_name="b2_probe"),
            run_id="r_b2",
            queue=q,
            pipelines=[],
            parser_registry=ParserRegistry([SimpleParser()]),
            task_source=src,
            dispatch_store=tree,
            batch_coordinator=coord,
        )

    old_runner = _mk_runner()
    new_runner = _mk_runner()
    try:
        b1 = coord.open_batch(now=100, task_source=src)
        with patch.object(old_runner, "_workers_all_idle", return_value=True):
            old_runner._run_single_cycle(b1, batch_reset_done=True)
        assert old_runner._active_batch_epoch == 1

        src.add_task({"id": "t"})
        b2 = coord.open_batch(now=102, task_source=src)
        assert b2 is not None and b2.batch_epoch == 2

        new_runner._active_batch_id = b2.batch_id
        new_runner._active_batch_epoch = b2.batch_epoch
        rec = src.claim_tasks(batch_epoch=b2.batch_epoch, batch_id=b2.batch_id)[0]
        new_runner._dispatch_task_record(rec, batch_id=b2.batch_id)
        disp = tree.list_active_dispatches("r_b2")[0]
        assert disp.batch_epoch == 2

        # 1. Old runner renewer loop skips epoch-2 dispatch completely
        with patch.object(old_runner._bg_stop_event, "wait", side_effect=[False, True]):
            old_runner._task_lease_renewer_loop()
        after_renew = tree.get_dispatch(disp.dispatch_id)
        assert after_renew.status == TaskDispatchStatus.PUBLISHED
        assert after_renew.source_settled is False
        assert src.get_state("t") == 2
        assert src.renew_task(rec.task_id, lease_token=rec.lease_token, batch_epoch=2) is True

        # 2. Completion decision carries batch_epoch=2 so even old_runner settles epoch 2 cleanly
        lease = q.claim("worker")[0]
        q.ack(lease.request_id, lease.lease_token)
        old_runner.context.notify_task_finished(lease.request_id, "succeeded")
        after_finish = tree.get_dispatch(disp.dispatch_id)
        assert after_finish.status == TaskDispatchStatus.COMPLETED
        assert after_finish.source_settled is True
        assert src.get_state("t") == 1
        assert src.renew_task(rec.task_id, lease_token=rec.lease_token, batch_epoch=2) is False

        # 3. Direct settlement guard: mismatched epoch rejection leaves source_settled=False
        src.add_task({"id": "t_guard"})
        rec_g = src.claim_tasks(batch_epoch=2, batch_id=b2.batch_id)[0]
        bad_disp = TaskDispatchRecord(
            dispatch_id="dsp_guard",
            run_id="r_b2",
            batch_id=b2.batch_id,
            batch_epoch=2,
            task_id=rec_g.task_id,
            task_stable_key="key:t_guard",
            claim_token=rec_g.lease_token,
            status=TaskDispatchStatus.STAGED,
            request_events=(),
        )
        assert tree.stage_dispatch(bad_disp)[0] == "staged"
        tree.mark_published(bad_disp.dispatch_id, claim_token=bad_disp.claim_token)
        old_runner._apply_completion_decision(
            TreeCompletionDecision(
                action="ack",
                dispatch_id=bad_disp.dispatch_id,
                task_id=rec_g.task_id,
                claim_token=rec_g.lease_token,
                batch_epoch=1,  # intentionally wrong epoch
            )
        )
        assert src.get_state("t_guard") == 2
        assert tree.get_dispatch(bad_disp.dispatch_id).source_settled is False
    finally:
        for r in (new_runner, old_runner):
            r._close_seed_parsers()
            r.context.close()


# ---------------------------------------------------------------------------
# Q1 & Q2: PartitionedQueueBackend confirmed-duplicate & fail-closed admission
# ---------------------------------------------------------------------------


def test_q1_concurrent_dead_letter_purge_readmits_child_cleanly():
    q = PartitionedQueueBackend.in_memory(num_partitions=1, child_affinity="parent_shard")
    assert q.enqueue("child", "{}")
    dead = q.claim("w")[0]
    assert q.nack("child", dead.lease_token, force_dead=True) == 2
    assert q.enqueue("parent", "{}")
    parent = q.claim("w")[0]

    orig_admit = q.coordinator.admit_and_register

    def _pause_and_purge(*args, **kwargs):
        res = orig_admit(*args, **kwargs)
        if res.status == "route_inactive":
            assert q.delete_dead_letter("child")
        return res

    with patch.object(q.coordinator, "admit_and_register", side_effect=_pause_and_purge):
        status = q.enqueue_child_with_progress(
            "parent", "child", "{}", lease_token=parent.lease_token
        )
    assert status == 1
    assert q.has_child_progress("parent", "child") is True
    assert q.get_request_state("child") == QueueState.READY
    assert q.stats().ready == 1


def test_q2_reservation_takeover_contention_fails_closed_without_false_progress():
    now = [10.0]
    q = PartitionedQueueBackend.in_memory(
        num_partitions=1, child_affinity="parent_shard", clock=lambda: now[0]
    )
    assert q.enqueue("parent", "{}")
    parent = q.claim("w", lease_seconds=120)[0]
    coord = q.coordinator
    coord.admit_and_register(
        "child",
        0,
        "normal",
        max_queue_size=None,
        strict_global=True,
        completed_ttl=86400,
    )
    orig_takeover = coord.takeover_reservation

    def _competing_takeover(*args, **kwargs):
        assert orig_takeover(*args, **kwargs) > 0
        return orig_takeover(*args, **kwargs)

    with patch.object(coord, "takeover_reservation", side_effect=_competing_takeover):
        with pytest.raises(QueueConnectionError):
            q.enqueue_child_with_progress(
                "parent", "child", "{}", lease_token=parent.lease_token
            )

    # Parent MUST NOT have recorded child progress while child is absent from queue
    assert q.has_child_progress("parent", "child") is False
    assert q.get_request_state("child") is None

    # After orphan reservation is reconciled, retry succeeds and enqueues child
    now[0] += 61.0
    q.reconcile_coordinator_state()
    retry_status = q.enqueue_child_with_progress(
        "parent", "child", "{}", lease_token=parent.lease_token
    )
    assert retry_status == 1
    assert q.has_child_progress("parent", "child") is True
    assert q.get_request_state("child") == QueueState.READY
    assert q.stats().ready == 1


# ---------------------------------------------------------------------------
# C1 & C2: Control plane RunResult accuracy across TaskBatchRunner & V2 Spiders
# ---------------------------------------------------------------------------


class CleanTargetParser(BaseParser):
    def start_requests(self, task=None):
        yield Request("https://example.invalid/only", request_id="only", auto_request=False)

    def parse(self, request, response):
        return None


_LAST_C1_SRC = None


def c1_clean_task_target(run_id, parameters, stop_event):
    global _LAST_C1_SRC
    _LAST_C1_SRC = InMemoryTaskSource([{"id": "1"}])
    return TaskBatchRunner(
        RuntimeConfig(spider_name="c1_clean", thread_count=1),
        task_source=_LAST_C1_SRC,
        queue=InMemoryLeaseQueue(),
        pipelines=[],
        run_id=run_id,
        parser_registry=ParserRegistry([CleanTargetParser()]),
    )


def c1_dead_task_target(run_id, parameters, stop_event):
    q = InMemoryLeaseQueue()
    q.enqueue("bad_req", "{}")
    return TaskBatchRunner(
        RuntimeConfig(spider_name="c1_dead", thread_count=1),
        task_source=InMemoryTaskSource([]),
        queue=q,
        pipelines=[],
        run_id=run_id,
        parser_registry=ParserRegistry([CleanTargetParser()]),
    )


_LAST_C2_SPIDER = None


def c2_air_dead_target(run_id, parameters, stop_event):
    global _LAST_C2_SPIDER

    class AirProbeSpider(AirSpider):
        def start_requests(self):
            return []

        def parse(self, request, response):
            return []

    q = InMemoryLeaseQueue()
    q.enqueue("bad_air", "{}")
    _LAST_C2_SPIDER = AirProbeSpider(queue=q, pipelines=[], thread_count=1, run_id=run_id)
    return _LAST_C2_SPIDER


def c2_air_clean_target(run_id, parameters, stop_event):
    class AirCleanSpider(AirSpider):
        def start_requests(self):
            yield Request("https://example.invalid/ok", auto_request=False)

        def parse(self, request, response):
            return []

    return AirCleanSpider(
        queue=InMemoryLeaseQueue(), pipelines=[], thread_count=1, run_id=run_id
    )


def test_c1_clean_task_batch_runner_succeeds_and_dead_or_stopped_fail():
    rc, status, err, rr = _execute_worker_detailed(
        f"{__name__}:c1_clean_task_target", "run_c1_ok", {}
    )
    assert _LAST_C1_SRC is not None and _LAST_C1_SRC.get_state("1") == 1
    assert rc == 0
    assert status == RunStatus.SUCCEEDED
    assert err is None
    assert rr is not None
    assert rr["execution_status"] == "succeeded"
    assert rr["delivery_status"] == "complete"
    assert rr["succeeded"] == 1
    assert rr["dead"] == 0

    rc_d, status_d, err_d, rr_d = _execute_worker_detailed(
        f"{__name__}:c1_dead_task_target", "run_c1_dead", {}
    )
    assert rc_d == 1
    assert status_d == RunStatus.FAILED
    assert rr_d is not None and rr_d["dead"] == 1

    # Explicit stop() must still produce execution_status='stopped' / delivery_status='incomplete'
    started = threading.Event()

    class SlowStopParser(BaseParser):
        def start_requests(self, task):
            started.set()
            yield Request("https://example.invalid/slow", auto_request=False)

        def parse(self, request, response):
            return []

    runner = TaskBatchRunner(
        RuntimeConfig(spider_name="c1_stop", thread_count=1, keep_alive=True),
        task_source=InMemoryTaskSource([{"id": "s1"}]),
        queue=InMemoryLeaseQueue(),
        pipelines=[],
        parser_registry=ParserRegistry([SlowStopParser()]),
        check_task_interval=0.05,
    )
    t = threading.Thread(target=runner.run_blocking)
    t.start()
    assert started.wait(timeout=3.0)
    runner.stop(graceful=True)
    t.join(timeout=5.0)
    assert not t.is_alive()
    assert runner.result is not None
    assert runner.result.execution_status == "stopped"
    assert runner.result.delivery_status == "incomplete"


def test_c2_v2_spiders_forward_run_result_to_worker_entry():
    rc_bad, st_bad, err_bad, rr_bad = _execute_worker_detailed(
        f"{__name__}:c2_air_dead_target", "run_c2_bad", {}
    )
    assert _LAST_C2_SPIDER is not None
    assert _LAST_C2_SPIDER.result is _LAST_C2_SPIDER._runtime_adapter.result
    assert _LAST_C2_SPIDER.executor is _LAST_C2_SPIDER._runtime_adapter.executor
    assert rc_bad == 1
    assert st_bad == RunStatus.FAILED
    assert err_bad is not None
    assert rr_bad is not None
    assert rr_bad["delivery_status"] == "failed"
    assert rr_bad["dead"] == 1

    rc_ok, st_ok, err_ok, rr_ok = _execute_worker_detailed(
        f"{__name__}:c2_air_clean_target", "run_c2_ok", {}
    )
    assert rc_ok == 0
    assert st_ok == RunStatus.SUCCEEDED
    assert err_ok is None
    assert rr_ok is not None
    assert rr_ok["delivery_status"] == "complete"
    assert rr_ok["succeeded"] == 1

    # TaskSpider & BatchSpider also expose `.result` and `.executor`
    class V2TaskProbe(TaskSpider):
        def start_requests(self, task):
            yield Request("https://example.invalid/t", auto_request=False)

        def parse(self, request, response):
            return []

    ts_spider = V2TaskProbe(
        use_runtime_v2=True,
        task_source=InMemoryTaskSource([{"id": "1"}]),
        queue=InMemoryLeaseQueue(),
        pipelines=[],
        thread_count=1,
    )
    ts_spider.run()
    assert ts_spider.result is not None
    assert ts_spider.result.execution_status == "succeeded"
    assert ts_spider.result.delivery_status == "complete"
    assert ts_spider.executor is not None

    class V2BatchProbe(BatchSpider):
        def start_requests(self, task):
            yield Request("https://example.invalid/b", auto_request=False)

        def parse(self, request, response):
            return []

    bs_spider = V2BatchProbe(
        use_runtime_v2=True,
        task_source=InMemoryTaskSource([{"id": "1"}]),
        batch_coordinator=InMemoryBatchCoordinator("c2_batch", batch_interval_seconds=60),
        queue=InMemoryLeaseQueue(),
        pipelines=[],
        thread_count=1,
        max_batches=1,
    )
    bs_spider.run()
    assert bs_spider.result is not None
    assert bs_spider.result.execution_status == "succeeded"
    assert bs_spider.result.delivery_status == "complete"
    assert bs_spider.executor is not None
