# -*- coding: utf-8 -*-
"""
Phase 4 Core Review Regression Tests (Performance, Retention & Architecture Refactor).

Covers:
1. Partitioned child fanout O(1) progress checks (eliminates O(n^2) SMEMBERS reads; Probe 15).
2. Native DB/Redis dispatch counting & payload-free lease renewal queries.
3. Streaming seed producer with queue backpressure (`max_queue_size=100`, 2,000+ seeds)
   and fast early cancellation on 10,000 seeds.
4. Modular `ParserWorker.process_lease()` collaborators (`lease_processor.py`).
5. Public `RuntimeLifecycle` / `RuntimeStats` / `QueueCapabilities` interfaces.
6. Redis retention & cleanup: timestamped `RedisItemDedup`, `EventOutboxStore` replay-window
   guarded terminal purge, and `TaskDispatchStore` settled purge across all 3 backends.
"""

import ast
import inspect
import re
import shutil
import socket
import sqlite3
import subprocess
import tempfile
import textwrap
import threading
import time
from typing import List
from unittest.mock import patch

import pytest
import redis

from strider import (
    BaseParser,
    PostCommitEvent,
    Request,
    Response,
    RuntimeLifecycle,
    RuntimeStats,
)
from strider.core.events import (
    EventHandlerRegistry,
    EventOutboxDispatcher,
    InMemoryEventOutboxStore,
    RedisEventOutboxStore,
)
from strider.core.lease_processor import (
    ChildRequestPublisher,
    LeaseRequestLoader,
)
from strider.core.runtime import (
    ParserWorker,
    RuntimeConfig,
    RuntimeContext,
    RuntimeExecutor,
)
from strider.core.serialization import ParserRegistry
from strider.core.task_dispatch import (
    DispatchLeaseRef,
    InMemoryTaskDispatchStore,
    MysqlTaskDispatchStore,
    RedisTaskDispatchStore,
    TaskDispatchRecord,
    TaskDispatchStatus,
)
from strider.core.task_runtime import InMemoryTaskSource, TaskBatchRunner
from strider.dedup.redis_item_dedup import RedisItemDedup
from strider.network.downloader.base import Downloader
from strider.queue.base import (
    InMemoryLeaseQueue,
    QueueConnectionError,
    QueueGovernanceConfig,
    QueueLimitError,
    QueueState,
)
from strider.queue.partitioned import PartitionedQueueBackend


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


@pytest.fixture(scope="module")
def local_redis_p4():
    redis_bin = shutil.which("redis-server")
    if not redis_bin:
        pytest.skip("redis-server binary not available")
    port = _free_port()
    tmpdir = tempfile.mkdtemp(prefix="strider_p4_redis_")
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
    client = redis.Redis(host="127.0.0.1", port=port, db=0, decode_responses=True)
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
        pytest.skip("redis-server failed to start")
    try:
        yield port, client
    finally:
        try:
            client.close()
        except Exception:
            pass
        proc.terminate()
        try:
            proc.wait(timeout=3.0)
        except Exception:
            proc.kill()
        shutil.rmtree(tmpdir, ignore_errors=True)


class _FastStubDownloader(Downloader):
    def __init__(self, on_download=None):
        self._on_download = on_download

    def download(self, request: Request) -> Response:
        if self._on_download is not None:
            self._on_download(request)
        return Response.from_dict(
            {
                "url": request.url,
                "status_code": 200,
                "headers": {},
                "content": b"ok",
                "cookies": {},
                "encoding": "utf-8",
            }
        )


class _SqliteMysqlAdapter:
    """Translates MysqlTaskDispatchStore DDL/DML to in-memory SQLite and records executed SQL."""

    def __init__(self):
        self.conn = sqlite3.connect(":memory:", check_same_thread=False)
        self.executed_sql: List[str] = []

    @staticmethod
    def _translate(sql: str) -> str:
        s = sql.replace("%s", "?")
        s = re.sub(r"\)\s*ENGINE=InnoDB[^;]*", ")", s, flags=re.IGNORECASE)
        s = re.sub(r"UNIQUE\s+KEY\s+`[^`]+`\s*\(([^)]+)\)", r"UNIQUE (\1)", s, flags=re.IGNORECASE)
        s = re.sub(r",\s*INDEX\s+`[^`]+`\s*\([^)]+\)", "", s, flags=re.IGNORECASE)
        s = re.sub(r"\bFOR\s+UPDATE\b", "", s, flags=re.IGNORECASE)
        if " ON DUPLICATE KEY UPDATE " in s:
            s = s.split(" ON DUPLICATE KEY UPDATE ", 1)[0]
        return s

    def execute(self, sql: str, params=None):
        self.executed_sql.append(sql)
        cur = self.conn.cursor()
        cur.execute(self._translate(sql), params or ())
        self.conn.commit()
        cur.close()

    def get_connection(self):
        adapter = self

        class _Cur:
            def __init__(self, raw_cur):
                self._c = raw_cur

            def execute(self, sql, params=None):
                adapter.executed_sql.append(sql)
                return self._c.execute(adapter._translate(sql), params or ())

            def __getattr__(self, name):
                return getattr(self._c, name)

        return self.conn, _Cur(self.conn.cursor())

    def close_connection(self, conn, cursor):
        cursor._c.close()


def test_p4_1_partitioned_child_fanout_eliminates_quadratic_reads(local_redis_p4):
    """PartitionedQueueBackend must check child progress in O(1) without calling get_task_progress."""
    for affinity in ("parent_shard", "hash"):
        gov = QueueGovernanceConfig(max_children_per_task=1000)
        q = PartitionedQueueBackend.in_memory(
            num_partitions=2,
            enable_priority_fairness=False,
            child_affinity=affinity,
            governance=gov,
        )
        q.enqueue("root", "{}")
        lease = q.claim("w")[0]
        parent_shard = q._partitions[q.partition_for("root")]["all"]
        calls = []

        orig = parent_shard.get_task_progress

        def _spy(rid):
            calls.append(rid)
            return orig(rid)

        with patch.object(parent_shard, "get_task_progress", side_effect=_spy):
            for i in range(1000):
                code = q.enqueue_child_with_progress(
                    "root", f"c{i}", "{}", lease_token=lease.lease_token
                )
                assert code == 1
            # Duplicate child returns 2 in O(1) without calling get_task_progress
            assert (
                q.enqueue_child_with_progress(
                    "root", "c0", "{}", lease_token=lease.lease_token
                )
                == 2
            )
            # Exceeding max_children_per_task raises QueueLimitError without leaking coordinator slot
            with pytest.raises(QueueLimitError):
                q.enqueue_child_with_progress(
                    "root", "c_overflow", "{}", lease_token=lease.lease_token
                )
        assert calls == []
        assert q.count_child_progress("root") == 1000
        assert q.has_child_progress("root", "c999") is True
        assert q.has_child_progress("root", "c_overflow") is False
        assert q.coordinator.lookup_route("c_overflow") is None

    # Real Redis verification: ensure RedisLeaseQueue uses SISMEMBER/SCARD instead of SMEMBERS
    port, client = local_redis_p4
    client.flushdb()
    rq = PartitionedQueueBackend.redis(
        queue_id="p4_fanout_redis",
        num_partitions=2,
        enable_priority_fairness=False,
        child_affinity="parent_shard",
        host="127.0.0.1",
        port=port,
    )
    try:
        rq.enqueue("r_root", "{}")
        r_lease = rq.claim("w")[0]
        r_shard = rq._partitions[rq.partition_for("r_root")]["all"]
        r_calls = []
        orig_r = r_shard.get_task_progress
        with patch.object(
            r_shard,
            "get_task_progress",
            side_effect=lambda rid: (r_calls.append(rid), orig_r(rid))[1],
        ):
            for i in range(200):
                assert (
                    rq.enqueue_child_with_progress(
                        "r_root", f"rc{i}", "{}", lease_token=r_lease.lease_token
                    )
                    == 1
                )
        assert r_calls == []
        assert rq.check_child_progress("r_root", "rc199") == (True, 200)
        assert rq.check_child_progress("r_root", "rc_missing") == (False, 200)
        assert rq.has_task_progress("r_root") is True
    finally:
        rq.close()


def test_p4_2_native_dispatch_count_and_lightweight_lease_renewal(local_redis_p4):
    """count_active_dispatches and list_dispatches_for_lease_renewal avoid loading JSON payloads."""
    big_blob = "X" * 32_768
    run_id = "run_p4_counts"

    def _seed_store(store):
        for idx, (status_op, req_id) in enumerate(
            [
                ("staged", "req_s"),
                ("published", "req_p"),
                ("unsettled", "req_u"),
                ("settled", "req_done"),
                ("aborted", "req_ab"),
            ]
        ):
            rec = TaskDispatchRecord(
                dispatch_id=f"disp_{idx}",
                run_id=run_id,
                batch_id="",
                task_id=f"t_{idx}",
                task_stable_key=f"stable_{idx}",
                claim_token=f"tok_{idx}",
                status=TaskDispatchStatus.STAGED,
                request_events=({"request_id": req_id, "payload_json": big_blob},),
                item_events=({"table": "items", "blob": big_blob},),
                event_events=(),
            )
            st, _ = store.stage_dispatch(rec)
            assert st == "staged"
            if status_op in ("published", "unsettled", "settled"):
                store.mark_published(rec.dispatch_id, claim_token=rec.claim_token)
            if status_op in ("unsettled", "settled"):
                store.finish_node(run_id, req_id, "succeeded")
            if status_op == "settled":
                store.mark_source_settled(rec.dispatch_id)
            if status_op == "aborted":
                store.abort_dispatch(
                    rec.dispatch_id, claim_token=rec.claim_token, reason="cancelled"
                )

    # 1. InMemoryTaskDispatchStore
    mem = InMemoryTaskDispatchStore()
    _seed_store(mem)
    assert mem.count_active_dispatches(run_id) == 3  # staged + published + unsettled
    assert mem.count_unsettled_dispatches(run_id) == 1
    refs = mem.list_dispatches_for_lease_renewal(run_id)
    assert len(refs) == 3
    assert all(isinstance(r, DispatchLeaseRef) for r in refs)
    assert {r.dispatch_id for r in refs} == {"disp_0", "disp_1", "disp_2"}

    # 2. MysqlTaskDispatchStore (via SQLite dialect adapter): assert SQL never touches *_json
    db = _SqliteMysqlAdapter()
    my = MysqlTaskDispatchStore(db)
    _seed_store(my)
    db.executed_sql.clear()
    assert my.count_active_dispatches(run_id) == 3
    assert my.count_unsettled_dispatches(run_id) == 1
    my_refs = my.list_dispatches_for_lease_renewal(run_id)
    assert {r.dispatch_id for r in my_refs} == {"disp_0", "disp_1", "disp_2"}
    assert len(db.executed_sql) == 3
    assert "COUNT(*)" in db.executed_sql[0].upper()
    assert "COUNT(*)" in db.executed_sql[1].upper()
    for sql in db.executed_sql:
        assert "request_events_json" not in sql
        assert "item_events_json" not in sql
        assert "event_events_json" not in sql

    # 3. RedisTaskDispatchStore (real local Redis): assert _payloads_key is NEVER read
    port, client = local_redis_p4
    client.flushdb()
    rds = RedisTaskDispatchStore("p4_disp_ns", redis_client=client)
    _seed_store(rds)
    orig_hmget = client.hmget
    payload_reads = []

    def _spy_hmget(key, *args, **kwargs):
        if key == rds._payloads_key:
            payload_reads.append(key)
        return orig_hmget(key, *args, **kwargs)

    with patch.object(client, "hmget", side_effect=_spy_hmget):
        assert rds.count_active_dispatches(run_id) == 3
        assert rds.count_unsettled_dispatches(run_id) == 1
        r_refs = rds.list_dispatches_for_lease_renewal(run_id)
        pending_nodes = rds.list_pending_nodes(run_id)
    assert payload_reads == []
    assert {r.dispatch_id for r in r_refs} == {"disp_0", "disp_1", "disp_2"}
    assert pending_nodes == [("req_p", "disp_1")]


def test_p4_3_streaming_seeding_with_backpressure_and_fast_cancellation():
    """Streaming seeder runs concurrently with workers under max_queue_size=100 and cancels fast."""
    total_seeds = 1200
    yielded = {"n": 0}
    processed_before_seed_done = {"count": 0}
    seed_finished_flag = threading.Event()
    peak_backlog = {"max": 0}
    lock = threading.Lock()

    q = InMemoryLeaseQueue(governance=QueueGovernanceConfig(max_queue_size=100))

    class StreamingParser(BaseParser):
        def start_requests(self):
            for i in range(total_seeds):
                yielded["n"] += 1
                yield Request(f"https://example.com/item/{i}", request_id=f"s_{i}")
            seed_finished_flag.set()

        def parse(self, request, response):
            with lock:
                if not seed_finished_flag.is_set():
                    processed_before_seed_done["count"] += 1
                active = q.stats().active
                if active > peak_backlog["max"]:
                    peak_backlog["max"] = active

    ctx = RuntimeContext(
        RuntimeConfig(
            spider_name="p4_stream_bp",
            thread_count=4,
            queue_governance=QueueGovernanceConfig(max_queue_size=100),
            persist_task_result=False,
        ),
        queue=q,
        parser_registry=ParserRegistry([StreamingParser()]),
        pipelines=[],
        downloader_factory=lambda use_session: _FastStubDownloader(),
    )
    executor = RuntimeExecutor(ctx)
    executor.run_blocking(seed=True)
    assert executor.result is not None
    assert executor.result.delivery_status == "complete"
    assert executor.result.succeeded == total_seeds
    assert executor.result.dead == 0
    assert yielded["n"] == total_seeds
    assert processed_before_seed_done["count"] > 0
    assert peak_backlog["max"] <= 100

    # Fast cancellation on 10,000 seeds with max_queue_size=100
    cancel_yielded = {"n": 0}
    first_parsed = threading.Event()
    q_cancel = InMemoryLeaseQueue(governance=QueueGovernanceConfig(max_queue_size=100))

    class SlowConsumerParser(BaseParser):
        def start_requests(self):
            for i in range(10_000):
                cancel_yielded["n"] += 1
                yield Request(f"https://example.com/c/{i}", request_id=f"c_{i}")

        def parse(self, request, response):
            first_parsed.set()
            time.sleep(0.02)

    ctx_cancel = RuntimeContext(
        RuntimeConfig(
            spider_name="p4_stream_cancel",
            thread_count=2,
            queue_governance=QueueGovernanceConfig(max_queue_size=100),
            grace_period_seconds=2.0,
            persist_task_result=False,
        ),
        queue=q_cancel,
        parser_registry=ParserRegistry([SlowConsumerParser()]),
        pipelines=[],
        downloader_factory=lambda use_session: _FastStubDownloader(),
    )
    ex_cancel = RuntimeExecutor(ctx_cancel)
    handle = ex_cancel.start_run(seed=True)
    assert first_parsed.wait(timeout=3.0)
    t0 = time.monotonic()
    handle.stop(graceful=True)
    handle.join(timeout=3.0)
    elapsed = time.monotonic() - t0
    assert not handle.is_alive()
    assert elapsed < 2.0
    assert cancel_yielded["n"] < 10_000
    assert handle.status() == "stopped"

    # Seed exception propagates cleanly from streaming thread
    class BrokenSeedParser(BaseParser):
        def start_requests(self):
            yield Request("https://example.com/ok", request_id="ok_1")
            raise RuntimeError("seed generator boom")

        def parse(self, request, response):
            return None

    ctx_err = RuntimeContext(
        RuntimeConfig(spider_name="p4_seed_err", thread_count=1),
        queue=InMemoryLeaseQueue(),
        parser_registry=ParserRegistry([BrokenSeedParser()]),
        pipelines=[],
        downloader_factory=lambda use_session: _FastStubDownloader(),
    )
    ex_err = RuntimeExecutor(ctx_err)
    with pytest.raises(RuntimeError, match="seed generator boom"):
        ex_err.run_blocking(seed=True)
    assert ex_err.status == "failed"


def test_p4_4_process_lease_modularized_and_collaborators_enforced():
    """ParserWorker.process_lease stays concise (<100 lines) and collaborators preserve invariants."""
    src = inspect.getsource(ParserWorker.process_lease)
    tree = ast.parse(textwrap.dedent(src))
    fn = tree.body[0]
    span = int(fn.end_lineno or 0) - int(fn.lineno or 0) + 1
    assert span < 100, f"process_lease should remain concise, got {span} lines"

    # LeaseRequestLoader dead-letters malformed payload cleanly
    q = InMemoryLeaseQueue()
    ctx = RuntimeContext(
        RuntimeConfig(spider_name="p4_loader"),
        queue=q,
        parser_registry=ParserRegistry([]),
        pipelines=[],
    )
    q.enqueue("bad_req", "{not-v2-payload")
    lease = q.claim("w1")[0]
    loader = LeaseRequestLoader("w1", ctx)
    assert loader.load(lease) is None
    assert q.get_request_state("bad_req") == QueueState.DEAD
    assert ctx.failed_count == 1
    ctx.close()

    # ChildRequestPublisher: unknown transport error preserves pre-registered node (fail-closed)
    aborted: List[str] = []
    q2 = InMemoryLeaseQueue()
    ctx2 = RuntimeContext(
        RuntimeConfig(spider_name="p4_pub"),
        queue=q2,
        parser_registry=ParserRegistry([]),
        pipelines=[],
        on_child_enqueue_aborted=lambda p, c: aborted.append(c),
    )
    q2.enqueue("parent_1", "{}")
    p_lease = q2.claim("w1")[0]
    pub = ChildRequestPublisher(ctx2)
    with patch.object(
        q2, "enqueue_child_with_progress", side_effect=QueueConnectionError("lost reply")
    ):
        with pytest.raises(QueueConnectionError):
            pub.publish_child(
                p_lease, "child_unknown", "{}", priority=300, max_retries=3
            )
    assert aborted == []

    # Deterministic reject when confirmed absent DOES abort pre-registered node
    with patch.object(
        q2, "enqueue_child_with_progress", side_effect=QueueLimitError("too large")
    ):
        with pytest.raises(QueueLimitError):
            pub.publish_child(
                p_lease, "child_rejected", "{}", priority=300, max_retries=3
            )
    assert aborted == ["child_rejected"]
    ctx2.close()


def test_p4_5_public_runtime_lifecycle_and_queue_capabilities(local_redis_p4):
    """RuntimeExecutor implements RuntimeLifecycle and eliminates private-attribute coupling."""
    port, client = local_redis_p4
    client.flushdb()

    class PingParser(BaseParser):
        def start_requests(self):
            yield Request("https://example.com/ping", request_id="ping_1")

        def parse(self, request, response):
            return None

    ctx = RuntimeContext(
        RuntimeConfig(spider_name="p4_lifecycle", keep_alive=True, thread_count=2),
        queue=InMemoryLeaseQueue(),
        parser_registry=ParserRegistry([PingParser()]),
        pipelines=[],
        downloader_factory=lambda use_session: _FastStubDownloader(),
    )
    executor = RuntimeExecutor(ctx)
    assert isinstance(executor, RuntimeLifecycle)

    handle = executor.start_run(seed=True)
    assert handle.wait_started(timeout=3.0) is True
    deadline = time.monotonic() + 3.0
    while time.monotonic() < deadline:
        st = handle.stats()
        if isinstance(st, RuntimeStats) and st.succeeded == 1 and handle.is_idle():
            break
        time.sleep(0.02)
    st = handle.stats()
    assert isinstance(st, RuntimeStats)
    assert st.worker_count == 2
    assert st.succeeded == 1
    assert st.seeding_done is True
    handle.stop(graceful=True)
    handle.join(timeout=3.0)
    assert not handle.is_alive()

    # Queue public capability & Redis client accessors
    rq = PartitionedQueueBackend.redis(
        queue_id="p4_cap_redis",
        num_partitions=2,
        host="127.0.0.1",
        port=port,
    )
    try:
        assert rq.capabilities.coordinated_child_enqueue is True
        assert rq.get_shared_redis_client() is not None
        assert rq.allow_degraded_fallback is False
    finally:
        rq.close()

    # TaskBatchRunner uses public executor.is_idle() cleanly
    ts = InMemoryTaskSource([{"id": 1, "url": "https://example.com/t1"}])

    class SimpleTaskParser(BaseParser):
        def start_requests(self, task=None):
            if task:
                yield Request(task["url"])

        def parse(self, request, response):
            return None

    runner = TaskBatchRunner(
        RuntimeConfig(spider_name="p4_runner_iface", thread_count=1),
        parser_registry=ParserRegistry([SimpleTaskParser()]),
        task_source=ts,
        queue=InMemoryLeaseQueue(),
        pipelines=[],
        downloader_factory=lambda use_session: _FastStubDownloader(),
    )
    runner.run_blocking()
    assert ts.task_counts()["done"] == 1


def test_p4_6_redis_retention_dedup_outbox_and_dispatches(local_redis_p4):
    """Verify age-based expiry for RedisItemDedup, EventOutboxStore, and TaskDispatchStore."""
    port, client = local_redis_p4
    client.flushdb()

    # 1. RedisItemDedup: old entries expire by individual timestamp even under continuous writes
    now_box = [1000.0]
    dedup = RedisItemDedup(
        namespace="p4_dedup_age",
        redis_client=client,
        ttl_seconds=60.0,
        cleanup_batch_size=32,
        clock=lambda: now_box[0],
    )
    assert dedup.add("fp_old") == 1
    assert dedup.get("fp_old") == 1
    assert client.pttl(dedup.redis_key) > 0

    # Continuous writes every 15s keep refreshing container PEXPIRE, NEVER fp_old's score!
    for step, ts in enumerate((1015.0, 1030.0, 1045.0, 1055.0)):
        now_box[0] = ts
        assert dedup.add(f"fp_recent_{step}") == 1
        # Re-inserting fp_old while still valid must NOT extend its expiry
        assert dedup.add("fp_old") == 0

    now_box[0] = 1065.0  # 65s > 60s for fp_old, only 10s..50s for fp_recent_0..3
    assert dedup.get("fp_old") == 0
    assert dedup.get("fp_recent_3") == 1
    assert dedup.get(["fp_old", "fp_recent_0", "fp_recent_3"]) == [0, 1, 1]
    stats_before = dedup.retention_stats()
    assert stats_before["active_cardinality"] == 4
    purged = dedup.purge_expired(limit=100)
    assert purged == 1
    assert dedup.total_entries() == 4
    # Re-adding expired fp_old succeeds with fresh timestamp
    assert dedup.add("fp_old") == 1
    assert dedup.get("fp_old") == 1

    # 2. EventOutboxStore: replay-window guard + terminal purge on Memory & Redis
    ev_clock = [2000.0]
    mem_outbox = InMemoryEventOutboxStore(clock=lambda: ev_clock[0])
    ev_ok = PostCommitEvent("h_ok", {"k": 1}).bind_context(
        run_id="r1", request_id="req_ok", parser_name="P", scope="post_commit", logical_index=0
    )
    ev_dead = PostCommitEvent("h_dead", {"k": 2}, max_attempts=1).bind_context(
        run_id="r1", request_id="req_dead", parser_name="P", scope="post_commit", logical_index=0
    )
    mem_outbox.stage_events([ev_ok, ev_dead])
    claimed = mem_outbox.claim_events(worker_id="w", limit=10)
    for rec in claimed:
        if rec.event.event_id == ev_ok.event_id:
            assert mem_outbox.ack_event(rec.event.event_id, rec.lease_token) is True
        else:
            assert mem_outbox.nack_event(rec.event.event_id, rec.lease_token, force_dead=True) == 2

    # Replay-window protection refuses shorter retention than replay window
    with pytest.raises(ValueError, match="min_idempotency_retention_seconds"):
        mem_outbox.purge_terminal_events(
            succeeded_max_age_seconds=10.0, min_idempotency_retention_seconds=60.0
        )
    with pytest.raises(ValueError, match="min_idempotency_retention_seconds"):
        EventOutboxDispatcher(
            mem_outbox,
            EventHandlerRegistry(),
            succeeded_retention_seconds=10.0,
            min_idempotency_retention_seconds=60.0,
        )

    ev_clock[0] = 2120.0
    rstats = mem_outbox.retention_stats()
    assert rstats["succeeded"] == 1 and rstats["dead"] == 1
    assert rstats["oldest_succeeded_age_seconds"] == pytest.approx(120.0, abs=1.0)
    res_purge = mem_outbox.purge_terminal_events(
        succeeded_max_age_seconds=60.0,
        dead_max_age_seconds=60.0,
        min_idempotency_retention_seconds=60.0,
    )
    assert res_purge == {"succeeded": 1, "dead": 1}
    assert mem_outbox.stats() == {"pending": 0, "leased": 0, "succeeded": 0, "dead": 0}
    assert mem_outbox.has_staged_for_request("req_ok") is False

    # Real RedisEventOutboxStore purge
    r_outbox = RedisEventOutboxStore("p4_outbox_purge", redis_client=client)
    r_outbox.stage_events([ev_ok, ev_dead])
    for rec in r_outbox.claim_events(worker_id="w", limit=10):
        if rec.event.event_id == ev_ok.event_id:
            r_outbox.ack_event(rec.event.event_id, rec.lease_token)
        else:
            r_outbox.nack_event(rec.event.event_id, rec.lease_token, force_dead=True)
    r_stats = r_outbox.retention_stats()
    assert r_stats["succeeded"] == 1 and r_stats["dead"] == 1
    assert r_stats["oldest_succeeded_age_seconds"] is not None
    assert r_outbox.purge_terminal_events(
        succeeded_max_age_seconds=0.0, dead_max_age_seconds=0.0
    ) == {"succeeded": 1, "dead": 1}
    assert r_outbox.stats() == {"pending": 0, "leased": 0, "succeeded": 0, "dead": 0}
    assert r_outbox.has_staged_for_request("req_ok") is False
    assert r_outbox.get_event(ev_ok.event_id) is None

    # 3. TaskDispatchStore settled purge across InMemory, MySQL(SQLite), and real Redis
    disp_clock = [3000.0]
    mem_d = InMemoryTaskDispatchStore(clock=lambda: disp_clock[0])
    db_d = _SqliteMysqlAdapter()
    my_d = MysqlTaskDispatchStore(db_d)
    rds_d = RedisTaskDispatchStore("p4_disp_purge", redis_client=client)

    for store in (mem_d, my_d, rds_d):
        d_settled = TaskDispatchRecord(
            dispatch_id="d_settled",
            run_id="r_purge",
            batch_id="",
            task_id="t1",
            task_stable_key="s1",
            claim_token="c1",
            status=TaskDispatchStatus.STAGED,
            request_events=({"request_id": "req_1", "payload_json": "{}"},),
        )
        d_active = TaskDispatchRecord(
            dispatch_id="d_active",
            run_id="r_purge",
            batch_id="",
            task_id="t2",
            task_stable_key="s2",
            claim_token="c2",
            status=TaskDispatchStatus.STAGED,
            request_events=({"request_id": "req_2", "payload_json": "{}"},),
        )
        store.stage_dispatch(d_settled)
        store.mark_published("d_settled", claim_token="c1")
        store.finish_node("r_purge", "req_1", "succeeded")
        store.mark_source_settled("d_settled")
        store.stage_dispatch(d_active)
        store.mark_published("d_active", claim_token="c2")

        st_before = store.retention_stats(run_id="r_purge")
        assert st_before["active"] == 1
        assert st_before["settled_retained"] == 1

        if store is mem_d:
            disp_clock[0] = 3100.0
            purged_n = store.purge_settled_dispatches(max_age_seconds=50.0, run_id="r_purge")
        else:
            purged_n = store.purge_settled_dispatches(max_age_seconds=0.0, run_id="r_purge")
        assert purged_n == 1
        assert store.get_dispatch("d_settled") is None
        assert store.get_dispatch("d_active") is not None
        st_after = store.retention_stats(run_id="r_purge")
        assert st_after["active"] == 1
        assert st_after["settled_retained"] == 0
