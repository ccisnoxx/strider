# -*- coding: utf-8 -*-
"""
Regression, performance-scaling, and multi-process contention tests for Review Round 2 Stage 3:
- RedisTaskDispatchStore O(1)-per-node / O(n)-total tree scaling, legacy v1 lazy migration,
  and Redis Cluster CRC16 single-slot key compliance
- Multi-process real Redis contention on PartitionedQueueBackend and RedisTaskDispatchStore
- Multi-instance MysqlBatchCoordinator shared-table recovery and epoch-fenced close
- D2: Request fingerprint canonicalization (falsy JSON/body/params, key order, v1/v2 versioning)
  and split enqueue_attempted / enqueue_inserted / enqueue_duplicate metrics
- M1: MySQL UPSERT raw affected_rows retention, exact vs ambiguous breakdown, and CLIENT_FOUND_ROWS
"""

import json
import multiprocessing
import shutil
import socket
import sqlite3
import subprocess
import tempfile
import threading
import time
import unittest.mock as mock
import uuid

import pytest
import redis

from strider.core.base_parser import BaseParser
from strider.core.runtime import (
    RuntimeConfig,
    RuntimeContext,
    RuntimeExecutor,
)
from strider.core.serialization import (
    ParserRegistry,
    deserialize_request_v2,
    serialize_request_v2,
)
from strider.core.task_dispatch import (
    InMemoryTaskDispatchStore,
    RedisTaskDispatchStore,
    TaskDispatchRecord,
    TaskDispatchStatus,
)
from strider.core.task_runtime import (
    InMemoryTaskSource,
    MysqlBatchCoordinator,
    TaskBatchRunner,
)
from strider.network.request import FingerprintPolicy, Request
from strider.pipelines.mysql_pipeline import InsertPolicy, MysqlPipeline
from strider.pipelines.receipt import MysqlReceiptStore, SinkExecutionContext
from strider.queue.base import (
    InMemoryLeaseQueue,
    QueueGovernanceConfig,
)
from strider.queue.partitioned import PartitionedQueueBackend


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def _crc16_xmodem(data: bytes) -> int:
    crc = 0
    for b in data:
        crc ^= b << 8
        for _ in range(8):
            if crc & 0x8000:
                crc = ((crc << 1) ^ 0x1021) & 0xFFFF
            else:
                crc = (crc << 1) & 0xFFFF
    return crc


def _redis_cluster_slot(key: str) -> int:
    start = key.find("{")
    if start != -1:
        end = key.find("}", start + 1)
        if end != -1 and end > start + 1:
            key = key[start + 1 : end]
    return _crc16_xmodem(key.encode("utf-8")) % 16384


def _make_dispatch_record(
    *,
    dispatch_id: str,
    run_id: str,
    task_id: str,
    claim_token: str,
    root_request_id: str,
    batch_id: str = "b1",
    batch_epoch: int = 1,
) -> TaskDispatchRecord:
    return TaskDispatchRecord(
        dispatch_id=dispatch_id,
        run_id=run_id,
        batch_id=batch_id,
        task_id=task_id,
        task_stable_key=task_id,
        claim_token=claim_token,
        status=TaskDispatchStatus.STAGED,
        request_events=(
            {
                "request_id": root_request_id,
                "payload_json": "{}",
                "priority": 300,
            },
        ),
        batch_epoch=batch_epoch,
    )


@pytest.fixture(scope="module")
def local_redis_stage3():
    redis_bin = shutil.which("redis-server")
    if not redis_bin:
        pytest.skip("redis-server binary not available")
    port = _find_free_port()
    tmpdir = tempfile.mkdtemp(prefix="strider_r2_s3_redis_")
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
            "--loglevel",
            "warning",
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    client = redis.Redis(
        host="127.0.0.1",
        port=port,
        db=0,
        decode_responses=True,
        socket_timeout=5.0,
        socket_connect_timeout=5.0,
    )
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
        pytest.fail("Timed out waiting for local redis-server")
    try:
        yield client, port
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


# ---------------------------------------------------------------------------
# Multi-process worker entrypoints (top-level for 'spawn' start method)
# ---------------------------------------------------------------------------


def _mp_redis_queue_worker(
    port: int,
    namespace: str,
    worker_idx: int,
    shared_ids: list,
    private_ids: list,
    result_q,
) -> None:
    client = redis.Redis(
        host="127.0.0.1",
        port=port,
        db=0,
        decode_responses=True,
        socket_timeout=5.0,
        socket_connect_timeout=5.0,
    )
    try:
        pq = PartitionedQueueBackend.redis(
            namespace,
            num_partitions=2,
            redis_client=client,
            governance=QueueGovernanceConfig(max_queue_size=128),
            enable_priority_fairness=True,
        )
        inserted_shared = 0
        for idx, rid in enumerate(shared_ids):
            prio = 100 if (idx % 2 == 0) else 300
            if pq.enqueue(rid, f'{{"from":{worker_idx},"rid":"{rid}"}}', priority=prio):
                inserted_shared += 1
        inserted_private = 0
        for rid in private_ids:
            if pq.enqueue(rid, f'{{"from":{worker_idx},"rid":"{rid}"}}', priority=300):
                inserted_private += 1

        acked = []
        child_inserted = 0
        idle_rounds = 0
        while idle_rounds < 25:
            leases = pq.claim(f"mp-w-{worker_idx}", lease_seconds=10.0, count=4)
            if not leases:
                idle_rounds += 1
                time.sleep(0.01)
                continue
            idle_rounds = 0
            for lease in leases:
                if not lease.request_id.startswith("ch_"):
                    cid = f"ch_{lease.request_id}"
                    st = pq.enqueue_child_with_progress(
                        lease.request_id,
                        cid,
                        f'{{"parent":"{lease.request_id}"}}',
                        lease_token=lease.lease_token,
                        priority=100,
                    )
                    if st == 1:
                        child_inserted += 1
                if pq.ack(lease.request_id, lease.lease_token):
                    acked.append(lease.request_id)
        result_q.put(
            {
                "worker": worker_idx,
                "inserted_shared": inserted_shared,
                "inserted_private": inserted_private,
                "child_inserted": child_inserted,
                "acked": acked,
            }
        )
    except Exception as exc:
        result_q.put({"worker": worker_idx, "error": f"{type(exc).__name__}: {exc}"})
    finally:
        client.close()


def _mp_redis_dispatch_worker(
    port: int,
    namespace: str,
    run_id: str,
    parent_req_id: str,
    child_ids: list,
    result_q,
) -> None:
    client = redis.Redis(
        host="127.0.0.1",
        port=port,
        db=0,
        decode_responses=True,
        socket_timeout=5.0,
        socket_connect_timeout=5.0,
    )
    try:
        store = RedisTaskDispatchStore(namespace, redis_client=client)
        decisions = []
        for cid in child_ids:
            ok = store.register_child_enqueued(run_id, parent_req_id, cid)
            if not ok:
                raise RuntimeError(f"register_child_enqueued failed for {cid}")
        for cid in child_ids:
            dec = store.finish_node(run_id, cid, "succeeded")
            if dec.action != "none":
                decisions.append((dec.dispatch_id, dec.action))
        result_q.put({"decisions": decisions, "count": len(child_ids)})
    except Exception as exc:
        result_q.put({"error": f"{type(exc).__name__}: {exc}"})
    finally:
        client.close()


# ---------------------------------------------------------------------------
# File-backed SQLite MySQL adapter for multi-instance MysqlBatchCoordinator
# ---------------------------------------------------------------------------


class _FileSqliteBatchDB:
    """SQLite-backed MySQL adapter supporting independent connections across instances."""

    def __init__(self, db_path: str, *, server_now: float = 1000.0):
        self.db_path = db_path
        self.server_now = server_now
        self._lock = threading.Lock()
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path, timeout=10.0, check_same_thread=False)
        conn.create_function("UNIX_TIMESTAMP", 1, lambda ts: ts)
        conn.create_function("GET_LOCK", 2, lambda name, timeout: 1)
        conn.create_function("RELEASE_LOCK", 1, lambda name: 1)
        conn.create_function("NOW", 1, lambda n: float(self.server_now))
        return conn

    def _init_schema(self) -> None:
        conn = self._connect()
        try:
            conn.execute(
                """CREATE TABLE IF NOT EXISTS batch (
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
                    create_time REAL DEFAULT 1000,
                    finished_at REAL
                )"""
            )
            conn.commit()
        finally:
            conn.close()

    def get_connection(self):
        conn = self._connect()

        class _Cur(sqlite3.Cursor):
            def execute(self, sql, args=()):
                super().execute(sql.replace("%s", "?"), args)
                return self.rowcount

        return conn, conn.cursor(factory=_Cur)

    def close_connection(self, conn, cur):
        try:
            cur.close()
        finally:
            conn.close()


# ---------------------------------------------------------------------------
# 1. RedisTaskDispatchStore O(1) node counters, linear scaling, v1 migration
# ---------------------------------------------------------------------------


def test_redis_dispatch_tree_linear_scaling_and_o1_counters(local_redis_stage3):
    client, _ = local_redis_stage3
    ns = f"s3_tree_{uuid.uuid4().hex[:8]}"
    store = RedisTaskDispatchStore(ns, redis_client=client)

    timings = {}
    for n_children in (250, 500, 1000):
        run_id = f"run_scale_{n_children}_{uuid.uuid4().hex[:6]}"
        parent_id = f"p_{n_children}"
        did = f"dsp_scale_{n_children}"
        rec = _make_dispatch_record(
            dispatch_id=did,
            run_id=run_id,
            task_id="t1",
            claim_token="tok1",
            root_request_id=parent_id,
        )
        st, _ = store.stage_dispatch(rec)
        assert st == "staged"
        pub_dec = store.mark_published(did, claim_token="tok1")
        assert pub_dec.action == "none"

        t0 = time.perf_counter()
        for i in range(n_children):
            assert (
                store.register_child_enqueued(run_id, parent_id, f"c_{n_children}_{i}")
                is True
            )

        # v2 format must NOT populate the legacy monolithic tree_nodes JSON hash.
        assert client.hlen(store._tree_nodes_key) == 0
        assert client.hlen(store._pending_nodes_key(run_id)) == n_children + 1
        assert client.zcard(store._dnodes_key(run_id)) == n_children + 1

        assert store.finish_node(run_id, parent_id, "succeeded").action == "none"
        final_dec = None
        for i in range(n_children):
            dec = store.finish_node(run_id, f"c_{n_children}_{i}", "succeeded")
            if i < n_children - 1:
                assert dec.action == "none"
            else:
                final_dec = dec
        elapsed = time.perf_counter() - t0
        timings[n_children] = elapsed

        assert final_dec is not None
        assert final_dec.action == "ack"
        assert final_dec.dispatch_id == did
        assert client.hlen(store._pending_nodes_key(run_id)) == 0
        assert store.list_pending_nodes(run_id) == []
        assert store.mark_source_settled(did) is True
        time.sleep(0.005)
        purged = store.purge_settled_dispatches(max_age_seconds=0.0, run_id=run_id)
        assert purged == 1
        assert client.hlen(store._req_nodes_key(run_id)) == 0
        assert client.zcard(store._dnodes_key(run_id)) == 0

    # Doubling N from 500 -> 1000 must scale linearly (~2x), well below O(n^2) (~4x).
    ratio = timings[1000] / max(timings[500], 1e-6)
    assert ratio < 3.0, f"Expected linear scaling (<3.0x), got {ratio:.2f}x ({timings})"

    # Verify dead-child propagation under v2 O(1) counters.
    run_dead = f"run_dead_{uuid.uuid4().hex[:6]}"
    did_d = "dsp_dead_v2"
    rec_d = _make_dispatch_record(
        dispatch_id=did_d,
        run_id=run_dead,
        task_id="t_dead",
        claim_token="tok_d",
        root_request_id="pd",
    )
    assert store.stage_dispatch(rec_d)[0] == "staged"
    assert store.mark_published(did_d, claim_token="tok_d").action == "none"
    assert store.register_child_enqueued(run_dead, "pd", "cd1") is True
    assert store.register_child_enqueued(run_dead, "pd", "cd2") is True
    assert store.finish_node(run_dead, "pd", "succeeded").action == "none"
    assert store.finish_node(run_dead, "cd1", "dead", "boom_err").action == "none"
    dec_d = store.finish_node(run_dead, "cd2", "succeeded")
    assert dec_d.action == "nack_dead"
    assert "boom_err" in dec_d.error
    assert store.mark_source_settled(did_d) is True
    time.sleep(0.005)
    assert store.purge_settled_dispatches(max_age_seconds=0.0, run_id=run_dead) == 1


def test_redis_dispatch_tree_v1_lazy_migration_and_cluster_single_slot(
    local_redis_stage3,
):
    client, _ = local_redis_stage3
    ns = f"s3_mig_{uuid.uuid4().hex[:8]}"
    store = RedisTaskDispatchStore(ns, redis_client=client)
    run_id = f"run_mig_{uuid.uuid4().hex[:6]}"

    # 1. All keys touched by Lua scripts (including pending_nodes and dnodes) must share ONE Cluster slot.
    all_keys = [
        store._dispatches_key,
        store._payloads_key,
        store._active_key(run_id),
        store._unsettled_key(run_id),
        store._req_nodes_key(run_id),
        store._pending_nodes_key(run_id),
        store._dnodes_key(run_id),
        store._stable_idx_key,
        store._tree_nodes_key,
        store._requeue_epoch_key,
        store._settled_key,
        store._task_leased_key,
        store._task_meta_key,
    ]
    slots = {_redis_cluster_slot(k) for k in all_keys}
    assert len(slots) == 1, f"Expected single hash slot, got {slots} across {all_keys}"

    # 2. Seed a legacy v1 dispatch directly in Redis (no tree_format=2, monolithic JSON map in tree_nodes_key).
    did = "dsp_legacy_v1"
    legacy_rec = {
        "dispatch_id": did,
        "run_id": run_id,
        "task_id": "t_legacy",
        "claim_token": "tok_legacy",
        "batch_id": "b1",
        "batch_epoch": 1,
        "status": "PUBLISHED",
        "source_settled": False,
        "explicit_updated": False,
        "batch_explicit_updated": False,
        "error": "",
        "created_at": 100.0,
        "updated_at": 100.0,
        "task_stable_key": "t_legacy",
        "requeue_epoch": 0,
    }
    client.hset(store._dispatches_key, did, json.dumps(legacy_rec))
    client.sadd(store._active_key(run_id), did)
    client.hset(
        store._tree_nodes_key,
        did,
        json.dumps({"root_v1": "PENDING", "child_v1": "SUCCEEDED"}),
    )
    client.hset(
        store._req_nodes_key(run_id),
        "root_v1",
        json.dumps(
            {
                "run_id": run_id,
                "request_id": "root_v1",
                "dispatch_id": did,
                "task_id": "t_legacy",
                "claim_token": "tok_legacy",
                "parent_request_id": None,
                "status": "PENDING",
                "last_error": None,
                "updated_at": 100.0,
            }
        ),
    )
    client.hset(
        store._req_nodes_key(run_id),
        "child_v1",
        json.dumps(
            {
                "run_id": run_id,
                "request_id": "child_v1",
                "dispatch_id": did,
                "task_id": "t_legacy",
                "claim_token": "tok_legacy",
                "parent_request_id": "root_v1",
                "status": "SUCCEEDED",
                "last_error": None,
                "updated_at": 100.0,
            }
        ),
    )

    # First v2 mutation (register_child_enqueued) must lazily migrate v1 JSON map into v2 structures.
    assert store.register_child_enqueued(run_id, "root_v1", "child_v2") is True
    assert client.hexists(store._tree_nodes_key, did) is False
    migrated_rec = json.loads(client.hget(store._dispatches_key, did))
    assert migrated_rec["tree_format"] == 2
    assert migrated_rec["pending_count"] == 2  # root_v1 + child_v2
    assert migrated_rec["succeeded_count"] == 1  # child_v1
    assert set(store.list_pending_nodes(run_id)) == {
        ("root_v1", did),
        ("child_v2", did),
    }

    assert store.finish_node(run_id, "root_v1", "succeeded").action == "none"
    dec = store.finish_node(run_id, "child_v2", "succeeded")
    assert dec.action == "ack"
    assert dec.dispatch_id == did
    assert store.list_pending_nodes(run_id) == []
    assert store.mark_source_settled(did) is True
    time.sleep(0.005)
    assert store.purge_settled_dispatches(max_age_seconds=0.0, run_id=run_id) == 1
    assert client.hlen(store._req_nodes_key(run_id)) == 0
    assert client.zcard(store._dnodes_key(run_id)) == 0


# ---------------------------------------------------------------------------
# 2. Multi-process real Redis contention (PartitionedQueue + RedisTaskDispatchStore)
# ---------------------------------------------------------------------------


def test_multiprocess_redis_partitioned_queue_and_dispatch_contention(
    local_redis_stage3,
):
    client, port = local_redis_stage3
    ctx = multiprocessing.get_context("spawn")

    # Part A: 3 OS processes competing on PartitionedQueueBackend enqueue/claim/child/ack.
    ns_q = f"s3_mpq_{uuid.uuid4().hex[:8]}"
    shared_ids = [f"shared_{i}" for i in range(18)]
    per_worker_private = [[f"priv_{w}_{i}" for i in range(6)] for w in range(3)]
    res_q = ctx.Queue()
    procs = [
        ctx.Process(
            target=_mp_redis_queue_worker,
            args=(port, ns_q, w, shared_ids, per_worker_private[w], res_q),
        )
        for w in range(3)
    ]
    for p in procs:
        p.start()
    results = [res_q.get(timeout=30.0) for _ in procs]
    for p in procs:
        p.join(timeout=10.0)
        assert p.exitcode == 0

    for r in results:
        assert "error" not in r, r

    # Each shared parent must be inserted exactly once across all 3 processes.
    assert sum(r["inserted_shared"] for r in results) == len(shared_ids)
    assert sum(r["inserted_private"] for r in results) == 18

    expected_parents = set(shared_ids) | {
        rid for sub in per_worker_private for rid in sub
    }
    expected_children = {f"ch_{rid}" for rid in expected_parents}
    all_acked = [rid for r in results for rid in r["acked"]]
    # Every parent and child ACKed once, zero duplicates, zero dropped tasks.
    assert len(all_acked) == len(expected_parents) + len(expected_children)
    assert set(all_acked) == (expected_parents | expected_children)

    pq_check = PartitionedQueueBackend.redis(
        ns_q,
        num_partitions=2,
        redis_client=client,
        governance=QueueGovernanceConfig(max_queue_size=128),
        enable_priority_fairness=True,
    )
    q_stats = pq_check.stats()
    assert q_stats.ready == 0
    assert q_stats.processing == 0
    assert q_stats.dead == 0
    assert pq_check.coordinator.active_count() == 0

    # Part B: 3 OS processes concurrently adding & finishing children of ONE RedisTaskDispatchStore tree.
    ns_d = f"s3_mpd_{uuid.uuid4().hex[:8]}"
    run_id = f"run_mpd_{uuid.uuid4().hex[:6]}"
    store = RedisTaskDispatchStore(ns_d, redis_client=client)
    did = "dsp_mp_tree"
    rec = _make_dispatch_record(
        dispatch_id=did,
        run_id=run_id,
        task_id="t_mp",
        claim_token="tok_mp",
        root_request_id="root_mp",
    )
    assert store.stage_dispatch(rec)[0] == "staged"
    assert store.mark_published(did, claim_token="tok_mp").action == "none"

    res_d = ctx.Queue()
    worker_children = [[f"mp_c_{w}_{i}" for i in range(20)] for w in range(3)]
    d_procs = [
        ctx.Process(
            target=_mp_redis_dispatch_worker,
            args=(port, ns_d, run_id, "root_mp", worker_children[w], res_d),
        )
        for w in range(3)
    ]
    for p in d_procs:
        p.start()
    d_results = [res_d.get(timeout=30.0) for _ in d_procs]
    for p in d_procs:
        p.join(timeout=10.0)
        assert p.exitcode == 0

    for r in d_results:
        assert "error" not in r, r
        # Root is still pending while workers finish children, so nobody may settle prematurely.
        assert r["decisions"] == []

    # Finishing root must trigger the single atomic settlement decision after all 60 children.
    final_dec = store.finish_node(run_id, "root_mp", "succeeded")
    assert final_dec.action == "ack"
    assert final_dec.dispatch_id == did
    assert store.list_pending_nodes(run_id) == []
    assert store.mark_source_settled(did) is True
    time.sleep(0.005)
    assert store.purge_settled_dispatches(max_age_seconds=0.0, run_id=run_id) == 1


# ---------------------------------------------------------------------------
# 3. Multi-instance MysqlBatchCoordinator recovery & epoch fencing
# ---------------------------------------------------------------------------


def test_multi_instance_mysql_batch_coordinator_recovery_and_epoch_fencing(tmp_path):
    db_file = str(tmp_path / "shared_batch.db")
    db_inst_a = _FileSqliteBatchDB(db_file, server_now=1000.0)
    db_inst_b = _FileSqliteBatchDB(db_file, server_now=1005.0)

    def _coord(name: str, db: _FileSqliteBatchDB) -> MysqlBatchCoordinator:
        c = MysqlBatchCoordinator(
            "batch", name, mysqldb=db, batch_interval_days=0.0
        )
        c._table_ensured = True
        return c

    # Another spider creates 2 batches first so AUTO_INCREMENT id diverges from spider_target's batch_epoch.
    other_coord = _coord("spider_other", db_inst_a)
    other_b1 = other_coord.open_batch(now=1000.0, task_source=InMemoryTaskSource())
    assert other_b1 is not None and other_b1.batch_epoch == 1
    assert other_coord.close_batch(
        other_b1.batch_id,
        total_count=0,
        done_count=0,
        fail_count=0,
        expected_batch_epoch=other_b1.batch_epoch,
    )
    other_b2 = other_coord.open_batch(now=1001.0, task_source=InMemoryTaskSource())
    assert other_b2 is not None and other_b2.batch_epoch == 2

    # Instance A opens spider_target's first batch (row id=3, persisted batch_epoch=1) and crashes.
    src_target = InMemoryTaskSource([{"id": "t_iso", "state": 0}], lease_seconds=60.0)
    coord_a = _coord("spider_target", db_inst_a)
    b1_a = coord_a.open_batch(now=1002.0, task_source=src_target)
    assert b1_a is not None
    assert b1_a.batch_id == "3"
    assert b1_a.batch_epoch == 1

    # Instance B restarts on an independent DB connection and must recover batch_epoch=1 (NOT row id=3!).
    coord_b = _coord("spider_target", db_inst_b)
    b1_b = coord_b.open_batch(now=1005.0, task_source=src_target)
    assert b1_b is not None
    assert b1_b.batch_id == b1_a.batch_id
    assert b1_b.batch_epoch == 1

    # Closing with a mismatched expected_batch_epoch must be rejected.
    assert (
        coord_b.close_batch(
            b1_b.batch_id,
            total_count=1,
            done_count=1,
            fail_count=0,
            expected_batch_epoch=99,
        )
        is False
    )
    # Closing with the exact persisted epoch succeeds and advances next batch to epoch 2.
    assert (
        coord_b.close_batch(
            b1_b.batch_id,
            total_count=1,
            done_count=1,
            fail_count=0,
            expected_batch_epoch=1,
        )
        is True
    )
    b2_b = coord_b.open_batch(now=1006.0, task_source=src_target)
    assert b2_b is not None and b2_b.batch_epoch == 2

    # Verify cross-instance Runner epoch isolation: stale Runner A (epoch 1) cannot abort Runner B's epoch 2 task.
    class DummyParser(BaseParser):
        def start_requests(self, task):
            yield Request("https://example.invalid/p", auto_request=False)

    claimed = src_target.claim_tasks(batch_epoch=2, batch_id=b2_b.batch_id)
    assert len(claimed) == 1
    task = claimed[0]

    q = InMemoryLeaseQueue()
    dstore = InMemoryTaskDispatchStore()
    did = "dsp_iso_epoch2"
    rec = _make_dispatch_record(
        dispatch_id=did,
        run_id="run_iso",
        task_id=task.task_id,
        claim_token=task.lease_token,
        root_request_id="root_iso",
        batch_id=b2_b.batch_id,
        batch_epoch=2,
    )
    assert dstore.stage_dispatch(rec)[0] == "staged"
    assert dstore.mark_published(did, claim_token=task.lease_token).action == "none"

    cfg = RuntimeConfig(spider_name="iso_test", thread_count=1)
    runner_a = TaskBatchRunner(
        cfg,
        run_id="run_iso",
        queue=q,
        pipelines=[],
        parser_registry=ParserRegistry([DummyParser()]),
        task_source=src_target,
        dispatch_store=dstore,
        batch_coordinator=coord_a,
    )
    runner_a._active_batch_epoch = 1
    try:
        # Stale Runner A resolves the record's persisted batch_epoch=2 rather than its own stale epoch 1,
        # and its renewer loop must skip epoch-2 dispatches without aborting them.
        with mock.patch.object(
            runner_a._bg_stop_event, "wait", side_effect=[False, True]
        ):
            runner_a._task_lease_renewer_loop()
        assert dstore.get_dispatch(did).status == TaskDispatchStatus.PUBLISHED
        renewed = src_target.renew_task(
            task.task_id,
            lease_token=task.lease_token,
            batch_epoch=rec.batch_epoch,
        )
        assert renewed is True
    finally:
        runner_a._close_seed_parsers()
        runner_a.context.close()


# ---------------------------------------------------------------------------
# 4. D2: Request fingerprint canonicalization & enqueue metric split
# ---------------------------------------------------------------------------


def test_d2_request_fingerprint_falsy_json_canonicalization_and_versioning():
    url = "https://example.invalid/api"

    # 1. All distinct non-None JSON bodies (including falsy ones) produce distinct 32-char fingerprints.
    json_payloads = [{}, [], 0, False, "", "0", "false", 1, True]
    fps = [
        Request(url, method="POST", json=val).compute_fingerprint()
        for val in json_payloads
    ]
    assert all(isinstance(fp, str) and len(fp) == 32 for fp in fps)
    assert len(set(fps)) == len(json_payloads)

    # Absent json and json=None are equivalent and distinct from all non-None JSON payloads.
    fp_none = Request(url, method="POST", json=None).compute_fingerprint()
    fp_absent = Request(url, method="POST").compute_fingerprint()
    assert fp_none == fp_absent
    assert fp_none not in set(fps)

    # Method inference treats json=None as GET (no body) and json=False as POST.
    assert (
        Request(url, json=None).compute_fingerprint()
        == Request(url, method="GET").compute_fingerprint()
    )
    assert (
        Request(url, json=False).compute_fingerprint()
        == Request(url, method="POST", json=False).compute_fingerprint()
    )

    # 2. Equivalent JSON objects with different key order hash identically.
    r_ord1 = Request(
        url, method="POST", json={"b": 2, "a": 1, "nested": {"y": True, "x": 0}}
    )
    r_ord2 = Request(
        url, method="POST", json={"nested": {"x": 0, "y": True}, "a": 1, "b": 2}
    )
    assert r_ord1.compute_fingerprint() == r_ord2.compute_fingerprint()

    # 3. Raw/form data distinguishes empty string, empty bytes, empty dict, and absent body; normalizes dict key order.
    fp_data_str = Request(url, method="POST", data="").compute_fingerprint()
    fp_data_bytes = Request(url, method="POST", data=b"").compute_fingerprint()
    fp_data_dict = Request(url, method="POST", data={}).compute_fingerprint()
    assert len({fp_absent, fp_data_str, fp_data_bytes, fp_data_dict}) == 4
    assert (
        Request(url, method="POST", data={"b": "2", "a": "1"}).compute_fingerprint()
        == Request(url, method="POST", data={"a": "1", "b": "2"}).compute_fingerprint()
    )

    # 4. Query params canonicalize dict key order, distinguish falsy values, and ignore empty params.
    assert (
        Request(url, params={"b": "2", "a": "1"}).compute_fingerprint()
        == Request(url, params={"a": "1", "b": "2"}).compute_fingerprint()
    )
    assert (
        Request(url, params={}).compute_fingerprint()
        == Request(url).compute_fingerprint()
    )
    assert (
        len(
            {
                Request(url, params={"k": 0}).compute_fingerprint(),
                Request(url, params={"k": False}).compute_fingerprint(),
                Request(url, params={"k": ""}).compute_fingerprint(),
            }
        )
        == 3
    )

    # 5. Serialization round-trip preserves both falsy JSON bodies and FingerprintPolicy.version.
    for body in ({}, [], 0, False, ""):
        req = Request(url, method="POST", json=body)
        encoded = serialize_request_v2(req, request_id="r_rt", run_id="run_rt")
        restored = deserialize_request_v2(encoded)
        assert restored.compute_fingerprint() == req.compute_fingerprint()

    pol_v1 = FingerprintPolicy(include_headers=("X-Scope",), version="v1")
    pol_v2 = FingerprintPolicy(include_headers=("X-Scope",), version="v2")
    req_v1 = Request(
        url,
        method="POST",
        json=False,
        headers={"X-Scope": "a"},
        fingerprint_policy=pol_v1,
    )
    req_v2 = Request(
        url,
        method="POST",
        json=False,
        headers={"X-Scope": "a"},
        fingerprint_policy=pol_v2,
    )
    assert req_v1.compute_fingerprint() != req_v2.compute_fingerprint()
    rt_v1 = deserialize_request_v2(
        serialize_request_v2(req_v1, request_id="r_v1", run_id="run_rt")
    )
    assert rt_v1.fingerprint_policy == pol_v1
    assert rt_v1.compute_fingerprint() == req_v1.compute_fingerprint()


def test_d2_enqueue_metrics_split_for_seeds_and_children():
    class SeedParser(BaseParser):
        def start_requests(self):
            # 4 distinct falsy JSON bodies + 1 key-reordered pair + 1 repeat of json=False
            for body in (
                {},
                [],
                0,
                False,
                {"b": 2, "a": 1},
                {"a": 1, "b": 2},
                False,
            ):
                yield Request(
                    "https://example.invalid/api",
                    method="POST",
                    json=body,
                    auto_request=False,
                )

    q = InMemoryLeaseQueue()
    ctx = RuntimeContext(
        RuntimeConfig(spider_name="d2_metrics", enable_request_filter=True),
        queue=q,
        pipelines=[],
        parser_registry=ParserRegistry([SeedParser()]),
    )
    try:
        ex = RuntimeExecutor(ctx)
        seeded = ex.seed_start_requests()
        st = ex.stats()
        assert seeded == 5
        assert st.seeded_count == 5
        assert st.enqueue_attempted == 7
        assert st.enqueue_inserted == 5
        assert st.enqueue_duplicate == 2
        assert st.queue.ready == 5
    finally:
        ctx.close()

    # Also verify child enqueue attempts/inserts/duplicates are reflected in RuntimeStats.
    class ChildParser(BaseParser):
        def start_requests(self):
            yield Request(
                "https://example.invalid/root",
                request_id="root_1",
                auto_request=False,
            )

        def parse(self, request, response):
            if request.request_id == "root_1":
                yield Request(
                    "https://example.invalid/child",
                    method="POST",
                    json={"k": 1},
                    auto_request=False,
                )
                yield Request(
                    "https://example.invalid/child",
                    method="POST",
                    json={"k": 1},
                    auto_request=False,
                )

    q2 = InMemoryLeaseQueue()
    ctx2 = RuntimeContext(
        RuntimeConfig(
            spider_name="d2_child_metrics",
            enable_request_filter=True,
            thread_count=1,
            keep_alive=False,
        ),
        queue=q2,
        pipelines=[],
        parser_registry=ParserRegistry([ChildParser()]),
    )
    try:
        ex2 = RuntimeExecutor(ctx2)
        ex2.run_blocking()
        st2 = ex2.stats()
        # 1 root seed (inserted) + 1 unique child (inserted) + 1 duplicate child
        assert st2.seeded_count == 1
        assert st2.enqueue_attempted == 3
        assert st2.enqueue_inserted == 2
        assert st2.enqueue_duplicate == 1
    finally:
        ctx2.close()


# ---------------------------------------------------------------------------
# 5. M1: MySQL UPSERT raw affected_rows & ambiguity semantics
# ---------------------------------------------------------------------------


def _make_mock_mysql_env(
    *,
    executemany_side_effect,
    warning_count: int = 0,
    client_flag: int = 0,
    insert_policy: InsertPolicy = InsertPolicy.UPSERT,
):
    cur = mock.MagicMock()
    cur.executemany.side_effect = list(executemany_side_effect)
    cur.warning_count = warning_count
    cur.rowcount = -1
    cur.fetchone.return_value = None
    cur.fetchall.return_value = []
    conn = mock.MagicMock()
    conn.client_flag = client_flag
    conn.cursor.return_value = cur
    db = mock.MagicMock()
    db.get_connection.return_value = (conn, cur)
    store = MysqlReceiptStore(db)
    store._schema_ready = True
    pipe = MysqlPipeline(db=db, insert_policy=insert_policy)
    ctx = SinkExecutionContext(run_id="run_m1", request_id="req_m1", fencing_token=1)
    return pipe, store, ctx


def test_m1_mysql_upsert_raw_affected_rows_and_ambiguity_handling():
    rows2 = [{"id": 1, "val": 10}, {"id": 2, "val": 20}]
    keys2 = ["k1", "k2"]

    # 1. Ambiguous UPSERT: n=2, affected=2 (2 inserts OR 1 update + 1 unchanged) -> must NOT fabricate inserted=2, updated=0.
    pipe, store, ctx = _make_mock_mysql_env(
        executemany_side_effect=[2, 2], warning_count=1
    )
    res = pipe.commit_with_receipts(
        "products",
        rows2,
        operation="save",
        execution_context=ctx,
        receipt_store=store,
        pipeline_name="mysql",
        item_keys=keys2,
    )
    assert res.ok is True
    assert res.status == "committed"
    assert res.receipt_reserved_count == 2
    assert res.affected_rows == 2
    assert res.committed_count == 2
    assert res.breakdown_ambiguous is True
    assert res.inserted_count is None
    assert res.updated_count is None
    assert res.ignored_count is None
    assert res.warning_count == 1

    # 2. Ambiguous UPSERT: n=3, affected=3 (3 inserts OR 1 insert + 1 update + 1 unchanged).
    rows3 = [{"id": 1}, {"id": 2}, {"id": 3}]
    pipe3, store3, ctx3 = _make_mock_mysql_env(executemany_side_effect=[3, 3])
    res3 = pipe3.commit_with_receipts(
        "products",
        rows3,
        operation="save",
        execution_context=ctx3,
        receipt_store=store3,
        pipeline_name="mysql",
        item_keys=["k1", "k2", "k3"],
    )
    assert res3.affected_rows == 3
    assert res3.breakdown_ambiguous is True
    assert res3.inserted_count is None
    assert res3.updated_count is None
    assert res3.ignored_count is None

    # 3. Unambiguous UPSERT cases under default CLIENT_FOUND_ROWS=0:
    unambiguous_cases = [
        (3, 1, 1, 0, 2, "committed"),
        (4, 0, 2, 0, 2, "committed"),
        (0, 0, 0, 2, 0, "ignored"),
        (1, 1, 0, 1, 1, "partial_ignored"),
    ]
    for aff, exp_ins, exp_upd, exp_ign, exp_comm, exp_status in unambiguous_cases:
        p, s, c = _make_mock_mysql_env(executemany_side_effect=[2, aff])
        r = p.commit_with_receipts(
            "products",
            rows2,
            operation="save",
            execution_context=c,
            receipt_store=s,
            pipeline_name="mysql",
            item_keys=keys2,
        )
        assert r.ok is True
        assert r.affected_rows == aff
        assert r.breakdown_ambiguous is False
        assert r.inserted_count == exp_ins
        assert r.updated_count == exp_upd
        assert r.ignored_count == exp_ign
        assert r.committed_count == exp_comm
        assert r.status == exp_status

    # 4. CLIENT_FOUND_ROWS active (flag bit 2): even n=2, affected=3 is ambiguous (could be 1 update + 1 unchanged).
    p_cfr, s_cfr, c_cfr = _make_mock_mysql_env(
        executemany_side_effect=[2, 3], client_flag=2
    )
    r_cfr = p_cfr.commit_with_receipts(
        "products",
        rows2,
        operation="save",
        execution_context=c_cfr,
        receipt_store=s_cfr,
        pipeline_name="mysql",
        item_keys=keys2,
    )
    assert r_cfr.ok is True
    assert r_cfr.affected_rows == 3
    assert r_cfr.breakdown_ambiguous is True
    assert r_cfr.inserted_count is None
    assert r_cfr.updated_count is None
    assert r_cfr.ignored_count is None

    # 5. All-duplicate receipts: business DML is skipped, affected_rows is None.
    p_dup, s_dup, c_dup = _make_mock_mysql_env(executemany_side_effect=[0])
    p_dup._to_db.get_connection.return_value[1].fetchall.return_value = [
        ("k1",),
        ("k2",),
    ]
    r_dup = p_dup.commit_with_receipts(
        "products",
        rows2,
        operation="save",
        execution_context=c_dup,
        receipt_store=s_dup,
        pipeline_name="mysql",
        item_keys=keys2,
    )
    assert r_dup.ok is True
    assert r_dup.status == "duplicate"
    assert r_dup.duplicate_count == 2
    assert r_dup.receipt_reserved_count == 0
    assert r_dup.affected_rows is None
    assert r_dup.breakdown_ambiguous is False

    # 6. Mixed conflict: 1 receipt duplicate + 2 new rows under IGNORE_DUPLICATE stays exact.
    p_ign, s_ign, c_ign = _make_mock_mysql_env(
        executemany_side_effect=[2, 2], insert_policy=InsertPolicy.IGNORE_DUPLICATE
    )
    p_ign._to_db.get_connection.return_value[1].fetchall.return_value = [("k0",)]
    r_ign = p_ign.commit_with_receipts(
        "products",
        [{"id": 0}, {"id": 1}, {"id": 2}],
        operation="save",
        execution_context=c_ign,
        receipt_store=s_ign,
        pipeline_name="mysql",
        item_keys=["k0", "k1", "k2"],
    )
    assert r_ign.ok is True
    assert r_ign.duplicate_count == 1
    assert r_ign.receipt_reserved_count == 2
    assert r_ign.affected_rows == 2
    assert r_ign.inserted_count == 2
    assert r_ign.updated_count == 0
    assert r_ign.ignored_count == 0
    assert r_ign.breakdown_ambiguous is False
