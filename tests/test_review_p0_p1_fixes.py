# -*- coding: utf-8 -*-
"""
Dedicated regression tests verifying all P0 and high-risk P1 fixes identified
during the full read-only code review across Queue V2, Runtime/Pipelines,
Control Plane/Process Safety, and TaskRuntime/Spiders/Buffers.
"""

import ast
import importlib
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import types
from unittest.mock import MagicMock

import pytest
import redis

import strider.setting as setting
from strider import (
    AirSpider,
    BatchSpider,
    InMemoryBatchCoordinator,
    InMemoryTaskSource,
    Item,
    MigrationError,
    PartitionedQueueBackend,
    Request,
    Response,
    RunParser,
    Spider,
    TaskSpider,
    WorkerParser,
)
from strider.control.models import RunCommand, RunRecord, RunStatus
from strider.control.process_identity import (
    _get_linux_process_identity,
)
from strider.control.store import (
    InMemoryCommandQueue,
    InMemoryRunStore,
    RedisRunStore,
)
from strider.control.supervisor import WorkerSupervisor
from strider.core.base_parser import BaseParser
from strider.core.runtime import (
    ParserWorker,
    PipelineConfig,
    RetryConfig,
    RuntimeConfig,
    RuntimeContext,
    RuntimeExecutor,
)
from strider.core.serialization import (
    ParserRegistry,
    deserialize_request_v2,
    safe_dumps,
)
from strider.core.task_runtime import TaskBatchRunner
from strider.pipelines import BasePipeline
from strider.pipelines.mysql_pipeline import MysqlPipeline
from strider.pipelines.receipt import (
    MysqlReceiptStore,
    StaleFencingTokenError,
)
from strider.queue.base import (
    InMemoryLeaseQueue,
    QueueConnectionError,
    QueueGovernanceConfig,
)


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(scope="module")
def local_redis_review():
    redis_bin = shutil.which("redis-server")
    if not redis_bin:
        pytest.skip("redis-server not available in PATH")
    port = _find_free_port()
    tmpdir = tempfile.mkdtemp(prefix="strider_p0p1_redis_")
    proc = subprocess.Popen(
        [
            redis_bin,
            "--port",
            str(port),
            "--bind",
            "127.0.0.1",
            "--dir",
            tmpdir,
            "--save",
            "",
            "--appendonly",
            "no",
            "--loglevel",
            "warning",
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    client = redis.Redis(host="127.0.0.1", port=port, decode_responses=True)
    deadline = time.time() + 10.0
    while time.time() < deadline:
        try:
            if client.ping():
                break
        except Exception:
            time.sleep(0.05)
    else:
        proc.terminate()
        pytest.fail("Local redis-server failed to start")

    try:
        yield port, client
    finally:
        try:
            client.close()
        except Exception:
            pass
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except Exception:
            proc.kill()
        shutil.rmtree(tmpdir, ignore_errors=True)


class _StubDL:
    manages_transport_defaults = True

    def open(self, ctx=None):
        pass

    def download(self, request):
        return Response(url=request.url, status_code=200, content=b"ok")

    def close(self, response=None):
        pass


# ===========================================================================
# P0-1: Circuit breaker HALF_OPEN probe never leaks on stale lease / stop / StaleFencingTokenError
# ===========================================================================


def test_p0_circuit_breaker_half_open_probe_released_on_stale_and_stop():
    mode = {"action": "fail"}
    saved = []

    class _ProbePipe(BasePipeline):
        pipeline_id = "probe_pipe"

        def save_items(self, table, items):
            if mode["action"] == "fail":
                raise RuntimeError("sink down")
            if mode["action"] == "stale_fence":
                raise StaleFencingTokenError("fenced out")
            saved.extend(items)
            return True

    class _RowItem(Item):
        __table_name__ = "t_probe"

        def __init__(self, v):
            self.v = v

    ctx = RuntimeContext(
        RuntimeConfig(
            spider_name="cb_probe_leak",
            pipeline=PipelineConfig(
                sink_timeout_seconds=1.0,
                circuit_breaker_failure_threshold=1,
                circuit_breaker_recovery_seconds=0.08,
            ),
        ),
        queue=InMemoryLeaseQueue(),
        pipelines=[_ProbePipe()],
    )
    try:
        # Trip breaker OPEN
        with pytest.raises(RuntimeError, match="sink down"):
            ctx.commit_items(
                [_RowItem(1)],
                request_id="r1",
                lease_token="",
                committed_pipelines=set(),
            )
        assert ctx.sink_health()[0]["state"] == "open"

        # 1. Wait recovery -> HALF_OPEN probe aborts on stale fence / stop_event
        time.sleep(0.1)
        # Note: _SinkRouter skips chunk before execute_chunk if lease.is_stale, so simulate
        # StaleFencingTokenError AND stop_event inside HALF_OPEN probe!
        mode["action"] = "stale_fence"
        with pytest.raises(StaleFencingTokenError):
            ctx.commit_items(
                [_RowItem(2)],
                request_id="r2",
                lease_token="",
                committed_pipelines=set(),
            )

        # 2. Next probe hits stop_event before completion -> MUST still release probe!
        stop_ev = threading.Event()
        stop_ev.set()
        mode["action"] = "ok"
        with pytest.raises(RuntimeError, match="interrupted by shutdown"):
            ctx.commit_items(
                [_RowItem(3)],
                request_id="r3",
                lease_token="",
                committed_pipelines=set(),
                stop_event=stop_ev,
            )

        # 3. Healthy call MUST be admitted (NOT stuck in HALF_OPEN probe already in flight!)
        assert (
            ctx.commit_items(
                [_RowItem(4)],
                request_id="r4",
                lease_token="",
                committed_pipelines=set(),
            )
            is True
        )
        assert saved == [{"v": 4}]
        assert ctx.sink_health()[0]["state"] == "closed"
    finally:
        ctx.close()


# ===========================================================================
# P0-2 & P1: PartitionedQueueBackend stale parent fencing, cross-band dedup,
#            capacity-after-dedup, and partial claim error preservation
# ===========================================================================


def test_p0_partitioned_queue_stale_parent_fencing_cross_band_dedup_and_claim_safety(local_redis_review):
    _, client = local_redis_review
    client.flushdb()

    for q_kind in ("memory", "redis"):
        if q_kind == "memory":
            q = PartitionedQueueBackend.in_memory(
                num_partitions=4,
                governance=QueueGovernanceConfig(max_queue_size=4),
                enable_priority_fairness=True,
                high_priority_burst_limit=2,
            )
        else:
            client.flushdb()
            q = PartitionedQueueBackend.redis(
                "p0_part_check",
                num_partitions=4,
                redis_client=client,
                governance=QueueGovernanceConfig(max_queue_size=4),
                enable_priority_fairness=True,
                high_priority_burst_limit=2,
            )
        try:
            # 1. Stale parent MUST return 0 and NEVER enqueue child (same-shard OR cross-shard)
            assert q.enqueue("parent_1", '{"schema_version":2,"url":"https://example.com/p"}', priority=10) is True
            lease_a = q.claim("w_a", lease_seconds=0.05, count=1)[0]
            time.sleep(0.08)
            requeued, _ = q.reap_expired(retry_delay_seconds=0.0)
            assert requeued == 1
            lease_b = q.claim("w_b", lease_seconds=10.0, count=1)[0]

            # Try several child IDs spanning same-partition and cross-partition + high/normal bands
            for idx in range(8):
                cid = f"orphan_child_{idx}"
                prio = 10 if idx % 2 == 0 else 300
                res = q.enqueue_child_with_progress(
                    "parent_1",
                    cid,
                    f'{{"schema_version":2,"url":"https://example.com/c/{idx}"}}',
                    lease_token=lease_a.lease_token,
                    priority=prio,
                )
                assert res == 0
                assert q.is_active_or_dead(cid) is False

            # Even after live Worker B enqueues child_real, stale Worker A MUST still get 0 (not 2!)
            assert (
                q.enqueue_child_with_progress(
                    "parent_1",
                    "child_real",
                    '{"schema_version":2,"url":"https://example.com/c/real"}',
                    lease_token=lease_b.lease_token,
                    priority=300,
                )
                == 1
            )
            assert (
                q.enqueue_child_with_progress(
                    "parent_1",
                    "child_real",
                    '{"schema_version":2,"url":"https://example.com/c/real"}',
                    lease_token=lease_a.lease_token,
                    priority=300,
                )
                == 0
            )

            # 2. Cross-band dedup: enqueueing same request_id across high/normal bands returns False
            assert q.enqueue("cross_band_id", '{"schema_version":2,"url":"https://example.com/x"}', priority=10) is True
            assert q.enqueue("cross_band_id", '{"schema_version":2,"url":"https://example.com/x"}', priority=300) is False

            # 3. Fill queue to max_queue_size=4 -> duplicate & idempotent retries MUST NOT raise QueueFullError!
            assert q.enqueue("fill_4", '{"schema_version":2,"url":"https://example.com/4"}', priority=300) is True
            assert q.stats().active == 4
            assert q.enqueue("cross_band_id", '{"schema_version":2,"url":"https://example.com/x"}', priority=300) is False
            assert (
                q.enqueue_child_with_progress(
                    "parent_1",
                    "child_real",
                    '{"schema_version":2,"url":"https://example.com/c/real"}',
                    lease_token=lease_b.lease_token,
                    priority=300,
                )
                == 2
            )
            # Replaying non-existent DLQ when queue is full returns False (not QueueFullError)
            assert q.replay_dead_letter("nonexistent_dlq") is False
        finally:
            q.close()

    # 4. Partial claim preserves already-claimed leases if a later shard raises QueueConnectionError
    pq = PartitionedQueueBackend.in_memory(num_partitions=2, enable_priority_fairness=False)
    # Put one item in each partition
    for i in range(10):
        pq.enqueue(f"k_{i}", f'{{"schema_version":2,"url":"https://example.com/{i}"}}')
    broken_shard = pq._partitions[1]["all"]
    broken_shard.claim = MagicMock(side_effect=QueueConnectionError("shard 1 offline"))
    # Force cursor to start on partition 0
    pq._worker_cursors["w_partial"] = 0
    leases = pq.claim("w_partial", lease_seconds=10.0, count=20)
    assert len(leases) >= 1


# ===========================================================================
# P0-3: Supervisor never fake-stops live STOPPING run & kills locally-owned
#       worker when external record becomes terminal
# ===========================================================================


def test_p0_supervisor_no_fake_stop_and_terminates_fenced_terminal_worker():
    store = InMemoryRunStore()
    q = InMemoryCommandQueue()

    # Scenario A: Run owned by sup_a is STOPPING with active pid -> sup_b _handle_start MUST NOT mark STOPPED
    rec = RunRecord(
        run_id="run_live_stopping",
        spider_name="demo",
        status=RunStatus.STOPPING,
        supervisor_id="sup_a",
        host_id="host_a",
        pid=999999,
        owner_epoch=1,
        owner_lease_expires_at=time.time() + 60.0,
    )
    store.save(rec)
    sup_b = WorkerSupervisor(
        store,
        q,
        {"demo": "nonexistent:target"},
        supervisor_id="sup_b",
        host_id="host_b",
    )
    sup_b._handle_start(RunCommand(run_id="run_live_stopping", action="start"))
    after = store.get("run_live_stopping")
    assert after.status == RunStatus.STOPPING

    # Scenario B: Unregistered spider on sup_b MUST NOT clobber active RUNNING run owned by sup_a
    rec_run = RunRecord(
        run_id="run_other_spider",
        spider_name="other_spider",
        status=RunStatus.RUNNING,
        supervisor_id="sup_a",
        host_id="host_a",
        pid=888888,
        owner_epoch=1,
        owner_lease_expires_at=time.time() + 60.0,
    )
    store.save(rec_run)
    sup_b._handle_start(RunCommand(run_id="run_other_spider", action="start"))
    assert store.get("run_other_spider").status == RunStatus.RUNNING

    # Scenario C: claim_owner(allow_expired_takeover=True) rejects if pid is set!
    rec_exp_with_pid = RunRecord(
        run_id="run_exp_pid",
        spider_name="demo",
        status=RunStatus.RUNNING,
        supervisor_id="sup_dead",
        host_id="host_a",
        pid=777777,
        owner_epoch=1,
        owner_lease_expires_at=time.time() - 10.0,
    )
    store.save(rec_exp_with_pid)
    _, claimed = store.claim_owner(
        "run_exp_pid", "sup_b", "host_b", 30.0, allow_expired_takeover=True
    )
    assert claimed is False

    # Scenario D: Local worker still running while remote reconciler marked record FAILED (terminal)
    # -> _poll_owned_runs MUST terminate the local process instead of letting it run away!
    proc = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(30)"],
        start_new_session=(sys.platform != "win32"),
    )
    try:
        term_rec = RunRecord(
            run_id="run_fenced_term",
            spider_name="demo",
            status=RunStatus.FAILED,
            supervisor_id="sup_remote",
            host_id="host_remote",
            owner_epoch=2,
            finished_at=time.time(),
        )
        store.save(term_rec)
        sup_a = WorkerSupervisor(
            store,
            q,
            {"demo": "nonexistent:target"},
            supervisor_id="sup_a",
            host_id="host_a",
            grace_period_seconds=0.3,
        )
        sup_a._processes["run_fenced_term"] = proc
        sup_a._process_meta["run_fenced_term"] = {"owner_epoch": 1}

        sup_a._poll_owned_runs()
        proc.wait(timeout=3.0)
        assert proc.poll() is not None
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=2.0)


# ===========================================================================
# P0-4 & P1: MysqlReceiptStore SAVEPOINT partial duplicate + deadlock retry +
#            MysqlPipeline.update_items default & empty items
# ===========================================================================


def test_p0_mysql_receipt_savepoint_partial_dup_deadlock_retry_and_pipeline_defaults():
    # 1. MysqlReceiptStore: token > 0 with partial duplicate uses SAVEPOINT & retries 1213 deadlock
    executed_sqls = []
    deadlock_once = {"fired": False}
    business_reserved = []

    class _FakeCursor:
        def __init__(self):
            self._last_rows = []
            self._fence_val = 1

        def execute(self, sql, params=None):
            executed_sqls.append((sql, params))
            if "FOR UPDATE" in sql:
                if not deadlock_once["fired"]:
                    deadlock_once["fired"] = True
                    raise RuntimeError(1213, "Deadlock found when trying to get lock")
                self._last_rows = [(self._fence_val,)]
                return 1
            if "SELECT item_key FROM" in sql:
                self._last_rows = []
                return 0
            if "SAVEPOINT" in sql:
                return 0
            if "INSERT IGNORE INTO `strider_sink_receipts`" in sql:
                # k1 already exists (0), k2 is newly reserved (1)
                return 0 if params[2] == "k1" else 1
            return 1

        def executemany(self, sql, rows):
            executed_sqls.append((sql, rows))
            # Simulate partial duplicate: 1 of 2 inserted
            return 1

        def fetchone(self):
            return self._last_rows[0] if self._last_rows else None

        def fetchall(self):
            return list(self._last_rows)

    class _FakeConn:
        def commit(self):
            pass

        def rollback(self):
            pass

    class _FakeMysqlDB:
        def get_connection(self):
            return _FakeConn(), _FakeCursor()

        def close_connection(self, conn, cursor):
            pass

    store = MysqlReceiptStore(mysqldb=_FakeMysqlDB())
    status, reserved = store.execute_batch_in_transaction(
        run_id="r1",
        request_id="req1",
        item_keys=["k1", "k2"],
        pipeline_name="p",
        fencing_token=2,
        business_fn=lambda conn, cur, idxs: business_reserved.extend(idxs),
    )
    assert status == "recorded"
    assert reserved == [1]  # ONLY k2 (index 1), NEVER duplicate k1!
    assert business_reserved == [1]
    assert deadlock_once["fired"] is True
    # Verify SELECT ... FOR UPDATE ran BEFORE any INSERT IGNORE on fence table
    first_fence_sql = next(sql for sql, _ in executed_sqls if "strider_task_fences" in sql)
    assert first_fence_sql.startswith("SELECT fencing_token FROM")

    # 2. MysqlPipeline: default update_keys=() and empty items=[] safety
    captured = []

    class _CapDB:
        def add_batch(self, sql, datas):
            captured.append((sql, datas))
            return len(datas) * 2

        def close(self):
            pass

    pipe = MysqlPipeline(db=_CapDB())
    assert pipe.save_items("orders", []) is True
    assert pipe.update_items("orders", []) is True
    assert captured == []

    assert pipe.update_items("orders", [{"id": 1, "name": "alice"}]) is True
    assert len(captured) == 1
    assert "typing.Tuple" not in captured[0][0]
    assert "`name`=values(`name`)" in captured[0][0]


# ===========================================================================
# P1: Custom sink affinity, WorkerParser.open() error nack, fingerprint_policy
#     default, PlaywrightDownloader isolated pool close
# ===========================================================================


def test_p1_custom_sink_affinity_parser_open_nack_fp_policy_and_playwright_pool(monkeypatch):
    # 1. Same custom BasePipeline routed across different positions stays strictly single-threaded
    threads_seen = set()

    class _SingleThreadCustomPipe(BasePipeline):
        def save_items(self, table, items):
            threads_seen.add(threading.get_ident())
            return True

    shared_custom = _SingleThreadCustomPipe()
    other_custom = _SingleThreadCustomPipe()
    shared_custom.pipeline_id = "shared"
    other_custom.pipeline_id = "other"

    class _RoutedItem(Item):
        __table_name__ = "t_aff"

        def __init__(self, v, pipes):
            self.v = v
            self.pipelines = pipes

    ctx = RuntimeContext(
        RuntimeConfig(
            spider_name="aff_test",
            pipeline=PipelineConfig(allow_legacy_item_pipelines=True),
        ),
        queue=InMemoryLeaseQueue(),
        pipelines=[],
    )
    try:
        assert ctx.commit_items([_RoutedItem(1, [shared_custom])], request_id="r1", lease_token="", committed_pipelines=set()) is True
        assert ctx.commit_items([_RoutedItem(2, [other_custom, shared_custom])], request_id="r2", lease_token="", committed_pipelines=set()) is True
        # shared_custom must have only 1 dedicated worker thread even though idx/route_label differed
        assert len(ctx._sink_router._custom_workers) == 2
        assert len(threads_seen) <= 2
    finally:
        ctx.close()

    # 2. WorkerParser.open() raising still nacks lease into DLQ (never leaks lease)
    class _FailingOpenWorker(WorkerParser):
        def open(self):
            raise RuntimeError("worker init failed")

        def parse(self, request, response):
            return []

    class _FailingOpenRun(RunParser):
        name = "fail_open_run"
        worker_parser_cls = _FailingOpenWorker

        def seed(self):
            yield Request("https://example.com/fail_open")

    q_open = InMemoryLeaseQueue()
    ctx_open = RuntimeContext(
        RuntimeConfig(
            spider_name="fail_open_test",
            thread_count=1,
            retry=RetryConfig(max_retries=0, retry_delay_seconds=0.0, lease_seconds=30.0),
        ),
        queue=q_open,
        parser_registry=ParserRegistry([_FailingOpenRun()]),
        pipelines=[],
        downloader_factory=lambda use_session: _StubDL(),
    )
    ex_open = RuntimeExecutor(ctx_open)
    ex_open.run_blocking(seed=True)
    assert ex_open.result is not None
    assert ex_open.result.execution_status == "succeeded"
    assert ex_open.result.delivery_status == "failed"
    assert ex_open.status == "failed"
    assert q_open.stats().processing == 0
    assert q_open.stats().dead == 1
    assert ctx_open.failed_count == 1

    # 3. deserialize_request_v2 accepts fingerprint_policy omitting include_headers
    payload = safe_dumps(
        {
            "schema_version": 2,
            "url": "https://example.com/fp",
            "fingerprint_policy": {"include_method": True},
        }
    )
    req = deserialize_request_v2(payload)
    assert req.fingerprint_policy.include_method is True
    assert req.fingerprint_policy.include_headers == ()

    # 4. PlaywrightDownloader & SeleniumDownloader with use_global_setting=False are isolated
    #    and ParserWorker._close_owned_resources closes PlaywrightDownloader._inst_pool
    class _FakeDriver:
        def __init__(self, **kwargs):
            self.kwargs = kwargs
            self.closed = False

        def quit(self):
            self.closed = True

    injected_stubs = False
    added_modules = []
    try:
        from strider.network.downloader._playwright import PlaywrightDownloader
        from strider.network.downloader._selenium import SeleniumDownloader
    except ModuleNotFoundError:
        injected_stubs = True
        pw_drv_mod = types.ModuleType("strider.utils.webdriver.playwright_driver")
        pw_drv_mod.PlaywrightDriver = _FakeDriver
        sel_drv_mod = types.ModuleType("strider.utils.webdriver.selenium_driver")
        sel_drv_mod.SeleniumDriver = _FakeDriver
        monkeypatch.setitem(sys.modules, "strider.utils.webdriver.playwright_driver", pw_drv_mod)
        monkeypatch.setitem(sys.modules, "strider.utils.webdriver.selenium_driver", sel_drv_mod)
        for mod_name in (
            "strider.utils.webdriver",
            "strider.utils.webdriver.webdriver_pool",
            "strider.network.downloader._playwright",
            "strider.network.downloader._selenium",
        ):
            if mod_name not in sys.modules:
                added_modules.append(mod_name)
        PlaywrightDownloader = importlib.import_module(
            "strider.network.downloader._playwright"
        ).PlaywrightDownloader
        SeleniumDownloader = importlib.import_module(
            "strider.network.downloader._selenium"
        ).SeleniumDownloader

    try:
        pw1 = PlaywrightDownloader(config={"headless": True}, use_global_setting=False)
        pw2 = PlaywrightDownloader(config={"headless": False}, use_global_setting=False)
        assert pw1._webdriver_pool is not pw2._webdriver_pool
        sel1 = SeleniumDownloader(config={"headless": True}, use_global_setting=False)
        sel2 = SeleniumDownloader(config={"headless": False}, use_global_setting=False)
        assert sel1._webdriver_pool is not sel2._webdriver_pool
        assert sel1._webdriver_pool is not pw1._webdriver_pool
        assert sel1._webdriver_pool.driver_cls.__name__ in ("SeleniumDriver", "_FakeDriver")
        # Calling close_all on fresh SeleniumDownloader does not create a pool
        sel_unused = SeleniumDownloader(use_global_setting=False)
        sel_unused.close_all()
        assert sel_unused._inst_pool is None

        # Verify ParserWorker._close_owned_resources closes PlaywrightDownloader._inst_pool
        pw_close = PlaywrightDownloader(config={"headless": True}, use_global_setting=False)
        pw_pool = pw_close._webdriver_pool
        fake_drv = _FakeDriver()
        pw_pool.driver = fake_drv
        pw_pool.driver_count = 1
        ctx_pw = RuntimeContext(RuntimeConfig(spider_name="pw_close_test"), queue=InMemoryLeaseQueue(), pipelines=[])
        try:
            worker = ParserWorker("w_pw", ctx_pw, threading.Event())
            worker._render_downloader = pw_close
            worker._close_owned_resources()
            assert fake_drv.closed is True
            assert pw_pool.driver is None
        finally:
            ctx_pw.close()
    finally:
        if injected_stubs:
            for mod_name in reversed(added_modules):
                sys.modules.pop(mod_name, None)


# ===========================================================================
# P1: RedisRunStore preserves empty lists & 64-bit ints in parameters,
#     Lua CAS transition, Cluster server_time, Linux zombie & signal safety
# ===========================================================================


def test_p1_redis_run_store_parameters_fidelity_cluster_time_and_process_safety(local_redis_review, monkeypatch):
    _, client = local_redis_review
    client.flushdb()

    store = RedisRunStore(client, namespace="p1_fidelity")
    snowflake = 7234567890123456789
    orig_params = {
        "empty_list": [],
        "nested": {"items": [], "id": snowflake},
        "snowflake": snowflake,
    }
    rec = RunRecord(
        run_id="run_fidelity_1",
        spider_name="demo",
        parameters=orig_params,
    )
    store.create_run_record(rec)
    claimed, ok = store.claim_owner("run_fidelity_1", "sup1", "h1", 30.0, activation_token="tok1")
    assert ok is True
    assert claimed.parameters == orig_params
    assert isinstance(claimed.parameters["empty_list"], list)
    assert isinstance(claimed.parameters["snowflake"], int)
    assert claimed.parameters["snowflake"] == snowflake

    # Lua CAS transition works without WATCH/MULTI and preserves parameters identically
    updated, changed = store.transition(
        "run_fidelity_1",
        expected_statuses=(RunStatus.RUNNING,),
        updater=lambda r: setattr(r, "status", RunStatus.STOPPING),
    )
    assert changed is True
    assert updated.parameters == orig_params

    # Single-slot Lua TIME works on both real Redis and RedisCluster (never calls raw client.time())
    assert store.server_time() > 1_600_000_000.0
    fake_cluster_client = MagicMock()
    script_mock = MagicMock(return_value=[1700000000, 500000])
    fake_cluster_client.register_script.return_value = script_mock
    cluster_store = RedisRunStore(fake_cluster_client, namespace="cluster_t")
    assert cluster_store.server_time() == pytest.approx(1700000000.5)
    fake_cluster_client.time.assert_not_called()

    # Linux zombie process ("Z") is treated as NOT running
    fake_stat = "12345 (python3) Z 1 12345 12345 0 -1 0 0 0 0 0 0 0 0 0 20 0 1 0 100 0 0"
    real_open = open

    class _FakeProcFile:
        def __init__(self, text):
            self._text = text

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def read(self):
            return self._text

    def _mock_open(path, *a, **kw):
        if str(path) == "/proc/12345/stat":
            return _FakeProcFile(fake_stat)
        return real_open(path, *a, **kw)

    monkeypatch.setattr("builtins.open", _mock_open)
    assert _get_linux_process_identity(12345) is None

    # identity_unavailable defers termination instead of falsely returning True (exited)
    sup = WorkerSupervisor(InMemoryRunStore(), InMemoryCommandQueue(), {}, supervisor_id="s1")
    monkeypatch.setattr(
        "strider.control.execution.verify_worker_process",
        lambda *a, **kw: (False, "identity_unavailable"),
    )
    assert sup._terminate_orphaned_pid(55555, "run_x", expected_birth_time=100.0) is False

    # AST check: worker_entry._handle_signal is strictly lock-free (no Event.set / log calls)
    worker_src = Path(__file__).resolve().parent.parent / "strider" / "control" / "worker_entry.py"
    tree = ast.parse(worker_src.read_text(encoding="utf-8"))
    sig_fns = [
        n
        for n in ast.walk(tree)
        if isinstance(n, ast.FunctionDef) and n.name == "_handle_signal"
    ]
    assert len(sig_fns) == 1
    calls = [n for n in ast.walk(sig_fns[0]) if isinstance(n, ast.Call)]
    assert calls == [], f"_handle_signal must not invoke functions/locks: {calls}"


# ===========================================================================
# P1: TaskBatchRunner skip-claim safety, dispatch retry cap, reaper orphan
#     reconciliation, start_monitor_task MigrationError, shared redis_key,
#     and legacy AirSpider ItemBuffer retry
# ===========================================================================


def test_p1_task_batch_runner_safety_default_v2_compat_and_legacy_air_buffer(monkeypatch):
    # 1. TaskBatchRunner with min_task_count=1 does NOT exit prematurely when claim is skipped
    src = InMemoryTaskSource(
        [
            {"id": "t1", "url": "https://example.com/1"},
            {"id": "t2", "url": "https://example.com/2"},
            {"id": "t3", "url": "https://example.com/3"},
        ]
    )
    seen = []

    class SkipClaimTaskSpider(TaskSpider):
        __custom_setting__ = dict(ITEM_PIPELINES=[])

        def start_requests(self, task):
            yield Request(task["url"], tid=task["id"])

        def parse(self, request, response):
            seen.append(request.tid)

    sp = SkipClaimTaskSpider(
        task_source=src,
        queue_backend="memory",
        min_task_count=1,
        task_limit=1,
        check_task_interval=0.01,
        thread_count=2,
        pipelines=[],
        downloader_factory=lambda use_session: _StubDL(),
    )
    sp.run()
    assert sorted(seen) == ["t1", "t2", "t3"]
    assert src.task_counts()["done"] == 3

    # 2. Deterministic error in start_requests(task) hits dispatch retry cap -> permanent state=-1
    bad_src = InMemoryTaskSource([{"id": "bad1", "url": "x"}], max_retries=10)

    class BrokenSeedTaskSpider(TaskSpider):
        __custom_setting__ = dict(ITEM_PIPELINES=[], SPIDER_MAX_RETRY_TIMES=1)

        def start_requests(self, task):
            raise KeyError("missing_required_col")

    bad_sp = BrokenSeedTaskSpider(
        task_source=bad_src,
        queue_backend="memory",
        check_task_interval=0.01,
        thread_count=1,
        pipelines=[],
        downloader_factory=lambda use_session: _StubDL(),
    )
    bad_sp.run()
    assert bad_src.get_state("bad1") == -1

    # 2b. Request expired & dead-lettered by reaper is reconciled instead of deadlocking cycle
    reap_src = InMemoryTaskSource([{"id": "reap_t1", "url": "https://example.com/slow_reap"}])

    class SlowReapParser(BaseParser):
        def start_requests(self, task):
            yield Request(task["url"], tid=task["id"])

        def parse(self, request, response):
            return []

    class _SlowOnceDL:
        manages_transport_defaults = True

        def open(self, ctx=None):
            pass

        def download(self, request):
            time.sleep(0.28)
            return Response(url=request.url, status_code=200, content=b"late")

        def close(self):
            pass

    class _NoRenewQueue(InMemoryLeaseQueue):
        def renew(self, request_id, lease_token, lease_seconds):
            return False

    reap_q = _NoRenewQueue()
    reap_runner = TaskBatchRunner(
        RuntimeConfig(
            spider_name="reap_orphan_test",
            thread_count=1,
            retry=RetryConfig(
                max_retries=0,
                retry_delay_seconds=0.0,
                lease_seconds=0.12,
                reap_interval_seconds=0.03,
            ),
        ),
        parser_registry=ParserRegistry([SlowReapParser()]),
        task_source=reap_src,
        queue=reap_q,
        pipelines=[],
        downloader_factory=lambda use_session: _SlowOnceDL(),
        check_task_interval=0.02,
    )
    reap_runner.run_blocking()
    assert reap_q.stats().dead == 1
    assert reap_src.get_state("reap_t1") == -1

    # 3. start_monitor_task() under default Runtime V2: Spider seeds Queue V2 cleanly,
    #    while TaskSpider & BatchSpider raise explicit MigrationError (never AttributeError/loop)
    mon_q = InMemoryLeaseQueue()

    class MonitorSeedSpider(Spider):
        __custom_setting__ = dict(ITEM_PIPELINES=[])

        def start_requests(self):
            yield Request("https://example.com/mon_seed")

    MonitorSeedSpider(queue=mon_q, pipelines=[]).start_monitor_task()
    assert mon_q.stats().ready == 1

    with pytest.raises(MigrationError, match="start_monitor_task"):
        TaskSpider(task_source=InMemoryTaskSource(), queue_backend="memory").start_monitor_task()
    with pytest.raises(MigrationError, match="start_monitor_task"):
        BatchSpider(
            task_source=InMemoryTaskSource(),
            batch_coordinator=InMemoryBatchCoordinator("b"),
            queue_backend="memory",
        ).start_monitor_task()

    # 4. D19: Explicit redis_key only sets namespace; strict_run_id stays True unless explicitly disabled
    shared_sp = Spider(redis_key="shared_queue_key", queue_backend="memory")
    assert shared_sp._v2_strict_run_id is True
    shared_opt_out = Spider(
        redis_key="shared_queue_key", queue_backend="memory", strict_run_id=False
    )
    assert shared_opt_out._v2_strict_run_id is False
    isolated_sp = Spider(queue_backend="memory")
    assert isolated_sp._v2_strict_run_id is True
    pinned_sp = Spider(redis_key="shared_queue_key", run_id="run_explicit", queue_backend="memory")
    assert pinned_sp._v2_strict_run_id is True

    # 5. Legacy AirSpider(use_runtime_v2=False) retries failed items in-memory (NOT touching Redis!)
    monkeypatch.setattr(setting, "ITEM_PIPELINES", [])
    monkeypatch.setattr(setting, "ITEM_FILTER_ENABLE", False)
    monkeypatch.setattr(setting, "EXPORT_DATA_MAX_RETRY_TIMES", 2)
    monkeypatch.setattr(setting, "EXPORT_DATA_MAX_FAILED_TIMES", 100)

    class MyLegacyAir(AirSpider):
        __custom_setting__ = dict(ITEM_PIPELINES=[])

    legacy_air = MyLegacyAir(thread_count=1, use_runtime_v2=False)
    assert legacy_air._item_buffer._is_air_spider is True

    attempts = {"n": 0}
    air_saved = []

    class _FlakyAirPipe(BasePipeline):
        def save_items(self, table, items):
            attempts["n"] += 1
            if attempts["n"] == 1:
                return False
            air_saved.extend(items)
            return True

    class _AirRow(Item):
        __table_name__ = "t_air"

        def __init__(self, x):
            self.x = x

    legacy_air._item_buffer._pipelines = [_FlakyAirPipe()]
    legacy_air._item_buffer.put_item(_AirRow(42))
    legacy_air._item_buffer.flush()
    assert len(legacy_air._item_buffer._get_air_retry_batches()) == 1
    legacy_air._item_buffer.flush()
    assert air_saved == [{"x": 42}]
    assert legacy_air._item_buffer.get_items_count() == 0
