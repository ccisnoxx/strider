# -*- coding: utf-8 -*-
"""
Dedicated regression tests covering all findings from the final 4-way read-only review:
- P0: MySQL 8 integration test class name (no leading underscore) & SSCursor EOF draining
- P1: Fernet-encrypted deterministic result_digest, Sink Future.cancel race,
      KeyboardInterrupt graceful shutdown, RedisCluster dict startup_nodes + SSL,
      TaskBatchRunner child resurrection race, RedisTaskSource stable dispatch retry cap,
      per-attempt explicit task state cleanup, and REDIS_KEY strict_run_id default
- P2/P3: Declared-KEYS purge_dead_progress Lua, PartitionedQueue empty lease_token /
      expired replay / validation parity, LeaseRenewer backoff & post-stop guard,
      macOS POSIX zombie detection, Supervisor cleanup/retry/poll guards,
      InMemoryCommandQueue delayed wakeup, Flask /health unauth rate limit,
      DebugSpider cross-call isolation, MysqlTaskSource LIKE '%' escaping,
      MysqlBatchCoordinator fail-closed GET_LOCK, and pre-start context cleanup.
"""

import ast
import os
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

from strider import (
    BatchSpider,
    InMemoryBatchCoordinator,
    InMemoryTaskSource,
    Item,
    PartitionedQueueBackend,
    Request,
    Response,
    Spider,
    TaskSpider,
)
from strider.control.flask_app import create_control_app
from strider.control.models import RunCommand, RunRecord, RunStatus
from strider.control.process_identity import verify_worker_process
from strider.control.service import RunService
from strider.control.store import (
    InMemoryCommandQueue,
    InMemoryRunStore,
    RedisRunStore,
)
from strider.control.supervisor import WorkerSupervisor
from strider.core.base_parser import BaseParser
from strider.core.runtime import (
    PipelineConfig,
    RetryConfig,
    RuntimeConfig,
    RuntimeContext,
    RuntimeExecutor,
    _PerSinkWorker,
)
from strider.core.serialization import ParserRegistry, safe_dumps
from strider.core.task_runtime import (
    MysqlBatchCoordinator,
    MysqlTaskSource,
    RedisTaskSource,
    TaskBatchRunner,
)
from strider.pipelines import BasePipeline
from strider.pipelines.receipt import MysqlReceiptStore
from strider.queue.base import (
    InMemoryLeaseQueue,
    LeaseRenewer,
    QueueGovernanceConfig,
    QueueLimitError,
)
from strider.queue.redis_lease import RedisLeaseQueue
from strider.utils.redact import QueueFieldEncryptor


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(scope="module")
def local_redis_final():
    redis_bin = shutil.which("redis-server")
    if not redis_bin:
        pytest.skip("redis-server not available in PATH")
    port = _find_free_port()
    tmpdir = tempfile.mkdtemp(prefix="strider_final_redis_")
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
        proc.kill()
        shutil.rmtree(tmpdir, ignore_errors=True)
        pytest.fail("redis-server failed to start for final review tests")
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
        except subprocess.TimeoutExpired:
            proc.kill()
        shutil.rmtree(tmpdir, ignore_errors=True)


class _StubDL:
    manages_transport_defaults = True

    def open(self, ctx=None):
        pass

    def download(self, request):
        return Response(url=request.url, status_code=200, content=b"ok")

    def close(self):
        pass


# ===========================================================================
# 1. MySQL 8 integration P0 + SSCursor EOF draining + LIKE '%' + fail-closed lock
# ===========================================================================


def test_final_p0_mysql8_test_names_ss_cursor_drain_like_escape_and_lock():
    # 1. Verify NO Spider/Parser class in tests/test_mysql8_integration.py starts with '_'
    mysql_test_path = Path(__file__).resolve().parent / "test_mysql8_integration.py"
    tree = ast.parse(mysql_test_path.read_text(encoding="utf-8"))
    for node in ast.walk(tree):
        if isinstance(node, ast.ClassDef):
            base_names = [
                b.id if isinstance(b, ast.Name) else getattr(b, "attr", "")
                for b in node.bases
            ]
            if any(b in ("Spider", "AirSpider", "TaskSpider", "BatchSpider", "BaseParser") for b in base_names):
                assert not node.name.startswith("_"), (
                    f"Parser/Spider test class {node.name!r} must not start with '_'"
                )

    # 2. MysqlReceiptStore drains SSCursor (fetchall called after non-None fetchone)
    fetchall_calls = []

    class _SSFakeCursor:
        def __init__(self, row_val):
            self._row = row_val
            self._consumed = False

        def execute(self, sql, params=None):
            self._consumed = False
            return 1

        def fetchone(self):
            return self._row

        def fetchall(self):
            fetchall_calls.append(True)
            self._consumed = True
            return []

    class _SSFakeDB:
        def get_connection(self):
            return MagicMock(), _SSFakeCursor((1,))

        def close_connection(self, conn, cur):
            pass

    store = MysqlReceiptStore(mysqldb=_SSFakeDB())
    assert store.check_fence("r1", "req1", 1) is True
    assert store.is_committed("r1", "req1", "k1", "p1") is True
    assert len(fetchall_calls) == 2

    # 3. MysqlBatchCoordinator.open_batch fails closed when GET_LOCK returns NULL
    class _NullLockCursor:
        def __init__(self):
            self._last_sql = ""

        def execute(self, sql, params=None):
            self._last_sql = sql
            return 1

        def fetchone(self):
            return (None,)

        def fetchall(self):
            if "INFORMATION_SCHEMA.COLUMNS" in self._last_sql:
                return [("id",), ("batch_name",), ("batch_date",), ("finished_at",)]
            return []

    class _NullLockDB:
        def execute(self, sql):
            return 1

        def get_connection(self):
            return MagicMock(), _NullLockCursor()

        def close_connection(self, conn, cur):
            pass

    coord = MysqlBatchCoordinator("it_batch_tab", "bname", mysqldb=_NullLockDB())
    with pytest.raises(TimeoutError, match="failed acquiring advisory lock"):
        coord.open_batch()

    # 4. MysqlTaskSource.claim_tasks escapes '%' in task_condition (e.g. LIKE 'https://%')
    executed = []

    class _LikeCursor:
        def __init__(self):
            self._last_sql = ""

        def execute(self, sql, params=None):
            self._last_sql = sql
            # Simulate PyMySQL's `sql % params` formatting!
            formatted = sql % params if params is not None else sql
            executed.append(formatted)
            return 0

        def fetchall(self):
            if "INFORMATION_SCHEMA.COLUMNS" in self._last_sql:
                return [(c,) for c in MysqlTaskSource.LEASE_COLUMNS]
            return []

    class _LikeDB:
        def get_connection(self):
            return MagicMock(), _LikeCursor()

        def close_connection(self, conn, cur):
            pass

    src = MysqlTaskSource(
        "it_tasks",
        ["id", "url"],
        task_condition="url LIKE 'https://%'",
        mysqldb=_LikeDB(),
    )
    assert src.claim_tasks(limit=5) == []
    assert any("LIKE 'https://%'" in s and "LIMIT 5" in s for s in executed)


# ===========================================================================
# 2. Runtime P1/P2/P3: encrypted result_digest, Future.cancel race,
#    KeyboardInterrupt graceful stop, failed_request return check, WebDriverPool
# ===========================================================================


def test_final_p1_runtime_encrypted_digest_future_cancel_sigint_and_webdriver_pool(monkeypatch):
    # 1. Fernet field_encryptor + non-replayable task (custom pipeline) retries with IDENTICAL result_digest
    enc = QueueFieldEncryptor(QueueFieldEncryptor.generate_key())
    flaky_calls = {"a": 0, "b": 0}
    saved_a, saved_b = [], []

    class _PipeA(BasePipeline):
        pipeline_id = "pipe_a"

        def save_items(self, table, items):
            flaky_calls["a"] += 1
            saved_a.extend(items)
            return True

    class _PipeB(BasePipeline):
        pipeline_id = "pipe_b"

        def save_items(self, table, items):
            flaky_calls["b"] += 1
            if flaky_calls["b"] == 1:
                return False  # Force retry after PipeA already committed!
            saved_b.extend(items)
            return True

    pipe_a, pipe_b = _PipeA(), _PipeB()

    class _CustomItem(Item):
        __table_name__ = "t_enc"

        def __init__(self, v):
            self.v = v
            self.pipelines = [pipe_a, pipe_b]

    class EncRetryParser(BaseParser):
        def start_requests(self):
            yield Request("https://example.com/root", headers={"Authorization": "Bearer secret"})

        def parse(self, request, response):
            if request.url.endswith("/root"):
                # Sensitive header -> Fernet ciphertext differs on every serialization!
                yield Request(
                    "https://example.com/child",
                    headers={"Authorization": "Bearer child_tok"},
                )
                yield _CustomItem("row1")

    q_enc = InMemoryLeaseQueue(field_encryptor=enc)
    ctx_enc = RuntimeContext(
        RuntimeConfig(
            spider_name="enc_retry_digest",
            thread_count=1,
            retry=RetryConfig(max_retries=2, retry_delay_seconds=0.0, lease_seconds=30.0),
            pipeline=PipelineConfig(allow_legacy_item_pipelines=True),
            result_conflict_policy="dead_letter",
        ),
        queue=q_enc,
        parser_registry=ParserRegistry([EncRetryParser()]),
        pipelines=[],
        downloader_factory=lambda use_session: _StubDL(),
        field_encryptor=enc,
    )
    ex_enc = RuntimeExecutor(ctx_enc)
    ex_enc.run_blocking(seed=True)
    assert ex_enc.status == "succeeded"
    assert q_enc.stats().dead == 0
    assert saved_a == [{"v": "row1"}]
    assert saved_b == [{"v": "row1"}]

    # 2. _PerSinkWorker._run() survives concurrent future.cancel() without InvalidStateError or killing worker
    entered = threading.Event()
    release = threading.Event()
    written = []

    class _SlowThenFastPipe(BasePipeline):
        pipeline_id = "cancel_pipe"

        def save_items(self, table, items):
            if items[0]["v"] == "slow":
                entered.set()
                release.wait(timeout=2.0)
                raise RuntimeError("transient slow failure")
            written.extend(items)
            return True

    q_sink = InMemoryLeaseQueue()
    sink_worker = _PerSinkWorker(
        _SlowThenFastPipe(),
        sink_id="cancel_pipe",
        thread_name="cancel-pipe-sink",
        timeout_seconds=0.05,
        retry_attempts=0,
        failure_threshold=10,
    )
    try:
        with pytest.raises(Exception):
            sink_worker.execute_chunk(
                op="add",
                table="t",
                chunk=[{"v": "slow"}],
                update_keys=(),
                request_id="r_slow",
                lease_token="",
                progress_key="pk1",
                queue=q_sink,
            )
        release.set()
        # Sink worker thread MUST still be alive and handle the next chunk cleanly!
        assert (
            sink_worker.execute_chunk(
                op="add",
                table="t",
                chunk=[{"v": "fast"}],
                update_keys=(),
                request_id="r_fast",
                lease_token="",
                progress_key="pk2",
                queue=q_sink,
            )
            is True
        )
        assert written == [{"v": "fast"}]

        # execute_chunk with stop_event already set does NOT enqueue or run sink when queue is non-full
        stop_ev = threading.Event()
        stop_ev.set()
        with pytest.raises(RuntimeError, match="interrupted by shutdown"):
            sink_worker.execute_chunk(
                op="add",
                table="t",
                chunk=[{"v": "should_not_run"}],
                update_keys=(),
                request_id="r_stop",
                lease_token="",
                progress_key="pk3",
                queue=q_sink,
                stop_event=stop_ev,
            )
        assert written == [{"v": "fast"}]
    finally:
        th = sink_worker.begin_close()
        if th is not None:
            th.join(timeout=2.0)

    # 3. RuntimeExecutor.run_blocking() handles KeyboardInterrupt cleanly (joins workers, sets stopped)
    main_thread = threading.current_thread()
    worker_started = threading.Event()
    interrupt_fired = threading.Event()

    class SlowInterruptParser(BaseParser):
        def start_requests(self):
            yield Request("https://example.com/slow")

        def parse(self, request, response):
            worker_started.set()
            interrupt_fired.wait(timeout=2.0)
            return []

    q_ki = InMemoryLeaseQueue()
    ctx_ki = RuntimeContext(
        RuntimeConfig(spider_name="ki_test", thread_count=1, grace_period_seconds=2.0),
        queue=q_ki,
        parser_registry=ParserRegistry([SlowInterruptParser()]),
        pipelines=[],
        downloader_factory=lambda use_session: _StubDL(),
    )
    ex_ki = RuntimeExecutor(ctx_ki)
    orig_wait = ex_ki._stop_event.wait

    def _interrupt_wait(timeout=None):
        if (
            threading.current_thread() is main_thread
            and worker_started.is_set()
            and not interrupt_fired.is_set()
        ):
            interrupt_fired.set()
            raise KeyboardInterrupt()
        return orig_wait(timeout)

    monkeypatch.setattr(ex_ki._stop_event, "wait", _interrupt_wait)
    with pytest.raises(KeyboardInterrupt):
        ex_ki.run_blocking(seed=True)
    assert ex_ki.status == "stopped"
    assert all(not w.is_alive() for w in ex_ki._workers)

    # 4. failed_request hook records status="failed" if fallback pipeline returns False
    hook_events = []

    class _RejectPipe(BasePipeline):
        def save_items(self, table, items):
            return False

    class _FallbackItem(Item):
        __table_name__ = "t_fb"

        def __init__(self, v):
            self.v = v

    class FailHookParser(BaseParser):
        def start_requests(self):
            yield Request("https://example.com/fail_fb")

        def parse(self, request, response):
            raise RuntimeError("boom")

        def failed_request(self, request, response, e):
            yield _FallbackItem("x")

    ctx_fb = RuntimeContext(
        RuntimeConfig(
            spider_name="fb_hook_test",
            thread_count=1,
            retry=RetryConfig(max_retries=0, retry_delay_seconds=0.0, lease_seconds=30.0),
        ),
        queue=InMemoryLeaseQueue(),
        parser_registry=ParserRegistry([FailHookParser()]),
        pipelines=[_RejectPipe()],
        downloader_factory=lambda use_session: _StubDL(),
        hook_event_sink=hook_events.append,
    )
    RuntimeExecutor(ctx_fb).run_blocking(seed=True)
    fb_evs = [ev for ev in hook_events if ev.hook_type == "failed_request"]
    assert len(fb_evs) == 1
    assert fb_evs[0].status == "failed"

    # 5. IsolatedWebDriverPool.remove() & close() clean state even when driver.quit() raises
    class _CrashDriver:
        def __init__(self, **kwargs):
            self.quit_called = False

        def quit(self):
            self.quit_called = True
            raise RuntimeError("browser crashed")

    # Import IsolatedWebDriverPool cleanly even without selenium installed
    injected = False
    added = []
    try:
        from strider.utils.webdriver.webdriver_pool import IsolatedWebDriverPool
    except ModuleNotFoundError:
        injected = True
        sel_mod = types.ModuleType("strider.utils.webdriver.selenium_driver")
        sel_mod.SeleniumDriver = _CrashDriver
        pw_mod = types.ModuleType("strider.utils.webdriver.playwright_driver")
        pw_mod.PlaywrightDriver = _CrashDriver
        monkeypatch.setitem(sys.modules, "strider.utils.webdriver.selenium_driver", sel_mod)
        monkeypatch.setitem(sys.modules, "strider.utils.webdriver.playwright_driver", pw_mod)
        for m in ("strider.utils.webdriver", "strider.utils.webdriver.webdriver_pool"):
            if m not in sys.modules:
                added.append(m)
        import importlib

        IsolatedWebDriverPool = importlib.import_module(
            "strider.utils.webdriver.webdriver_pool"
        ).IsolatedWebDriverPool
    try:
        pool_ts = IsolatedWebDriverPool(driver_cls=_CrashDriver, thread_safe=True)
        d_ts = pool_ts.get()
        assert pool_ts.driver_count == 1
        with pytest.raises(RuntimeError, match="browser crashed"):
            pool_ts.remove(d_ts)
        assert pool_ts.driver is None
        assert pool_ts.driver_count == 0

        pool_q = IsolatedWebDriverPool(pool_size=2, driver_cls=_CrashDriver, thread_safe=False)
        d1 = pool_q.get()
        d2 = pool_q.get()
        pool_q.put(d1)
        pool_q.put(d2)
        pool_q.close()  # Must NOT abort loop on first crash; quits both & resets count to 0
        assert d1.quit_called and d2.quit_called
        assert pool_q.driver_count == 0
    finally:
        if injected:
            for m in reversed(added):
                sys.modules.pop(m, None)


# ===========================================================================
# 3. Control Plane P1/P2/P3: RedisCluster dict startup_nodes + SSL, macOS zombie,
#    _handle_start cleanup/retry, _poll_owned_runs fault isolation, CommandQueue
#    delayed wakeup, RedisRunStore status filtering & /health unauth rate limit
# ===========================================================================


def test_final_p1_control_plane_cluster_zombie_supervisor_store_and_flask(
    local_redis_final, monkeypatch
):
    _, client = local_redis_final
    client.flushdb()

    # 1. _extract_worker_store_config handles dict[str, ClusterNode] + SSLConnection (rediss://)
    class _SSLConnection:
        pass

    node1 = types.SimpleNamespace(host="10.0.0.1", port=7000)
    node2 = types.SimpleNamespace(host="10.0.0.2", port=7001)
    fake_cluster = MagicMock()
    fake_cluster.connection_pool = None
    fake_cluster.nodes_manager = types.SimpleNamespace(
        startup_nodes={"10.0.0.1:7000": node1, "10.0.0.2:7001": node2},
        connection_kwargs={"password": "pw", "connection_class": _SSLConnection},
    )
    fake_cluster.register_script.return_value = MagicMock()
    cluster_store = RedisRunStore(fake_cluster, namespace="cls_ns")
    sup_cls = WorkerSupervisor(cluster_store, InMemoryCommandQueue(), {}, supervisor_id="s_cls")
    extracted = sup_cls._extract_worker_store_config()
    assert extracted is not None
    assert len(extracted["cluster_nodes"]) == 2
    assert extracted["ssl"] is True
    assert extracted["password"] == "pw"

    # 2. macOS/POSIX zombie returns (False, "not_running"), NEVER "identity_unavailable"
    monkeypatch.setattr("strider.control.process_identity.pid_is_alive", lambda pid: True)
    monkeypatch.setattr(
        "strider.control.process_identity.subprocess.run",
        lambda *a, **kw: types.SimpleNamespace(returncode=0, stdout="Z+   <defunct>\n"),
    )
    if os.name == "posix":
        ok, reason = verify_worker_process(42424, expected_birth_time=100.0)
        assert ok is False
        assert reason == "not_running"

    # 3. _handle_start returns False (delayed retry) when losing claim_owner to pre-activation winner
    mem_store = InMemoryRunStore()
    mem_q = InMemoryCommandQueue()
    pre_act = RunRecord(
        run_id="r_pre_act",
        spider_name="demo",
        status=RunStatus.RUNNING,
        supervisor_id="sup_a",
        host_id="host_a",
        pid=None,
        owner_epoch=1,
        owner_lease_expires_at=time.time() + 30.0,
    )
    mem_store.save(pre_act)
    sup_b = WorkerSupervisor(
        mem_store, mem_q, {"demo": "tests.fixtures_worker_targets:quick_run_target"},
        supervisor_id="sup_b", host_id="host_b",
    )
    # Bypass initial check to directly exercise claim_owner losing race to (RUNNING, pid=None)
    assert sup_b._handle_start(RunCommand(run_id="r_pre_act", action="start")) is False

    # 4. _handle_start cleans up temp_dir and kills proc if confirm_worker_activation raises
    r_clean = RunRecord(run_id="r_clean_err", spider_name="demo", status=RunStatus.QUEUED)
    mem_store.save(r_clean)
    created_dirs = []
    real_mkdtemp = tempfile.mkdtemp

    def _track_mkdtemp(*a, **kw):
        d = real_mkdtemp(*a, **kw)
        created_dirs.append(d)
        return d

    monkeypatch.setattr("strider.control.execution.tempfile.mkdtemp", _track_mkdtemp)
    monkeypatch.setattr(
        mem_store,
        "confirm_worker_activation",
        MagicMock(side_effect=RuntimeError("redis blip during confirm")),
    )
    sup_clean = WorkerSupervisor(
        mem_store,
        mem_q,
        {"demo": "tests.fixtures_worker_targets:quick_run_target"},
        supervisor_id="sup_clean",
        host_id="host_clean",
    )
    with pytest.raises(RuntimeError, match="redis blip during confirm"):
        sup_clean._handle_start(RunCommand(run_id="r_clean_err", action="start"))
    assert created_dirs and not os.path.exists(created_dirs[-1])

    # 5. _poll_owned_runs isolates single-run renew error & does not advance _last_lease_renew
    poll_store = InMemoryRunStore()
    r_p1 = RunRecord(
        run_id="r_p1", spider_name="demo", status=RunStatus.RUNNING,
        supervisor_id="sup_p", owner_epoch=1, owner_lease_expires_at=time.time() + 10.0,
    )
    r_p2 = RunRecord(
        run_id="r_p2", spider_name="demo", status=RunStatus.RUNNING,
        supervisor_id="sup_p", owner_epoch=1, owner_lease_expires_at=time.time() + 10.0,
    )
    poll_store.save(r_p1)
    poll_store.save(r_p2)
    sup_p = WorkerSupervisor(
        poll_store, InMemoryCommandQueue(), {}, supervisor_id="sup_p", owner_lease_seconds=1.5
    )
    sup_p._processes["r_p1"] = MagicMock()
    sup_p._process_meta["r_p1"] = {"owner_epoch": 1}
    sup_p._processes["r_p2"] = MagicMock()
    sup_p._process_meta["r_p2"] = {"owner_epoch": 1}
    sup_p._last_lease_renew = 0.0
    renewed_ids = []
    real_renew = poll_store.renew_owner

    def _flaky_renew(rid, *a, **kw):
        if rid == "r_p1":
            raise RuntimeError("transient store error on r_p1")
        renewed_ids.append(rid)
        return real_renew(rid, *a, **kw)

    monkeypatch.setattr(poll_store, "renew_owner", _flaky_renew)
    sup_p._poll_owned_runs()
    assert renewed_ids == ["r_p2"]
    assert sup_p._last_lease_renew == 0.0  # Not advanced because r_p1 failed!

    # 6. InMemoryCommandQueue.nack(..., delay_seconds > 0) wakes waiting consume promptly
    iq = InMemoryCommandQueue()
    iq.publish(RunCommand(run_id="r_delay", action="start"))
    c1 = iq.consume(timeout=0.5)
    assert c1 is not None

    def _nack_soon():
        time.sleep(0.03)
        iq.nack(c1.command_id, requeue=True, receipt_token=c1.receipt_token, delay_seconds=0.04)

    t_nack = threading.Thread(target=_nack_soon)
    t_nack.start()
    t0 = time.monotonic()
    c2 = iq.consume(timeout=1.0)
    elapsed = time.monotonic() - t0
    t_nack.join()
    assert c2 is not None and c2.command_id == c1.command_id
    assert elapsed < 0.4

    # 7. RedisRunStore.list_runs(status=...) filters mismatched status + create cleans old terminal sets
    rstore = RedisRunStore(client, namespace="final_st", terminal_run_ttl_seconds=0.1)
    r_reuse = RunRecord(run_id="r_reuse", spider_name="s", status=RunStatus.SUCCEEDED)
    rstore.create_run_record(r_reuse)
    time.sleep(0.18)
    # Key expired via TTL, but stale member still in status:succeeded set
    r_reuse_new = RunRecord(run_id="r_reuse", spider_name="s", status=RunStatus.QUEUED)
    rstore.create_run_record(r_reuse_new)
    assert [r.run_id for r in rstore.list_runs(status=RunStatus.SUCCEEDED)] == []
    assert [r.run_id for r in rstore.list_runs(status=RunStatus.QUEUED)] == ["r_reuse"]

    # 8. Flask require_auth_for_health=True rate-limits repeated bad auth on /health
    svc = RunService(InMemoryRunStore(), InMemoryCommandQueue(), allowed_spiders={"demo"})
    app = create_control_app(
        svc,
        auth_token="secret_h",
        require_auth_for_health=True,
        rate_limit_per_minute=2,
    )
    tc = app.test_client()
    assert tc.get("/health", headers={"Authorization": "Bearer wrong"}).status_code == 401
    assert tc.get("/health", headers={"Authorization": "Bearer wrong"}).status_code == 401
    assert tc.get("/health", headers={"Authorization": "Bearer wrong"}).status_code == 429
    assert tc.get("/health", headers={"Authorization": "Bearer secret_h"}).status_code == 200


# ===========================================================================
# 4. TaskRuntime, Spiders & DebugSpider P1/P2/P3
# ===========================================================================


def test_final_p1_task_runtime_resurrection_redis_cap_explicit_reset_and_spiders(
    local_redis_final,
):
    _, client = local_redis_final
    client.flushdb()

    # 1. _on_child_enqueued NEVER resurrects child already finished between enqueuing & enqueued
    src_r = InMemoryTaskSource([{"id": "t_res", "url": "https://example.com/p"}])
    runner_r = TaskBatchRunner(
        RuntimeConfig(spider_name="res_race", thread_count=1),
        parser_registry=ParserRegistry([BaseParser()]),
        task_source=src_r,
        queue=InMemoryLeaseQueue(),
        pipelines=[],
    )
    try:
        with runner_r._track_lock:
            runner_r._req_to_task["P"] = "t_res"
            runner_r._task_pending_reqs["t_res"] = {"P"}
        runner_r._on_child_enqueuing("P", "C")
        # Fast sibling worker finishes C BEFORE _on_child_enqueued fires!
        runner_r._on_request_finished("C", "succeeded")
        assert "C" not in runner_r._req_to_task
        runner_r._on_child_enqueued("P", "C")
        assert "C" not in runner_r._req_to_task
        assert "C" not in runner_r._task_pending_reqs["t_res"]
    finally:
        runner_r.context.close()

    # 2. RedisTaskSource hits max_dispatch_retries -> routes to dead instead of infinite looping
    rsrc = RedisTaskSource("final_redis_cap", redis_client=client)
    rsrc.add_tasks([{"id": "bad_r", "url": "https://example.com/bad"}])

    class BadRedisSeedSpider(TaskSpider):
        __custom_setting__ = dict(ITEM_PIPELINES=[])

        def start_requests(self, task):
            raise KeyError("deterministic_missing_field")

    sp_bad = BadRedisSeedSpider(
        task_source=rsrc,
        queue_backend="memory",
        check_task_interval=0.01,
        max_dispatch_retries=2,
        thread_count=1,
        pipelines=[],
        downloader_factory=lambda use_session: _StubDL(),
    )
    sp_bad.run()
    assert rsrc.task_counts()["todo"] == 0
    assert rsrc.task_counts()["doing"] == 0
    assert rsrc.task_counts()["failed"] == 1

    # 3. update_task_state(tid, 0) re-queues and second attempt finishes cleanly without deadlock
    requeue_src = InMemoryTaskSource([{"id": "rq1", "url": "https://example.com/rq"}])
    parse_attempts = {"n": 0}

    class RequeueOnceSpider(TaskSpider):
        __custom_setting__ = dict(ITEM_PIPELINES=[])

        def start_requests(self, task):
            yield Request(task["url"], tid=task["id"])

        def parse(self, request, response):
            parse_attempts["n"] += 1
            if parse_attempts["n"] == 1:
                self.update_task_state(request.tid, 0)

    sp_rq = RequeueOnceSpider(
        task_source=requeue_src,
        queue_backend="memory",
        check_task_interval=0.01,
        thread_count=1,
        pipelines=[],
        downloader_factory=lambda use_session: _StubDL(),
    )
    sp_rq.run()
    assert parse_attempts["n"] == 2
    assert requeue_src.get_state("rq1") == 1

    # 4. Duplicate deterministic request_id in TaskBatchRunner cleans up unsubmitted_ids cleanly
    dup_src = InMemoryTaskSource(
        [
            {"id": "d1", "url": "https://example.com/dup"},
            {"id": "d2", "url": "https://example.com/dup"},
        ]
    )

    class FixedReqIdSpider(TaskSpider):
        __custom_setting__ = dict(ITEM_PIPELINES=[])

        def start_requests(self, task):
            yield Request(task["url"], request_id="same_fixed_id")

        def parse(self, request, response):
            return []

    sp_dup = FixedReqIdSpider(
        task_source=dup_src,
        queue_backend="memory",
        check_task_interval=0.01,
        thread_count=1,
        pipelines=[],
        downloader_factory=lambda use_session: _StubDL(),
    )
    sp_dup.run()
    assert dup_src.task_counts()["done"] == 2

    # 5. D19: __custom_setting__["REDIS_KEY"] keeps strict_run_id=True by default (explicit opt-out allowed)
    class CustomKeySpider(Spider):
        __custom_setting__ = {"REDIS_KEY": "shared_from_custom"}

    class CustomKeyTaskSpider(TaskSpider):
        __custom_setting__ = {"REDIS_KEY": "shared_from_custom"}

    class CustomKeyBatchSpider(BatchSpider):
        __custom_setting__ = {"REDIS_KEY": "shared_from_custom"}

    assert CustomKeySpider(queue_backend="memory")._v2_strict_run_id is True
    assert CustomKeySpider(queue_backend="memory", strict_run_id=False)._v2_strict_run_id is False
    assert CustomKeyTaskSpider(task_source=InMemoryTaskSource(), queue_backend="memory")._v2_strict_run_id is True
    assert (
        CustomKeyBatchSpider(
            task_source=InMemoryTaskSource(),
            batch_coordinator=InMemoryBatchCoordinator("b"),
            queue_backend="memory",
        )._v2_strict_run_id
        is True
    )

    # 6. DebugSpider cross-call isolation: SpiderA(save_to_db=False) does NOT pollute SpiderB(save_to_db=True)
    class SpiderA(Spider):
        __custom_setting__ = {"CUSTOM_MARKER": "A", "ITEM_PIPELINES": ["pipe_a"]}

    class SpiderB(Spider):
        __custom_setting__ = {"CUSTOM_MARKER": "B", "ITEM_PIPELINES": ["pipe_b"]}

    try:
        SpiderA.to_DebugSpider(redis_key="dbg_a", request=Request("https://example.com/a"), save_to_db=False)
    except Exception:
        pass
    try:
        dbg_b = SpiderB.to_DebugSpider(redis_key="dbg_b", request=Request("https://example.com/b"), save_to_db=True)
        assert dbg_b.__class__.__custom_setting__["CUSTOM_MARKER"] == "B"
        assert dbg_b.__class__.__custom_setting__["ITEM_PIPELINES"] == ["pipe_b"]
    except Exception:
        # Even if legacy Redis init fails, check DebugSpider.__custom_setting__ was cleanly rebuilt for SpiderB
        from strider.core.spiders.spider import DebugSpider

        assert DebugSpider.__custom_setting__["CUSTOM_MARKER"] == "B"
        assert DebugSpider.__custom_setting__["ITEM_PIPELINES"] == ["pipe_b"]

    # 7. Pre-start exception in begin_callback closes context cleanly
    closed_pre = {"closed": False}

    class _TrackedQ(InMemoryLeaseQueue):
        def close(self):
            closed_pre["closed"] = True
            super().close()

    sp_err = Spider(
        queue=_TrackedQ(),
        pipelines=[],
        begin_callback=lambda: (_ for _ in ()).throw(RuntimeError("begin failed")),
    )
    with pytest.raises(RuntimeError, match="begin failed"):
        sp_err.run()
    assert closed_pre["closed"] is True


# ===========================================================================
# 5. Queue V2 P2/P3: declared-KEYS purge_dead_progress, empty lease_token parity,
#    expired replay on full queue, LeaseRenewer backoff & post-stop guard
# ===========================================================================


def test_final_p2_p3_queue_declared_keys_empty_token_renewer_and_validation(local_redis_final):
    _, client = local_redis_final
    client.flushdb()

    # 1. Declared-KEYS purge_expired_dead_letters cleans dead progress WITHOUT clobbering re-enqueued task
    rq = RedisLeaseQueue(
        "final_decl_q",
        redis_client=client,
        governance=QueueGovernanceConfig(dead_letter_ttl_seconds=10.0),
    )
    payload = safe_dumps({"schema_version": 2, "url": "https://example.com/dlq"})
    assert rq.enqueue("req_d", payload, max_retries=0) is True
    l1 = rq.claim("w1", lease_seconds=10.0, count=1)[0]
    assert rq.record_pipeline_committed("req_d", "p1", lease_token=l1.lease_token) is True
    assert rq.nack("req_d", l1.lease_token, force_dead=True) == 2
    time.sleep(0.12)
    assert rq.purge_expired_dead_letters(max_age_seconds=0.05) == 1
    assert client.exists(rq._key_progress_sinks("req_d")) == 0
    assert rq.verify_lease("", "") is False

    # 2. PartitionedQueueBackend: empty string lease_token="" matches None on normal band;
    #    expired dead letter on full queue cleans up and returns False (never QueueFullError);
    #    bool/non-str validation raises QueueLimitError consistently
    clk = [1000.0]
    pq = PartitionedQueueBackend.in_memory(
        num_partitions=2,
        clock=lambda: clk[0],
        governance=QueueGovernanceConfig(max_queue_size=1, dead_letter_ttl_seconds=5.0),
        enable_priority_fairness=True,
        high_priority_threshold=100,
    )
    assert pq.enqueue("n_tok", payload, priority=300, max_retries=0) is True
    pq.coordinator._routes.clear()
    assert pq.record_pipeline_committed("n_tok", "p_empty_tok", lease_token="") is True
    st_save, _ = pq.save_task_result("n_tok", '{"k":1}', lease_token="")
    assert st_save == "saved"
    p_idx = pq.partition_for("n_tok")
    assert pq._partitions[p_idx]["high"].get_task_result("n_tok") is None
    assert pq._partitions[p_idx]["normal"].get_task_result("n_tok") == '{"k":1}'
    pq.coordinator._routes.clear()
    assert pq.reset_task_progress("n_tok", lease_token="") is True
    assert pq._partitions[p_idx]["normal"].get_task_result("n_tok") is None

    # Move n_tok to dead, advance past TTL, fill queue to max_queue_size=1 -> replay returns False!
    ln = pq.claim("w", lease_seconds=10.0, count=1)[0]
    assert pq.nack("n_tok", ln.lease_token, force_dead=True) == 2
    assert pq.enqueue("fill_1", payload, priority=300) is True
    clk[0] += 10.0
    assert pq.replay_dead_letter("n_tok") is False
    assert pq.stats().dead == 0

    with pytest.raises(QueueLimitError):
        pq.get_dead_letters(limit=True)
    with pytest.raises(QueueLimitError):
        pq.purge_expired_dead_letters(limit=True)
    with pytest.raises(QueueLimitError):
        pq.partition_for(123)  # type: ignore[arg-type]
    with pytest.raises(QueueLimitError):
        pq.replay_dead_letter("nonexistent", delay_seconds=-1.0)
    assert pq.verify_lease("", "") is False

    # 3. LeaseRenewer recovers from transient error via backoff even when interval == lease/2,
    #    ignores duplicate start(), and does NOT fire on_stale after stop()!
    attempts = {"n": 0}

    class _FlakyOnceQueue(InMemoryLeaseQueue):
        def renew(self, request_id, lease_token, *, lease_seconds=60.0):
            attempts["n"] += 1
            if attempts["n"] == 1:
                raise RuntimeError("one-time network blip")
            return super().renew(request_id, lease_token, lease_seconds=lease_seconds)

    q_ren = _FlakyOnceQueue()
    q_ren.enqueue("r_rec", payload)
    lease_rec = q_ren.claim("w", lease_seconds=0.2, count=1)[0]
    stale_fired = []
    renewer = LeaseRenewer(
        q_ren,
        lease_rec,
        lease_seconds=0.2,
        interval_seconds=0.1,  # interval == lease / 2!
        on_stale=lambda l: stale_fired.append(l),
    )
    renewer.start()
    t_first = renewer._thread
    renewer.start()  # Idempotent: must NOT spawn second thread!
    assert renewer._thread is t_first
    time.sleep(0.24)
    renewer.stop()
    assert renewer.renew_count >= 1
    assert lease_rec.is_stale is False
    assert stale_fired == []
