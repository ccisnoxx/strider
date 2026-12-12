# -*- coding: utf-8 -*-
"""
Dedicated regression tests covering all remaining P2 and P3 review fixes across:
- Queue V2, Lua atomicity, LeaseRenewer, and PartitionedQueueBackend
- Runtime, Serialization, Redaction/Encryption, MysqlPipeline, and PlaywrightDownloader
- Control Plane (RedisRunStore, RedisCommandQueue, ProcessIdentity, WorkerSupervisor, Flask)
- TaskRuntime, Spiders/DebugSpiders, V2 kwargs, and RequestBuffer
"""

from collections import deque
import importlib
import os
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
    AirSpider,
    BatchParser,
    BatchSpider,
    InMemoryBatchCoordinator,
    InMemoryTaskSource,
    Item,
    PartitionedQueueBackend,
    Request,
    Response,
    Spider,
    TaskParser,
    TaskSpider,
)
from strider.buffer.request_buffer import RequestBuffer
from strider.control.flask_app import create_control_app
from strider.control.models import RunCommand, RunRecord, RunStatus
from strider.control.process_identity import _get_posix_ps_identity
from strider.control.service import RunService
from strider.control.store import (
    InMemoryCommandQueue,
    InMemoryRunStore,
    RedisCommandQueue,
    RedisRunStore,
)
from strider.control.supervisor import WorkerSupervisor
from strider.core.base_parser import BaseParser
from strider.core.runtime import (
    RuntimeConfig,
    RuntimeContext,
    RuntimeExecutor,
)
from strider.core.scheduler import Scheduler
from strider.core.serialization import (
    DeserializationError,
    ParserRegistry,
    callback as callback_decorator,
    deserialize_request_v2,
    download_midware as midware_decorator,
    safe_dumps,
    safe_loads,
    serialize_request_v2,
)
from strider.core.task_runtime import RedisTaskSource, TaskBatchRunner
from strider.pipelines import BasePipeline
from strider.pipelines.mysql_pipeline import MysqlPipeline
from strider.pipelines.receipt import MysqlReceiptStore
from strider.queue.base import (
    InMemoryLeaseQueue,
    LeaseRenewer,
    QueueGovernanceConfig,
)
from strider.queue.redis_lease import RedisLeaseQueue
from strider.utils.redact import QueueFieldEncryptor, redact_value


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(scope="module")
def local_redis_p2p3():
    redis_bin = shutil.which("redis-server")
    if not redis_bin:
        pytest.skip("redis-server not available in PATH")
    port = _find_free_port()
    tmpdir = tempfile.mkdtemp(prefix="strider_p2p3_redis_")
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
        pytest.fail("redis-server failed to start for P2/P3 tests")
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
# Group 1: Queue V2, Lua atomicity, LeaseRenewer & PartitionedQueueBackend
# ===========================================================================


def test_p2_p3_queue_atomic_is_completed_purge_renewer_and_partitioned(local_redis_p2p3):
    _, client = local_redis_p2p3
    client.flushdb()

    # 1. Atomic Redis is_completed + atomic purge_expired_dead_letters deleting progress keys inside Lua
    gov = QueueGovernanceConfig(
        completed_tombstone_ttl_seconds=0.25,
        dead_letter_ttl_seconds=10.0,
    )
    rq = RedisLeaseQueue("p2_atomic_q", redis_client=client, governance=gov)
    payload = safe_dumps({"schema_version": 2, "url": "https://example.com/a"})
    assert rq.enqueue("req_done", payload, max_retries=0) is True
    lease = rq.claim("w1", lease_seconds=10.0, count=1)[0]
    assert rq.ack(lease.request_id, lease.lease_token) is True
    assert rq.is_completed("req_done") is True
    time.sleep(0.3)
    assert rq.is_completed("req_done") is False
    assert client.zscore(rq.key_completed, "req_done") is None

    # Dead-lettered task with progress keys -> purge_expired deletes dead + progress atomically in Lua
    assert rq.enqueue("req_dlq", payload, max_retries=0) is True
    dlq_lease = rq.claim("w1", lease_seconds=10.0, count=1)[0]
    assert rq.record_pipeline_committed("req_dlq", "pipe1", lease_token=dlq_lease.lease_token) is True
    assert rq.save_task_result("req_dlq", '{"v":1}', lease_token=dlq_lease.lease_token)[0] == "saved"
    assert rq.nack("req_dlq", dlq_lease.lease_token, force_dead=True) == 2
    assert client.exists(rq._key_progress_sinks("req_dlq")) == 1
    assert client.exists(rq._key_progress_result("req_dlq")) == 1
    time.sleep(0.15)
    assert rq.purge_expired_dead_letters(max_age_seconds=0.1) == 1
    assert client.exists(rq._key_progress_sinks("req_dlq")) == 0
    assert client.exists(rq._key_progress_result("req_dlq")) == 0

    # 2. LeaseRenewer clamps wait to deadline and marks stale promptly on transient errors
    class _FailingRenewQueue(InMemoryLeaseQueue):
        def renew(self, request_id, lease_token, *, lease_seconds=60.0):
            raise RuntimeError("transient network blip")

    fq = _FailingRenewQueue()
    fq.enqueue("req_renew", payload)
    r_lease = fq.claim("w_r", lease_seconds=0.15, count=1)[0]
    stale_hit = threading.Event()
    renewer = LeaseRenewer(
        fq,
        r_lease,
        lease_seconds=0.15,
        interval_seconds=0.04,
        on_stale=lambda _l: stale_hit.set(),
    )
    t0 = time.monotonic()
    renewer.start()
    try:
        assert stale_hit.wait(timeout=0.5) is True
        elapsed = time.monotonic() - t0
        assert elapsed < 0.35
        assert r_lease.is_stale is True
    finally:
        renewer.stop()

    # 3. PartitionedQueueBackend: no-token normal-band routing, reset_task_progress across bands,
    #    round-robin reap/purge, and bounded _worker_cursors
    clock_now = [1000.0]
    pq = PartitionedQueueBackend.in_memory(
        num_partitions=3,
        clock=lambda: clock_now[0],
        enable_priority_fairness=True,
        high_priority_threshold=100,
    )
    # Normal-band request (priority=300); clear hints to simulate cold worker
    assert pq.enqueue("req_norm", payload, priority=300) is True
    pq.coordinator._routes.clear()
    assert pq.record_pipeline_committed("req_norm", "p_norm", lease_token=None) is True
    status, _ = pq.save_task_result("req_norm", '{"ok":true}', lease_token=None)
    assert status == "saved"
    p_idx = pq.partition_for("req_norm")
    # Must land on normal band, NOT high band!
    assert pq._partitions[p_idx]["high"].get_task_result("req_norm") is None
    assert pq._partitions[p_idx]["normal"].get_task_result("req_norm") == '{"ok":true}'
    # reset_task_progress without token clears normal band even when high band is empty
    pq.coordinator._routes.clear()
    assert pq.reset_task_progress("req_norm", lease_token=None) is True
    assert pq._partitions[p_idx]["normal"].get_task_result("req_norm") is None
    assert pq._partitions[p_idx]["normal"].get_task_progress("req_norm")["pipelines"] == []

    # Round-robin reap_expired(limit=1) visits shards fairly across calls
    pq2 = PartitionedQueueBackend.in_memory(
        num_partitions=3,
        clock=lambda: clock_now[0],
        enable_priority_fairness=False,
    )
    for i in range(12):
        pq2.enqueue(f"rr_{i}", payload, max_retries=0)
    claimed_all = pq2.claim("w_rr", lease_seconds=1.0, count=12)
    assert len(claimed_all) == 12
    clock_now[0] += 5.0
    # 3 calls with limit=1 should each hit a distinct partition via rotating _reap_cursor
    before_dead = [pq2._partitions[i]["all"].stats().dead for i in range(3)]
    for _ in range(3):
        pq2.reap_expired(limit=1)
    after_dead = [pq2._partitions[i]["all"].stats().dead for i in range(3)]
    changed_parts = sum(1 for b, a in zip(before_dead, after_dead) if a > b)
    assert changed_parts >= 2

    # _worker_cursors bounded by _max_worker_cursors
    pq2._max_worker_cursors = 8
    for i in range(25):
        pq2._next_partition_order(f"ephemeral_worker_{i}")
    assert len(pq2._worker_cursors) == 8


# ===========================================================================
# Group 2: Runtime, Serialization, Redaction, MysqlPipeline & Playwright
# ===========================================================================


def test_p2_p3_runtime_serialization_redaction_mysql_user_and_playwright(monkeypatch):
    # 1. Self-referential Item.__repr__() and circular dict/list redact_value never RecursionError
    class _CycleItem(Item):
        __table_name__ = "t_cycle"

        def __init__(self):
            self.token = "secret_abc"
            self.self_ref = self

    ci = _CycleItem()
    rep = repr(ci)
    assert "secret_abc" not in rep
    assert "<recursive Item>" in rep

    cyc_dict = {"a": 1}
    cyc_dict["self"] = cyc_dict
    red = redact_value(cyc_dict)
    assert red["self"] == "<circular dict>"

    # 2. QueueFieldEncryptor accepts bytearray & memoryview keys
    key_str = QueueFieldEncryptor.generate_key()
    enc_ba = QueueFieldEncryptor(bytearray(key_str.encode("ascii")))
    enc_mv = QueueFieldEncryptor(memoryview(key_str.encode("ascii")))
    ct = enc_ba.encrypt_value({"x": 1})
    assert enc_mv.decrypt_value(ct) == {"x": 1}

    # 3. Literal {"__strider_enc__": "..."} round-trips safely without encryption,
    #    while raw unescaped encrypted envelope without encryptor still raises DeserializationError
    req_lit = Request(
        "https://example.com/lit",
        json={"__strider_enc__": "literal_user_payload"},
    )
    raw_plain = serialize_request_v2(req_lit, field_encryptor=None)
    restored_no_enc = deserialize_request_v2(raw_plain, field_encryptor=None)
    assert restored_no_enc.json == {"__strider_enc__": "literal_user_payload"}
    restored_with_enc = deserialize_request_v2(raw_plain, field_encryptor=enc_ba)
    assert restored_with_enc.json == {"__strider_enc__": "literal_user_payload"}

    tampered = safe_dumps(
        {
            "schema_version": 2,
            "url": "https://example.com/t",
            "json": {"__strider_enc__": "not_valid_token"},
        }
    )
    with pytest.raises(DeserializationError, match="requires a field_encryptor"):
        deserialize_request_v2(tampered, field_encryptor=None)

    # 4. safe_loads rejects NaN/Infinity AND enforces depth/node limits on legacy tuple/set
    for bad_json in ('{"v": NaN}', '{"v": Infinity}', '{"v": -Infinity}'):
        with pytest.raises(DeserializationError, match="Non-finite"):
            safe_loads(bad_json, allow_legacy_literal=False)

    deep_tuple = "(((((((1,),),),),),),)"
    with pytest.raises(DeserializationError, match="depth"):
        safe_loads(deep_tuple, allow_legacy_literal=True, max_depth=3)

    # 5. @callback / @download_midware stacked above @staticmethod and @classmethod
    class StaticCbParser(BaseParser):
        @callback_decorator
        @staticmethod
        def parse_static(request, response):
            return []

        @callback_decorator
        @classmethod
        def parse_cls(cls, request, response):
            return []

        @midware_decorator
        @staticmethod
        def mw_static(request):
            return request

        def parse(self, request, response):
            return []

    reg = ParserRegistry([StaticCbParser()], strict=True)
    pname = reg.names()[0]
    reg.validate_callback(pname, "parse_static")
    reg.validate_callback(pname, "parse_cls")
    reg.validate_midware(pname, "mw_static")

    # 6. deserialize_request_v2 eagerly rejects invalid callback when parser_name is omitted (single parser)
    bad_cb_payload = safe_dumps(
        {
            "schema_version": 2,
            "url": "https://example.com/badcb",
            "callback": "start_callback",
        }
    )
    with pytest.raises(DeserializationError):
        deserialize_request_v2(bad_cb_payload, parser_registry=reg)

    # 7. Factory parser start_callback() in-place mutable attribute mutations propagate to workers
    seen_worker_state = []

    class _MutableFactoryParser(BaseParser):
        def __init__(self):
            self.tokens = []
            self.headers_map = {}

        def start_callback(self):
            # In-place mutations of objects created in __init__!
            self.tokens.append("tok_live")
            self.headers_map["X-Auth"] = "ok"

        def start_requests(self):
            yield Request("https://example.com/mut")

        def parse(self, request, response):
            seen_worker_state.append((list(self.tokens), dict(self.headers_map)))

    reg_mut = ParserRegistry(strict=False)
    reg_mut.register_factory(_MutableFactoryParser, name="MutParser")
    ctx_mut = RuntimeContext(
        RuntimeConfig(spider_name="mut_run", thread_count=1),
        queue=InMemoryLeaseQueue(),
        parser_registry=reg_mut,
        pipelines=[],
        downloader_factory=lambda use_session: _StubDL(),
    )
    RuntimeExecutor(ctx_mut).run_blocking(seed=True)
    assert seen_worker_state == [(["tok_live"], {"X-Auth": "ok"})]

    # 8. ParserWorker.process_lease records stale_count (NOT failed_count) when queue.nack() returns 0
    class _StaleNackQueue(InMemoryLeaseQueue):
        def nack(self, request_id, lease_token, *, delay_seconds=0.0, error=None, force_dead=False):
            # Remove from processing to simulate lease already lost, return 0
            super().nack(request_id, lease_token, force_dead=True)
            return 0

    class BoomParser(BaseParser):
        def start_requests(self):
            yield Request("https://example.com/boom")

        def parse(self, request, response):
            raise RuntimeError("boom")

    sq = _StaleNackQueue()
    ctx_stale = RuntimeContext(
        RuntimeConfig(spider_name="stale_nack", thread_count=1),
        queue=sq,
        parser_registry=ParserRegistry([BoomParser()]),
        pipelines=[],
        downloader_factory=lambda use_session: _StubDL(),
    )
    RuntimeExecutor(ctx_stale).run_blocking(seed=True)
    assert ctx_stale.stale_count == 1
    assert ctx_stale.failed_count == 0

    # 9. MysqlPipeline.supports_receipt_store checks DB username as well as host/port/db
    db_writer = types.SimpleNamespace(_host="127.0.0.1", _port=3306, _db="app", _user_name="writer")
    db_reader = types.SimpleNamespace(_host="127.0.0.1", _port=3306, _db="app", _user_name="reader")
    db_same = types.SimpleNamespace(_host="127.0.0.1", _port=3306, _db="app", _user_name="writer")
    store_w = MysqlReceiptStore(mysqldb=db_writer)
    assert MysqlPipeline(db=db_reader).supports_receipt_store(store_w) is False
    assert MysqlPipeline(db=db_same).supports_receipt_store(store_w) is True

    # 10. PlaywrightDownloader.download handles driver.page.goto() returning None safely
    class _FakePage:
        url = "about:blank"

        def goto(self, url, wait_until=None):
            return None

        def content(self):
            return "<html>ok</html>"

    class _FakePWDriver:
        def __init__(self, **kwargs):
            self.page = _FakePage()
            self.cookies = {}
            self.user_agent = "UA"
            self.url = ""

        def quit(self):
            pass

    injected = False
    added = []
    try:
        from strider.network.downloader._playwright import PlaywrightDownloader
    except ModuleNotFoundError:
        injected = True
        pw_mod = types.ModuleType("strider.utils.webdriver.playwright_driver")
        pw_mod.PlaywrightDriver = _FakePWDriver
        sel_mod = types.ModuleType("strider.utils.webdriver.selenium_driver")
        sel_mod.SeleniumDriver = _FakePWDriver
        monkeypatch.setitem(sys.modules, "strider.utils.webdriver.playwright_driver", pw_mod)
        monkeypatch.setitem(sys.modules, "strider.utils.webdriver.selenium_driver", sel_mod)
        for m in (
            "strider.utils.webdriver",
            "strider.utils.webdriver.webdriver_pool",
            "strider.network.downloader._playwright",
        ):
            if m not in sys.modules:
                added.append(m)
        PlaywrightDownloader = importlib.import_module(
            "strider.network.downloader._playwright"
        ).PlaywrightDownloader
    try:
        pw_dl = PlaywrightDownloader(use_global_setting=False)
        pw_dl._webdriver_pool.driver_cls = _FakePWDriver
        resp = pw_dl.download(Request("about:blank"))
        assert resp.status_code == 200
        pw_dl._webdriver_pool.remove(resp.driver)
    finally:
        if injected:
            for m in reversed(added):
                sys.modules.pop(m, None)


# ===========================================================================
# Group 3: Control Plane (RedisRunStore, CommandQueue, ProcessIdentity,
#          WorkerSupervisor, Flask API)
# ===========================================================================


def test_p2_p3_control_plane_pagination_poison_tz_supervisor_and_flask(
    local_redis_p2p3, monkeypatch
):
    _, client = local_redis_p2p3
    client.flushdb()

    # 1. RedisRunStore list_runs offset alignment across expired runs + tail index pruning
    store = RedisRunStore(client, namespace="p2_list", terminal_run_ttl_seconds=0.15)
    t_base = time.time()
    # Older terminal run (will expire) + newer terminal run (will expire) + 3 live QUEUED runs
    r_old_exp = RunRecord(
        run_id="r_old_exp", spider_name="s", status=RunStatus.SUCCEEDED, created_at=t_base - 10
    )
    r_live_1 = RunRecord(
        run_id="r_live_1", spider_name="s", status=RunStatus.QUEUED, created_at=t_base + 1
    )
    r_live_2 = RunRecord(
        run_id="r_live_2", spider_name="s", status=RunStatus.QUEUED, created_at=t_base + 2
    )
    r_new_exp = RunRecord(
        run_id="r_new_exp", spider_name="s", status=RunStatus.SUCCEEDED, created_at=t_base + 3
    )
    r_live_3 = RunRecord(
        run_id="r_live_3", spider_name="s", status=RunStatus.QUEUED, created_at=t_base + 4
    )
    for rec in (r_old_exp, r_live_1, r_live_2, r_new_exp, r_live_3):
        store.create_run_record(rec)
    time.sleep(0.25)

    # Live order newest->oldest: r_live_3, r_live_2, r_live_1. offset=1, limit=2 must return [r_live_2, r_live_1]!
    page = store.list_runs(limit=2, offset=1)
    assert [r.run_id for r in page] == ["r_live_2", "r_live_1"]
    # Both r_new_exp and tail r_old_exp should be pruned from created index
    remaining_index = set(client.zrange(store._created_key, 0, -1))
    assert "r_old_exp" not in remaining_index
    assert "r_new_exp" not in remaining_index

    # 2. RedisCommandQueue.consume isolates non-dict JSON ("[]", "123") into DLQ without AttributeError
    cq = RedisCommandQueue(client, namespace="p2_cmd_poison")
    client.hset(cq._payload_key, "bad_list_cmd", "[]")
    client.rpush(cq._key, "bad_list_cmd")
    client.hset(cq._payload_key, "bad_num_cmd", "123")
    client.rpush(cq._key, "bad_num_cmd")
    assert cq.consume(timeout=0.05) is None
    assert cq.stats().dead == 2

    # 3. macOS _get_posix_ps_identity passes TZ=UTC to ps and parses UTC via calendar.timegm
    captured_env = {}

    def _fake_run(cmd, **kwargs):
        captured_env.update(kwargs.get("env", {}))
        return types.SimpleNamespace(
            returncode=0,
            stdout="S+   Thu Jan 01 00:00:10 1970     python3 -m strider.control.worker_entry\n",
        )

    monkeypatch.setattr("strider.control.process_identity.subprocess.run", _fake_run)
    ident = _get_posix_ps_identity(999)
    assert captured_env.get("TZ") == "UTC"
    assert ident is not None
    assert ident.birth_time == pytest.approx(10.0)

    # 4. Supervisor _handle_stop transitions same-supervisor_id restarted orphan with active lease to STOPPED
    mem_store = InMemoryRunStore()
    mem_q = InMemoryCommandQueue()
    proc = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(30)"],
        start_new_session=(sys.platform != "win32"),
    )
    try:
        restarted_rec = RunRecord(
            run_id="run_same_sup_restart",
            spider_name="demo",
            status=RunStatus.STOPPING,
            supervisor_id="sup_same",
            host_id="host_1",
            pid=proc.pid,
            owner_epoch=3,
            owner_lease_expires_at=time.time() + 120.0,  # Lease NOT expired yet!
        )
        mem_store.save(restarted_rec)
        sup_same = WorkerSupervisor(
            mem_store,
            mem_q,
            {"demo": "nonexistent:target"},
            supervisor_id="sup_same",
            host_id="host_1",
            grace_period_seconds=0.3,
        )
        monkeypatch.setattr(
            sup_same,
            "_terminate_orphaned_pid",
            lambda pid, rid, expected_birth_time=None: (proc.terminate(), proc.wait(timeout=3), True)[2],
        )
        assert sup_same._handle_stop(RunCommand(run_id="run_same_sup_restart", action="stop")) is True
        assert mem_store.get("run_same_sup_restart").status == RunStatus.STOPPED
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=3)

    # 5. Supervisor reap_finished respects store terminal_receipt status="stopped" AND isolates per-run errors
    td1 = tempfile.mkdtemp(prefix="strider_reap_td1_")
    td2 = tempfile.mkdtemp(prefix="strider_reap_td2_")
    rec_stopped = RunRecord(
        run_id="run_receipt_stopped",
        spider_name="demo",
        status=RunStatus.RUNNING,
        supervisor_id="sup_reap",
        host_id="h1",
        owner_epoch=1,
        terminal_receipt={"status": "stopped", "exit_code": 0},
    )
    mem_store.save(rec_stopped)
    sup_reap = WorkerSupervisor(
        mem_store, mem_q, {}, supervisor_id="sup_reap", host_id="h1"
    )
    real_get = mem_store.get

    def _flaky_get(rid):
        if rid == "run_bad_first":
            raise RuntimeError("transient store error")
        return real_get(rid)

    monkeypatch.setattr(mem_store, "get", _flaky_get)
    fake_done_1 = MagicMock()
    fake_done_1.poll.return_value = 0
    fake_done_2 = MagicMock()
    fake_done_2.poll.return_value = 0
    sup_reap._processes["run_bad_first"] = fake_done_1
    sup_reap._process_meta["run_bad_first"] = {"owner_epoch": 1, "temp_dir": td1}
    sup_reap._processes["run_receipt_stopped"] = fake_done_2
    sup_reap._process_meta["run_receipt_stopped"] = {"owner_epoch": 1, "temp_dir": td2}

    assert sup_reap.reap_finished() == 2
    # Store lookup failed for the first run. Preserve its receipt and handle,
    # without preventing the second run from finalizing independently.
    assert os.path.isdir(td1) and "run_bad_first" in sup_reap._processes
    assert not os.path.exists(td2)
    assert real_get("run_receipt_stopped").status == RunStatus.STOPPED
    monkeypatch.setattr(mem_store, "get", real_get)
    assert sup_reap.reap_finished() == 1
    assert not os.path.exists(td1)
    assert "run_bad_first" not in sup_reap._processes

    # 6. Flask API: unauthenticated rate limit blocks brute-force (429) without starving auth traffic,
    #    and GET /runs & GET /runs/<id> return 503 on store exceptions
    flask_store = InMemoryRunStore()
    svc = RunService(flask_store, InMemoryCommandQueue(), allowed_spiders={"demo"})
    app = create_control_app(
        svc,
        auth_token="tok_secret",
        rate_limit_per_minute=2,
    )
    tc = app.test_client()
    # 2 bad auth -> 401, 3rd bad auth -> 429!
    assert tc.get("/runs", headers={"Authorization": "Bearer wrong1"}).status_code == 401
    assert tc.get("/runs", headers={"Authorization": "Bearer wrong2"}).status_code == 401
    assert tc.get("/runs", headers={"Authorization": "Bearer wrong3"}).status_code == 429
    # Authenticated bucket is independent and still succeeds!
    assert tc.get("/runs", headers={"Authorization": "Bearer tok_secret"}).status_code == 200

    # Store failure on GET /runs & GET /runs/<id> -> 503 (never 500 leaking internals)
    monkeypatch.setattr(svc, "list_runs", MagicMock(side_effect=RuntimeError("secret://pw@redis")))
    monkeypatch.setattr(svc, "get_run", MagicMock(side_effect=RuntimeError("secret://pw@redis")))
    app_err = create_control_app(svc, auth_token="tok_secret", rate_limit_per_minute=10)
    tc_err = app_err.test_client()
    r_list = tc_err.get("/runs", headers={"Authorization": "Bearer tok_secret"})
    assert r_list.status_code == 503
    assert "pw@" not in r_list.get_data(as_text=True)
    r_get = tc_err.get("/runs/r1", headers={"Authorization": "Bearer tok_secret"})
    assert r_get.status_code == 503
    assert "pw@" not in r_get.get_data(as_text=True)


# ===========================================================================
# Group 4: TaskRuntime, Spiders, DebugSpider isolation, V2 kwargs & RequestBuffer
# ===========================================================================


def test_p2_p3_task_runtime_spiders_debug_isolation_v2_kwargs_and_request_buffer(
    local_redis_p2p3,
):
    _, client = local_redis_p2p3
    client.flushdb()

    # 1. InMemoryTaskSource rejects stale pre-reset lease_token after reset_for_new_batch()
    mem_src = InMemoryTaskSource([{"id": "t1", "url": "https://example.com/1"}])
    claimed = mem_src.claim_tasks(limit=1)
    old_tok = claimed[0].lease_token
    assert mem_src.reset_for_new_batch() == 1
    assert mem_src.ack_task("t1", lease_token=old_tok) is False
    assert mem_src.nack_task("t1", lease_token=old_tok, permanent=True) is False
    assert mem_src.get_state("t1") == 0

    # 2. RedisTaskSource isolates single corrupt member in batch & requires lease_token fencing on ack
    rsrc = RedisTaskSource("p2_redis_tasks", redis_client=client)
    client.zadd(rsrc._zset_key, {"{not valid json or literal!!!": 0.0})
    rsrc.add_tasks([{"id": "biz_42", "url": "https://example.com/42"}], score=1.0)
    recs = rsrc.claim_tasks(limit=5)
    assert len(recs) == 1
    assert recs[0].task_id == "biz_42"
    assert recs[0].data["id"] == "biz_42"
    assert rsrc.task_counts()["failed"] == 1  # corrupt member dead-lettered cleanly
    # Unguarded ack without lease_token is rejected; valid lease_token succeeds!
    assert rsrc.ack_task("biz_42") is False
    assert rsrc.ack_task("biz_42", lease_token="wrong_token") is False
    assert rsrc.ack_task("biz_42", lease_token=recs[0].lease_token) is True
    assert rsrc.task_counts()["doing"] == 0
    assert rsrc.task_counts()["succeeded"] == 1

    # 3. TaskSpider.add_parser() & BatchSpider.add_parser() run custom __init__ without opening MysqlDB
    class _CustomTaskParser(TaskParser):
        def __init__(self, task_table, task_state, mysqldb=None, custom_flag="ok"):
            super().__init__(task_table, task_state, mysqldb)
            self.custom_flag = custom_flag

        def start_requests(self, task):
            return []

    class _CustomBatchParser(BatchParser):
        def __init__(
            self,
            task_table,
            batch_record_table,
            task_state,
            date_format,
            mysqldb=None,
            tag="v2",
        ):
            super().__init__(task_table, batch_record_table, task_state, date_format, mysqldb)
            self.tag = tag

        def start_requests(self, task):
            return []

    ts = TaskSpider(task_source=InMemoryTaskSource(), queue_backend="memory")
    ts.add_parser(_CustomTaskParser, custom_flag="initialized")
    assert ts._parsers[0].custom_flag == "initialized"
    assert ts._parsers[0]._mysqldb is None

    bs = BatchSpider(
        task_source=InMemoryTaskSource(),
        batch_coordinator=InMemoryBatchCoordinator("b"),
        queue_backend="memory",
    )
    bs.add_parser(_CustomBatchParser, tag="batch_init")
    assert bs._parsers[0].tag == "batch_init"
    assert bs._parsers[0]._mysqldb is None

    # 4. BatchSpider: start_callback() observes self.batch_date, multi-batch resets explicit set &
    #    distinct seed_req_id, and early return when open_batch() returns None closes context cleanly
    start_cb_dates = []
    seen_seed_req_ids = []

    class _RecordingPipe(BasePipeline):
        def save_items(self, table, items):
            seen_seed_req_ids.append(len(items))
            return True

    class _SeedItem(Item):
        __table_name__ = "seed_t"

        def __init__(self, v):
            self.v = v

    clock = [1_700_000_000.0]
    b_src = InMemoryTaskSource([{"id": "bt1", "url": "https://example.com/bt1"}])
    b_coord = InMemoryBatchCoordinator(
        "b_multi", batch_interval_seconds=10.0, clock=lambda: clock[0]
    )

    class BatchDateSpider(BatchSpider):
        __custom_setting__ = dict(ITEM_PIPELINES=[])

        def start_callback(self):
            start_cb_dates.append(self.batch_date)

        def start_requests(self, task):
            yield _SeedItem(task["id"])
            yield Request(task["url"])

        def parse(self, request, response):
            return []

    b_sp = BatchDateSpider(
        task_source=b_src,
        batch_coordinator=b_coord,
        queue_backend="memory",
        auto_start_next_batch=False,
        pipelines=[_RecordingPipe()],
        downloader_factory=lambda use_session: _StubDL(),
        clock=lambda: clock[0],
        check_task_interval=0.01,
    )
    b_sp.run()
    assert len(start_cb_dates) == 1 and start_cb_dates[0]
    assert seen_seed_req_ids == [1]

    # Second run before interval elapses -> open_batch returns None -> early exit MUST close context!
    closed_flag = {"closed": False}

    class _TrackedQueue(InMemoryLeaseQueue):
        def close(self):
            closed_flag["closed"] = True
            super().close()

    runner_early = TaskBatchRunner(
        RuntimeConfig(spider_name="early_close", keep_alive=False),
        parser_registry=ParserRegistry([BaseParser()]),
        task_source=b_src,
        batch_coordinator=b_coord,
        queue=_TrackedQueue(),
        pipelines=[],
        clock=lambda: clock[0],
    )
    runner_early.run_blocking()
    assert closed_flag["closed"] is True

    # 5. DebugSpider does NOT mutate parent or Scheduler.__custom_setting__
    orig_sched_cs = dict(Scheduler.__custom_setting__)

    class CleanSpider(Spider):
        __custom_setting__ = {"SPIDER_THREAD_COUNT": 2}

    try:
        CleanSpider.to_DebugSpider(
            redis_key="dbg_iso",
            request=Request("https://example.com/dbg"),
        )
    except Exception:
        # Legacy Redis/MySQL may not be configured; what matters is class __custom_setting__ isolation
        pass
    assert Scheduler.__custom_setting__ == orig_sched_cs
    assert "DELETE_KEYS" not in CleanSpider.__custom_setting__
    assert "COLLECTOR_TASK_COUNT" not in CleanSpider.__custom_setting__
    # Subsequent default V2 spider instantiates cleanly without MigrationError!
    clean_v2 = CleanSpider(queue_backend="memory")
    assert clean_v2._use_runtime_v2 is True

    # 6. Documented V2 kwargs accepted without false MigrationError across all 4 Spider classes
    air_v2 = AirSpider(
        thread_count=1,
        pipelines=[],
        high_priority_threshold=50,
        high_priority_burst_limit=2,
        fail_on_start_callback_error=False,
        lease_seconds=15.0,
        grace_period_seconds=3.0,
        parameters={"env": "test"},
    )
    assert air_v2._runtime_adapter.config.high_priority_threshold == 50
    assert air_v2._runtime_adapter.config.retry.lease_seconds == 15.0

    sp_v2 = Spider(
        queue_backend="memory",
        high_priority_threshold=50,
        high_priority_burst_limit=2,
        fail_on_start_callback_error=False,
        lease_seconds=15.0,
        grace_period_seconds=3.0,
    )
    assert sp_v2._ensure_runtime_adapter().config.high_priority_burst_limit == 2

    ts_v2 = TaskSpider(
        task_source=InMemoryTaskSource(),
        queue_backend="memory",
        high_priority_threshold=50,
        high_priority_burst_limit=2,
        fail_on_start_callback_error=False,
        lease_seconds=15.0,
        grace_period_seconds=3.0,
        max_dispatch_retries=2,
    )
    assert ts_v2._v2_config.retry.lease_seconds == 15.0

    bs_v2 = BatchSpider(
        task_source=InMemoryTaskSource(),
        batch_coordinator=InMemoryBatchCoordinator("b2"),
        queue_backend="memory",
        high_priority_threshold=50,
        high_priority_burst_limit=2,
        fail_on_start_callback_error=False,
        lease_seconds=15.0,
        grace_period_seconds=3.0,
        max_dispatch_retries=2,
    )
    assert bs_v2._v2_config.fail_on_start_callback_error is False

    # 7. RequestBuffer rolls back _del_requests_deque if zrem fails
    buf = object.__new__(RequestBuffer)
    buf._requests_deque = deque()
    buf._del_requests_deque = deque(["raw_done_1", "raw_done_2"])
    buf._table_request = "req_tab"
    buf._is_adding_to_db = False
    buf._flush_lock = threading.RLock()
    buf._db = MagicMock()
    buf._db.zrem.side_effect = RuntimeError("redis zrem timeout")
    buf.flush()
    assert sorted(buf._del_requests_deque) == ["raw_done_1", "raw_done_2"]
