# -*- coding: utf-8 -*-
"""
Comprehensive regression & fault-injection test suite for Audit Remediation Batch 1 & Batch 2.

Covers:
- B1-1: Spider.run() missing metrics import
- B1-2: Scheduler normalized self._redis_key propagation
- B1-3: Request.to_dict / copy purity + bounded proxy wait & ProxyUnavailable
- B1-4: RedisDB.__repr__ password & URL redaction
- B1-5: CI workflow, 2.0 pre-release VERSION, and core requirements alignment
- B2-1: Queue V2 Redis server TIME clock-skew resistance (also tested in test_queue_v2_redis_lua.py)
- B2-2: Single-thread SinkDispatcher, per-worker Parser factory, deterministic child IDs,
        multi-pipeline partial-commit tracking, safe shutdown on hung workers, full RuntimeConfig
        isolation, and strict ParserRegistry allowlist
- B2-3: RequestBuffer mutex + persist-before-dedup + rollback on Redis zadd failure
- B2-4: ItemBuffer scoped retry counters + multi-pipeline skip + AirSpider retry preservation
- B2-5: Reliable Redis command queue crash recovery, multi-supervisor anti-fake-stop ownership
        lease, env_allowlist, startup reconciliation, RunService compensation, and Flask security
"""

import ast
import collections
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
from unittest.mock import MagicMock

import pytest
import redis

import feapder.setting as setting
from feapder import Item, Request, Response
from feapder.buffer.item_buffer import ItemBuffer
from feapder.buffer.request_buffer import AirSpiderRequestBuffer, RequestBuffer
from feapder.control import (
    InMemoryCommandQueue,
    InMemoryRunStore,
    QuotaExceededError,
    RedisCommandQueue,
    RedisRunStore,
    RunCommand,
    RunRecord,
    RunService,
    RunStatus,
    WorkerSupervisor,
    create_control_app,
)
from feapder.core.base_parser import BaseParser
from feapder.core.runtime import (
    MysqlConfig,
    PipelineConfig,
    RedisConfig,
    RetryConfig,
    RuntimeConfig,
    RuntimeContext,
    RuntimeExecutor,
    TransportConfig,
)
from feapder.core.scheduler import Scheduler
from feapder.core.serialization import (
    DeserializationError,
    ParserRegistry,
    callback as callback_decorator,
    deserialize_request_v2,
    download_midware as midware_decorator,
    safe_dumps,
)
from feapder.core.spiders.spider import Spider
from feapder.db.redisdb import RedisDB
from feapder.network.downloader.errors import ProxyUnavailable
from feapder.pipelines import BasePipeline
from feapder.pipelines.mysql_pipeline import MysqlPipeline
from feapder.queue import InMemoryLeaseQueue, RedisLeaseQueue

REPO_ROOT = Path(__file__).resolve().parent.parent


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(scope="module")
def local_redis():
    redis_bin = shutil.which("redis-server")
    if not redis_bin:
        pytest.skip("redis-server not available in PATH")

    port = _find_free_port()
    tmp_dir = tempfile.mkdtemp(prefix="feapder_audit_redis_")
    proc = subprocess.Popen(
        [
            redis_bin,
            "--bind",
            "127.0.0.1",
            "--port",
            str(port),
            "--save",
            "",
            "--appendonly",
            "no",
            "--dir",
            tmp_dir,
            "--loglevel",
            "warning",
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
    )
    client = redis.Redis(host="127.0.0.1", port=port, decode_responses=True)
    deadline = time.time() + 5.0
    while time.time() < deadline:
        try:
            if client.ping():
                break
        except redis.exceptions.RedisError:
            time.sleep(0.05)
    else:
        proc.terminate()
        pytest.fail("Local redis-server failed to start in time")

    try:
        yield port, client
    finally:
        client.close()
        proc.terminate()
        try:
            proc.wait(timeout=3.0)
        except subprocess.TimeoutExpired:
            proc.kill()
        shutil.rmtree(tmp_dir, ignore_errors=True)


class _StubDownloader:
    manages_transport_defaults = True

    def open(self, ctx=None):
        pass

    def download(self, request):
        return Response(url=request.url, status_code=200, content=b'{"ok":true}')

    def close(self, response=None):
        pass


# ===========================================================================
# Batch 1: Deterministic quick fixes, CI, version & dependency alignment
# ===========================================================================


def test_b1_spider_run_exception_preserves_original_error_and_closes_metrics(monkeypatch):
    closed = []
    monkeypatch.setattr("feapder.core.spiders.spider.metrics.close", lambda: closed.append(True))

    spider = object.__new__(Spider)
    spider._parsers = []
    spider._stop_event = threading.Event()
    spider.is_reach_next_spider_time = lambda: True
    spider._stop_all_thread = lambda: None

    def _boom():
        raise RuntimeError("original spider failure")

    spider._start = _boom

    with pytest.raises(RuntimeError, match="original spider failure"):
        spider.run()

    assert closed == [True]


def test_b1_scheduler_uses_normalized_redis_key_for_all_components(monkeypatch):
    fake_redis = MagicMock()
    monkeypatch.setattr("feapder.core.scheduler.RedisDB", lambda *a, **kw: fake_redis)
    monkeypatch.setattr("feapder.core.collector.RedisDB", lambda *a, **kw: fake_redis)
    monkeypatch.setattr("feapder.buffer.request_buffer.RedisDB", lambda *a, **kw: fake_redis)
    monkeypatch.setattr("feapder.core.scheduler.metrics.init", lambda **kw: None)
    monkeypatch.setattr(setting, "ITEM_PIPELINES", [])
    monkeypatch.setattr(setting, "REDIS_KEY", "normalized_ns")
    monkeypatch.setattr(setting, "DELETE_KEYS", [])

    orig_cached_key = Request.cached_redis_key
    try:
        sched = Scheduler(redis_key=None)
        assert sched._redis_key == "normalized_ns"
        assert sched._request_buffer._table_request.startswith("normalized_ns:")
        assert sched._item_buffer._redis_key == "normalized_ns"
        assert sched._item_buffer._table_request.startswith("normalized_ns:")
        assert sched._collector._tab_requests.startswith("normalized_ns:")
        assert sched._tab_requests.startswith("normalized_ns:")
        assert sched._tab_failed_requests.startswith("normalized_ns:")
        assert sched._tab_spider_status.startswith("normalized_ns:")
        assert Request.cached_redis_key == "normalized_ns"
        assert "None" not in sched._tab_requests
    finally:
        Request.cached_redis_key = orig_cached_key


def test_b1_request_to_dict_and_copy_are_pure_and_proxy_wait_is_bounded(monkeypatch):
    class _P(BaseParser):
        def parse_detail(self, request, response):
            return []

        def my_mw(self, request):
            return request

    parser = _P()
    req = Request(
        "https://example.com/item",
        callback=parser.parse_detail,
        download_midware=[parser.my_mw],
    )

    d = req.to_dict
    assert d["callback"] == "parse_detail"
    assert d["download_midware"] == ["my_mw"]
    # Original object MUST NOT be mutated by to_dict
    assert callable(req.callback)
    assert req.callback == parser.parse_detail
    assert req.download_midware == [parser.my_mw]

    cloned = req.copy()
    assert callable(req.callback)
    assert cloned.callback == "parse_detail"
    assert cloned.download_midware == ["my_mw"]

    # Bounded proxy wait raises ProxyUnavailable instead of hanging forever
    class _EmptyProxyPool:
        def get_proxy(self):
            return None

    monkeypatch.setattr(setting, "PROXY_ENABLE", True)
    monkeypatch.setattr(setting, "PROXY_EXTRACT_API", "http://proxy.invalid/api")
    monkeypatch.setattr(Request, "proxies_pool", _EmptyProxyPool())

    t0 = time.monotonic()
    with pytest.raises(ProxyUnavailable):
        Request("https://example.com/proxy").make_requests_kwargs(proxy_timeout=0.08)
    assert time.monotonic() - t0 < 1.0

    # Pre-set stop_event cancels immediately
    stop_ev = threading.Event()
    stop_ev.set()
    t1 = time.monotonic()
    with pytest.raises(ProxyUnavailable, match="cancelled"):
        Request("https://example.com/proxy").make_requests_kwargs(
            proxy_timeout=10.0, stop_event=stop_ev
        )
    assert time.monotonic() - t1 < 0.2


def test_b1_redisdb_repr_redacts_password_and_url():
    db_pass = object.__new__(RedisDB)
    db_pass._url = None
    db_pass._ip_ports = "127.0.0.1:6379"
    db_pass._db = 0
    db_pass._user_pass = "SuperSecretRedisPass!"
    rep1 = repr(db_pass)
    assert "SuperSecretRedisPass!" not in rep1
    assert "***" in rep1

    db_url = object.__new__(RedisDB)
    db_url._url = "redis://admin:UrlSecret99@10.0.0.1:6379/2"
    rep2 = repr(db_url)
    assert "UrlSecret99" not in rep2
    assert "admin:***@10.0.0.1:6379/2" in rep2

    db_url_nouser = object.__new__(RedisDB)
    db_url_nouser._url = "redis://:OnlyPass88@10.0.0.1:6379/0"
    rep3 = repr(db_url_nouser)
    assert "OnlyPass88" not in rep3
    assert ":***@10.0.0.1:6379/0" in rep3

    db_url_query = object.__new__(RedisDB)
    db_url_query._url = "redis://10.0.0.1:6379/0?password=QuerySecret77&db=1"
    rep4 = repr(db_url_query)
    assert "QuerySecret77" not in rep4
    assert "password=***" in rep4


def test_b1_ci_workflow_version_and_requirements_alignment():
    wf = (REPO_ROOT / ".github" / "workflows" / "workflow.yml").read_text(encoding="utf-8")
    assert len(wf.strip()) > 100
    assert "pytest" in wf
    assert "redis-server" in wf

    ver = (REPO_ROOT / "feapder" / "VERSION").read_text(encoding="utf-8").strip()
    assert ver.startswith("2.0.")

    setup_src = (REPO_ROOT / "setup.py").read_text(encoding="utf-8")
    tree = ast.parse(setup_src)
    setup_requires = []
    for node in tree.body:
        if isinstance(node, ast.Assign):
            for t in node.targets:
                if isinstance(t, ast.Name) and t.id == "requires":
                    setup_requires = ast.literal_eval(node.value)

    req_lines = [
        line.strip()
        for line in (REPO_ROOT / "feapder" / "requirements.txt")
        .read_text(encoding="utf-8")
        .splitlines()
        if line.strip() and not line.strip().startswith("#")
    ]
    assert req_lines == setup_requires


# ===========================================================================
# Batch 2: Runtime ownership, deterministic child IDs, partial sink retries,
#          safe shutdown, config isolation, ParserRegistry allowlist
# ===========================================================================


def test_b2_runtime_single_thread_sink_and_per_worker_parser_factory():
    parser_instances_by_thread = collections.defaultdict(set)
    closed_parsers = []
    sink_thread_ids = set()
    active_sink_calls = {"count": 0, "max_overlap": 0}
    saved_items = []

    class _StrictSingleThreadPipeline(BasePipeline):
        def save_items(self, table, items):
            sink_thread_ids.add(threading.get_ident())
            active_sink_calls["count"] += 1
            active_sink_calls["max_overlap"] = max(
                active_sink_calls["max_overlap"], active_sink_calls["count"]
            )
            time.sleep(0.01)
            saved_items.extend(items)
            active_sink_calls["count"] -= 1
            return True

        def close(self):
            sink_thread_ids.add(threading.get_ident())

    class _Item(Item):
        __table_name__ = "t_items"

        def __init__(self, idx):
            self.idx = idx

    class _WorkerOwnedParser(BaseParser):
        name = "owned_parser"

        def __init__(self):
            self.local_counter = 0

        def start_requests(self):
            for i in range(12):
                yield Request(f"https://example.com/{i}", idx=i)

        def parse(self, request, response):
            tid = threading.get_ident()
            parser_instances_by_thread[tid].add(id(self))
            self.local_counter += 1
            time.sleep(0.01)
            yield _Item(request.idx)

        def close(self):
            closed_parsers.append(id(self))

    registry = ParserRegistry()
    registry.register_factory(_WorkerOwnedParser, name="owned_parser")

    ctx = RuntimeContext(
        RuntimeConfig(
            spider_name="ownership_test",
            thread_count=4,
            pipeline=PipelineConfig(batch_max_size=2),
        ),
        queue=InMemoryLeaseQueue(),
        parser_registry=registry,
        pipelines=[_StrictSingleThreadPipeline()],
        downloader_factory=lambda use_session: _StubDownloader(),
    )
    executor = RuntimeExecutor(ctx)
    executor.run_blocking(seed=True)

    assert executor.status == "succeeded"
    assert len(saved_items) == 12
    # Pipeline executed strictly on ONE single dedicated Sink thread (save_items + close)
    assert len(sink_thread_ids) == 1
    assert active_sink_calls["max_overlap"] == 1
    # Every worker thread had its own exclusive parser instance (no instance shared across threads)
    all_seen_parser_ids = [
        pid for pids in parser_instances_by_thread.values() for pid in pids
    ]
    assert len(all_seen_parser_ids) == len(set(all_seen_parser_ids))
    assert all(len(pids) == 1 for pids in parser_instances_by_thread.values())
    # Worker-owned parsers were cleanly closed on exit
    for pid in all_seen_parser_ids:
        assert pid in closed_parsers


def test_b2_deterministic_child_ids_and_partial_multi_pipeline_retry(local_redis):
    port, client = local_redis
    client.flushdb()

    pipe_a_calls = []
    pipe_b_calls = []
    pipe_b_should_fail = {"flag": True}
    child_parse_calls = []

    class _PipeA(BasePipeline):
        def save_items(self, table, items):
            pipe_a_calls.append(list(items))
            return True

    class _PipeB(BasePipeline):
        def save_items(self, table, items):
            pipe_b_calls.append(list(items))
            if pipe_b_should_fail["flag"]:
                pipe_b_should_fail["flag"] = False
                return False
            return True

    class _OrderItem(Item):
        __table_name__ = "orders"

        def __init__(self, order_id):
            self.order_id = order_id

    class _FanoutParser(BaseParser):
        name = "fanout"

        @callback_decorator
        def parse_parent(self, request, response):
            yield Request("https://example.com/child/1", callback="parse_child")
            yield Request("https://example.com/child/2", callback="parse_child")
            yield _OrderItem(order_id="ord-1")

        @callback_decorator
        def parse_child(self, request, response):
            child_parse_calls.append(request.url)
            return []

    q = RedisLeaseQueue("deterministic_retry_test", host="127.0.0.1", port=port)
    registry = ParserRegistry([_FanoutParser()])
    ctx = RuntimeContext(
        RuntimeConfig(
            spider_name="fanout_test",
            thread_count=1,
            retry=RetryConfig(
                max_retries=3,
                retry_delay_seconds=0.0,
                lease_seconds=10.0,
                renew_interval_seconds=3.0,
            ),
        ),
        queue=q,
        parser_registry=registry,
        pipelines=[_PipeA(), _PipeB()],
        downloader_factory=lambda use_session: _StubDownloader(),
        run_id="run_fixed_det",
    )
    try:
        from feapder.core.runtime import ParserWorker

        parent_id = q.enqueue_request(
            Request(
                "https://example.com/parent",
                parser_name="fanout",
                callback="parse_parent",
                priority=1,
            ),
            request_id="req_parent_1",
            run_id="run_fixed_det",
            max_retries=3,
        )

        worker = ParserWorker("w1", ctx, threading.Event())
        # Attempt 1: enqueues 2 deterministic children, PipeA succeeds, PipeB fails -> parent NACKs
        lease1 = q.claim("w1", lease_seconds=10.0, count=1)[0]
        assert lease1.request_id == parent_id
        worker.process_lease(lease1)

        assert len(pipe_a_calls) == 1
        assert len(pipe_b_calls) == 1
        prog = q.get_task_progress(parent_id)
        assert len(prog["children"]) == 2
        assert len(prog["pipelines"]) == 1

        # Simulate another worker ALREADY completing and ACKing one child before parent retries!
        child_leases = q.claim("w2", lease_seconds=10.0, count=3)
        # Claim returns parent (priority 1) + 2 children (priority 300)
        parent_lease2 = None
        for l in child_leases:
            if l.request_id == parent_id:
                parent_lease2 = l
            else:
                worker.process_lease(l)
        assert parent_lease2 is not None
        assert sorted(child_parse_calls) == [
            "https://example.com/child/1",
            "https://example.com/child/2",
        ]

        # Attempt 2: parent retries -> MUST skip already-dispatched children AND skip PipeA!
        worker.process_lease(parent_lease2)

        assert len(pipe_a_calls) == 1  # PipeA NOT replayed!
        assert len(pipe_b_calls) == 2  # Only failed PipeB retried!
        assert q.stats().active == 0  # ZERO duplicate children re-enqueued!
        assert q.get_task_progress(parent_id) == {"children": [], "pipelines": []}
    finally:
        ctx.close()


def test_b2_runtime_shutdown_does_not_close_shared_resources_under_hung_worker():
    entered = threading.Event()
    release = threading.Event()
    pipeline_closed = threading.Event()
    queue_closed = threading.Event()

    class _TrackedQueue(InMemoryLeaseQueue):
        def close(self):
            queue_closed.set()
            super().close()

    class _TrackedPipeline(BasePipeline):
        def save_items(self, table, items):
            return True

        def close(self):
            pipeline_closed.set()

    class _HungParser(BaseParser):
        name = "hung"

        def start_requests(self):
            yield Request("https://example.com/hang")

        def parse(self, request, response):
            entered.set()
            release.wait(timeout=5.0)
            return []

    ctx = RuntimeContext(
        RuntimeConfig(
            spider_name="hung_test",
            thread_count=1,
            grace_period_seconds=0.15,
            retry=RetryConfig(lease_seconds=10.0, renew_interval_seconds=2.0),
        ),
        queue=_TrackedQueue(),
        parser_registry=ParserRegistry([_HungParser()]),
        pipelines=[_TrackedPipeline()],
        downloader_factory=lambda use_session: _StubDownloader(),
    )
    executor = RuntimeExecutor(ctx)
    handle = executor.start_run(seed=True)
    assert entered.wait(timeout=3.0)

    # Trigger immediate non-graceful stop while worker is blocked inside parse()
    handle.stop(graceful=False)
    handle.join(timeout=3.0)

    assert not handle.is_alive()
    assert executor.status == "stopped"
    assert executor.shutdown_incomplete is True
    # Shared Pipeline and Queue MUST NOT have been closed underneath the still-alive worker!
    assert not pipeline_closed.is_set()
    assert not queue_closed.is_set()

    # Release blocked worker -> deferred close automatically closes pipeline & queue (no sink leak!)
    release.set()
    for w in executor._workers:
        w.join(timeout=3.0)
    assert pipeline_closed.wait(timeout=3.0)
    assert queue_closed.wait(timeout=3.0)

    # Positional RuntimeConfig("name", "qid", 4) preserves thread_count=4 & stop() is lock-free
    pos_cfg = RuntimeConfig("pos_spider", "pos_qid", 4)
    assert pos_cfg.thread_count == 4
    assert pos_cfg.queue_backend == "memory"

    rt_src = (REPO_ROOT / "feapder" / "core" / "runtime.py").read_text(encoding="utf-8")
    tree = ast.parse(rt_src)
    for node in ast.walk(tree):
        if isinstance(node, ast.ClassDef) and node.name == "RuntimeExecutor":
            for item in node.body:
                if isinstance(item, ast.FunctionDef) and item.name == "stop":
                    for inner in ast.walk(item):
                        if isinstance(inner, ast.Attribute) and inner.attr == "_state_lock":
                            pytest.fail("RuntimeExecutor.stop() must stay lock-free for signal safety")


def test_b2_runtime_config_complete_isolation_downloader_mysql_and_redis_factory(
    monkeypatch, local_redis
):
    port, _ = local_redis
    # Poison global setting to prove RuntimeContext ignores globals
    monkeypatch.setattr(setting, "CURL_CFFI", {"impersonate": "chrome999", "verify": False})
    monkeypatch.setattr(setting, "RANDOM_HEADERS", False)
    monkeypatch.setattr(setting, "DEFAULT_USERAGENT", "GLOBAL-LEAKED-UA")
    monkeypatch.setattr(setting, "REQUEST_TIMEOUT", 999)
    monkeypatch.setattr(setting, "MYSQL_IP", "9.9.9.9")

    cfg = RuntimeConfig(
        spider_name="iso_test",
        queue_backend="redis",
        redis=RedisConfig(host="127.0.0.1", port=port, password="secret_redis_pw"),
        mysql=MysqlConfig(
            host="10.1.2.3",
            port=3307,
            database="isolated_db",
            username="iso_user",
            password="secret_mysql_pw",
            max_retries=5,
        ),
        transport=TransportConfig(
            impersonate=None,
            verify=True,
            timeout=7,
            random_headers=False,
            default_useragent="ISOLATED-UA/2.0",
        ),
        pipeline=PipelineConfig(
            pipelines=("feapder.pipelines.mysql_pipeline.MysqlPipeline",)
        ),
    )

    sanitized = cfg.sanitized_dict()
    assert sanitized["redis"]["password"] == "***"
    assert sanitized["mysql"]["password"] == "***"

    ctx = RuntimeContext(cfg)
    try:
        # 1. Queue auto-wired to RedisLeaseQueue from config.redis
        assert isinstance(ctx.queue, RedisLeaseQueue)

        # 2. CurlCffiDownloader isolated from global setting.*
        dl = ctx.create_downloader()
        try:
            _, session_kwargs, req_opts, _ = dl.build_session_key_and_options(
                Request("https://example.com/iso")
            )
            assert "impersonate" not in session_kwargs
            assert session_kwargs["verify"] is True
            assert req_opts["timeout"] == 7
            assert req_opts["headers"]["User-Agent"] == "ISOLATED-UA/2.0"
        finally:
            dl.close()

        # 3. MysqlPipeline received RuntimeConfig.mysql instead of global setting.MYSQL_IP
        assert len(ctx.pipelines) == 1
        pipe = ctx.pipelines[0]
        assert isinstance(pipe, MysqlPipeline)
        captured_mysql_kwargs = {}

        def _fake_mysql_db(**kwargs):
            captured_mysql_kwargs.update(kwargs)
            return MagicMock()

        monkeypatch.setattr("feapder.pipelines.mysql_pipeline.MysqlDB", _fake_mysql_db)
        _ = pipe.to_db
        assert captured_mysql_kwargs["ip"] == "10.1.2.3"
        assert captured_mysql_kwargs["port"] == 3307
        assert captured_mysql_kwargs["db"] == "isolated_db"
        assert captured_mysql_kwargs["user_name"] == "iso_user"
        assert captured_mysql_kwargs["user_pass"] == "secret_mysql_pw"
        assert captured_mysql_kwargs["max_retries"] == 5
    finally:
        ctx.close()


def test_b2_parser_registry_strict_allowlist_blocks_lifecycle_methods():
    class NormalParser(BaseParser):
        def parse_page(self, request, response):
            return []

    reg = ParserRegistry([NormalParser()], strict=False)
    # Lifecycle/framework methods (including download_midware & Spider methods) are blocked as callbacks
    for forbidden in (
        "close",
        "start_requests",
        "download_midware",
        "validate",
        "start_callback",
        "end_callback",
        "run",
        "start",
    ):
        payload = safe_dumps(
            {
                "schema_version": 2,
                "url": "https://example.com",
                "parser_name": "NormalParser",
                "callback": forbidden,
            }
        )
        with pytest.raises(DeserializationError):
            deserialize_request_v2(payload, parser_registry=reg)

    # Strict mode with explicit @callback / @download_midware decorators
    class StrictParser(BaseParser):
        @callback_decorator
        def parse_allowed(self, request, response):
            return []

        @midware_decorator
        def mw_allowed(self, request):
            return request

        def helper_not_allowed(self, request, response):
            return []

    strict_reg = ParserRegistry([StrictParser()], strict=True)
    ok_payload = safe_dumps(
        {
            "schema_version": 2,
            "url": "https://example.com",
            "parser_name": "StrictParser",
            "callback": "parse_allowed",
            "download_midware": "mw_allowed",
        }
    )
    req = deserialize_request_v2(ok_payload, parser_registry=strict_reg)
    assert req.callback == "parse_allowed"

    bad_payload = safe_dumps(
        {
            "schema_version": 2,
            "url": "https://example.com",
            "parser_name": "StrictParser",
            "callback": "helper_not_allowed",
        }
    )
    with pytest.raises(DeserializationError):
        deserialize_request_v2(bad_payload, parser_registry=strict_reg)


# ===========================================================================
# Batch 2: RequestBuffer & ItemBuffer durability and retry semantics
# ===========================================================================


def test_b2_request_buffer_zadd_failure_rolls_back_without_dedup_poisoning(monkeypatch):
    class _InMemDedup:
        def __init__(self):
            self.seen = set()

        def get(self, key):
            return key in self.seen

        def add(self, keys, skip_check=False):
            if isinstance(keys, list):
                self.seen.update(keys)
            else:
                self.seen.add(keys)
            return True

    dedup = _InMemDedup()
    monkeypatch.setattr(setting, "REQUEST_FILTER_ENABLE", True)
    monkeypatch.setattr(AirSpiderRequestBuffer, "dedup", dedup)

    should_fail = {"flag": True}
    persisted = []

    class _FlakyRedis:
        def zadd(self, table, items, scores):
            if should_fail["flag"]:
                raise ConnectionError("Redis ZADD temporary failure")
            persisted.extend(items)

        def zrem(self, table, items):
            pass

    rb = object.__new__(RequestBuffer)
    rb._stop_event = threading.Event()
    rb._flush_lock = threading.Lock()
    rb._is_adding_to_db = False
    rb._table_request = "demo:z_requests"
    rb._requests_deque = collections.deque()
    rb._del_requests_deque = collections.deque()
    rb._db = _FlakyRedis()

    r1 = Request("https://example.com/1")
    r2 = Request("https://example.com/2")
    rb.put_request(r1)
    rb.put_request(r2)

    # 1. Flush fails on ZADD -> requests restored to deque head, dedup NOT polluted!
    rb.flush()
    assert persisted == []
    assert len(dedup.seen) == 0
    assert [r.url for r in rb._requests_deque] == [
        "https://example.com/1",
        "https://example.com/2",
    ]

    # 2. Redis recovers -> flush succeeds AND commits dedup
    should_fail["flag"] = False
    rb.flush()
    assert len(persisted) == 2
    assert len(rb._requests_deque) == 0
    assert r1.fingerprint in dedup.seen
    assert r2.fingerprint in dedup.seen

    # 3. Duplicate submission afterwards is filtered cleanly
    rb.put_request(Request("https://example.com/1"))
    rb.flush()
    assert len(persisted) == 2


def test_b2_item_buffer_scoped_retry_counts_partial_pipeline_and_air_spider_retry(monkeypatch):
    monkeypatch.setattr(setting, "ITEM_PIPELINES", [])
    monkeypatch.setattr(setting, "ITEM_FILTER_ENABLE", False)
    monkeypatch.setattr(setting, "EXPORT_DATA_MAX_RETRY_TIMES", 2)
    monkeypatch.setattr(setting, "EXPORT_DATA_MAX_FAILED_TIMES", 100)

    # 1. Scoped retry count + multi-pipeline skip of already-succeeded pipeline
    fake_redis = MagicMock()
    fake_redis.zexists.return_value = [1]
    saved_failed_redis = []
    fake_redis.sadd.side_effect = lambda k, v: saved_failed_redis.append(v)
    monkeypatch.setattr(ItemBuffer, "_ItemBuffer__redis_db", fake_redis)

    p1_calls = []
    p2_calls = []
    fail_tables = {"table_a": 2, "table_b": 1}

    class _P1(BasePipeline):
        def save_items(self, table, items):
            p1_calls.append((table, list(items)))
            return True

    class _P2(BasePipeline):
        def save_items(self, table, items):
            p2_calls.append((table, list(items)))
            rem = fail_tables.get(table, 0)
            if rem > 0:
                fail_tables[table] = rem - 1
                return False
            return True

    buf = ItemBuffer(redis_key="scoped_test")
    buf._pipelines = [_P1(), _P2()]

    class _ItemA(Item):
        __table_name__ = "table_a"

        def __init__(self, v):
            self.v = v

    class _ItemB(Item):
        __table_name__ = "table_b"

        def __init__(self, v):
            self.v = v

    # Fail table_a twice (reaches count=2)
    for _ in range(2):
        buf.put_item(_ItemA(1))
        buf.put_item("req_a")
        buf.flush()
    assert saved_failed_redis == []

    # Fail unrelated table_b ONCE -> MUST NOT be abandoned because of table_a's failures!
    buf.put_item(_ItemB(2))
    buf.put_item("req_b")
    buf.flush()
    assert saved_failed_redis == []

    # Retry table_b -> P2 succeeds, AND P1 was SKIPPED (called only once for table_b!)
    buf.put_item(_ItemB(2))
    buf.put_item("req_b")
    buf.flush()
    assert len([c for c in p1_calls if c[0] == "table_b"]) == 1
    assert len([c for c in p2_calls if c[0] == "table_b"]) == 2

    # 2. AirSpider mode retries ONLY failed tables in-memory (no duplicate write of succeeded table)
    air_attempts = {"table_b": 0}
    air_saved = []

    class _FlakyAirPipeline(BasePipeline):
        def save_items(self, table, items):
            if table == "table_b":
                air_attempts["table_b"] += 1
                if air_attempts["table_b"] == 1:
                    return False
            air_saved.append((table, list(items)))
            return True

    air_buf = ItemBuffer(redis_key="air_spider")
    air_buf._pipelines = [_FlakyAirPipeline()]
    air_buf.put_item(_ItemA(10))
    air_buf.put_item(_ItemB(20))
    air_buf.flush()
    assert air_saved == [("table_a", [{"v": 10}])]
    assert air_buf.get_items_count() == 1  # only failed table_b queued for retry!

    air_buf.flush()
    assert air_saved == [("table_a", [{"v": 10}]), ("table_b", [{"v": 20}])]
    assert air_buf.get_items_count() == 0


# ===========================================================================
# Batch 2: Control Plane reliability, Owner Lease anti-fake-stop, API security
# ===========================================================================


def test_b2_reliable_redis_command_queue_survives_supervisor_crash(local_redis):
    port, client = local_redis
    client.flushdb()

    q = RedisCommandQueue(client, namespace="crash_test")
    cmd = RunCommand(run_id="run_recover_1", action="start")
    q.publish(cmd)

    # Supervisor A consumes command and crashes before calling ack()
    claimed_a = q.consume(timeout=0.1)
    assert claimed_a is not None
    assert claimed_a.command_id == cmd.command_id

    # While within visibility window, another supervisor does NOT double-consume
    assert q.consume(timeout=0.05) is None

    # After visibility timeout elapses, reclaim_stale puts command back into ready
    time.sleep(0.18)
    assert q.reclaim_stale(visibility_timeout=0.15) == 1

    # Supervisor B receives the recovered command with a fresh receipt_token
    claimed_b = q.consume(timeout=0.2)
    assert claimed_b is not None
    assert claimed_b.command_id == cmd.command_id
    assert claimed_b.run_id == "run_recover_1"
    assert claimed_b.receipt_token != claimed_a.receipt_token

    # Stale Supervisor A late ack/nack MUST be rejected without deleting Supervisor B's payload!
    assert q.ack(claimed_a.command_id, receipt_token=claimed_a.receipt_token) is False
    assert (
        q.nack(
            claimed_a.command_id,
            requeue=True,
            receipt_token=claimed_a.receipt_token,
        )
        is False
    )

    # Supervisor B acks cleanly with its valid receipt_token
    assert q.ack(claimed_b.command_id, receipt_token=claimed_b.receipt_token) is True

    # Nothing left to reclaim
    time.sleep(0.18)
    assert q.reclaim_stale(visibility_timeout=0.15) == 0


def test_b2_multi_supervisor_prevents_fake_stop_and_owner_terminates_real_process(
    local_redis, tmp_path
):
    port, client = local_redis
    client.flushdb()

    store = RedisRunStore(client, namespace="multisup")
    cmd_queue = RedisCommandQueue(client, namespace="multisup")
    registry = {
        "graceful_spider": "tests.fixtures_worker_targets:graceful_sigterm_target",
    }
    service = RunService(store, cmd_queue, allowed_spiders=registry.keys())

    ready_file = tmp_path / "ready.txt"
    cleanup_file = tmp_path / "cleanup.json"
    rec = service.create_run(
        "graceful_spider",
        parameters={"ready_file": str(ready_file), "cleanup_file": str(cleanup_file)},
    )

    sup_a = WorkerSupervisor(
        store,
        cmd_queue,
        spider_registry=registry,
        python_executable=sys.executable,
        env={"PYTHONPATH": str(REPO_ROOT)},
        env_allowlist={"PATH", "HOME", "LANG", "LC_ALL"},
        cwd=str(REPO_ROOT),
        supervisor_id="sup_A",
        host_id="host_1",
        owner_lease_seconds=30.0,
    )
    sup_b = WorkerSupervisor(
        store,
        cmd_queue,
        spider_registry=registry,
        python_executable=sys.executable,
        env={"PYTHONPATH": str(REPO_ROOT)},
        cwd=str(REPO_ROOT),
        supervisor_id="sup_B",
        host_id="host_1",
        owner_lease_seconds=30.0,
    )

    try:
        # Supervisor A consumes start command and spawns the isolated worker
        assert sup_a.process_once(timeout=0.2) is True
        deadline = time.time() + 10.0
        while not ready_file.exists() and time.time() < deadline:
            time.sleep(0.05)
        assert ready_file.exists()

        running_rec = store.get(rec.run_id)
        assert running_rec.status == RunStatus.RUNNING
        assert running_rec.supervisor_id == "sup_A"
        assert running_rec.host_id == "host_1"
        assert running_rec.pid is not None
        assert running_rec.owner_lease_expires_at > time.time()

        # API requests stop; Supervisor B (NON-owner!) consumes the stop command
        service.stop_run(rec.run_id)
        assert sup_b.process_once(timeout=0.2) is True

        # Supervisor B MUST NOT fake-mark STOPPED while Supervisor A's process is alive!
        after_b = store.get(rec.run_id)
        assert after_b.status == RunStatus.STOPPING
        assert sup_a._processes[rec.run_id].poll() is None

        # Now real owner Supervisor A polls store -> sees STOPPING -> terminates process cleanly
        sup_a.process_once(timeout=0.05)
        final_rec = store.get(rec.run_id)
        assert final_rec.status == RunStatus.STOPPED
        assert cleanup_file.exists()
        assert json.loads(cleanup_file.read_text(encoding="utf-8"))["cleaned"] is True

        # Reconcile dead orphaned PID on same host after owner lease expiry
        orphan = RunRecord(
            run_id="run_orphan_dead",
            spider_name="graceful_spider",
            status=RunStatus.RUNNING,
            pid=99999999,  # non-existent PID
            supervisor_id="sup_dead",
            host_id="host_1",
            owner_lease_expires_at=time.time() - 10.0,
        )
        store.save(orphan)
        assert sup_b.reconcile_runs() == 1
        reconciled = store.get("run_orphan_dead")
        assert reconciled.status == RunStatus.FAILED
        assert "Orphaned" in (reconciled.error or "")
    finally:
        sup_a.stop()
        sup_b.stop()


def test_b2_flask_control_plane_auth_rate_limit_body_cap_quota_and_publish_compensation():
    store = InMemoryRunStore()
    cmd_q = InMemoryCommandQueue()
    service = RunService(
        store,
        cmd_q,
        allowed_spiders={"demo"},
        max_active_runs=1,
    )
    app = create_control_app(
        service,
        auth_token="test-secret-token",
        max_content_length=128,
        rate_limit_per_minute=4,
    )
    client = app.test_client()

    # 1. /health accessible without auth; /runs requires valid Bearer or X-API-Key
    assert client.get("/health").status_code == 200
    assert client.get("/runs").status_code == 401
    assert (
        client.get("/runs", headers={"Authorization": "Bearer wrong"}).status_code == 401
    )
    # Non-ASCII auth header must return 401 (never 500 TypeError in hmac.compare_digest)
    assert (
        client.get("/runs", headers={"X-API-Key": "非ASCII\xff"}).status_code == 401
    )

    auth_headers = {"Authorization": "Bearer test-secret-token"}
    assert client.get("/runs", headers=auth_headers).status_code == 200

    # 2. Oversized payload rejected with 413
    big_resp = client.post(
        "/runs",
        headers=auth_headers,
        json={"spider_name": "demo", "parameters": {"blob": "x" * 512}},
    )
    assert big_resp.status_code == 413

    # 3. Quota enforcement (max_active_runs=1)
    r1 = client.post("/runs", headers=auth_headers, json={"spider_name": "demo"})
    assert r1.status_code == 202
    r2 = client.post("/runs", headers=auth_headers, json={"spider_name": "demo"})
    assert r2.status_code == 429

    # 4. Rate limit enforcement (limit=4/min; previous 4 authenticated calls exhausted window)
    r_limited = client.get("/runs", headers={"X-API-Key": "test-secret-token"})
    assert r_limited.status_code == 429

    # 5. RunService.create_run publish failure compensates record to FAILED (no zombie QUEUED)
    class _FailingQueue(InMemoryCommandQueue):
        def publish(self, command):
            raise RuntimeError("redis command broker unavailable")

    store2 = InMemoryRunStore()
    svc2 = RunService(store2, _FailingQueue(), allowed_spiders={"demo"})
    with pytest.raises(RuntimeError, match="broker unavailable"):
        svc2.create_run("demo")
    runs = store2.list_runs()
    assert len(runs) == 1
    assert runs[0].status == RunStatus.FAILED
    assert "Failed to publish start command" in (runs[0].error or "")
