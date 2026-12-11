# -*- coding: utf-8 -*-
"""
Comprehensive regression & fault-injection test suite for Audit Remediation Batch 3:
- B3-1: RedisDB refactor (no global Encoder monkey patch, no per-op PING, bounded/cancellable
        reconnect, non-blocking SCAN + UNLINK, preserved public API signatures)
- B3-2: Unified log redaction, zero sys.path mutation on import, configurable FingerprintPolicy
- B3-3: Queue V2 production governance limits + dead letter TTL purge + Sink Receipt /
        Monotonic Fencing Guard / Child Request Outbox
- B3-4: Full legacy Spider/Parser/Item contracts inside RuntimeExecutor (start/end callbacks,
        pre_to_db, item.pipelines, item dedup, request_sync, render=True, exception_request,
        failed_request, start_requests yielding Item/callable)
- B3-5: LegacySpiderAdapter & AirSpider/Spider `use_runtime_v2=True` unified kernel execution
        with zero global `strider.setting` pollution
"""

import ast
import inspect
import logging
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

import pymysql
import pytest
import redis

import strider.setting as setting
from strider import AirSpider, FingerprintPolicy, Item, Request, Response, Spider, UpdateItem
from strider.core.base_parser import BaseParser
from strider.core.legacy_adapter import LegacySpiderAdapter
from strider.core.runtime import (
    PipelineConfig,
    RetryConfig,
    RuntimeConfig,
    RuntimeContext,
    RuntimeExecutor,
)
from strider.core.serialization import ParserRegistry, callback as callback_decorator
from strider.db.mysqldb import MysqlDB
from strider.db.redisdb import RedisDB
from strider.pipelines import BasePipeline
from strider.pipelines.receipt import (
    ChildRequestOutboxPublisher,
    IdempotentPipelineWrapper,
    InMemoryOutboxStore,
    InMemoryReceiptStore,
    MysqlReceiptStore,
    OutboxRecord,
    StaleFencingTokenError,
    sink_execution_context,
)
from strider.queue import (
    InMemoryLeaseQueue,
    QueueFullError,
    QueueGovernanceConfig,
    QueueLimitError,
    RedisLeaseQueue,
)
from strider.utils.redact import redact_mapping, redact_sql, redact_text, redact_value

REPO_ROOT = Path(__file__).resolve().parent.parent


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(scope="module")
def local_redis_b3():
    redis_bin = shutil.which("redis-server")
    if not redis_bin:
        pytest.skip("redis-server not available in PATH")

    port = _find_free_port()
    tmp_dir = tempfile.mkdtemp(prefix="strider_b3_redis_")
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

    def __init__(self, responder=None):
        self._responder = responder

    def open(self, ctx=None):
        pass

    def download(self, request):
        if self._responder is not None:
            return self._responder(request)
        return Response(url=request.url, status_code=200, content=b'{"ok":true}')

    def close(self, response=None):
        pass


# ===========================================================================
# B3-1: RedisDB modernization
# ===========================================================================


def test_b3_redisdb_no_global_encoder_patch_no_per_op_ping_bounded_reconnect_and_scan(
    local_redis_b3,
):
    port, raw_client = local_redis_b3
    raw_client.flushdb()

    # 1. Global redis.connection.Encoder must NEVER be monkey-patched
    src = (REPO_ROOT / "strider" / "db" / "redisdb.py").read_text(encoding="utf-8")
    assert "redis.connection.Encoder =" not in src
    assert redis.connection.Encoder.__module__.startswith("redis.")

    # 2. Public API signatures remain preserved
    expected_sigs = {
        "__init__": [
            "self",
            "ip_ports",
            "db",
            "user_pass",
            "url",
            "decode_responses",
            "service_name",
            "max_connections",
            "kwargs",
        ],
        "from_url": ["url"],
        "zadd": ["self", "table", "values", "prioritys"],
        "zget": ["self", "table", "count", "is_pop"],
        "zexists": ["self", "table", "values"],
        "setbit": ["self", "table", "offsets", "values"],
        "getbit": ["self", "table", "offsets"],
    }
    for name, params in expected_sigs.items():
        assert list(inspect.signature(getattr(RedisDB, name)).parameters) == params

    # 3. Zero per-operation PING + local container/bool encoding + SCAN + UNLINK
    db = RedisDB(ip_ports=f"127.0.0.1:{port}", db=0)
    try:
        ping_calls = {"n": 0}
        orig_ping = db._redis.ping

        def _counting_ping(*a, **kw):
            ping_calls["n"] += 1
            return orig_ping(*a, **kw)

        db._redis.ping = _counting_ping

        db.strset("b3_scan:k1", {"a": 1})
        assert db.strget("b3_scan:k1") == "{'a': 1}"
        db.sadd("b3_scan:set", [True, {"x": 2}])
        assert db.sismember("b3_scan:set", True) in (1, True)
        db.zadd("b3_scan:z", "item1", 10)
        popped = db.zrangebyscore("b3_scan:z", 0, 100, is_pop=True)
        assert popped == ["item1"]
        keys = db.getkeys("b3_scan:*")
        assert "b3_scan:k1" in keys
        assert "b3_scan:set" in keys
        db.clear("b3_scan:k1")
        assert db.exists_key("b3_scan:k1") == 0

        # Zero extra PING RTTs across all 8 operations!
        assert ping_calls["n"] == 0
    finally:
        db.close()

    # 4. Bounded & cancellable _reconnect() never loops infinitely
    broken = object.__new__(RedisDB)
    broken._max_reconnect_retries = 2
    broken._reconnect_deadline = 2.0
    broken._reconnect_backoff = 0.02
    broken._stop_event = None
    attempts = {"n": 0}

    def _fail_connect():
        attempts["n"] += 1
        raise redis.exceptions.ConnectionError("refused")

    broken.get_connect = _fail_connect
    t0 = time.monotonic()
    with pytest.raises(redis.exceptions.ConnectionError):
        broken._reconnect()
    assert attempts["n"] == 2
    assert time.monotonic() - t0 < 1.0

    # Immediate cancellation via stop_event
    cancel_ev = threading.Event()
    cancel_ev.set()
    attempts["n"] = 0
    with pytest.raises(redis.exceptions.ConnectionError, match="cancelled"):
        broken._reconnect(max_retries=100, deadline_seconds=60.0, stop_event=cancel_ev)
    assert attempts["n"] == 0


# ===========================================================================
# B3-2: Log redaction, zero sys.path mutation, configurable FingerprintPolicy
# ===========================================================================


def test_b3_log_redaction_and_no_sys_path_mutation_on_import(caplog):
    # 1. Importing strider must NOT mutate sys.path[0]
    code = """
import sys
before = list(sys.path)
import strider
after = list(sys.path)
assert before == after, f"sys.path mutated: {before[:2]} -> {after[:2]}"
print("SYS_PATH_CLEAN")
"""
    env = dict(os.environ)
    env["PYTHONPATH"] = str(REPO_ROOT)
    proc = subprocess.run(
        [sys.executable, "-c", code],
        cwd=tempfile.gettempdir(),
        env=env,
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert proc.returncode == 0, proc.stderr
    assert "SYS_PATH_CLEAN" in proc.stdout

    # 2. Redaction helper scrubs headers, cookies, tokens, proxies, binary, SQL secrets
    redacted = redact_mapping(
        {
            "headers": {
                "Authorization": "Bearer super_secret_jwt",
                "Cookie": "sid=secret_cookie_val",
                "X-Safe": "public",
            },
            "cookies": {"session": "cookie_secret"},
            "proxy": "http://proxyuser:proxypass@10.0.0.2:8080",
            "proxy_auth": ("u", "p"),
            "data": b"\x00\x01binary_secret",
        }
    )
    blob = str(redacted)
    for secret in ("super_secret_jwt", "secret_cookie_val", "cookie_secret", "proxypass", "binary_secret"):
        assert secret not in blob
    assert redacted["headers"]["X-Safe"] == "public"

    sql_safe = redact_sql("UPDATE users SET password='MySecretPassword123', name='alice' WHERE id=1")
    assert "MySecretPassword123" not in sql_safe
    assert "UPDATE users" in sql_safe

    # 3. Request.get_response() DEBUG log redacts sensitive headers/cookies
    req = Request(
        "https://example.com/private",
        headers={"Authorization": "Bearer live_req_token", "Cookie": "sid=live_sid"},
        cookies={"token": "live_cookie_tok"},
    )
    with caplog.at_level(logging.DEBUG):
        resp = req.get_response(downloader=_StubDownloader())
        resp.close()
    for secret in ("live_req_token", "live_sid", "live_cookie_tok"):
        assert secret not in caplog.text


def test_b3_request_configurable_fingerprint_policy():
    # Default policy separates GET vs POST and different account/region/session_scope
    r_get = Request("https://example.com/api", method="GET")
    r_post = Request("https://example.com/api", method="POST")
    assert r_get.fingerprint != r_post.fingerprint

    r_acc1 = Request("https://example.com/me", account_id="acc_1")
    r_acc2 = Request("https://example.com/me", account_id="acc_2")
    assert r_acc1.fingerprint != r_acc2.fingerprint

    r_us = Request("https://example.com/price", region="us")
    r_eu = Request("https://example.com/price", region="eu")
    assert r_us.fingerprint != r_eu.fingerprint

    # Custom policy incorporating headers & cookies
    pol = FingerprintPolicy(
        include_method=True,
        include_headers=("Accept-Language",),
        include_cookies=True,
    )
    r_en = Request(
        "https://example.com/doc",
        headers={"Accept-Language": "en-US"},
        cookies={"locale": "en"},
        fingerprint_policy=pol,
    )
    r_zh = Request(
        "https://example.com/doc",
        headers={"Accept-Language": "zh-CN"},
        cookies={"locale": "en"},
        fingerprint_policy=pol,
    )
    r_ck = Request(
        "https://example.com/doc",
        headers={"Accept-Language": "en-US"},
        cookies={"locale": "zh"},
        fingerprint_policy=pol,
    )
    assert r_en.fingerprint != r_zh.fingerprint
    assert r_en.fingerprint != r_ck.fingerprint


# ===========================================================================
# B3-3: Queue V2 governance limits & Sink Receipt / Fencing / Outbox
# ===========================================================================


@pytest.mark.parametrize("backend_kind", ["memory", "redis"])
def test_b3_queue_v2_governance_limits_and_dead_letter_ttl_purge(
    backend_kind, local_redis_b3
):
    gov = QueueGovernanceConfig(
        max_payload_bytes=64,
        max_error_length=24,
        max_queue_size=2,
        max_delay_seconds=30.0,
        dead_letter_ttl_seconds=0.15,
    )
    if backend_kind == "redis":
        port, client = local_redis_b3
        client.flushdb()
        q = RedisLeaseQueue("gov_test", host="127.0.0.1", port=port, governance=gov)
    else:
        q = InMemoryLeaseQueue(governance=gov)

    try:
        # 1. Payload size cap enforced
        with pytest.raises(QueueLimitError):
            q.enqueue("req_big", '{"blob":"' + "x" * 100 + '"}')

        # 2. Delay cap & NaN/Inf rejected
        with pytest.raises(QueueLimitError):
            q.enqueue("req_far", '{"ok":1}', delay_seconds=120.0)
        with pytest.raises(QueueLimitError):
            q.enqueue("req_inf", '{"ok":1}', delay_seconds=float("inf"))

        # 3. Active backlog cap (max_queue_size=2)
        assert q.enqueue("req_1", '{"i":1}') is True
        assert q.enqueue("req_2", '{"i":2}') is True
        with pytest.raises(QueueFullError):
            q.enqueue("req_3", '{"i":3}')

        # 4. Error truncation + dead letter TTL purge frees payload/meta for re-enqueue
        lease = q.claim("w1", lease_seconds=5.0, count=1)[0]
        assert q.nack(lease.request_id, lease.lease_token, error="E" * 200, force_dead=True) == 2
        dead = q.get_dead_letters()
        assert len(dead) == 1
        assert len(dead[0].last_error) <= 40  # truncated with suffix
        assert dead[0].last_error.endswith("...(truncated)")

        # Active is now 1 (req_2), so req_3 fits!
        assert q.enqueue("req_3", '{"i":3}') is True

        # Wait past dead_letter_ttl_seconds=0.15 -> purge frees req_1
        time.sleep(0.20)
        assert q.purge_expired_dead_letters() == 1
        assert q.stats().dead == 0
    finally:
        q.close()


def test_b3_sink_receipt_fencing_guard_and_child_outbox():
    # 1. Non-idempotent append-only pipeline protected by IdempotentPipelineWrapper
    written_rows = []

    class _NonIdempotentAppendPipeline(BasePipeline):
        def save_items(self, table, items):
            written_rows.extend((table, dict(r)) for r in items)
            return True

    receipt_store = InMemoryReceiptStore()
    wrapped = IdempotentPipelineWrapper(
        _NonIdempotentAppendPipeline(),
        receipt_store,
        pipeline_name="append_sink",
    )

    # Attempt 1 (fencing_token=1): writes row and records receipt (simulate lost Redis ACK afterwards)
    with sink_execution_context(run_id="run_1", request_id="req_1", fencing_token=1):
        assert wrapped.save_items("orders", [{"id": 101, "amount": 50}]) is True
    assert len(written_rows) == 1

    # Attempt 2 (fencing_token=2, redelivered after lost ACK): receipt skips duplicate write!
    with sink_execution_context(run_id="run_1", request_id="req_1", fencing_token=2):
        assert wrapped.save_items("orders", [{"id": 101, "amount": 50}]) is True
    assert len(written_rows) == 1  # ZERO duplicate business write!

    # Stale Worker A arrives late with outdated fencing_token=1 for a new item -> raises StaleFencingTokenError!
    with sink_execution_context(run_id="run_1", request_id="req_1", fencing_token=1):
        with pytest.raises(StaleFencingTokenError):
            wrapped.save_items("orders", [{"id": 102, "amount": 99}])
    assert len(written_rows) == 1

    # 2. MysqlReceiptStore identifier validation & single-transaction INSERT IGNORE -> FOR UPDATE -> UPDATE
    with pytest.raises(ValueError):
        MysqlReceiptStore(MagicMock(), receipt_table="bad`table;DROP TABLE x")
    with pytest.raises(ValueError):
        MysqlReceiptStore(MagicMock(), fence_table="123_invalid")

    sql_events = []
    fake_cursor = MagicMock()
    # INSERT IGNORE creates row with token=3, SELECT ... FOR UPDATE returns (3,), INSERT IGNORE receipt returns 1
    fake_cursor.fetchone.return_value = (3,)
    fake_cursor.execute.side_effect = lambda sql, params=None: (
        sql_events.append(sql.strip().split()[0]),
        1,
    )[1]
    fake_conn = MagicMock()
    fake_db = MagicMock()
    fake_db.get_connection.return_value = (fake_conn, fake_cursor)

    mysql_receipt = MysqlReceiptStore(fake_db)
    business_ran = []
    status = mysql_receipt.execute_in_transaction(
        run_id="run_1",
        request_id="req_db",
        item_key="item_k1",
        pipeline_name="mysql_orders",
        fencing_token=3,
        business_fn=lambda conn, cur: business_ran.append(True),
    )
    assert status == "recorded"
    assert business_ran == [True]
    assert sql_events[:2] == ["SELECT", "INSERT"]
    assert fake_conn.commit.call_count == 1

    # Stale fence (token=2 < stored 3) rolls back and skips business_fn
    fake_cursor.fetchone.return_value = (3,)
    business_ran.clear()
    status_stale = mysql_receipt.execute_in_transaction(
        run_id="run_1",
        request_id="req_db",
        item_key="item_k2",
        pipeline_name="mysql_orders",
        fencing_token=2,
        business_fn=lambda conn, cur: business_ran.append(True),
    )
    assert status_stale == "stale_fence"
    assert business_ran == []
    assert fake_conn.rollback.call_count == 1

    # 3. ChildRequestOutboxPublisher delivers pending records deterministically to Queue V2
    outbox = InMemoryOutboxStore()
    q = InMemoryLeaseQueue()
    assert outbox.add(
        OutboxRecord(
            outbox_id="ob_1",
            run_id="run_1",
            parent_request_id="req_parent",
            child_request_id="req_child_det_1",
            payload_json='{"schema_version":2,"url":"https://example.com/c1"}',
            priority=100,
        )
    ) is True
    # Duplicate child_request_id ignored
    assert outbox.add(
        OutboxRecord(
            outbox_id="ob_dup",
            run_id="run_1",
            parent_request_id="req_parent",
            child_request_id="req_child_det_1",
            payload_json='{"schema_version":2,"url":"https://example.com/c1"}',
        )
    ) is False
    publisher = ChildRequestOutboxPublisher(outbox, q)
    assert publisher.publish_once() == 1
    assert publisher.publish_once() == 0
    assert q.stats().ready == 1


# ===========================================================================
# B3-4: Full legacy Spider/Parser/Item contracts in RuntimeExecutor
# ===========================================================================


def test_b3_runtime_executor_full_legacy_contracts():
    events = []
    default_rows = []
    custom_rows = []
    render_put_back = []

    class _DefaultPipeline(BasePipeline):
        def save_items(self, table, items):
            default_rows.extend((table, dict(r)) for r in items)
            return True

    class _CustomItemPipeline(BasePipeline):
        def save_items(self, table, items):
            custom_rows.extend((table, dict(r)) for r in items)
            return True

    custom_pipe = _CustomItemPipeline()

    class _PreItem(Item):
        __table_name__ = "pre_table"

        def __init__(self, val):
            self.val = val

        def pre_to_db(self):
            self.val = f"pre:{self.val}"

    class _RoutedItem(Item):
        __table_name__ = "routed_table"
        __pipelines__ = [custom_pipe]

        def __init__(self, tag):
            self.tag = tag

    class _FakeRenderDownloader:
        manages_transport_defaults = True

        def open(self, ctx=None):
            pass

        def download(self, request):
            resp = Response(url=request.url, status_code=200, content=b"rendered_html")
            resp.browser = "fake_browser_handle"
            return resp

        def put_back(self, browser):
            render_put_back.append(browser)

        def close_all(self):
            events.append("render_closed")

    class FullContractParser(BaseParser):
        name = "full_contract"

        def start_callback(self):
            events.append("start_callback")

        def end_callback(self):
            events.append("end_callback")

        def start_requests(self):
            yield _PreItem("seed")
            yield lambda: events.append("seed_callback")
            yield Request("https://example.com/root", callback="parse_root")
            yield Request("https://example.com/render", callback="parse_render", render=True)
            yield Request("https://example.com/boom", callback="parse_boom")

        @callback_decorator
        def parse_root(self, request, response):
            # Sync child executes inline before parent commits
            yield Request(
                "https://example.com/sync_step",
                callback="parse_sync",
                request_sync=True,
            )
            # Duplicate PreItem to verify item dedup
            yield _PreItem("dup_val")
            yield _PreItem("dup_val")
            yield _RoutedItem("custom_sink_tag")

        @callback_decorator
        def parse_sync(self, request, response):
            events.append("sync_executed")
            yield _PreItem("from_sync")

        @callback_decorator
        def parse_render(self, request, response):
            events.append(f"rendered:{response.text}")
            return []

        @callback_decorator
        def parse_boom(self, request, response):
            raise ValueError("intentional parse failure")

        def exception_request(self, request, response, e):
            events.append(f"exception_hook:{type(e).__name__}")
            request.is_abandoned = True
            yield request

        def failed_request(self, request, response, e):
            events.append(f"failed_hook:{request.url}")
            yield _PreItem("fallback_from_failed_hook")

    cfg = RuntimeConfig(
        spider_name="full_contract_test",
        thread_count=1,
        retry=RetryConfig(max_retries=2, retry_delay_seconds=0.0, lease_seconds=10.0),
        pipeline=PipelineConfig(
            enable_item_dedup=True, allow_legacy_item_pipelines=True
        ),
        allow_non_durable_callbacks=True,
    )
    ctx = RuntimeContext(
        cfg,
        queue=InMemoryLeaseQueue(),
        parser_registry=ParserRegistry([FullContractParser()]),
        pipelines=[_DefaultPipeline()],
        downloader_factory=lambda use_session: _StubDownloader(),
        render_downloader_factory=lambda: _FakeRenderDownloader(),
    )
    executor = RuntimeExecutor(ctx)
    executor.run_blocking(seed=True)

    assert executor.result is not None
    assert executor.result.execution_status == "succeeded"
    assert executor.result.delivery_status == "partial_failure"
    assert executor.result.succeeded == 2
    assert executor.result.dead == 1
    assert executor.status == "partial_failure"
    assert events[0] == "start_callback"
    assert "seed_callback" in events
    assert "sync_executed" in events
    assert "rendered:rendered_html" in events
    assert "exception_hook:ValueError" in events
    assert "failed_hook:https://example.com/boom" in events
    assert events[-1] == "end_callback"
    assert render_put_back == ["fake_browser_handle"]

    # Item.pre_to_db() ran, duplicates were deduplicated, and fallback item committed
    pre_vals = [r["val"] for tbl, r in default_rows if tbl == "pre_table"]
    assert sorted(pre_vals) == [
        "pre:dup_val",
        "pre:fallback_from_failed_hook",
        "pre:from_sync",
        "pre:seed",
    ]
    # Item-level custom pipeline received routed item only
    assert custom_rows == [("routed_table", {"tag": "custom_sink_tag"})]


# ===========================================================================
# B3-5: LegacySpiderAdapter & unified AirSpider / Spider use_runtime_v2=True
# ===========================================================================


def test_b3_legacy_spider_adapter_and_unified_air_spider_and_spider_v2(local_redis_b3):
    port, client = local_redis_b3
    client.flushdb()

    orig_retries = setting.SPIDER_MAX_RETRY_TIMES
    orig_timeout = setting.REQUEST_TIMEOUT
    orig_threads = setting.SPIDER_THREAD_COUNT

    air_rows = []
    spider_rows = []

    class _CollectPipeline(BasePipeline):
        def __init__(self, sink):
            self._sink = sink

        def save_items(self, table, items):
            self._sink.extend(items)
            return True

    class _SimpleItem(Item):
        __table_name__ = "items"

        def __init__(self, url):
            self.url = url

    # 1. AirSpider with use_runtime_v2=True runs on RuntimeExecutor without mutating global setting
    class MyV2AirSpider(AirSpider):
        __custom_setting__ = dict(
            SPIDER_MAX_RETRY_TIMES=2,
            REQUEST_TIMEOUT=9,
            ITEM_PIPELINES=[],
        )

        def start_requests(self):
            yield Request("https://example.com/air/1")
            yield Request("https://example.com/air/2")

        def parse(self, request, response):
            yield _SimpleItem(request.url)

    air = MyV2AirSpider(
        thread_count=2,
        use_runtime_v2=True,
        pipelines=[_CollectPipeline(air_rows)],
        downloader_factory=lambda use_session: _StubDownloader(),
    )
    air.run_blocking(timeout=10.0)
    assert sorted(r["url"] for r in air_rows) == [
        "https://example.com/air/1",
        "https://example.com/air/2",
    ]
    # Global setting MUST remain completely untouched!
    assert setting.SPIDER_MAX_RETRY_TIMES == orig_retries
    assert setting.REQUEST_TIMEOUT == orig_timeout
    assert setting.SPIDER_THREAD_COUNT == orig_threads

    # 2. Spider with use_runtime_v2=True backed by real RedisLeaseQueue + ReceiptStore
    class MyV2DistSpider(Spider):
        __custom_setting__ = dict(
            SPIDER_MAX_RETRY_TIMES=1,
            REQUEST_TIMEOUT=11,
            ITEM_PIPELINES=[],
        )

        def start_requests(self):
            yield Request("https://example.com/dist/1", callback="parse_detail")

        @callback_decorator
        def parse_detail(self, request, response):
            yield _SimpleItem(request.url)

    redis_q = RedisLeaseQueue("b3_dist_spider", host="127.0.0.1", port=port)
    dist = MyV2DistSpider(
        redis_key="b3_dist_spider",
        thread_count=2,
        use_runtime_v2=True,
        queue=redis_q,
        pipelines=[_CollectPipeline(spider_rows)],
        downloader_factory=lambda use_session: _StubDownloader(),
        receipt_store=InMemoryReceiptStore(),
    )
    dist.run_blocking(timeout=10.0)
    assert spider_rows == [{"url": "https://example.com/dist/1"}]
    assert setting.SPIDER_MAX_RETRY_TIMES == orig_retries
    assert setting.REQUEST_TIMEOUT == orig_timeout

    # 3. Direct LegacySpiderAdapter(MyV2AirSpider, use_parser_factory=True)
    adapter_rows = []
    adapter = LegacySpiderAdapter(
        MyV2AirSpider,
        thread_count=2,
        use_parser_factory=True,
        pipelines=[_CollectPipeline(adapter_rows)],
        downloader_factory=lambda use_session: _StubDownloader(),
    )
    adapter.run_blocking(seed=True)
    assert adapter.status == "succeeded"
    assert sorted(r["url"] for r in adapter_rows) == [
        "https://example.com/air/1",
        "https://example.com/air/2",
    ]


# ===========================================================================
# B3 Review Regressions: Fencing/Receipt, Render & Sync Lifecycle, Error Locks,
# Redaction Gaps, Spider V2 Contracts, RedisDB & CLI Path Hygiene
# ===========================================================================


def test_b3_review_fencing_stale_classification_save_vs_update_and_item_pipelines():
    # 1. save_items and update_items do not collide on identical row payloads
    saved_rows = []
    updated_rows = []

    class _SaveAndUpdatePipe(BasePipeline):
        def save_items(self, table, items):
            saved_rows.extend(items)
            return True

        def update_items(self, table, items, update_keys=()):
            updated_rows.append((tuple(update_keys), list(items)))
            return True

    receipts = InMemoryReceiptStore()
    wrapped = IdempotentPipelineWrapper(_SaveAndUpdatePipe(), receipts, pipeline_name="p_su")
    with sink_execution_context(run_id="r1", request_id="q1", fencing_token=1):
        assert wrapped.save_items("t", [{"id": 1, "v": "a"}]) is True
        assert wrapped.update_items("t", [{"id": 1, "v": "a"}], update_keys=("v",)) is True
        # Repeating exact update is still deduplicated
        assert wrapped.update_items("t", [{"id": 1, "v": "a"}], update_keys=("v",)) is True
    assert len(saved_rows) == 1
    assert len(updated_rows) == 1

    # 2. Item-level item.pipelines are protected by receipt_store, AND StaleFencingTokenError
    # increments stale_count without firing exception_request or counting as failure!
    item_pipe_writes = []
    exc_hook_called = []

    class _ItemSink(BasePipeline):
        def save_items(self, table, items):
            item_pipe_writes.extend(items)
            return True

    item_sink = _ItemSink()

    class _RoutedFencedItem(Item):
        __table_name__ = "fenced_tbl"
        __pipelines__ = [item_sink]

        def __init__(self, v):
            self.v = v

    class _FencedParser(BaseParser):
        name = "fenced_p"

        def start_requests(self):
            yield Request("https://example.com/fenced", request_id="req_fenced_1")

        def parse(self, request, response):
            yield _RoutedFencedItem("payload_1")

        def exception_request(self, request, response, e):
            exc_hook_called.append(type(e).__name__)
            return []

    shared_receipts = InMemoryReceiptStore()
    # Pre-advance fence to token=10 so worker claim with fencing_token=1 is stale!
    shared_receipts.advance_fence("run_fence", "req_fenced_1", 10)
    ctx = RuntimeContext(
        RuntimeConfig(
            spider_name="fence_test",
            thread_count=1,
            pipeline=PipelineConfig(allow_legacy_item_pipelines=True),
        ),
        queue=InMemoryLeaseQueue(),
        parser_registry=ParserRegistry([_FencedParser()]),
        pipelines=[],
        downloader_factory=lambda use_session: _StubDownloader(),
        receipt_store=shared_receipts,
        run_id="run_fence",
    )
    executor = RuntimeExecutor(ctx)
    # Seed & run single worker turn with short timeout (since stale worker won't ack, claim once)
    executor.seed_start_requests()
    lease = ctx.queue.claim("w1", lease_seconds=5.0, count=1)[0]
    assert lease.fencing_token == 1
    from strider.core.runtime import ParserWorker

    worker = ParserWorker("w1", ctx, threading.Event())
    worker.process_lease(lease)
    assert ctx.stale_count == 1
    assert ctx.failed_count == 0
    assert exc_hook_called == []
    assert item_pipe_writes == []
    ctx.close()


def test_b3_review_request_sync_exception_releases_child_render_and_pool_lifecycle():
    put_back_handles = []
    hook_responses = []

    class _SharedPool:
        thread_safe = False

    class _SharedRenderDownloader:
        manages_transport_defaults = True
        webdriver_pool = _SharedPool()
        closed_all_count = 0

        def open(self, ctx=None):
            pass

        def download(self, request):
            resp = Response(url=request.url, status_code=200, content=b"sync_render")
            resp.browser = f"browser_for_{request.url}"
            return resp

        def put_back(self, browser):
            put_back_handles.append(browser)

        def close_all(self):
            self.__class__.closed_all_count += 1

    class _SyncFailParser(BaseParser):
        name = "sync_fail"

        def start_requests(self):
            yield Request("https://example.com/parent")

        def parse(self, request, response):
            yield Request(
                "https://example.com/sync_render_child",
                callback="parse_child",
                request_sync=True,
                render=True,
            )

        def parse_child(self, request, response):
            raise RuntimeError("child parse boom")

        def exception_request(self, request, response, e):
            hook_responses.append(response.url if response is not None else None)
            request.is_abandoned = True
            yield request

    ctx = RuntimeContext(
        RuntimeConfig(
            spider_name="sync_render_test",
            thread_count=2,
            retry=RetryConfig(max_retries=1, retry_delay_seconds=0.0),
        ),
        queue=InMemoryLeaseQueue(),
        parser_registry=ParserRegistry([_SyncFailParser()]),
        pipelines=[],
        downloader_factory=lambda use_session: _StubDownloader(),
        render_downloader_factory=lambda: _SharedRenderDownloader(),
    )
    executor = RuntimeExecutor(ctx)
    executor.run_blocking(seed=True)

    # Child render browser handle MUST be returned to pool and error hook MUST see child response
    assert put_back_handles == ["browser_for_https://example.com/sync_render_child"]
    assert hook_responses == ["https://example.com/sync_render_child"]
    # Shared pool close_all() called exactly ONCE after all workers exited (not once per worker)
    assert _SharedRenderDownloader.closed_all_count == 1

    # Also verify thread_safe=True render pool (PlaywrightDownloader pattern) closes per-thread driver on worker exit
    closed_thread_drivers = []

    class _ThreadSafePool:
        thread_safe = True

        def __init__(self):
            self.ctx = threading.local()

        @property
        def driver(self):
            return getattr(self.ctx, "driver", None)

        @driver.setter
        def driver(self, val):
            self.ctx.driver = val

    ts_pool = _ThreadSafePool()

    class _ThreadLocalRenderDownloader:
        manages_transport_defaults = True
        webdriver_pool = ts_pool

        def open(self, ctx=None):
            pass

        def download(self, request):
            if ts_pool.driver is None:
                ts_pool.driver = f"pw_{threading.get_ident()}"
            resp = Response(url=request.url, status_code=200, content=b"pw_ok")
            resp.browser = ts_pool.driver
            return resp

        def put_back(self, browser):
            pass

        def close(self, driver):
            closed_thread_drivers.append(driver)
            ts_pool.driver = None

        def close_all(self):
            pass

    class _PwParser(BaseParser):
        name = "pw_p"

        def start_requests(self):
            yield Request("https://example.com/pw1", render=True)

        def parse(self, request, response):
            return []

    ctx2 = RuntimeContext(
        RuntimeConfig(spider_name="pw_test", thread_count=1),
        queue=InMemoryLeaseQueue(),
        parser_registry=ParserRegistry([_PwParser()]),
        pipelines=[],
        render_downloader_factory=lambda: _ThreadLocalRenderDownloader(),
    )
    RuntimeExecutor(ctx2).run_blocking(seed=True)
    assert len(closed_thread_drivers) == 1
    assert closed_thread_drivers[0].startswith("pw_")


def test_b3_review_error_hook_locking_no_failed_loop_end_callback_and_reaper_ttl():
    # 1. failed_request yielding a new Request must NOT re-enqueue into active queue (prevents infinite loop)
    failed_hook_calls = {"n": 0}
    exc_hook_locked = []

    class _ErrorHookParser(BaseParser):
        name = "err_hook_p"

        def start_requests(self):
            yield Request("https://example.com/always_fail")

        def parse(self, request, response):
            raise ValueError("boom")

        def exception_request(self, request, response, e):
            # Generator body must run while shared parser lock is held!
            exc_hook_locked.append(shared_lock.locked())
            request.is_abandoned = True
            yield request

        def failed_request(self, request, response, e):
            failed_hook_calls["n"] += 1
            # Legacy pattern: yield modified copy for failed table (must NOT trigger infinite re-crawl)
            copy_req = request.copy()
            copy_req.tag = "failed_record"
            yield copy_req

    registry = ParserRegistry([_ErrorHookParser()])
    shared_lock = registry.get_shared_lock("err_hook_p")
    q = InMemoryLeaseQueue(
        governance=QueueGovernanceConfig(dead_letter_ttl_seconds=0.05)
    )
    ctx = RuntimeContext(
        RuntimeConfig(
            spider_name="err_lock_test",
            thread_count=1,
            retry=RetryConfig(max_retries=1, retry_delay_seconds=0.0, reap_interval_seconds=0.05),
        ),
        queue=q,
        parser_registry=registry,
        pipelines=[],
        downloader_factory=lambda use_session: _StubDownloader(),
    )
    executor = RuntimeExecutor(ctx)
    executor.run_blocking(seed=True)
    assert exc_hook_locked == [True]
    assert failed_hook_calls["n"] == 1
    assert q.stats().active == 0

    # 2. end_callback still executes when seed_start_requests fails
    lifecycle = []

    class _SeedFailParser(BaseParser):
        name = "seed_fail_p"

        def start_callback(self):
            lifecycle.append("start")

        def start_requests(self):
            raise RuntimeError("seed exploded")

        def end_callback(self):
            lifecycle.append("end")

    ctx_seed = RuntimeContext(
        RuntimeConfig(spider_name="seed_fail_test", thread_count=1),
        queue=InMemoryLeaseQueue(),
        parser_registry=ParserRegistry([_SeedFailParser()]),
        pipelines=[],
    )
    with pytest.raises(RuntimeError, match="seed exploded"):
        RuntimeExecutor(ctx_seed).run_blocking(seed=True)
    assert lifecycle == ["start", "end"]

    # 3. _reaper_loop honors dead_letter_ttl_seconds on externally injected queue even if cfg TTL is None
    q_ttl = InMemoryLeaseQueue(governance=QueueGovernanceConfig(dead_letter_ttl_seconds=0.05))
    q_ttl.enqueue("d1", '{"schema_version":2,"url":"https://example.com"}')
    lease = q_ttl.claim("w", lease_seconds=5.0, count=1)[0]
    q_ttl.nack(lease.request_id, lease.lease_token, error="err", force_dead=True)
    assert q_ttl.stats().dead == 1
    ctx_reap = RuntimeContext(
        RuntimeConfig(
            spider_name="reap_ttl",
            thread_count=1,
            keep_alive=True,
            retry=RetryConfig(reap_interval_seconds=0.04),
        ),
        queue=q_ttl,
        parser_registry=ParserRegistry([]),
        pipelines=[],
    )
    ex_reap = RuntimeExecutor(ctx_reap)
    handle = ex_reap.start_run(seed=False)
    try:
        deadline = time.time() + 2.0
        while time.time() < deadline and q_ttl.stats().dead > 0:
            time.sleep(0.03)
        assert q_ttl.stats().dead == 0
    finally:
        handle.stop(graceful=True)
        handle.join(timeout=3.0)

    # 4. replay_dead_letter validates delay_seconds against governance & rejects inf
    q_gov = InMemoryLeaseQueue(governance=QueueGovernanceConfig(max_delay_seconds=10.0))
    q_gov.enqueue("d2", '{"schema_version":2,"url":"https://example.com"}')
    l2 = q_gov.claim("w", lease_seconds=5.0, count=1)[0]
    q_gov.nack(l2.request_id, l2.lease_token, error="err", force_dead=True)
    with pytest.raises(QueueLimitError):
        q_gov.replay_dead_letter("d2", delay_seconds=float("inf"))
    with pytest.raises(QueueLimitError):
        q_gov.replay_dead_letter("d2", delay_seconds=999.0)


def test_b3_review_redaction_url_json_sql_and_request_copy_multipart(caplog):
    # 1. Request.__repr__ & Request.get_response scrub URL credentials & query secrets
    secret_url = "https://u:urlpass@example.com/api?token=qtok123&x-api-key=xk99&page=2"
    req = Request(secret_url)
    rep = repr(req)
    assert "urlpass" not in rep
    assert "qtok123" not in rep
    assert "xk99" not in rep
    assert "page=2" in rep

    with caplog.at_level(logging.DEBUG):
        resp = req.get_response(downloader=_StubDownloader())
        resp.close()
    assert "urlpass" not in caplog.text
    assert "qtok123" not in caplog.text
    assert "xk99" not in caplog.text

    # 2. redact_text scrubs JSON-quoted secrets while preserving benign keys like author
    json_blob = '{"Cookie": "sid=json_cookie_9", "password": "json_pw_9", "X-Api-Key": "json_ak_9", "author": "alice"}'
    cleaned_json = redact_text(json_blob)
    for secret in ("json_cookie_9", "json_pw_9", "json_ak_9"):
        assert secret not in cleaned_json
    assert '"author": "alice"' in cleaned_json

    # 3. redact_value scrubs url key & redact_sql scrubs INSERT VALUES(...)
    rv = redact_value({"url": secret_url})
    assert "urlpass" not in rv["url"]
    assert "qtok123" not in rv["url"]

    ins_sql = "INSERT INTO users (name, password, token) VALUES ('alice', 'InsSecret99', 'tok_abc')"
    cleaned_sql = redact_sql(ins_sql)
    assert "InsSecret99" not in cleaned_sql
    assert "tok_abc" not in cleaned_sql
    assert "VALUES (<redacted>)" in cleaned_sql

    # 4. Request.copy() preserves fingerprint_policy and compute_fingerprint includes multipart
    pol = FingerprintPolicy(include_headers=("X-Tenant",))
    r1 = Request("https://example.com/up", headers={"X-Tenant": "t1"}, fingerprint_policy=pol)
    r1_copy = r1.copy()
    assert r1_copy.fingerprint_policy == pol
    assert r1_copy.fingerprint == r1.fingerprint

    rm1 = Request("https://example.com/upload", multipart={"file": "blob_a"})
    rm2 = Request("https://example.com/upload", multipart={"file": "blob_b"})
    assert rm1.fingerprint != rm2.fingerprint


def test_b3_review_spider_v2_contracts_redisdb_close_kwargs_and_cli_sys_path(local_redis_b3):
    port, raw_client = local_redis_b3
    raw_client.flushdb()

    # 1. Spider(use_runtime_v2=True) supports add_parser, __custom_setting__ REDIS_KEY,
    # auto_start_requests=False, begin_callback/end_callback, auto_stop_when_spider_done, and to_runtime_executor
    cb_events = []
    parsed_urls = []
    seeded_count = {"n": 0}

    class _SubParser(BaseParser):
        name = "sub_p"

        def start_requests(self):
            seeded_count["n"] += 1
            yield Request("https://example.com/from_sub_parser")

        def parse(self, request, response):
            parsed_urls.append(request.url)
            return []

    class ConfiguredV2Spider(Spider):
        __custom_setting__ = dict(REDIS_KEY="custom_prod_queue_key", ITEM_PIPELINES=[])

    q_mem = InMemoryLeaseQueue()
    sp = ConfiguredV2Spider(
        use_runtime_v2=True,
        queue_backend="memory",
        queue=q_mem,
        run_id="pre",
        auto_start_requests=False,
        auto_stop_when_spider_done=True,
        begin_callback=lambda: cb_events.append("begin"),
        end_callback=lambda: cb_events.append("end"),
        downloader_factory=lambda use_session: _StubDownloader(),
        pipelines=[],
    )
    sp.add_parser(_SubParser)
    assert sp._redis_key == "custom_prod_queue_key"
    assert sp._keep_alive is False
    # Pre-seed queue externally so auto_start_requests=False only consumes existing tasks
    q_mem.enqueue_request(
        Request("https://example.com/preseeded", parser_name="sub_p"), run_id="pre"
    )
    sp.run()
    assert seeded_count["n"] == 0
    assert parsed_urls == ["https://example.com/preseeded"]
    assert cb_events == ["begin", "end"]
    assert sp.to_runtime_executor(queue_backend="memory", queue=InMemoryLeaseQueue()) is not None

    # Spider.as_runtime_adapter defaults to queue_backend="redis"
    adapter_cfg = ConfiguredV2Spider.as_runtime_adapter(
        queue=InMemoryLeaseQueue()
    ).config
    assert adapter_cfg.queue_backend == "redis"

    # 2. AirSpider(use_runtime_v2=True) stays finite even if global setting.KEEP_ALIVE is True
    orig_keep_alive = setting.KEEP_ALIVE
    try:
        setting.KEEP_ALIVE = True

        class FiniteAir(AirSpider):
            def start_requests(self):
                yield Request("https://example.com/finite")

            def parse(self, request, response):
                return []

        air = FiniteAir(
            use_runtime_v2=True,
            pipelines=[],
            downloader_factory=lambda use_session: _StubDownloader(),
        )
        assert air._runtime_adapter.config.keep_alive is False
        air.run_blocking(timeout=5.0)
    finally:
        setting.KEEP_ALIVE = orig_keep_alive

    # 3. RedisDB: REDISDB_KWARGS dedup, close() blocks resurrection, clear() UNLINK->DELETE fallback, zrangebyscore("0")
    orig_redis_kwargs = dict(getattr(setting, "REDISDB_KWARGS", {}) or {})
    try:
        setting.REDISDB_KWARGS = {"max_connections": 8, "decode_responses": True, "db": 0}
        db = RedisDB(ip_ports=f"127.0.0.1:{port}", db=0)
        db.zadd("b3_pop_test", "m1", 10)
        # String "0" must NOT pop!
        assert db.zrangebyscore("b3_pop_test", 0, 100, is_pop="0") == ["m1"]
        assert db.zrangebyscore("b3_pop_test", 0, 100, is_pop="0") == ["m1"]

        # clear() falls back to delete() when UNLINK raises ResponseError (Pika / old Redis)
        db.strset("b3_unlink_fb", "v")
        orig_unlink = db._redis.unlink

        def _fail_unlink(*a, **kw):
            raise redis.exceptions.ResponseError("unknown command 'UNLINK'")

        db._redis.unlink = _fail_unlink
        db.clear("b3_unlink_fb")
        db._redis.unlink = orig_unlink
        assert db.exists_key("b3_unlink_fb") == 0

        db.close()
        with pytest.raises(redis.exceptions.ConnectionError, match="closed"):
            _ = db._redis
        with pytest.raises(redis.exceptions.ConnectionError, match="closed"):
            db._reconnect()
    finally:
        setting.REDISDB_KWARGS = orig_redis_kwargs

    # 4. CLI helper restores project root to sys.path on demand without mutating on library import
    from strider.commands import cmdline

    orig_sys_path = list(sys.path)
    orig_cwd = os.getcwd()
    tmp_proj = tempfile.mkdtemp(prefix="strider_cli_proj_")
    try:
        spiders_dir = os.path.join(tmp_proj, "spiders")
        os.makedirs(spiders_dir, exist_ok=True)
        os.chdir(spiders_dir)
        sys.path = [p for p in sys.path if p != tmp_proj]
        cmdline._ensure_project_cwd_in_sys_path()
        assert sys.path[0] == os.path.realpath(tmp_proj) or sys.path[0] == tmp_proj
    finally:
        os.chdir(orig_cwd)
        sys.path = orig_sys_path
        shutil.rmtree(tmp_proj, ignore_errors=True)
