# -*- coding: utf-8 -*-
"""Comprehensive regression tests covering all 28 Code Review findings (P0-P3)."""

import ast
import datetime
from decimal import Decimal
import gc
import http.cookiejar as cookiejar
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
from pathlib import Path
from socketserver import ThreadingMixIn
import subprocess
import sys
import threading
import time
import warnings

import pymysql
import pytest

import strider.setting as setting
from strider.buffer.item_buffer import ItemBuffer
from strider.buffer.request_buffer import RequestBuffer
from strider.control.flask_app import create_control_app
from strider.control.models import RunCommand, RunStatus
from strider.control.service import RunService
from strider.control.store import InMemoryCommandQueue, InMemoryRunStore
from strider.control.supervisor import WorkerSupervisor
from strider.control import worker_entry
from strider.core.base_parser import BaseParser
from strider.core.collector import Collector
from strider.core.exceptions import SpiderRuntimeError
from strider.core.parser_control import ParserControl
from strider.core.runtime import (
    ParserWorker,
    RuntimeConfig,
    RuntimeContext,
    RuntimeExecutor,
    RetryConfig,
    TransportConfig,
)
from strider.core.scheduler import Scheduler
from strider.core.serialization import (
    DeserializationError,
    download_midware as midware_decorator,
    ParserRegistry,
    SerializationError,
    deserialize_request_v2,
    ensure_json_safe,
    safe_dumps,
    serialize_request_v2,
)
from strider.db.mysqldb import MysqlDB
from strider.network.downloader._curl_cffi import (
    CurlCffiDownloader,
    _build_curl_mime,
    _normalize_proxies,
)
from strider.network.downloader.errors import (
    HTTPError,
    InvalidRequestError,
    TlsError,
)
from strider.network.item import Item
from strider.network.request import Request
from strider.network.response import Response
from strider.pipelines.mysql_pipeline import MysqlPipeline
from strider.queue.base import (
    InMemoryLeaseQueue,
    LeaseRenewer,
    QueueConnectionError,
    QueueError,
)
from strider.utils.tail_thread import TailThread


REPO_ROOT = Path(__file__).resolve().parent.parent


class _ThreadedServer(ThreadingMixIn, HTTPServer):
    daemon_threads = True
    allow_reuse_address = True
    request_queue_size = 128


class _RegressionHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):
        pass

    def do_GET(self):
        if self.path == "/stream-utf8":
            payload = ("你好世界-第一行\r\n第二行-中文流\n第三行尾部").encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            # Write small chunks that split multi-byte UTF-8 sequences and CRLF
            for idx in range(0, len(payload), 2):
                self.wfile.write(payload[idx : idx + 2])
                self.wfile.flush()
            return

        body = b'{"ok":true}'
        self.send_response(200)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


@pytest.fixture(scope="module")
def local_server():
    server = _ThreadedServer(("127.0.0.1", 0), _RegressionHandler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield f"http://127.0.0.1:{port}"
    server.shutdown()
    server.server_close()


# ---------------------------------------------------------------------------
# Batch 1: Packaging (P0), proxy_pool_old (P1), Response (P1/P2), CurlCffi (P1/P2)
# ---------------------------------------------------------------------------


def test_p0_zero_six_and_requests_in_clean_subprocess():
    code = """
import sys
class _Blocker:
    def find_spec(self, fullname, path, target=None):
        root = fullname.split(".")[0]
        if root in ("six", "requests", "urllib3"):
            raise ModuleNotFoundError(f"Blocked dependency: {fullname}")
        return None
sys.meta_path.insert(0, _Blocker())
import strider
from strider.network.selector import extract_regex
from strider.utils.tools import _is_listlike
import strider.network.proxy_pool_old as ppo
assert extract_regex(r"a(\\d+)", "a42") == ["42"]
assert _is_listlike([1, 2]) is True
assert _is_listlike("abc") is False
assert hasattr(ppo, "curl_requests")
print("OK")
"""
    proc = subprocess.run(
        [sys.executable, "-c", code],
        cwd=str(REPO_ROOT),
        capture_output=True,
        text=True,
        timeout=20,
    )
    assert proc.returncode == 0, proc.stderr
    assert "OK" in proc.stdout


def test_p1_proxy_pool_old_uses_curl_cffi_and_closes_response(monkeypatch, tmp_path):
    import strider.network.proxy_pool_old as ppo

    closed = []

    class _FakeResp:
        text = "1.2.3.4:8080\n"

        def close(self):
            closed.append(True)

    monkeypatch.setattr(ppo, "proxy_path", str(tmp_path))
    monkeypatch.setattr(ppo.curl_requests, "get", lambda url, timeout=20: _FakeResp())
    proxies = ppo.get_proxy_from_http(
        "http://proxy.example/list", local_proxy_file_cache_timeout=0
    )
    assert closed == [True]
    assert len(proxies) == 1
    assert proxies[0]["http"] == "http://1.2.3.4:8080"


def test_p1_p2_response_stream_unicode_iter_lines_and_json_edge_cases(local_server):
    dl = CurlCffiDownloader()
    try:
        # 1. Streaming iter_content with decode_unicode=True across multi-byte UTF-8
        req = Request(f"{local_server}/stream-utf8", stream=True)
        resp = dl.download(req)
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            chunks = list(resp.iter_content(chunk_size=3, decode_unicode=True))
        assert "".join(chunks) == "你好世界-第一行\r\n第二行-中文流\n第三行尾部"
        assert not [w for w in caught if "CurlCffiWarning" in w.category.__name__]
        # Post-consume .content must not fail or raise StreamConsumedError
        assert resp.content == b""

        # 2. Streaming iter_lines with decode_unicode=True
        resp2 = dl.download(Request(f"{local_server}/stream-utf8", stream=True))
        with warnings.catch_warnings(record=True) as caught2:
            warnings.simplefilter("always")
            lines = list(resp2.iter_lines(chunk_size=4, decode_unicode=True))
        assert lines == ["你好世界-第一行", "第二行-中文流", "第三行尾部"]
        assert not [w for w in caught2 if "CurlCffiWarning" in w.category.__name__]
        assert resp2._closed is True

        # 3. Custom delimiter streaming iter_lines
        resp3 = dl.download(Request(f"{local_server}/stream-utf8", stream=True))
        parts = list(resp3.iter_lines(chunk_size=3, decode_unicode=True, delimiter="-"))
        assert parts == ["你好世界", "第一行\r\n第二行", "中文流\n第三行尾部"]
    finally:
        dl.close()

    # 4. Response.json with invalid charset falls back cleanly to UTF-8
    bad_cs = Response(
        url="http://example.com/api",
        headers={"Content-Type": "application/json; charset=not-a-real-charset"},
        content='{"k":"中文"}'.encode("utf-8"),
    )
    assert bad_cs.json == {"k": "中文"}

    # 5. Response.json with UTF-16 (RFC 8259)
    utf16_resp = Response(
        url="http://example.com/api",
        headers={"Content-Type": "application/json"},
        content='{"n":1}'.encode("utf-16"),
    )
    assert utf16_resp.json == {"n": 1}


def test_p1_p2_curl_cffi_concurrent_close_short_threads_proxy_and_mime(local_server):
    # Single-scheme proxies must NOT collapse into global proxy
    p_str, p_dict, _ = _normalize_proxies(None, {"http": "http://only-http:8080"})
    assert p_str is None
    assert p_dict == {"http": "http://only-http:8080"}

    # Dual-scheme identical proxy DOES collapse
    p_str2, p_dict2, _ = _normalize_proxies(
        None, {"http": "http://both:8080", "https": "http://both:8080"}
    )
    assert p_str2 == "http://both:8080"
    assert p_dict2 is None

    # Explicit request proxy=None overrides config proxy
    dl_cfg = CurlCffiDownloader(config={"proxy": "http://default-proxy:8080"})
    k1, sk1, _, _ = dl_cfg.build_session_key_and_options(
        Request("https://example.com", proxy=None)
    )
    assert "proxy" not in sk1 and "proxies" not in sk1

    # proxy_auth and default_headers are part of SessionKey
    k_auth1, _, _, _ = dl_cfg.build_session_key_and_options(
        Request("https://example.com", proxy_auth=("u1", "p1"), default_headers=True)
    )
    k_auth2, _, _, _ = dl_cfg.build_session_key_and_options(
        Request("https://example.com", proxy_auth=("u2", "p2"), default_headers=True)
    )
    k_dh, _, _, _ = dl_cfg.build_session_key_and_options(
        Request("https://example.com", proxy_auth=("u1", "p1"), default_headers=False)
    )
    assert k_auth1 != k_auth2
    assert k_auth1 != k_dh
    dl_cfg.close()

    # _build_curl_mime supports sequence of (k, v) with bytes & rejects bad data type
    recorded_parts = []

    class _FakeMime:
        def addpart(self, **kwargs):
            recorded_parts.append(kwargs)

        def close(self):
            pass

    _build_curl_mime(
        _FakeMime,
        files={"f": ("a.bin", b"\x01\x02")},
        data=[("raw", b"\xff\x00"), ("multi", ["x", "y"])],
    )
    assert recorded_parts[0] == {"name": "raw", "data": b"\xff\x00"}
    assert recorded_parts[1] == {"name": "multi", "data": b"x"}
    assert recorded_parts[2] == {"name": "multi", "data": b"y"}

    with pytest.raises(InvalidRequestError):
        _build_curl_mime(_FakeMime, files={"f": b"ok"}, data="raw-string-invalid")

    # Concurrent close() + short-lived threads: zero OrderedDict mutation errors & zero leak
    dl = CurlCffiDownloader(max_sessions=8)
    errors = []

    def _worker(i):
        try:
            for j in range(3):
                r = dl.download(Request(f"{local_server}/ok?w={i}&j={j}"))
                assert r.status_code == 200
        except Exception as exc:
            # A session closed mid-request during concurrent shutdown is acceptable,
            # but OrderedDict RuntimeError must NEVER happen.
            if isinstance(exc, RuntimeError) and "OrderedDict" in str(exc):
                errors.append(exc)

    threads = [threading.Thread(target=_worker, args=(i,)) for i in range(12)]
    for t in threads:
        t.start()
    for _ in range(5):
        time.sleep(0.01)
        dl.close()
    for t in threads:
        t.join(timeout=10)
    assert not errors

    # Short-lived threads auto-release sessions on thread exit + GC
    def _short_worker():
        r = dl.download(Request(f"{local_server}/ok"))
        assert r.status_code == 200

    short_threads = [threading.Thread(target=_short_worker) for _ in range(4)]
    for t in short_threads:
        t.start()
    for t in short_threads:
        t.join(timeout=10)
    del short_threads
    gc.collect()
    assert dl.active_session_count == 0
    dl.close()

    # Deterministic epoch-race regression: close() bumping epoch while get_session()
    # creates a session must never self-deadlock when replacing self._local.holder.
    race_barrier = threading.Barrier(2)
    factory_calls = 0

    class _NoopSession:
        def close(self):
            pass

    def _epoch_race_factory(**kwargs):
        nonlocal factory_calls
        factory_calls += 1
        if factory_calls == 2:
            race_barrier.wait(timeout=3)
            time.sleep(0.05)
        return _NoopSession()

    race_dl = CurlCffiDownloader(
        session_factory=_epoch_race_factory, curl_mime_cls=object
    )
    race_errors = []

    def _race_worker():
        try:
            k1, sk1, _, _ = race_dl.build_session_key_and_options(
                Request("https://epoch-a.example")
            )
            race_dl.get_session(k1, sk1)
            k2, sk2, _, _ = race_dl.build_session_key_and_options(
                Request("https://epoch-b.example")
            )
            race_dl.get_session(k2, sk2)
        except Exception as exc:
            race_errors.append(exc)

    race_thread = threading.Thread(target=_race_worker, daemon=True)
    race_thread.start()
    race_barrier.wait(timeout=3)
    race_dl.close()
    race_thread.join(timeout=3)
    assert not race_thread.is_alive(), "get_session() deadlocked on concurrent close()"
    assert not race_errors
    race_dl.close()


# ---------------------------------------------------------------------------
# Batch 2: Lifecycle, TailThread, Scheduler, ParserControl, UserPool
# ---------------------------------------------------------------------------


def test_p1_tail_thread_run_blocking_propagates_exception():
    class _FailingSpider(TailThread):
        def run(self):
            raise SpiderRuntimeError("fatal boom", exit_code=137)

    spider = _FailingSpider()
    with pytest.raises(SpiderRuntimeError) as exc_info:
        spider.run_blocking(timeout=5)
    assert exc_info.value.exit_code == 137


def test_p1_p2_scheduler_keep_alive_stop_two_stage_shutdown_and_no_stop_clear():
    # Verify keep_alive=True exits cleanly when stop() is called, and two-stage order holds
    events = []

    class _FakeThread:
        def __init__(self, name):
            self.name = name
            self._started = threading.Event()
            self._started.set()

        def stop(self):
            events.append(f"stop:{self.name}")

        def join(self, timeout=None):
            events.append(f"join:{self.name}")

    sched = object.__new__(Scheduler)
    sched._stop_event = threading.Event()
    sched._keep_alive = True
    sched._is_notify_end = False
    sched._parsers = []
    sched._collector = _FakeThread("collector")
    sched._parser_controls = [_FakeThread("parser")]
    sched._request_buffer = _FakeThread("req_buf")
    sched._item_buffer = _FakeThread("item_buf")
    sched._heartbeat_thread = _FakeThread("heartbeat")
    sched._heartbeat_stop_event = threading.Event()
    sched._owned_threads = [
        sched._request_buffer,
        sched._item_buffer,
        sched._collector,
        *sched._parser_controls,
        sched._heartbeat_thread,
    ]
    sched.is_reach_next_spider_time = lambda: True
    sched._start = lambda: None
    sched.all_thread_is_done = lambda: True
    sched.check_task_status = lambda: None
    end_called = []
    sched.spider_end = lambda: end_called.append(True)

    # Trigger stop before/during run
    sched._stop_event.set()
    sched.run()

    assert end_called == [True]
    # Stage 1 (collector & parser) must be stopped AND joined before Stage 2 buffers are stopped
    assert events.index("join:parser") < events.index("stop:req_buf")
    assert events.index("join:parser") < events.index("stop:item_buf")

    # Collector.run() must NOT clear an already-set stop event
    col = object.__new__(Collector)
    col._stop_event = threading.Event()
    col._stop_event.set()
    col._is_collector_task = False
    col.run()  # returns immediately without looping
    assert col._stop_event.is_set()


def test_p1_p2_parser_control_debug_log_fallback_and_retryable_semantics(monkeypatch):
    monkeypatch.setattr(setting, "LOG_LEVEL", "DEBUG")
    monkeypatch.setattr(setting, "SPIDER_MAX_RETRY_TIMES", 3)
    monkeypatch.setattr(setting, "PROXY_MAX_FAILED_TIMES", 1)
    monkeypatch.setattr(setting, "SAVE_FAILED_REQUEST", False)

    # 1. DEBUG logging with non-JSON attribute on Request must NOT crash deal_request
    bad_req = Request("http://example.com/fail", parser_name="demo")
    bad_req.non_json_obj = object()  # causes request.to_dict to raise SerializationError
    formatted = ParserControl._format_request_for_log(bad_req)
    assert isinstance(formatted, str) and "http://example.com/fail" in formatted

    # 2. Retryable / abandon / proxy-drop policy
    err_404 = HTTPError("404 Not Found", retryable=False, code=404)
    assert ParserControl._is_abandoned_exception(err_404) is True
    assert ParserControl._should_drop_proxy_on_exception(err_404) is False

    err_503 = HTTPError("503 Unavailable", retryable=True, code=503)
    assert ParserControl._is_abandoned_exception(err_503) is False
    assert ParserControl._should_drop_proxy_on_exception(err_503) is True

    err_tls = TlsError("cert verify failed")
    assert ParserControl._is_abandoned_exception(err_tls) is False
    assert ParserControl._should_drop_proxy_on_exception(err_tls) is True

    err_inv = InvalidRequestError("bad url")
    assert ParserControl._is_abandoned_exception(err_inv) is True
    assert ParserControl._should_drop_proxy_on_exception(err_inv) is False


def test_p2_user_pool_get_user_propagates_not_implemented(monkeypatch):
    import types

    if "strider.utils.webdriver" not in sys.modules:
        fake_wd = types.ModuleType("strider.utils.webdriver")
        fake_wd.WebDriver = object
        fake_wd.WebDriverPool = object
        monkeypatch.setitem(sys.modules, "strider.utils.webdriver", fake_wd)

    from strider.network.user_pool.normal_user_pool import NormalUserPool

    pool = object.__new__(NormalUserPool)
    pool._get_user_id = lambda: None

    def _raise_ni():
        raise NotImplementedError("login not implemented")

    pool.run = _raise_ni
    with pytest.raises(NotImplementedError):
        pool.get_user(block=True)


# ---------------------------------------------------------------------------
# Batch 3: Serialization, Request, ItemBuffer, RequestBuffer, MysqlDB
# ---------------------------------------------------------------------------


def test_p1_p2_p3_serialization_meta_injection_nan_cookies_bytes_and_copy():
    # Reject NaN / Inf
    for bad_float in (float("nan"), float("inf"), float("-inf")):
        with pytest.raises(SerializationError):
            ensure_json_safe(bad_float)
        with pytest.raises(SerializationError):
            safe_dumps({"x": bad_float})

    # Reject meta shadowing internal/Request attributes
    for forbidden_key in ("_downloader", "verify", "proxies", "get_response", "downloader", "url"):
        payload = json.dumps(
            {
                "schema_version": 2,
                "url": "https://example.com",
                "meta": {forbidden_key: "injected"},
            }
        )
        with pytest.raises(DeserializationError):
            deserialize_request_v2(payload)

    # Type errors during deserialization must normalize to DeserializationError
    bad_priority = json.dumps({"schema_version": 2, "url": "https://example.com", "priority": "abc"})
    with pytest.raises(DeserializationError):
        deserialize_request_v2(bad_priority)

    bad_headers = json.dumps({"schema_version": 2, "url": "https://example.com", "headers": ["x"]})
    with pytest.raises(DeserializationError):
        deserialize_request_v2(bad_headers)

    # CookieJar support in both Request.to_dict and serialize_request_v2
    jar = cookiejar.CookieJar()
    c = cookiejar.Cookie(
        version=0,
        name="sid",
        value="abc123",
        port=None,
        port_specified=False,
        domain="example.com",
        domain_specified=True,
        domain_initial_dot=False,
        path="/",
        path_specified=True,
        secure=False,
        expires=None,
        discard=True,
        comment=None,
        comment_url=None,
        rest={},
    )
    jar.set_cookie(c)
    req_cookie = Request("https://example.com", cookies=jar)
    assert req_cookie.to_dict["cookies"] == {"sid": "abc123"}

    req_v2 = Request("https://example.com", cookies=jar, data=b"\x00\x01bin")
    v2_str = serialize_request_v2(req_v2)
    restored = deserialize_request_v2(v2_str)
    assert isinstance(restored.requests_kwargs["cookies"], cookiejar.CookieJar)
    restored_cookies = list(restored.requests_kwargs["cookies"])
    assert len(restored_cookies) == 1
    assert restored_cookies[0].name == "sid"
    assert restored_cookies[0].value == "abc123"
    assert restored_cookies[0].domain == "example.com"
    assert restored_cookies[0].domain_initial_dot is False
    assert restored_cookies[0].path == "/"
    assert restored_cookies[0].secure is False
    assert restored.get_cookies() == {"sid": "abc123"}
    assert restored.requests_kwargs["data"] == b"\x00\x01bin"

    # Request.copy() must strip parent request_id
    parent = Request("https://example.com/parent", request_id="req_parent_1")
    cloned = parent.copy()
    assert getattr(cloned, "request_id", None) is None


def test_p1_p2_item_buffer_failed_items_normalization_and_request_buffer_isolation(monkeypatch):
    # 1. ItemBuffer: datetime/Decimal/bytes in failed_items serialize safely + _is_adding_to_db resets
    buf = object.__new__(ItemBuffer)
    buf._redis_key = "demo"
    buf._table_request = "demo:requests"
    buf._table_failed_items = "demo:failed_items"
    buf._is_adding_to_db = False
    buf.export_retry_times = 999
    buf.export_falied_times = 0
    buf._item_tables = {}
    buf._item_pipelines = {}
    buf._item_update_keys = {}
    buf._have_mysql_pipeline = False
    buf._mysql_pipeline = None
    buf._task_table = None
    buf._pipelines = []
    saved_failed = []

    class _FakeRedis:
        def sadd(self, key, val):
            saved_failed.append((key, val))

        def zrem(self, key, vals):
            pass

    monkeypatch.setattr(ItemBuffer, "_ItemBuffer__redis_db", _FakeRedis())
    monkeypatch.setattr(setting, "ITEM_FILTER_ENABLE", False)
    monkeypatch.setattr(setting, "EXPORT_DATA_MAX_RETRY_TIMES", 1)
    monkeypatch.setattr(setting, "EXPORT_DATA_MAX_FAILED_TIMES", 100)

    class _FailPipeline:
        def save_items(self, table, datas):
            return False

    buf._pipelines = [_FailPipeline()]

    item = Item()
    item.table_name = "products"
    item["created_at"] = datetime.datetime(2026, 12, 10, 12, 0, 0)
    item["price"] = Decimal("19.99")
    item["raw"] = b"\xde\xad"

    buf._ItemBuffer__add_item_to_db([item], [], [], [], [])
    assert buf._is_adding_to_db is False
    assert len(saved_failed) == 1
    parsed = json.loads(saved_failed[0][1])
    row = parsed["add"][0]["datas"][0]
    assert row["created_at"] == "2026-12-10T12:00:00"
    assert row["price"] == "19.99"
    assert "__strider_b64__" in row["raw"]

    # 2. RequestBuffer: one bad request must NOT drop valid siblings or poison dedup
    rb = object.__new__(RequestBuffer)
    rb._is_adding_to_db = False
    rb._table_request = "demo:requests"
    rb._requests_deque = __import__("collections").deque()
    rb._del_requests_deque = __import__("collections").deque()
    added_batches = []
    dedup_seen = []

    class _FakeRedisDB:
        def zadd(self, table, items, scores):
            added_batches.append((table, list(items), list(scores)))

        def zrem(self, table, items):
            pass

    rb._db = _FakeRedisDB()
    rb.is_exist_request = lambda req: (dedup_seen.append(req.url), False)[1]

    bad = Request("https://example.com/bad")
    bad.unserializable = object()
    good = Request("https://example.com/good")
    rb._requests_deque.extend([bad, good])

    rb._RequestBuffer__add_request_to_db()
    assert rb._is_adding_to_db is False
    assert dedup_seen == ["https://example.com/good"]  # bad never poisoned dedup!
    assert len(added_batches) == 1
    assert len(added_batches[0][1]) == 1
    assert "https://example.com/good" in added_batches[0][1][0]


def test_p2_mysql_get_connection_cleanup_exception_callfunc_and_pipeline_lock(monkeypatch):
    # 1. get_connection closes conn if conn.cursor() fails
    closed_conns = []

    class _BadCursorConn:
        def cursor(self):
            raise RuntimeError("cursor failed")

        def close(self):
            closed_conns.append(True)

    class _FakePool:
        def connection(self, shareable=False):
            return _BadCursorConn()

    db = object.__new__(MysqlDB)
    db.connect_pool = _FakePool()
    with pytest.raises(RuntimeError, match="cursor failed"):
        db.get_connection()
    assert closed_conns == [True]

    # 2. exception_callfunc must NOT fire on transient retry that later succeeds
    db2 = object.__new__(MysqlDB)
    db2._max_retries = 3
    db2._retry_backoff = 0.0
    attempts = {"n": 0}

    def _flaky_write(sql, datas=None):
        attempts["n"] += 1
        if attempts["n"] == 1:
            raise pymysql.err.OperationalError(1213, "Deadlock found")
        return 1

    db2._execute_write = _flaky_write
    cb_calls = []
    assert db2.add("INSERT INTO t VALUES (1)", exception_callfunc=cb_calls.append) == 1
    assert cb_calls == []

    # Fires exactly ONCE on final failure
    def _always_fail(sql, datas=None):
        raise pymysql.err.OperationalError(1213, "Deadlock persistent")

    db2._execute_write = _always_fail
    with pytest.raises(pymysql.err.OperationalError):
        db2.add("INSERT INTO t VALUES (1)", exception_callfunc=cb_calls.append)
    assert len(cb_calls) == 1

    # 3. MysqlPipeline.to_db lock prevents duplicate MysqlDB creation under concurrency
    # and close() only closes self-owned MysqlDB instances (never externally injected db).
    created = []

    class _CloseableFakeDB:
        def __init__(self):
            self.closed = False

        def close(self):
            self.closed = True

    def _fake_mysql_cls():
        time.sleep(0.02)
        obj = _CloseableFakeDB()
        created.append(obj)
        return obj

    monkeypatch.setattr("strider.pipelines.mysql_pipeline.MysqlDB", _fake_mysql_cls)
    pipe = MysqlPipeline()
    results = []
    threads = [threading.Thread(target=lambda: results.append(pipe.to_db)) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=5)
    assert len(created) == 1
    assert all(r is created[0] for r in results)
    pipe.close()
    assert created[0].closed is True

    external_db = _CloseableFakeDB()
    injected_pipe = MysqlPipeline(db=external_db)
    assert injected_pipe.to_db is external_db
    injected_pipe.close()
    assert external_db.closed is False


# ---------------------------------------------------------------------------
# Batch 4: Queue V2 & Runtime
# ---------------------------------------------------------------------------


def test_p1_p2_p3_queue_v2_and_runtime_resilience(monkeypatch):
    # 1. limit <= 0 returns empty/zero; claim_requests isolates poison payloads
    q = InMemoryLeaseQueue()
    assert q.get_dead_letters(limit=0) == []
    assert q.reap_expired(limit=0) == (0, 0)

    q.enqueue("req_poison", '{"schema_version":2,"url":"https://a.test","meta":{"_bad":1}}', priority=1)
    q.enqueue_request(Request("https://a.test/good", priority=2), request_id="req_good")

    claimed = q.claim_requests("w1", count=2)
    assert len(claimed) == 1
    assert claimed[0][0].request_id == "req_good"
    dead = q.get_dead_letters(limit=10)
    assert [d.request_id for d in dead] == ["req_poison"]

    # Duplicate active request_id raises when raise_on_duplicate=True
    with pytest.raises(QueueError):
        q.enqueue_request(
            Request("https://a.test/dup"), request_id="req_good", raise_on_duplicate=True
        )

    # 2. LeaseRenewer marks stale when transient errors persist past lease deadline
    q2 = InMemoryLeaseQueue()
    q2.enqueue_request(Request("https://a.test/slow"), request_id="req_slow")
    lease = q2.claim("w1", lease_seconds=0.12)[0]
    stale_events = []

    def _broken_renew(*args, **kwargs):
        raise QueueConnectionError("redis down")

    q2.renew = _broken_renew
    with LeaseRenewer(
        q2,
        lease,
        lease_seconds=0.12,
        interval_seconds=0.03,
        on_stale=stale_events.append,
    ):
        time.sleep(0.25)
    assert lease.is_stale is True
    assert len(stale_events) == 1

    # 3. RuntimeConfig.from_setting clamps renew_interval and parses REDISDB_IP_PORTS
    monkeypatch.setattr(setting, "REQUEST_LOST_TIMEOUT", 6)
    monkeypatch.setattr(setting, "REDISDB_IP_PORTS", "10.0.0.5:6388,10.0.0.6:6388")
    rcfg = RuntimeConfig.from_setting("test_spider")
    assert rcfg.retry.renew_interval_seconds <= 2.0
    assert rcfg.redis.host == "10.0.0.5"
    assert rcfg.redis.port == 6388

    # 4. ParserWorker handles in-place download_midware returning None, clears parent request_id
    #    on cloned child requests, and survives transient QueueConnectionError on claim()
    class _ChildParser(BaseParser):
        name = "child_p"

        def __init__(self):
            self.seen_urls = []

        def start_requests(self):
            yield Request(
                "https://example.com/root",
                parser_name="child_p",
                download_midware="inplace_mw",
                request_id="req_parent_fixed",
            )

        @midware_decorator
        def inplace_mw(self, req):
            req.headers = {"X-Inplace": "1"}
            return None  # in-place middleware returning None

        def parse(self, request, response):
            self.seen_urls.append((request.url, request.requests_kwargs.get("headers")))
            if request.url.endswith("/root"):
                child = request.copy()
                child.url = "https://example.com/child"
                child.download_midware = False
                # Even if user manually copied parent request_id, worker clears it!
                child.request_id = "req_parent_fixed"
                yield child

    class _StubDownloader:
        manages_transport_defaults = True

        def open(self, ctx=None):
            pass

        def download(self, request):
            return Response(url=request.url, status_code=200, content=b"ok")

        def close(self, response=None):
            pass

    flaky_q = InMemoryLeaseQueue()
    real_claim = flaky_q.claim
    claim_calls = {"n": 0}

    def _flaky_claim(*args, **kwargs):
        claim_calls["n"] += 1
        if claim_calls["n"] == 1:
            raise QueueConnectionError("temporary blip")
        return real_claim(*args, **kwargs)

    flaky_q.claim = _flaky_claim

    parser = _ChildParser()
    reg = ParserRegistry([parser])
    ctx = RuntimeContext(
        RuntimeConfig(
            spider_name="resilience",
            thread_count=1,
            retry=RetryConfig(lease_seconds=5.0, renew_interval_seconds=1.0),
        ),
        queue=flaky_q,
        parser_registry=reg,
        pipelines=[],
        downloader_factory=lambda use_session: _StubDownloader(),
    )
    executor = RuntimeExecutor(ctx)
    executor.run_blocking(seed=True)
    assert executor.status == "succeeded"
    assert [u for u, _ in parser.seen_urls] == [
        "https://example.com/root",
        "https://example.com/child",
    ]
    assert parser.seen_urls[0][1] == {"X-Inplace": "1"}

    # 5. RuntimeExecutor pre-start stop() is preserved (never cleared by run_blocking)
    ctx2 = RuntimeContext(
        RuntimeConfig(spider_name="prestop", thread_count=1),
        queue=InMemoryLeaseQueue(),
        parser_registry=ParserRegistry(),
        pipelines=[],
    )
    exec2 = RuntimeExecutor(ctx2)
    exec2.stop()
    exec2.run_blocking(seed=False)
    assert exec2.status == "stopped"


# ---------------------------------------------------------------------------
# Batch 5: Control Plane (worker_entry, CAS store, supervisor, Flask validation)
# ---------------------------------------------------------------------------


def test_p1_p2_p3_control_plane_cas_stdin_signal_and_flask_validation():
    # 1. worker_entry._handle_signal must NOT call log.* (AST check)
    we_src = (REPO_ROOT / "strider" / "control" / "worker_entry.py").read_text(encoding="utf-8")
    tree = ast.parse(we_src)
    for node in ast.walk(tree):
        if isinstance(node, ast.FunctionDef) and node.name == "_handle_signal":
            for inner in ast.walk(node):
                if isinstance(inner, ast.Attribute) and isinstance(inner.value, ast.Name):
                    assert inner.value.id != "log", "Signal handler must not call logger"

    # 2. CAS: stop_run never overwrites terminal SUCCEEDED run
    store = InMemoryRunStore()
    cmd_q = InMemoryCommandQueue()
    svc = RunService(store, cmd_q, allowed_spiders={"demo"})
    rec = svc.create_run("demo", {"k": "v"})
    assert cmd_q.consume(timeout=0.05).action == "start"

    def _finish(r):
        r.status = RunStatus.SUCCEEDED
        r.exit_code = 0

    store.transition(rec.run_id, expected_statuses=(RunStatus.QUEUED,), updater=_finish)
    after_stop = svc.stop_run(rec.run_id)
    assert after_stop.status == RunStatus.SUCCEEDED
    assert cmd_q.consume(timeout=0.05) is None  # no spurious stop command

    # 3. Stop before supervisor processes start -> marks STOPPED without spawning
    rec2 = svc.create_run("demo", {"k": "v2"})
    svc.stop_run(rec2.run_id)
    sup = WorkerSupervisor(
        store,
        cmd_q,
        spider_registry={"demo": "tests.fixtures_worker_targets:quick_target"},
        cwd=str(REPO_ROOT),
    )
    sup.process_once(timeout=0.05)  # consumes start -> sees STOPPING -> marks STOPPED
    assert store.get(rec2.run_id).status == RunStatus.STOPPED
    assert store.get(rec2.run_id).pid is None

    # 4. Popen failure marks FAILED instead of crashing supervisor
    rec3 = svc.create_run("demo", {"k": "v3"})
    bad_sup = WorkerSupervisor(
        store,
        cmd_q,
        spider_registry={"demo": "tests.fixtures_worker_targets:quick_target"},
        python_executable="/nonexistent/python-binary-xyz",
        cwd=str(REPO_ROOT),
    )
    while bad_sup.process_once(timeout=0.05):
        pass
    r3 = store.get(rec3.run_id)
    assert r3.status == RunStatus.FAILED
    assert "Spawn failed" in (r3.error or "")

    # 5. Flask validation: non-dict parameters & invalid limit return 400
    app = create_control_app(svc, require_auth=False)
    client = app.test_client()
    for bad_params in ([], 0, "", False, "str"):
        resp = client.post("/runs", json={"spider_name": "demo", "parameters": bad_params})
        assert resp.status_code == 400

    for bad_limit in ("0", "-1", "501", "abc"):
        resp = client.get(f"/runs?limit={bad_limit}")
        assert resp.status_code == 400

    # Valid limit works
    ok_list = client.get("/runs?limit=10")
    assert ok_list.status_code == 200
