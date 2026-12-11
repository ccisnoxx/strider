# -*- coding: utf-8 -*-
"""
Phase 2 Core Review Regression Tests:
- 4.1: V2 request fingerprint deduplication (`REQUEST_FILTER_ENABLE`, `filter_repeat=False`,
       child cycle dedup, distinct identity isolation, NACK retry safety, Redis/Partitioned parity).
- 4.2: Scoped Item deduplication (cross-table, cross-route, falsy unique values 0/False/"").
- 4.4: Complete `curl_cffi` transport config passthrough, fail-fast validation, credential redaction.
- 4.5: Lossless `CookieJar` V2 serialization (plaintext + encrypted) & RFC 6265 §5.4 URL filtering.
- 5.2: MySQL `InsertPolicy` (STRICT / IGNORE_DUPLICATE / UPSERT) & accurate `CommitResult` counts.
- 5.3: Event Outbox lease renewal (InMemory + real Redis) & pre-delivery batch tail lease check.
"""

from http.cookiejar import Cookie, CookieJar
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import shutil
import socket
import subprocess
import tempfile
import threading
import time
from unittest.mock import Mock

import pytest
import redis

import strider.setting as setting
from strider.core.base_parser import BaseParser
from strider.core.events import (
    EventHandlerRegistry,
    EventOutboxDispatcher,
    EventStatus,
    InMemoryEventOutboxStore,
    PostCommitEvent,
    RedisEventOutboxStore,
)
from strider.core.legacy_adapter import build_runtime_config_from_spider
from strider.core.runtime import (
    MysqlConfig,
    RuntimeConfig,
    RuntimeContext,
    RuntimeExecutor,
    TransportConfig,
)
from strider.core.serialization import (
    DeserializationError,
    ParserRegistry,
    deserialize_request_v2,
    select_cookies_for_url,
    serialize_request_v2,
)
from strider.network.downloader import (
    CurlCffiDownloader,
    CurlCffiSessionDownloader,
)
from strider.network.downloader.base import Downloader
from strider.network.downloader.errors import DnsError, UnsupportedTransportOption
from strider.network.item import Item
from strider.network.request import FingerprintPolicy, Request
from strider.network.response import Response
from strider.pipelines import (
    BasePipeline,
    DELIVERY_GUARANTEE_AT_LEAST_ONCE,
    DELIVERY_GUARANTEE_TRANSACTIONAL,
    InsertPolicy,
    resolve_delivery_guarantee,
)
from strider.pipelines.mysql_pipeline import MysqlPipeline
from strider.pipelines.receipt import (
    IdempotentPipelineWrapper,
    InMemoryReceiptStore,
    MysqlReceiptStore,
    SinkExecutionContext,
)
from strider.pipelines.sink_router import (
    compute_scoped_item_dedup_key,
    normalize_items_into_buckets,
)
from strider.queue.base import InMemoryLeaseQueue
from strider.queue.partitioned import PartitionedQueueBackend
from strider.queue.redis_lease import RedisLeaseQueue
from strider.utils.redact import QueueFieldEncryptor


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


@pytest.fixture(scope="module")
def local_redis_p2_review():
    redis_bin = shutil.which("redis-server")
    if not redis_bin:
        pytest.skip("redis-server not found in PATH")
    port = _free_port()
    tmpdir = tempfile.mkdtemp(prefix="strider_p2_review_redis_")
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
        pytest.fail("Failed to start local redis-server")
    try:
        yield port, client
    finally:
        client.close()
        proc.terminate()
        try:
            proc.wait(timeout=3)
        except subprocess.TimeoutExpired:
            proc.kill()
        shutil.rmtree(tmpdir, ignore_errors=True)


# ===========================================================================
# 4.1 V2 Request Fingerprint Deduplication
# ===========================================================================


def test_p2_4_1_request_filter_dedups_seeds_child_cycles_and_preserves_opt_out_and_retry(
    local_redis_p2_review,
):
    port, rclient = local_redis_p2_review
    rclient.flushdb()

    # 1. Seed dedup via __custom_setting__ REQUEST_FILTER_ENABLE=True (200 -> 1)
    class SeedFilterParser(BaseParser):
        __custom_setting__ = {
            "REQUEST_FILTER_ENABLE": True,
            "ITEM_PIPELINES": [],
            "ITEM_FILTER_ENABLE": False,
        }

        def start_requests(self):
            for _ in range(200):
                yield Request("https://example.invalid/one", filter_repeat=True)
            # Explicit opt-out: filter_repeat=False must enqueue all 3!
            for _ in range(3):
                yield Request("https://example.invalid/no-filter", filter_repeat=False)
            # Distinct account_id on same URL must NOT collide!
            yield Request(
                "https://example.invalid/acct",
                account_id="acc-1",
                filter_repeat=True,
            )
            yield Request(
                "https://example.invalid/acct",
                account_id="acc-2",
                filter_repeat=True,
            )
            # Distinct method/body on same URL must NOT collide!
            yield Request(
                "https://example.invalid/api",
                method="POST",
                json={"page": 1},
                filter_repeat=True,
            )
            yield Request(
                "https://example.invalid/api",
                method="POST",
                json={"page": 2},
                filter_repeat=True,
            )

            # Distinct FingerprintPolicy header on same URL must NOT collide!
            hdr_policy = FingerprintPolicy(include_headers=("X-Tenant",))
            yield Request(
                "https://example.invalid/tenant",
                headers={"X-Tenant": "t1"},
                fingerprint_policy=hdr_policy,
                filter_repeat=True,
            )
            yield Request(
                "https://example.invalid/tenant",
                headers={"X-Tenant": "t2"},
                fingerprint_policy=hdr_policy,
                filter_repeat=True,
            )

        def parse(self, request, response):
            return []

    cfg = build_runtime_config_from_spider(SeedFilterParser)
    assert cfg.enable_request_filter is True

    # Verify parity across InMemoryLeaseQueue, RedisLeaseQueue, and PartitionedQueueBackend
    queues = [
        InMemoryLeaseQueue(),
        RedisLeaseQueue("p2_4_1_seed", host="127.0.0.1", port=port),
        PartitionedQueueBackend.in_memory(num_partitions=2, enable_priority_fairness=False),
    ]
    for q in queues:
        ctx = RuntimeContext(
            cfg,
            queue=q,
            pipelines=[],
            parser_registry=ParserRegistry([SeedFilterParser()]),
        )
        try:
            RuntimeExecutor(ctx).seed_start_requests()
            # 1 (/one) + 3 (/no-filter) + 2 (/acct) + 2 (/api) + 2 (/tenant) = 10
            assert q.stats().ready == 10
        finally:
            ctx.close()

    # 2. Child cycle (A -> B -> A and self-loop A -> A) terminates cleanly without infinite growth,
    #    AND transient download failures still retry normally!
    visited = []
    flaky_attempts = {"b": 0}

    class CycleDownloader(Downloader):
        def download(self, request):
            visited.append(request.url)
            if request.url.endswith("/b") and flaky_attempts["b"] == 0:
                flaky_attempts["b"] += 1
                raise DnsError("transient dns glitch on /b")
            return Response(url=request.url, status_code=200, content=b"ok")

    class CycleParser(BaseParser):
        def start_requests(self):
            yield Request("https://example.invalid/a", filter_repeat=True)

        def parse(self, request, response):
            if request.url.endswith("/a"):
                # Self-loop + child B
                yield Request("https://example.invalid/a", filter_repeat=True)
                yield Request("https://example.invalid/b", filter_repeat=True)
            elif request.url.endswith("/b"):
                # Cycle back to already-completed A
                yield Request("https://example.invalid/a", filter_repeat=True)

    q_cycle = InMemoryLeaseQueue()
    cfg_cycle = RuntimeConfig(
        spider_name="cycle_filter",
        thread_count=1,
        enable_request_filter=True,
    )
    ctx_cycle = RuntimeContext(
        cfg_cycle,
        queue=q_cycle,
        pipelines=[],
        parser_registry=ParserRegistry([CycleParser()]),
        downloader_factory=lambda _use_sess: CycleDownloader(),
    )
    try:
        ex = RuntimeExecutor(ctx_cycle)
        ex.run_blocking(seed=True)
        assert ex.status == "succeeded"
        # /a visited once, /b failed once then retried and succeeded once -> total 3 downloads
        assert visited == [
            "https://example.invalid/a",
            "https://example.invalid/b",
            "https://example.invalid/b",
        ]
        assert q_cycle.stats().dead == 0
    finally:
        ctx_cycle.close()


# ===========================================================================
# 4.2 Scoped Item Deduplication (Cross-Table, Cross-Route, Falsy Values)
# ===========================================================================


def test_p2_4_2_item_fingerprint_preserves_falsy_values_and_scopes_by_table_and_route():
    class Users(Item):
        __table_name__ = "users"
        __unique_key__ = ["id"]

    class Orders(Item):
        __table_name__ = "orders"
        __unique_key__ = ["id"]

    # Cross-table same unique value must produce distinct fingerprints and survive dedup
    u1 = Users(id=1)
    o1 = Orders(id=1)
    assert len(u1.fingerprint) == 32
    assert len(o1.fingerprint) == 32
    assert u1.fingerprint != o1.fingerprint

    # Batch-local + cross-batch dedup keep both tables
    class _MemDedup:
        def __init__(self):
            self.seen = set()

        def get(self, keys):
            if isinstance(keys, list):
                return [1 if k in self.seen else 0 for k in keys]
            return 1 if keys in self.seen else 0

        def add(self, keys, skip_check=False):
            for k in (keys if isinstance(keys, list) else [keys]):
                self.seen.add(k)

    dedup = _MemDedup()
    buckets, _, _ = normalize_items_into_buckets([u1, o1, Users(id=1)], item_dedup=dedup)
    assert sorted(b["table"] for b in buckets) == ["orders", "users"]
    for b in buckets:
        dedup.add(b["fingerprints"])
    # Replaying both tables should now be filtered by cross-batch dedup
    buckets_replay, _, _ = normalize_items_into_buckets(
        [Users(id=1), Orders(id=1)], item_dedup=dedup
    )
    assert buckets_replay == []

    # Cross-route isolation: same table + same unique key routed to different routes must NOT collide
    k_route_a = compute_scoped_item_dedup_key(
        table="users", route_label="route_a", schema_version=1, item_fingerprint=u1.fingerprint
    )
    k_route_b = compute_scoped_item_dedup_key(
        table="users", route_label="route_b", schema_version=1, item_fingerprint=u1.fingerprint
    )
    assert k_route_a != k_route_b

    class RoutedItem(Item):
        __table_name__ = "events"
        __unique_key__ = ["id"]

    routed_dedup = _MemDedup()
    it_a = RoutedItem(id=7)
    it_a.pipeline_routes = ("sink_a",)
    it_b = RoutedItem(id=7)
    it_b.pipeline_routes = ("sink_b",)
    r_buckets, _, _ = normalize_items_into_buckets(
        [it_a, it_b],
        item_dedup=routed_dedup,
    )
    assert sorted(b["route_label"] for b in r_buckets) == ["routes:sink_a", "routes:sink_b"]
    for b in r_buckets:
        routed_dedup.add(b["fingerprints"])
    # Cross-batch replay: same ID on sink_a is deduped, while sink_c is still allowed!
    it_a_dup = RoutedItem(id=7)
    it_a_dup.pipeline_routes = ("sink_a",)
    it_c = RoutedItem(id=7)
    it_c.pipeline_routes = ("sink_c",)
    r_buckets2, _, _ = normalize_items_into_buckets(
        [it_a_dup, it_c],
        item_dedup=routed_dedup,
    )
    assert [b["route_label"] for b in r_buckets2] == ["routes:sink_c"]

    # Falsy unique values (0, False, "", "0") must produce distinct 32-char fingerprints,
    # while all-null/missing unique keys intentionally yield None; composite keys distinguish all 6.
    class FalsyItem(Item):
        __table_name__ = "flags"
        __unique_key__ = ["val"]

    single_fps = {
        "zero": FalsyItem(val=0).fingerprint,
        "false": FalsyItem(val=False).fingerprint,
        "empty": FalsyItem(val="").fingerprint,
        "str_zero": FalsyItem(val="0").fingerprint,
    }
    assert len(set(single_fps.values())) == 4
    assert all(isinstance(fp, str) and len(fp) == 32 for fp in single_fps.values())
    assert FalsyItem(val=None).fingerprint is None
    assert FalsyItem().fingerprint is None

    class CompositeFalsyItem(Item):
        __table_name__ = "flags_comp"
        __unique_key__ = ["group", "val"]

    comp_fps = {
        "zero": CompositeFalsyItem(group="g", val=0).fingerprint,
        "false": CompositeFalsyItem(group="g", val=False).fingerprint,
        "empty": CompositeFalsyItem(group="g", val="").fingerprint,
        "str_zero": CompositeFalsyItem(group="g", val="0").fingerprint,
        "none": CompositeFalsyItem(group="g", val=None).fingerprint,
        "missing": CompositeFalsyItem(group="g").fingerprint,
    }
    assert len(set(comp_fps.values())) == 6
    assert all(isinstance(fp, str) and len(fp) == 32 for fp in comp_fps.values())


# ===========================================================================
# 4.4 Complete curl_cffi Transport Config Passthrough & Validation
# ===========================================================================


def test_p2_4_4_curl_cffi_config_full_passthrough_validation_and_redaction(monkeypatch):
    class TransportSpider(BaseParser):
        __custom_setting__ = {
            "DOWNLOADER": "strider.network.downloader.CurlCffiDownloader",
            "CURL_CFFI": {
                "impersonate": "chrome152",
                "verify": "/tmp/ca.pem",
                "trust_env": True,
                "default_headers": False,
                "retry": 0,
                "max_sessions": 12,
                "allow_floating_impersonate": True,
                "http_version": "v2",
                "ja3": "771,4865-4866",
                "akamai": "1:65536;4:131072",
                "extra_fp": {"tls_grease": True},
                "allow_redirects": False,
                "max_redirects": 2,
                "proxy": "http://alice:s3cr3t@proxy.invalid:8080",
                "proxy_auth": ("alice", "s3cr3t"),
                "cert": ("client.pem", "client.key"),
            },
            "ITEM_PIPELINES": [],
        }

        def parse(self, request, response):
            return []

    cfg = build_runtime_config_from_spider(TransportSpider)
    sanitized_transport = cfg.sanitized_dict()["transport"]
    assert "s3cr3t" not in json.dumps(sanitized_transport)
    assert sanitized_transport["proxy_auth"] == "***"
    assert sanitized_transport["cert"] == "***"
    assert sanitized_transport["max_redirects"] == 2
    assert sanitized_transport["allow_redirects"] is False

    ctx = RuntimeContext(cfg, queue=InMemoryLeaseQueue(), pipelines=[])
    try:
        dl = ctx.create_downloader()
        try:
            _, sess_kwargs, req_opts, _ = dl.build_session_key_and_options(
                Request("https://example.invalid/test")
            )
            assert sess_kwargs["impersonate"] == "chrome152"
            assert sess_kwargs["verify"] == "/tmp/ca.pem"
            assert sess_kwargs["trust_env"] is True
            assert sess_kwargs["default_headers"] is False
            assert sess_kwargs["http_version"] == "v2"
            assert sess_kwargs["ja3"] == "771,4865-4866"
            assert sess_kwargs["akamai"] == "1:65536;4:131072"
            assert sess_kwargs["extra_fp"] == {"tls_grease": True}
            assert sess_kwargs["proxy"] == "http://alice:s3cr3t@proxy.invalid:8080"
            assert sess_kwargs["proxy_auth"] == ("alice", "s3cr3t")
            assert sess_kwargs["cert"] == ("client.pem", "client.key")
            assert req_opts["allow_redirects"] is False
            assert req_opts["max_redirects"] == 2
        finally:
            dl.close()
    finally:
        ctx.close()

    # RuntimeConfig.from_setting() also forwards proxies & all CURL_CFFI options
    monkeypatch.setattr(
        setting,
        "CURL_CFFI",
        {
            "proxies": {"https": "http://u:pw@p.invalid:8443"},
            "max_redirects": 4,
            "allow_redirects": False,
            "cert": "demo.pem",
        },
    )
    cfg_from_setting = RuntimeConfig.from_setting("from_setting_probe")
    assert cfg_from_setting.transport.proxies == {"https": "http://u:pw@p.invalid:8443"}
    assert cfg_from_setting.transport.max_redirects == 4
    assert cfg_from_setting.transport.allow_redirects is False
    assert cfg_from_setting.transport.cert == "demo.pem"
    assert "pw" not in json.dumps(cfg_from_setting.sanitized_dict()["transport"])

    # Fail-fast on unknown CURL_CFFI keys and non-zero retry
    with pytest.raises(UnsupportedTransportOption):
        TransportConfig.from_curl_cffi_dict({"proxyy": "http://typo:80"})
    with pytest.raises(UnsupportedTransportOption):
        TransportConfig.from_curl_cffi_dict({"retry": 2})
    with pytest.raises(UnsupportedTransportOption):
        CurlCffiDownloader(config={"unknown_opt": 1}, use_global_setting=False)


# ===========================================================================
# 4.5 CookieJar Lossless V2 Round-Trip & RFC 6265 §5.4 URL Scoping
# ===========================================================================


def test_p2_4_5_cookiejar_roundtrip_encryption_and_rfc6265_url_scoping():
    jar = CookieJar()
    # Host-only Secure cookie for a.example /private
    jar.set_cookie(
        Cookie(
            0, "sid", "sample_a", None, False, "a.example", True, False,
            "/private", True, True, None, True, None, None, {"HttpOnly": None},
        )
    )
    # Host-only Secure cookie with same name for b.example /private
    jar.set_cookie(
        Cookie(
            0, "sid", "sample_b", None, False, "b.example", True, False,
            "/private", True, True, None, True, None, None, {},
        )
    )
    # Domain cookie for .sub.example /
    jar.set_cookie(
        Cookie(
            0, "env", "prod", None, False, ".sub.example", True, True,
            "/", True, False, int(time.time()) + 3600, False, None, None, {},
        )
    )
    # Expired cookie
    jar.set_cookie(
        Cookie(
            0, "old", "expired", None, False, "a.example", True, False,
            "/", True, False, 1, False, None, None, {},
        )
    )
    # Port-restricted cookie
    jar.set_cookie(
        Cookie(
            0, "ptok", "p8443", "8443", True, "port.example", True, False,
            "/", True, True, None, True, None, None, {},
        )
    )

    # Plaintext & encrypted V2 round-trip preserve all cookies & attributes losslessly
    req = Request("http://a.example/public", cookies=jar)
    enc = QueueFieldEncryptor(QueueFieldEncryptor.generate_key())
    for encryptor in (None, enc):
        raw_json = serialize_request_v2(
            req, request_id="r_ck", run_id="run_ck", field_encryptor=encryptor
        )
        restored = deserialize_request_v2(raw_json, field_encryptor=encryptor)
        rjar = restored.requests_kwargs["cookies"]
        assert isinstance(rjar, CookieJar)
        assert len(list(rjar)) == 5
        by_key = {(c.domain, c.path, c.name): c for c in rjar}
        assert by_key[("a.example", "/private", "sid")].value == "sample_a"
        assert by_key[("a.example", "/private", "sid")].secure is True
        assert by_key[("a.example", "/private", "sid")].domain_initial_dot is False
        assert by_key[("b.example", "/private", "sid")].value == "sample_b"
        assert by_key[(".sub.example", "/", "env")].domain_initial_dot is True
        assert by_key[("port.example", "/", "ptok")].port == "8443"
        assert by_key[("port.example", "/", "ptok")].port_specified is True

        # RFC 6265 §5.4 selection rules
        assert select_cookies_for_url(rjar, "http://a.example/public") == {}
        assert select_cookies_for_url(rjar, "http://a.example/private") == {}
        assert select_cookies_for_url(rjar, "https://a.example/private") == {"sid": "sample_a"}
        assert select_cookies_for_url(rjar, "https://a.example/private/sub") == {"sid": "sample_a"}
        assert select_cookies_for_url(rjar, "https://a.example/private2") == {}
        assert select_cookies_for_url(rjar, "https://sub.a.example/private") == {}
        assert select_cookies_for_url(rjar, "https://b.example/private") == {"sid": "sample_b"}
        assert select_cookies_for_url(rjar, "http://api.sub.example/x") == {"env": "prod"}
        assert select_cookies_for_url(rjar, "https://port.example:8443/") == {"ptok": "p8443"}
        assert select_cookies_for_url(rjar, "https://port.example:443/") == {}

    # Request.copy() preserves CookieJar
    copied = req.copy()
    assert isinstance(copied.requests_kwargs["cookies"], CookieJar)
    assert len(list(copied.requests_kwargs["cookies"])) == 5

    # Real local HTTP server wire check with CurlCffiDownloader & CurlCffiSessionDownloader:
    # 1. Secure cookie & wrong-path cookie & wrong-domain cookie MUST NOT be sent over http://127.0.0.1!
    # 2. Across real 302 cross-path (/private/to_public -> /public) and cross-host
    #    (127.0.0.1 -> localhost) redirects after V2 round-trip, scoped cookies MUST NOT leak!
    received_a = []
    received_b = []

    class _TargetHostHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            received_b.append((self.path, self.headers.get("Cookie")))
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"ok-target")

        def log_message(self, *args):
            pass

    srv_b = HTTPServer(("127.0.0.1", 0), _TargetHostHandler)
    srv_b_port = srv_b.server_address[1]

    class _CookieCheckHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            received_a.append((self.path, self.headers.get("Cookie")))
            if self.path == "/private/to_public":
                self.send_response(302)
                self.send_header(
                    "Location",
                    f"http://127.0.0.1:{self.server.server_address[1]}/public",
                )
                self.end_headers()
            elif self.path == "/private/to_other_host":
                self.send_response(302)
                self.send_header(
                    "Location", f"http://localhost:{srv_b_port}/landing"
                )
                self.end_headers()
            else:
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b"ok")

        def log_message(self, *args):
            pass

    srv = HTTPServer(("127.0.0.1", 0), _CookieCheckHandler)
    srv_port = srv.server_address[1]
    srv_thread = threading.Thread(target=srv.serve_forever, daemon=True)
    srv_b_thread = threading.Thread(target=srv_b.serve_forever, daemon=True)
    srv_thread.start()
    srv_b_thread.start()
    try:
        local_jar = CookieJar()
        local_jar.set_cookie(
            Cookie(0, "sec_tok", "secret", None, False, "127.0.0.1", True, False,
                   "/", True, True, None, True, None, None, {})
        )
        local_jar.set_cookie(
            Cookie(0, "priv_tok", "priv", None, False, "127.0.0.1", True, False,
                   "/private", True, False, None, True, None, None, {})
        )
        local_jar.set_cookie(
            Cookie(0, "other_dom", "leak", None, False, "other.example", True, False,
                   "/", True, False, None, True, None, None, {})
        )
        local_jar.set_cookie(
            Cookie(0, "pub_tok", "ok_val", None, False, "127.0.0.1", True, False,
                   "/public", True, False, None, True, None, None, {})
        )
        # Round-trip CookieJar through Request V2 serialization before real wire send
        wire_req_pub = deserialize_request_v2(
            serialize_request_v2(
                Request(f"http://127.0.0.1:{srv_port}/public", cookies=local_jar)
            )
        )
        wire_req_path_redir = deserialize_request_v2(
            serialize_request_v2(
                Request(
                    f"http://127.0.0.1:{srv_port}/private/to_public", cookies=local_jar
                )
            )
        )
        wire_req_host_redir = deserialize_request_v2(
            serialize_request_v2(
                Request(
                    f"http://127.0.0.1:{srv_port}/private/to_other_host",
                    cookies=local_jar,
                )
            )
        )
        with CurlCffiDownloader(use_global_setting=False) as dl:
            assert dl.download(wire_req_pub).status_code == 200
            assert dl.download(wire_req_path_redir).status_code == 200
            assert dl.download(wire_req_host_redir).status_code == 200
        assert received_a == [
            ("/public", "pub_tok=ok_val"),
            ("/private/to_public", "priv_tok=priv"),
            ("/public", None),
            ("/private/to_other_host", "priv_tok=priv"),
        ]
        assert received_b == [("/landing", None)]

        # Also verify CurlCffiSessionDownloader does not leak scoped cookies across redirects
        received_a.clear()
        received_b.clear()
        with CurlCffiSessionDownloader(use_global_setting=False) as sdl:
            assert sdl.download(wire_req_host_redir).status_code == 200
        assert received_a == [("/private/to_other_host", "priv_tok=priv")]
        assert received_b == [("/landing", None)]
    finally:
        srv.shutdown()
        srv.server_close()
        srv_b.shutdown()
        srv_b.server_close()

    # Malformed CookieJar envelope rejected strictly
    bad_payload = json.dumps(
        {"schema_version": 2, "url": "https://a.example", "cookies": {"__strider_cookiejar__": [{"name": 123}]}}
    )
    with pytest.raises(DeserializationError):
        deserialize_request_v2(bad_payload)


# ===========================================================================
# 5.2 MySQL InsertPolicy & Accurate CommitResult Row Counts
# ===========================================================================


def test_p2_5_2_mysql_insert_policy_and_accurate_commit_result_counts():
    # 1. IGNORE_DUPLICATE: receipt=1, business affected=0 -> committed_count=0, ignored_count=1, status="ignored"
    db, conn, cur = Mock(), Mock(), Mock()
    db.get_connection.return_value = (conn, cur)
    cur.fetchall.return_value = []
    cur.warning_count = 1
    cur.executemany.side_effect = [1, 0]

    pipe_ignore = MysqlPipeline(db=db, insert_policy=InsertPolicy.IGNORE_DUPLICATE)
    res_ign = pipe_ignore.commit_with_receipts(
        "products",
        [{"id": 1}],
        operation="save",
        execution_context=SinkExecutionContext(run_id="r", request_id="p"),
        receipt_store=MysqlReceiptStore(db),
        pipeline_name="sink",
        item_keys=["k1"],
    )
    assert res_ign.ok is True
    assert res_ign.committed_count == 0
    assert res_ign.receipt_reserved_count == 1
    assert res_ign.inserted_count == 0
    assert res_ign.ignored_count == 1
    assert res_ign.warning_count == 1
    assert res_ign.status == "ignored"
    assert "insert ignore into" in cur.executemany.call_args_list[-1].args[0].lower()

    # 2. Partial ignore: receipt=2, business affected=1 -> committed_count=1, ignored_count=1, status="partial_ignored"
    db2, conn2, cur2 = Mock(), Mock(), Mock()
    db2.get_connection.return_value = (conn2, cur2)
    cur2.fetchall.return_value = []
    cur2.warning_count = 1
    cur2.executemany.side_effect = [2, 1]
    res_part = MysqlPipeline(db=db2).commit_with_receipts(
        "products",
        [{"id": 1}, {"id": 2}],
        operation="save",
        execution_context=SinkExecutionContext(run_id="r", request_id="p"),
        receipt_store=MysqlReceiptStore(db2),
        pipeline_name="sink",
        item_keys=["k1", "k2"],
    )
    assert res_part.ok is True
    assert res_part.committed_count == 1
    assert res_part.receipt_reserved_count == 2
    assert res_part.inserted_count == 1
    assert res_part.ignored_count == 1
    assert res_part.status == "partial_ignored"

    # 3. STRICT policy uses plain `INSERT INTO` (no IGNORE) and rolls back on DB duplicate/conversion error
    db3, conn3, cur3 = Mock(), Mock(), Mock()
    db3.get_connection.return_value = (conn3, cur3)
    cur3.fetchall.return_value = []
    cur3.executemany.side_effect = [1, RuntimeError("Duplicate entry '1' for key 'PRIMARY'")]
    pipe_strict = MysqlPipeline(db=db3, insert_policy=InsertPolicy.STRICT)
    res_strict = pipe_strict.commit_with_receipts(
        "products",
        [{"id": 1}],
        operation="save",
        execution_context=SinkExecutionContext(run_id="r", request_id="p"),
        receipt_store=MysqlReceiptStore(db3),
        pipeline_name="sink",
        item_keys=["k1"],
    )
    sql_strict = cur3.executemany.call_args_list[-1].args[0].lower()
    assert sql_strict.startswith("insert into `products`")
    assert "ignore" not in sql_strict
    assert res_strict.ok is False
    assert res_strict.status == "failed"
    assert res_strict.failed_count == 1
    assert conn3.rollback.called
    assert not conn3.commit.called

    # 4. UPSERT policy uses ON DUPLICATE KEY UPDATE and splits inserted/updated accurately
    db4, conn4, cur4 = Mock(), Mock(), Mock()
    db4.get_connection.return_value = (conn4, cur4)
    cur4.fetchall.return_value = []
    cur4.warning_count = 0
    # 2 rows: 1 inserted (1) + 1 updated (2) => MySQL affected_rows = 3
    cur4.executemany.side_effect = [2, 3]
    pipe_upsert = MysqlPipeline(db=db4, insert_policy=InsertPolicy.UPSERT)
    res_up = pipe_upsert.commit_with_receipts(
        "products",
        [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}],
        operation="save",
        execution_context=SinkExecutionContext(run_id="r", request_id="p"),
        receipt_store=MysqlReceiptStore(db4),
        pipeline_name="sink",
        item_keys=["k1", "k2"],
    )
    sql_up = cur4.executemany.call_args_list[-1].args[0].lower()
    assert "on duplicate key update" in sql_up
    assert res_up.ok is True
    assert res_up.committed_count == 2
    assert res_up.inserted_count == 1
    assert res_up.updated_count == 1
    assert res_up.ignored_count == 0
    assert res_up.status == "committed"

    # 5. from_runtime_config propagates MysqlConfig.insert_policy
    cfg = RuntimeConfig(spider_name="m", mysql=MysqlConfig(insert_policy="strict"))
    pipe_cfg = MysqlPipeline.from_runtime_config(cfg)
    assert pipe_cfg.insert_policy == InsertPolicy.STRICT

    # 6. Verify delivery guarantee classification honesty (5.1)
    class _PlainSink(BasePipeline):
        def save_items(self, table, items):
            return True

    assert (
        resolve_delivery_guarantee(
            IdempotentPipelineWrapper(_PlainSink(), InMemoryReceiptStore(), pipeline_name="p")
        )
        == DELIVERY_GUARANTEE_AT_LEAST_ONCE
    )
    assert (
        resolve_delivery_guarantee(
            IdempotentPipelineWrapper(MysqlPipeline(db=db), MysqlReceiptStore(db), pipeline_name="m")
        )
        == DELIVERY_GUARANTEE_TRANSACTIONAL
    )


# ===========================================================================
# 5.3 Event Outbox Lease Renewal & Pre-Delivery Verification
# ===========================================================================


def test_p2_5_3_event_outbox_lease_renewal_and_tail_protection(local_redis_p2_review):
    port, rclient = local_redis_p2_review
    rclient.flushdb()

    # 1. Verify background lease renewal prevents a second dispatcher from stealing a slow event
    #    on BOTH InMemoryEventOutboxStore AND real local RedisEventOutboxStore!
    stores = [
        ("memory", InMemoryEventOutboxStore()),
        ("redis", RedisEventOutboxStore("p2_5_3_renew", host="127.0.0.1", port=port)),
    ]
    for label, store in stores:
        try:
            store.stage_events(
                [PostCommitEvent("slow_notify", {"id": 1}, event_id=f"ev_{label}", idempotency_key=f"ik_{label}")]
            )
            calls = []
            started = threading.Event()
            release = threading.Event()

            def slow_handler(ev):
                calls.append(("A", ev.event_id))
                started.set()
                release.wait(timeout=2.0)

            disp_a = EventOutboxDispatcher(
                store,
                EventHandlerRegistry({"slow_notify": slow_handler}),
                worker_id=f"worker_a_{label}",
                lease_seconds=0.35,
                renew_interval_seconds=0.08,
                retry_backoff_seconds=0.0,
            )
            disp_b = EventOutboxDispatcher(
                store,
                EventHandlerRegistry({"slow_notify": lambda ev: calls.append(("B", ev.event_id))}),
                worker_id=f"worker_b_{label}",
                lease_seconds=0.35,
                retry_backoff_seconds=0.0,
            )

            t_a = threading.Thread(target=disp_a.drain_once, daemon=True)
            t_a.start()
            assert started.wait(timeout=2.0)

            # Wait well beyond the initial 0.35s lease; background renewer must keep lease alive!
            time.sleep(0.55)
            stolen = disp_b.drain_once()
            assert stolen == 0, f"{label}: second dispatcher must not steal renewed event"

            release.set()
            t_a.join(timeout=2.0)

            rec = store.get_event(f"ev_{label}")
            assert rec is not None
            assert rec.status == EventStatus.SUCCEEDED
            assert rec.attempts == 1
            assert calls == [("A", f"ev_{label}")]
            # Stale/already-acked renew returns False
            assert store.renew_event(f"ev_{label}", "stale_tok", lease_seconds=5.0) is False
        finally:
            store.close()

    # 2. Pre-delivery lease check skips queued batch tail items whose lease was reclaimed
    now = [100.0]
    mem_store = InMemoryEventOutboxStore(clock=lambda: now[0])
    mem_store.stage_events(
        [
            PostCommitEvent("h", {"seq": 1}, event_id="e1", idempotency_key="k1"),
            PostCommitEvent("h", {"seq": 2}, event_id="e2", idempotency_key="k2"),
        ]
    )
    executed = []

    def handler_a(ev):
        executed.append(("A", ev.event_id))
        if ev.event_id == "e1":
            # Simulate logical clock jump while e1 runs, causing worker B to reap & claim e2
            now[0] += 40.0
            mem_store.reap_expired(retry_delay_seconds=0.0)
            claimed_b = mem_store.claim_events(worker_id="b", limit=10, lease_seconds=30.0)
            for rec_b in claimed_b:
                if rec_b.event.event_id == "e2":
                    executed.append(("B", rec_b.event.event_id))
                    mem_store.ack_event(rec_b.event.event_id, rec_b.lease_token)

    disp = EventOutboxDispatcher(
        mem_store,
        EventHandlerRegistry({"h": handler_a}),
        worker_id="a",
        lease_seconds=30.0,
        batch_size=16,
    )
    disp.drain_once()
    # e2 was reclaimed & completed by B while e1 was running; dispatcher A must NOT also execute e2!
    assert ("B", "e2") in executed
    assert ("A", "e2") not in executed
    assert mem_store.get_event("e2").status == EventStatus.SUCCEEDED
