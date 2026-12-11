# -*- coding: utf-8 -*-
"""Comprehensive unit and local-HTTP integration tests for CurlCffiDownloader & Response."""

from concurrent.futures import ThreadPoolExecutor
import datetime
import gzip
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import threading
import time

import pytest
import requests

import strider
from strider import AirSpider, Request, Response
import strider.setting as setting
from strider.buffer.item_buffer import ItemBuffer
from strider.buffer.request_buffer import AirSpiderRequestBuffer
from strider.core.base_parser import BaseParser
from strider.core.parser_control import AirSpiderParserControl, ParserControl
from strider.db.memorydb import MemoryDB
from strider.network.downloader import (
    CurlCffiDownloader,
    CurlCffiSessionDownloader,
    RequestsDownloader,
)
from strider.network.downloader._curl_cffi import map_curl_cffi_error
from strider.network.downloader.errors import (
    ConnectTimeout,
    DnsError,
    InvalidRequestError,
    ProtocolError,
    ProxyError,
    ReadTimeout,
    TlsError,
    TransportError,
    UnsupportedTransportOption,
)
import strider.utils.tools as tools


class _TestHandler(BaseHTTPRequestHandler):
    def log_message(self, format, *args):  # noqa: A002
        return

    def _send(self, status, body: bytes, headers=None):
        self.send_response(status)
        headers = headers or {}
        for k, v in headers.items():
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/html":
            html = (
                '<!doctype html><html><head><meta charset="utf-8"><title>测试页</title></head>'
                '<body><h1>Strider Dual Stack</h1><a href="/detail/1">Item 1</a></body></html>'
            ).encode("utf-8")
            self._send(200, html, {"Content-Type": "text/html; charset=utf-8"})
        elif self.path == "/gbk":
            html = "<html><body><p>中文GBK页面</p></body></html>".encode("gbk")
            self._send(200, html, {"Content-Type": "text/html; charset=gbk"})
        elif self.path == "/json":
            payload = json.dumps({"ok": True, "name": "爬虫", "count": 42}).encode("utf-8")
            self._send(200, payload, {"Content-Type": "application/json"})
        elif self.path == "/gzip":
            raw = gzip.compress(b"compressed-payload-hello-world")
            self._send(
                200,
                raw,
                {"Content-Type": "text/plain; charset=utf-8", "Content-Encoding": "gzip"},
            )
        elif self.path == "/redirect":
            self.send_response(302)
            self.send_header("Location", "/redirect-target")
            self.send_header("Set-Cookie", "redir=yes; Path=/")
            self.send_header("Content-Length", "0")
            self.end_headers()
        elif self.path == "/redirect-target":
            payload = json.dumps({"cookie": self.headers.get("Cookie", "")}).encode("utf-8")
            self._send(
                200,
                payload,
                {
                    "Content-Type": "application/json",
                    "Set-Cookie": "final_token=xyz; Path=/",
                },
            )
        elif self.path.startswith("/set-cookie/"):
            val = self.path.split("/set-cookie/", 1)[1]
            self._send(
                200,
                b"cookie-set",
                {
                    "Content-Type": "text/plain",
                    "Set-Cookie": f"sid={val}; Path=/",
                },
            )
        elif self.path == "/echo-headers":
            data = {
                "cookie": self.headers.get("Cookie", ""),
                "user_agent": self.headers.get("User-Agent", ""),
                "sec_ch_ua": self.headers.get("sec-ch-ua", ""),
                "x_custom": self.headers.get("X-Custom", ""),
            }
            self._send(
                200,
                json.dumps(data).encode("utf-8"),
                {"Content-Type": "application/json"},
            )
        elif self.path == "/stream":
            payload = b"chunk-line-" * 200
            self._send(200, payload, {"Content-Type": "application/octet-stream"})
        elif self.path == "/slow":
            time.sleep(0.5)
            self._send(200, b"slow-done", {"Content-Type": "text/plain"})
        else:
            self._send(404, b"not found", {"Content-Type": "text/plain"})

    def do_POST(self):
        length = int(self.headers.get("Content-Length", 0))
        body = self.rfile.read(length)
        content_type = self.headers.get("Content-Type", "")
        resp = {
            "content_type": content_type,
            "body_text": body.decode("utf-8", errors="replace"),
        }
        self._send(
            200,
            json.dumps(resp).encode("utf-8"),
            {"Content-Type": "application/json"},
        )


class _BacklogHTTPServer(ThreadingHTTPServer):
    request_queue_size = 128


@pytest.fixture(scope="module")
def http_server():
    server = _BacklogHTTPServer(("127.0.0.1", 0), _TestHandler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{port}"
    finally:
        server.shutdown()
        server.server_close()


@pytest.fixture(autouse=True)
def reset_downloader_state(monkeypatch):
    monkeypatch.setattr(setting, "DOWNLOADER", "strider.network.downloader.RequestsDownloader")
    monkeypatch.setattr(
        setting, "SESSION_DOWNLOADER", "strider.network.downloader.RequestsSessionDownloader"
    )
    monkeypatch.setattr(setting, "USE_SESSION", False)
    monkeypatch.setattr(setting, "RANDOM_HEADERS", True)
    monkeypatch.setattr(Request, "downloader", None)
    monkeypatch.setattr(Request, "session_downloader", None)
    monkeypatch.setattr(Request, "_auto_downloader", None)
    monkeypatch.setattr(Request, "_downloader_path", None)
    monkeypatch.setattr(Request, "_auto_session_downloader", None)
    monkeypatch.setattr(Request, "_session_downloader_path", None)


def test_requests_and_curl_cffi_response_parity(http_server):
    req_dl = RequestsDownloader()
    with CurlCffiDownloader() as curl_dl:
        for path in ("/html", "/gbk", "/json", "/gzip", "/redirect"):
            r_req = Request(f"{http_server}{path}").get_response(downloader=req_dl)
            r_curl = Request(f"{http_server}{path}").get_response(downloader=curl_dl)

            assert r_req.status_code == r_curl.status_code == 200
            assert r_req.url == r_curl.url
            assert r_req.content == r_curl.content
            assert r_req.text == r_curl.text
            assert r_req.cookies.get_dict() == r_curl.cookies.get_dict()
            assert tools.get_cookies(r_curl) == r_curl.cookies.get_dict()

            if path == "/html":
                assert r_curl.is_html is True
                assert r_req.xpath("//h1/text()").extract_first() == "Strider Dual Stack"
                assert r_curl.xpath("//h1/text()").extract_first() == "Strider Dual Stack"
                assert r_curl.css("a::attr(href)").extract_first() == f"{http_server}/detail/1"
                assert r_curl.re_first(r"<h1>(.*?)</h1>") == "Strider Dual Stack"
                assert r_curl.bs4().find("h1").get_text() == "Strider Dual Stack"
            elif path == "/gbk":
                assert "中文GBK页面" in r_curl.text
                # w3lib 2.5 (Python 3.10) normalizes GBK charset to WHATWG canonical "gb18030",
                # while w3lib 2.6+ preserves "gbk". Both decode GBK identically.
                assert r_curl.encoding.lower() in ("gbk", "gb18030")
            elif path == "/json":
                assert r_req.json == r_curl.json == {"ok": True, "name": "爬虫", "count": 42}
            elif path == "/redirect":
                assert r_curl.url.endswith("/redirect-target")
                assert r_curl.cookies["final_token"] == "xyz"
                assert "redir=yes" in r_curl.json["cookie"]


def test_response_to_dict_from_dict_preserves_elapsed_and_metadata():
    original = Response(
        url="https://example.com/page",
        status_code=201,
        headers={"Content-Type": "text/html; charset=utf-8", "X-Test": "ok"},
        cookies={"sid": "abc"},
        content=b"<html><body>hi</body></html>",
        elapsed=datetime.timedelta(seconds=2, microseconds=345000),
        reason="Created",
        http_version="HTTP/2",
    )
    payload = original.to_dict
    assert payload["elapsed"] == 2_345_000
    assert isinstance(payload["headers"], dict)

    restored = Response.from_dict(payload)
    assert restored.url == original.url
    assert restored.status_code == 201
    assert restored.headers["x-test"] == "ok"
    assert restored.cookies.get_dict() == {"sid": "abc"}
    assert restored.elapsed == datetime.timedelta(seconds=2, microseconds=345000)
    assert restored.http_version == "HTTP/2"
    assert restored.text == original.text


def test_stateless_vs_session_cookie_isolation(http_server):
    # Stateless CurlCffiDownloader: exposes response cookies without leaking into next request
    with CurlCffiDownloader() as stateless:
        r1 = Request(f"{http_server}/set-cookie/stateless_val").get_response(
            downloader=stateless
        )
        assert r1.cookies["sid"] == "stateless_val"

        r2 = Request(f"{http_server}/echo-headers").get_response(downloader=stateless)
        assert "stateless_val" not in r2.json["cookie"]

    # Stateful CurlCffiSessionDownloader: isolates cookies per account_id on the same URL
    with CurlCffiSessionDownloader() as stateful:
        Request(f"{http_server}/set-cookie/account_a", account_id="acc-a").get_response(
            downloader=stateful
        )
        Request(f"{http_server}/set-cookie/account_b", account_id="acc-b").get_response(
            downloader=stateful
        )

        echo_a = Request(f"{http_server}/echo-headers", account_id="acc-a").get_response(
            downloader=stateful
        )
        echo_b = Request(f"{http_server}/echo-headers", account_id="acc-b").get_response(
            downloader=stateful
        )
        assert "sid=account_a" in echo_a.json["cookie"]
        assert "sid=account_b" not in echo_a.json["cookie"]
        assert "sid=account_b" in echo_b.json["cookie"]
        assert "sid=account_a" not in echo_b.json["cookie"]
        assert stateful.active_session_count == 2


def test_proxy_normalization_and_session_isolation():
    created = []

    class FakeSession:
        def __init__(self, **kwargs):
            self.kwargs = kwargs
            self.closed = False
            created.append(self)

        def request(self, method, url, **kwargs):
            return Response(url=url, status_code=200, content=b"ok")

        def close(self):
            self.closed = True

    with CurlCffiSessionDownloader(session_factory=FakeSession) as dl:
        r1 = Request(
            "https://example.com/a",
            proxies={"http": "http://p1:8080", "https": "http://p1:8080"},
        )
        r2 = Request(
            "https://example.com/a",
            proxies={"http": "http://p2:8080", "https": "http://p2:8080"},
        )
        r3 = Request("https://example.com/a", proxy="http://p1:8080")

        r1.get_response(downloader=dl)
        r2.get_response(downloader=dl)
        r3.get_response(downloader=dl)

        # r1 and r3 normalize to the same single `proxy` key and reuse the same Session
        assert len(created) == 2
        assert created[0].kwargs["proxy"] == "http://p1:8080"
        assert "proxies" not in created[0].kwargs
        assert created[1].kwargs["proxy"] == "http://p2:8080"
        assert created[0].kwargs["verify"] is True
        assert created[0].kwargs["trust_env"] is False
        assert created[0].kwargs["retry"] == 0

    assert all(s.closed for s in created)


def test_fingerprint_consistency_and_floating_alias_guard(http_server):
    with CurlCffiDownloader() as dl:
        # Floating alias blocked by default
        with pytest.raises(InvalidRequestError):
            Request(f"{http_server}/echo-headers", impersonate="chrome").get_response(
                downloader=dl
            )

        # Explicit pinned profile keeps curl_cffi's browser UA instead of Strider random/Chrome73 UA
        resp = Request(
            f"{http_server}/echo-headers",
            client_profile="chrome152",
            headers={"X-Custom": "1"},
        ).get_response(downloader=dl)
        ua = resp.json["user_agent"]
        assert "Chrome/152" in ua
        assert "Chrome/73" not in ua
        assert resp.json["x_custom"] == "1"

        # Explicit custom User-Agent is respected
        custom = Request(
            f"{http_server}/echo-headers",
            client_profile="chrome152",
            headers={"User-Agent": "CustomSpider/2.0"},
        ).get_response(downloader=dl)
        assert custom.json["user_agent"] == "CustomSpider/2.0"


def test_unsupported_options_raise_explicitly():
    with CurlCffiDownloader() as dl:
        with pytest.raises(UnsupportedTransportOption) as exc_info:
            Request(
                "http://127.0.0.1/test",
                hooks={"response": lambda r, *a, **kw: r},
            ).get_response(downloader=dl)
        assert exc_info.value.option == "hooks"

    with pytest.raises(UnsupportedTransportOption):
        CurlCffiDownloader(config={"retry": 3})


def test_multipart_files_upload(http_server):
    with CurlCffiDownloader() as dl:
        resp = Request(
            f"{http_server}/upload",
            data={"field_a": "val_a"},
            files={"doc": ("sample.txt", b"file-body-123", "text/plain")},
        ).get_response(downloader=dl)
        assert resp.status_code == 200
        body = resp.json["body_text"]
        assert "multipart/form-data" in resp.json["content_type"]
        assert 'name="field_a"' in body and "val_a" in body
        assert 'name="doc"' in body and 'filename="sample.txt"' in body
        assert "file-body-123" in body


def test_streaming_early_close_and_lazy_content(http_server):
    with CurlCffiDownloader() as dl:
        # Early abort + close must leave session healthy for subsequent request
        stream_resp = Request(f"{http_server}/stream", stream=True).get_response(
            downloader=dl
        )
        chunks = stream_resp.iter_content(chunk_size=16)
        first_chunk = next(chunks)
        assert len(first_chunk) > 0
        stream_resp.close()

        follow_up = Request(f"{http_server}/json").get_response(downloader=dl)
        assert follow_up.status_code == 200
        assert follow_up.json["ok"] is True

        # Accessing .content on stream=True response drains full bytes instead of b""
        stream_resp2 = Request(f"{http_server}/stream", stream=True).get_response(
            downloader=dl
        )
        assert len(stream_resp2.content) == len(b"chunk-line-" * 200)


def test_lru_eviction_and_32_thread_no_session_leak(http_server):
    created = []

    class FakeSession:
        def __init__(self, **kwargs):
            self.closed = False
            created.append(self)

        def request(self, method, url, **kwargs):
            return Response(url=url, status_code=200, content=b"ok")

        def close(self):
            self.closed = True

    dl = CurlCffiSessionDownloader(max_sessions=3, session_factory=FakeSession)
    for idx in range(6):
        Request(f"https://example.com/item", account_id=f"u{idx}").get_response(
            downloader=dl
        )
    assert dl.active_session_count == 3
    assert sum(1 for s in created if s.closed) == 3
    dl.close()
    assert dl.active_session_count == 0
    assert all(s.closed for s in created)

    # Real 32-thread concurrency test with real curl_cffi sessions
    import gc

    real_dl = CurlCffiDownloader(max_sessions=16)
    barrier = threading.Barrier(32)

    def worker(i):
        r = Request(f"{http_server}/json", account_id=f"t{i}").get_response(
            downloader=real_dl
        )
        barrier.wait(timeout=10)
        return r.json["count"]

    with ThreadPoolExecutor(max_workers=32) as pool:
        results = list(pool.map(worker, range(32)))
        assert results == [42] * 32
        assert real_dl.active_session_count == 32

    # After worker threads exit, weakref finalizers auto-close sessions without leaking
    gc.collect()
    assert real_dl.active_session_count == 0
    real_dl.close()
    assert real_dl.active_session_count == 0
    assert real_dl.active_session_count == 0


def test_curl_cffi_error_mapping_and_real_timeout(http_server):
    from curl_cffi.requests import exceptions as ce

    assert isinstance(map_curl_cffi_error(ce.DNSError("dns")), DnsError)
    assert isinstance(map_curl_cffi_error(ce.ProxyError("proxy")), ProxyError)
    assert isinstance(map_curl_cffi_error(ce.CertificateVerifyError("cert")), TlsError)
    assert isinstance(map_curl_cffi_error(ce.SSLError("ssl")), TlsError)
    assert isinstance(map_curl_cffi_error(ce.ConnectTimeout("ct")), ConnectTimeout)
    assert isinstance(map_curl_cffi_error(ce.ReadTimeout("rt")), ReadTimeout)
    assert isinstance(map_curl_cffi_error(ce.InvalidURL("bad url")), InvalidRequestError)
    assert isinstance(map_curl_cffi_error(ce.TooManyRedirects("loop")), ProtocolError)

    with CurlCffiDownloader() as dl:
        with pytest.raises(ReadTimeout):
            Request(f"{http_server}/slow", timeout=0.05).get_response(downloader=dl)


def test_parser_control_classifies_transport_errors_and_closes_worker_downloader(
    http_server, monkeypatch
):
    recorded = []

    class DummyParser(BaseParser):
        def parse(self, request, response):
            return []

    class FailingDownloader(CurlCffiDownloader):
        closed_instances = []

        def download(self, request):
            if "unsupported" in request.url:
                raise UnsupportedTransportOption("hooks")
            raise DnsError("simulated dns failure")

        def close(self, response=None):
            if response is None:
                self.closed_instances.append(self)
            super().close(response=response)

    FailingDownloader.closed_instances.clear()
    monkeypatch.setattr(setting, "DOWNLOADER", "strider.network.downloader.CurlCffiDownloader")
    monkeypatch.setattr(setting, "SPIDER_MAX_RETRY_TIMES", 1)

    memory_db = MemoryDB()
    req_buf = AirSpiderRequestBuffer(db=memory_db, dedup_name="test_pc")
    item_buf = ItemBuffer(redis_key="air_spider")
    dl = FailingDownloader()
    pc = AirSpiderParserControl(
        memory_db=memory_db,
        request_buffer=req_buf,
        item_buffer=item_buf,
    )
    pc._worker_downloader = dl
    pc._worker_downloader_path = setting.DOWNLOADER
    pc.record_download_status = lambda status, spider: recorded.append(status)
    parser = DummyParser()
    pc.add_parser(parser)

    # Retryable transport error -> DOWNLOAD_EXCEPTION (not PAESERS_EXCEPTION)
    req_dns = Request(f"{http_server}/dns", parser_name=parser.name)
    pc.deal_request(req_dns)
    assert ParserControl.DOWNLOAD_EXCEPTION in recorded
    assert ParserControl.PAESERS_EXCEPTION not in recorded
    assert req_dns.is_abandoned is False

    # UnsupportedTransportOption -> DOWNLOAD_EXCEPTION + immediately abandoned
    recorded.clear()
    req_bad = Request(f"{http_server}/unsupported", parser_name=parser.name)
    pc.deal_request(req_bad)
    assert ParserControl.DOWNLOAD_EXCEPTION in recorded
    assert req_bad.is_abandoned is True

    # Worker shutdown closes downloader cleanly
    pc._close_worker_downloaders()
    assert dl in FailingDownloader.closed_instances


def test_air_spider_end_to_end_with_curl_cffi_downloader(http_server, monkeypatch):
    monkeypatch.setattr(setting, "ITEM_PIPELINES", [])
    collected = []

    class LocalCurlSpider(AirSpider):
        __custom_setting__ = dict(
            DOWNLOADER="strider.network.downloader.CurlCffiDownloader",
            ITEM_PIPELINES=[],
        )

        def start_requests(self):
            yield strider.Request(f"{http_server}/html")
            yield strider.Request(f"{http_server}/json", callback=self.parse_json)

        def parse(self, request, response):
            collected.append(("html", response.xpath("//h1/text()").extract_first()))

        def parse_json(self, request, response):
            collected.append(("json", response.json["name"]))

    spider = LocalCurlSpider(thread_count=2, use_runtime_v2=False)
    # Run synchronously inside test thread to avoid TailThread interaction in Python 3.12+
    spider.run()

    assert ("html", "Strider Dual Stack") in collected
    assert ("json", "爬虫") in collected
    # Every worker thread must have closed its downloader upon exit
    assert len(spider._parser_controls) == 2
    for pc in spider._parser_controls:
        assert pc._closed_event.wait(timeout=5)
        assert pc._worker_downloader is None
