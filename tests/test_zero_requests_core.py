# -*- coding: utf-8 -*-
"""Tests for P3-1: Zero core dependency on requests/urllib3 and auxiliary HTTP migration."""

import ast
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import subprocess
import sys
import textwrap
import threading

import pytest

import feapder.setting as setting


class _AuxHandler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        return

    def _send(self, status, body: bytes, content_type="text/plain; charset=utf-8", extra=None):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        for k, v in (extra or {}).items():
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/html":
            self._send(
                200,
                b"<html><body><h1>ZeroRequests</h1></body></html>",
                "text/html; charset=utf-8",
                extra={"Set-Cookie": "sid=zero_req; Path=/"},
            )
        elif self.path == "/json":
            self._send(
                200,
                json.dumps({"ok": True, "engine": "curl_cffi"}).encode("utf-8"),
                "application/json",
            )
        elif self.path == "/proxies":
            self._send(200, b"1.2.3.4:8080\r\n5.6.7.8:9090")
        else:
            self._send(404, b"not found")

    def do_POST(self):
        n = int(self.headers.get("Content-Length", 0))
        _ = self.rfile.read(n)
        if self.path == "/webhook/dingding":
            self._send(200, b'{"errcode": 0, "errmsg": "ok"}', "application/json")
        elif self.path == "/webhook/feishu":
            self._send(200, b'{"StatusCode": 0, "msg": "ok"}', "application/json")
        else:
            self._send(200, b'{"ok": true}', "application/json")


@pytest.fixture(scope="module")
def aux_http_server():
    server = ThreadingHTTPServer(("127.0.0.1", 0), _AuxHandler)
    port = server.server_address[1]
    t = threading.Thread(target=server.serve_forever, daemon=True)
    t.start()
    try:
        yield f"http://127.0.0.1:{port}"
    finally:
        server.shutdown()
        server.server_close()


def test_default_downloader_is_curl_cffi():
    assert setting.DOWNLOADER == "feapder.network.downloader.CurlCffiDownloader"
    assert setting.SESSION_DOWNLOADER == "feapder.network.downloader.CurlCffiSessionDownloader"


def test_only_optional_compat_module_imports_requests_or_urllib3():
    pkg_root = Path(__file__).resolve().parents[1] / "feapder"
    allowed = {"network/downloader/_requests.py"}
    violations = []

    for py_file in pkg_root.rglob("*.py"):
        rel = str(py_file.relative_to(pkg_root))
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    top = alias.name.split(".")[0]
                    if top in ("requests", "urllib3") and rel not in allowed:
                        violations.append(f"{rel}:{node.lineno} import {alias.name}")
            elif isinstance(node, ast.ImportFrom) and node.module:
                top = node.module.split(".")[0]
                if top in ("requests", "urllib3") and rel not in allowed:
                    violations.append(f"{rel}:{node.lineno} from {node.module}")

    assert violations == []


def test_setup_py_and_requirements_drop_requests_and_urllib3_core_deps():
    repo_root = Path(__file__).resolve().parents[1]
    setup_src = (repo_root / "setup.py").read_text(encoding="utf-8")
    tree = ast.parse(setup_src, filename="setup.py")

    requires_list = []
    for node in tree.body:
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Name) and target.id == "requires":
                    requires_list = ast.literal_eval(node.value)

    pkg_names = [
        item.split(">=")[0].split("==")[0].split("<")[0].strip().lower()
        for item in requires_list
    ]
    assert "curl_cffi" in pkg_names
    assert "requests" not in pkg_names
    assert "urllib3" not in pkg_names
    assert 'python_requires=">=3.10"' in setup_src
    assert '"requests_compat": requests_compat_requires' in setup_src

    req_lines = [
        line.strip().lower()
        for line in (repo_root / "feapder" / "requirements.txt").read_text(encoding="utf-8").splitlines()
        if line.strip() and not line.strip().startswith("#")
    ]
    assert any(l.startswith("curl_cffi") for l in req_lines)
    assert not any(l.startswith("requests") for l in req_lines)
    assert not any(l.startswith("urllib3") for l in req_lines)


def test_full_runtime_and_auxiliary_http_work_with_requests_and_urllib3_blocked(aux_http_server):
    """Spawn a clean Python process with requests & urllib3 hard-blocked in sys.modules."""
    repo_root = str(Path(__file__).resolve().parents[1])
    script = textwrap.dedent(
        f"""
        import sys, types
        # Hard-block requests and urllib3 to prove zero core runtime dependency
        sys.modules["requests"] = None
        sys.modules["urllib3"] = None
        if "IPython" not in sys.modules:
            sys.modules.setdefault("IPython", types.ModuleType("IPython"))

        import feapder
        from feapder import AirSpider, Request, Response
        from feapder.commands import cmdline
        from feapder.control import RunService
        from feapder.core.runtime import RuntimeConfig, RuntimeContext
        from feapder.network.proxy_pool import ProxyPool
        from feapder.queue import InMemoryLeaseQueue, RedisLeaseQueue
        import feapder.utils.tools as tools

        base_url = {aux_http_server!r}

        # 1. Default Request.get_response() uses CurlCffiDownloader without requests
        resp = Request(base_url + "/html").get_response()
        assert resp.status_code == 200
        assert resp.xpath("//h1/text()").extract_first() == "ZeroRequests"
        assert tools.get_cookies(resp) == {{"sid": "zero_req"}}

        # 2. Auxiliary tools HTTP helpers work on curl_cffi
        html = tools.get_html_by_requests(base_url + "/html")
        assert "ZeroRequests" in html
        data = tools.get_json_by_requests(base_url + "/json")
        assert data == {{"ok": True, "engine": "curl_cffi"}}

        # 3. Cookie jar helpers work without RequestsCookieJar
        jar = tools.get_cookies_jar([{{"name": "a", "value": "1"}}, {{"name": "b", "value": "2"}}])
        cookie_str = tools.cookiesjar2str(jar)
        assert "a=1;" in cookie_str and "b=2;" in cookie_str

        # 4. ProxyPool pulls proxies via curl_cffi
        pool = ProxyPool(proxy_api=base_url + "/proxies")
        proxies = pool.pull_proxies()
        assert proxies == ["1.2.3.4:8080", "5.6.7.8:9090"]

        # 5. Warning webhooks work via curl_cffi
        assert tools.dingding_warning("test alert", url=base_url + "/webhook/dingding", rate_limit=0) is True
        assert tools.feishu_warning("test alert", url=base_url + "/webhook/feishu", rate_limit=0) is True

        # 6. AirSpider runs end-to-end with zero requests installed
        seen = []
        class ZeroReqSpider(AirSpider):
            __custom_setting__ = dict(ITEM_PIPELINES=[])
            def start_requests(self):
                yield Request(base_url + "/json")
            def parse(self, request, response):
                seen.append(response.json["engine"])

        spider = ZeroReqSpider(thread_count=1)
        spider.run_blocking(timeout=10.0)
        assert seen == ["curl_cffi"]

        print("ZERO_REQUESTS_RUNTIME_OK")
        """
    )

    env = dict(os.environ)
    env["PYTHONPATH"] = repo_root
    proc = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        env=env,
        cwd=repo_root,
        timeout=30,
    )
    assert proc.returncode == 0, f"STDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
    assert "ZERO_REQUESTS_RUNTIME_OK" in proc.stdout
