# -*- coding: utf-8 -*-
"""Tests for P2-1: RuntimeConfig isolation, Queue V2 RuntimeExecutor, Flask 202 API, & WorkerSupervisor."""

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import sys
import threading
import time

import pytest

import strider.setting as setting
from strider import Item, Request
from strider.control import (
    InMemoryCommandQueue,
    InMemoryRunStore,
    RunService,
    RunStatus,
    WorkerSupervisor,
    create_control_app,
)
from strider.core.base_parser import BaseParser
from strider.core.runtime import (
    RetryConfig,
    RuntimeConfig,
    RuntimeContext,
    RuntimeExecutor,
    TransportConfig,
)
from strider.core.serialization import ParserRegistry, callback as callback_decorator
from strider.pipelines import BasePipeline
from strider.queue import InMemoryLeaseQueue


class _DemoHandler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        return

    def do_GET(self):
        if self.path == "/list":
            body = json.dumps({"items": ["/detail/1", "/detail/2"]}).encode("utf-8")
        elif self.path.startswith("/detail/"):
            item_id = self.path.rsplit("/", 1)[-1]
            body = json.dumps({"id": item_id, "title": f"Product-{item_id}"}).encode("utf-8")
        else:
            self.send_response(404)
            self.end_headers()
            return
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


@pytest.fixture(scope="module")
def demo_http_server():
    server = ThreadingHTTPServer(("127.0.0.1", 0), _DemoHandler)
    port = server.server_address[1]
    t = threading.Thread(target=server.serve_forever, daemon=True)
    t.start()
    try:
        yield f"http://127.0.0.1:{port}"
    finally:
        server.shutdown()
        server.server_close()


def test_runtime_config_is_immutable_and_never_pollutes_global_setting():
    orig_downloader = setting.DOWNLOADER
    orig_retries = setting.SPIDER_MAX_RETRY_TIMES

    cfg_a = RuntimeConfig(
        spider_name="spider_a",
        thread_count=2,
        transport=TransportConfig(impersonate="chrome152", verify=True, max_sessions=8),
        retry=RetryConfig(max_retries=2, lease_seconds=30.0),
    )
    cfg_b = RuntimeConfig(
        spider_name="spider_b",
        thread_count=4,
        transport=TransportConfig(impersonate="chrome146", verify=False, max_sessions=16),
        retry=RetryConfig(max_retries=5, lease_seconds=90.0),
    )

    with pytest.raises(Exception):
        cfg_a.thread_count = 99  # frozen dataclass

    ctx_a = RuntimeContext(cfg_a)
    ctx_b = RuntimeContext(cfg_b)
    try:
        dl_a = ctx_a.create_downloader()
        dl_b = ctx_b.create_downloader()
        assert dl_a.config["impersonate"] == "chrome152"
        assert dl_a.config["verify"] is True
        assert dl_a.max_sessions == 8
        assert dl_b.config["impersonate"] == "chrome146"
        assert dl_b.config["verify"] is False
        assert dl_b.max_sessions == 16
        dl_a.close()
        dl_b.close()

        # Global setting untouched
        assert setting.DOWNLOADER == orig_downloader
        assert setting.SPIDER_MAX_RETRY_TIMES == orig_retries
    finally:
        ctx_a.close()
        ctx_b.close()


def test_runtime_executor_end_to_end_with_queue_v2_and_curl_cffi(demo_http_server):
    saved_rows = {}
    pipeline_closed = threading.Event()

    class IdempotentMemoryPipeline(BasePipeline):
        def save_items(self, table, items):
            for row in items:
                saved_rows[row["product_id"]] = row
            return True

        def update_items(self, table, items, update_keys=()):
            return self.save_items(table, items)

        def close(self):
            pipeline_closed.set()

    class ProductItem(Item):
        __table_name__ = "products"

        def __init__(self, product_id, title):
            self.product_id = product_id
            self.title = title

    class CatalogParser(BaseParser):
        def start_requests(self):
            yield Request(f"{demo_http_server}/list", callback=self.parse_list)

        @callback_decorator
        def parse_list(self, request, response):
            for path in response.json["items"]:
                yield Request(f"{demo_http_server}{path}", callback=self.parse_detail)

        @callback_decorator
        def parse_detail(self, request, response):
            data = response.json
            yield ProductItem(product_id=data["id"], title=data["title"])

    cfg = RuntimeConfig(
        spider_name="catalog",
        thread_count=2,
        transport=TransportConfig(
            downloader="strider.network.downloader.CurlCffiDownloader",
            impersonate="chrome152",
            verify=True,
        ),
        retry=RetryConfig(
            max_retries=2,
            retry_delay_seconds=0.05,
            lease_seconds=30.0,
            renew_interval_seconds=10.0,
            reap_interval_seconds=0.2,
        ),
    )
    ctx = RuntimeContext(
        cfg,
        queue=InMemoryLeaseQueue(),
        parser_registry=ParserRegistry([CatalogParser()]),
        pipelines=[IdempotentMemoryPipeline()],
    )
    executor = RuntimeExecutor(ctx)
    handle = executor.start_run()
    handle.join(timeout=10.0)

    assert handle.status() == "succeeded"
    assert saved_rows == {
        "1": {"product_id": "1", "title": "Product-1"},
        "2": {"product_id": "2", "title": "Product-2"},
    }
    assert ctx.queue.stats().active == 0
    assert pipeline_closed.is_set()


def test_flask_control_plane_submits_runs_202_and_supervisor_runs_isolated_process(tmp_path):
    store = InMemoryRunStore()
    cmd_queue = InMemoryCommandQueue()
    registry = {
        "quick_spider": "tests.fixtures_worker_targets:quick_run_target",
        "graceful_spider": "tests.fixtures_worker_targets:graceful_sigterm_target",
    }
    run_service = RunService(store, cmd_queue, allowed_spiders=registry.keys())
    app = create_control_app(run_service, require_auth=False)
    client = app.test_client()

    # 1. Unregistered spider rejected cleanly (404), never accepts arbitrary import paths
    bad_resp = client.post("/runs", json={"spider_name": "os:system"})
    assert bad_resp.status_code == 404

    # 2. POST /runs returns HTTP 202 immediately with status="queued"
    output_file = tmp_path / "quick_output.json"
    t0 = time.monotonic()
    resp = client.post(
        "/runs",
        json={
            "spider_name": "quick_spider",
            "parameters": {"output_file": str(output_file), "tag": "batch-1"},
        },
    )
    assert resp.status_code == 202
    assert time.monotonic() - t0 < 1.0
    run_data = resp.get_json()
    run_id = run_data["run_id"]
    assert run_data["status"] == RunStatus.QUEUED.value

    # 3. WorkerSupervisor runs the spider in a REAL isolated OS child process
    repo_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    supervisor = WorkerSupervisor(
        store,
        cmd_queue,
        spider_registry=registry,
        python_executable=sys.executable,
        env={"PYTHONPATH": repo_root},
        cwd=repo_root,
    )
    supervisor.start()
    try:
        deadline = time.time() + 10.0
        status_resp = None
        while time.time() < deadline:
            status_resp = client.get(f"/runs/{run_id}").get_json()
            if status_resp["status"] in ("succeeded", "failed"):
                break
            time.sleep(0.05)

        assert status_resp["status"] == "succeeded"
        assert status_resp["exit_code"] == 0
        # D23: PublicRunView omits internal runtime infrastructure metadata (pid, host, epoch)
        assert "pid" not in status_resp
        assert "host_id" not in status_resp
        assert "owner_epoch" not in status_resp

        admin_resp = client.get(f"/admin/runs/{run_id}").get_json()
        assert admin_resp["pid"] is not None
        assert admin_resp["pid"] != os.getpid()  # truly isolated OS child process

        child_out = json.loads(output_file.read_text(encoding="utf-8"))
        assert child_out["run_id"] == run_id
        assert child_out["pid"] == admin_resp["pid"]
        assert child_out["tag"] == "batch-1"

        # 4. Graceful SIGTERM stop via POST /runs/<id>/stop cleans up resources (no os._exit)
        ready_file = tmp_path / "graceful_ready.txt"
        cleanup_file = tmp_path / "graceful_cleanup.json"
        start_resp = client.post(
            "/runs",
            json={
                "spider_name": "graceful_spider",
                "parameters": {
                    "ready_file": str(ready_file),
                    "cleanup_file": str(cleanup_file),
                },
            },
        )
        assert start_resp.status_code == 202
        long_run_id = start_resp.get_json()["run_id"]

        deadline = time.time() + 10.0
        while not ready_file.exists() and time.time() < deadline:
            time.sleep(0.05)
        assert ready_file.exists()

        stop_resp = client.post(f"/runs/{long_run_id}/stop")
        assert stop_resp.status_code == 202

        deadline = time.time() + 10.0
        final_long = None
        while time.time() < deadline:
            final_long = client.get(f"/runs/{long_run_id}").get_json()
            if final_long["status"] in ("stopped", "succeeded", "failed"):
                break
            time.sleep(0.05)

        assert final_long["status"] == "stopped"
        assert cleanup_file.exists()
        cleanup_data = json.loads(cleanup_file.read_text(encoding="utf-8"))
        assert cleanup_data["cleaned"] is True
        assert cleanup_data["run_id"] == long_run_id
    finally:
        supervisor.stop()
