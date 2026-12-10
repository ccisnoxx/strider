# -*- coding: utf-8 -*-
"""Tests for P0-3: TailThread Flask non-blocking, owned thread shutdown, and no os._exit."""

import ast
from pathlib import Path
import sys
import threading
import time
from unittest.mock import MagicMock

import pytest

import feapder
from feapder import AirSpider, Request
import feapder.setting as setting
from feapder.core.base_parser import BatchParser
from feapder.core.exceptions import SpiderRuntimeError
from feapder.core.scheduler import Scheduler
from feapder.core.spiders.batch_spider import BatchSpider
from feapder.core.spiders.task_spider import TaskSpider
from feapder.utils.tail_thread import TailThread


def test_tail_thread_start_is_non_blocking_with_live_flask_like_thread(monkeypatch):
    # Simulate an active non-daemon Flask/Gunicorn server thread in the same process
    release_server = threading.Event()
    server_started = threading.Event()

    def fake_flask_server():
        server_started.set()
        release_server.wait(timeout=10)

    flask_thread = threading.Thread(target=fake_flask_server, daemon=False)
    flask_thread.start()
    assert server_started.wait(timeout=2)

    ran = threading.Event()

    class FastWorker(TailThread):
        def run(self):
            time.sleep(0.05)
            ran.set()

    try:
        worker = FastWorker()
        t0 = time.monotonic()
        worker.start()
        elapsed_start = time.monotonic() - t0
        # start() must return immediately and NOT join flask_thread or worker itself
        assert elapsed_start < 0.5
        assert flask_thread.is_alive()

        # join(timeout) waits ONLY for worker, never for flask_thread
        worker.join(timeout=2.0)
        assert ran.is_set()
        assert not worker.is_alive()
        assert flask_thread.is_alive()

        # run_blocking() starts and joins ONLY the spider thread
        ran2 = threading.Event()

        class FastWorker2(TailThread):
            def run(self):
                time.sleep(0.02)
                ran2.set()

        w2 = FastWorker2()
        w2.run_blocking(timeout=2.0)
        assert ran2.is_set()
        assert not w2.is_alive()
        assert flask_thread.is_alive()
    finally:
        release_server.set()
        flask_thread.join(timeout=2.0)


def test_air_spider_start_stop_join_and_cleanup_without_blocking_external_threads(monkeypatch):
    monkeypatch.setattr(setting, "ITEM_PIPELINES", [])

    # External non-daemon thread must never be touched
    release_ext = threading.Event()
    ext_ready = threading.Event()

    def external_worker():
        ext_ready.set()
        release_ext.wait(timeout=10)

    ext_thread = threading.Thread(target=external_worker, daemon=False)
    ext_thread.start()
    assert ext_ready.wait(timeout=2)

    pipeline_closed = threading.Event()

    class TrackingPipeline:
        def save_items(self, table, items):
            return True

        def update_items(self, table, items, update_keys=()):
            return True

        def close(self):
            pipeline_closed.set()

    class StoppableAirSpider(AirSpider):
        __custom_setting__ = dict(ITEM_PIPELINES=[])

        def start_requests(self):
            return []

    try:
        spider = StoppableAirSpider(thread_count=2, use_runtime_v2=False)
        spider._item_buffer._pipelines = [TrackingPipeline()]
        spider.start()
        time.sleep(0.1)
        spider.stop()
        spider.join(timeout=5.0)

        assert not spider.is_alive()
        assert ext_thread.is_alive()
        assert pipeline_closed.wait(timeout=2.0)
        for pc in spider._parser_controls:
            assert not pc.is_alive()
        assert not spider._item_buffer.is_alive()
    finally:
        release_ext.set()
        ext_thread.join(timeout=2.0)


def test_task_spider_and_batch_spider_raise_runtime_error_instead_of_os_exit(monkeypatch):
    monkeypatch.setattr("feapder.core.scheduler.RedisDB", lambda *a, **kw: MagicMock())
    monkeypatch.setattr("feapder.core.collector.RedisDB", lambda *a, **kw: MagicMock())
    monkeypatch.setattr("feapder.buffer.request_buffer.RedisDB", lambda *a, **kw: MagicMock())
    monkeypatch.setattr("feapder.core.spiders.task_spider.RedisDB", lambda *a, **kw: MagicMock())
    monkeypatch.setattr("feapder.core.spiders.batch_spider.RedisDB", lambda *a, **kw: MagicMock())
    monkeypatch.setattr("feapder.core.spiders.batch_spider.MysqlDB", lambda *a, **kw: MagicMock())
    monkeypatch.setattr("feapder.core.scheduler.metrics.init", lambda **kw: None)
    monkeypatch.setattr(setting, "ITEM_PIPELINES", [])

    # TaskSpider: fatal exception cleans up resources and raises SpiderRuntimeError(exit_code=137)
    ts = TaskSpider(
        redis_key="ts_err",
        task_table="t",
        task_keys=["id"],
        use_mysql=False,
        use_runtime_v2=False,
    )
    ts.is_reach_next_spider_time = lambda: True
    ts._start = MagicMock(side_effect=RuntimeError("boom-task"))
    ts.send_msg = MagicMock()
    cleanup_called = []
    orig_stop = ts._stop_all_thread
    ts._stop_all_thread = lambda *a, **kw: (cleanup_called.append("task"), orig_stop(*a, **kw))

    with pytest.raises(SpiderRuntimeError) as exc_info:
        ts.run()
    assert exc_info.value.exit_code == 137
    assert cleanup_called == ["task"]

    # BatchSpider: fatal exception cleans up resources and raises SpiderRuntimeError(exit_code=137)
    bs = BatchSpider(
        redis_key="bs_err",
        task_table="t",
        batch_record_table="br",
        batch_name="b",
        batch_interval=1,
        task_keys=["id"],
        use_runtime_v2=False,
    )
    bs.create_batch_record_table = MagicMock(side_effect=RuntimeError("boom-batch"))
    bs.send_msg = MagicMock()
    bs_cleanup = []
    orig_bs_stop = bs._stop_all_thread
    bs._stop_all_thread = lambda *a, **kw: (bs_cleanup.append("batch"), orig_bs_stop(*a, **kw))

    with pytest.raises(SpiderRuntimeError) as bs_exc:
        bs.run()
    assert bs_exc.value.exit_code == 137
    assert bs_cleanup == ["batch"]


def test_batch_parser_and_render_downloader_and_user_pools_do_not_call_os_exit(monkeypatch):
    # BatchParser.batch_date raises SpiderRuntimeError instead of os._exit(137)
    monkeypatch.delenv("batch_date", raising=False)
    fake_db = MagicMock()
    fake_db.find.return_value = ()
    monkeypatch.setattr("feapder.core.base_parser.MysqlDB", lambda *a, **kw: fake_db)
    bp = BatchParser("task_tbl", "batch_rec", "state", "%Y-%m-%d", mysqldb=fake_db)
    with pytest.raises(SpiderRuntimeError) as exc_info:
        _ = bp.batch_date
    assert exc_info.value.exit_code == 137

    # Request._render_downloader raises ImportError instead of os._exit(0)
    monkeypatch.setattr(Request, "render_downloader", None)
    monkeypatch.setattr(setting, "RENDER_DOWNLOADER", "feapder.network.downloader.NonExistentRenderer")
    req = Request("https://example.com", render=True)
    with pytest.raises(ImportError):
        _ = req._render_downloader

    # GoldUserPool / NormalUserPool propagate NotImplementedError instead of os._exit(0)
    import types

    if "feapder.utils.webdriver" not in sys.modules:
        fake_wd = types.ModuleType("feapder.utils.webdriver")
        fake_wd.WebDriver = object
        monkeypatch.setitem(sys.modules, "feapder.utils.webdriver", fake_wd)

    from feapder.network.user_pool.gold_user_pool import GoldUserPool
    from feapder.network.user_pool.normal_user_pool import NormalUserPool

    class FakeLock:
        locked = True

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

    monkeypatch.setattr("feapder.network.user_pool.gold_user_pool.RedisLock", lambda **kw: FakeLock())
    monkeypatch.setattr("feapder.network.user_pool.normal_user_pool.RedisLock", lambda **kw: FakeLock())

    fake_user = MagicMock(
        username="u1",
        user_id="1",
        cookies=None,
        is_time_to_login=lambda: True,
        next_login_time=lambda: 0,
    )
    gp = object.__new__(GoldUserPool)
    gp._tab_user_pool = "gp"
    gp._keep_alive = False
    gp._GoldUserPool__sycn_users_info = lambda: None
    gp.users = [fake_user]
    gp.login = lambda u: (_ for _ in ()).throw(NotImplementedError())
    with pytest.raises(NotImplementedError):
        gp.run()

    np = object.__new__(NormalUserPool)
    np._tab_user_pool = "np"
    np._keep_alive = False
    np._login_retry_times = 1
    np._load_user = lambda: ["u1"]
    np.login = lambda u: (_ for _ in ()).throw(NotImplementedError())
    with pytest.raises(NotImplementedError):
        np.run()


def test_scheduler_stop_all_thread_joins_only_owned_threads_and_honors_join_timeout(monkeypatch):
    monkeypatch.setattr("feapder.core.scheduler.RedisDB", lambda *a, **kw: MagicMock())
    monkeypatch.setattr("feapder.core.collector.RedisDB", lambda *a, **kw: MagicMock())
    monkeypatch.setattr("feapder.buffer.request_buffer.RedisDB", lambda *a, **kw: MagicMock())
    monkeypatch.setattr("feapder.core.scheduler.metrics.init", lambda **kw: None)
    monkeypatch.setattr(setting, "ITEM_PIPELINES", [])

    sched = Scheduler(redis_key="sched_owned_test")

    # Start heartbeat thread (owned) and an unrelated external non-daemon thread
    release_ext = threading.Event()
    ext_ready = threading.Event()

    def external_fn():
        ext_ready.set()
        release_ext.wait(timeout=10)

    ext_thread = threading.Thread(target=external_fn, daemon=False)
    ext_thread.start()
    assert ext_ready.wait(timeout=2)

    try:
        sched.heartbeat_start()
        sched._owned_threads = [sched._heartbeat_thread]
        assert sched._heartbeat_thread.is_alive()

        sched._stop_all_thread(join_timeout=2.0)
        assert not sched._heartbeat_thread.is_alive()
        assert ext_thread.is_alive()

        # Verify join(timeout) actually honors timeout when thread is still running
        blocker = threading.Event()

        class SlowScheduler(Scheduler):
            def run(self):
                blocker.wait(timeout=5)

        slow = SlowScheduler(redis_key="sched_timeout_test")
        slow.start()
        t0 = time.monotonic()
        slow.join(timeout=0.1)
        elapsed = time.monotonic() - t0
        assert elapsed < 1.0
        assert slow.is_alive()
        blocker.set()
        slow.join(timeout=2.0)
        assert not slow.is_alive()
    finally:
        release_ext.set()
        ext_thread.join(timeout=2.0)


def test_no_os_exit_or_started_clear_remaining_in_feapder_package():
    pkg_root = Path(__file__).resolve().parents[1] / "feapder"
    os_exit_hits = []
    started_clear_hits = []
    for py_file in pkg_root.rglob("*.py"):
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            func = node.func
            if (
                isinstance(func, ast.Attribute)
                and func.attr == "_exit"
                and isinstance(func.value, ast.Name)
                and func.value.id == "os"
            ):
                os_exit_hits.append(f"{py_file.relative_to(pkg_root)}:{node.lineno}")
            if (
                isinstance(func, ast.Attribute)
                and func.attr == "clear"
                and isinstance(func.value, ast.Attribute)
                and func.value.attr == "_started"
            ):
                started_clear_hits.append(f"{py_file.relative_to(pkg_root)}:{node.lineno}")

    assert os_exit_hits == []
    assert started_clear_hits == []
