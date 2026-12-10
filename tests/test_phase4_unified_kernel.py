# -*- coding: utf-8 -*-
"""
Phase 4 regression & integration tests covering:
- TaskSpider unified Runtime V2 default kernel with TaskSource (InMemory & Redis) and
  whole-request-tree task ack/nack + multi-parser routing
- BatchSpider unified Runtime V2 default kernel with BatchCoordinator (multi-batch,
  interval gating, task reset, isolated batch_date without mutating os.environ)
- PartitionedQueueBackend horizontal sharding (InMemory & real Redis 8), global
  backpressure, cross-partition DLQ/stats/reap/child-progress, and priority fairness
  preventing high-priority starvation
- Default Runtime V2 on AirSpider/Spider/TaskSpider/BatchSpider + strict MigrationError
  for unsupported legacy parameters and __custom_setting__ keys
- Legacy Scheduler moved into feapder.legacy.scheduler with backwards-compatible shim
- Zero global `feapder.setting` reads in Queue V2, Control Plane, TaskRuntime, and
  top-level Runtime (outside RuntimeConfig.from_setting)
"""

import ast
import inspect
import os
from pathlib import Path
import shutil
import socket
import subprocess
import tempfile
import threading
import time

import pytest
import redis

import feapder
import feapder.setting as setting
from feapder import (
    AirSpider,
    BatchCoordinator,
    BatchParser,
    BatchSpider,
    InMemoryBatchCoordinator,
    InMemoryTaskSource,
    Item,
    MigrationError,
    PartitionedQueueBackend,
    Request,
    Response,
    Spider,
    TaskParser,
    TaskSource,
    TaskSpider,
)
from feapder.core.base_parser import BaseParser
from feapder.core.runtime import (
    RetryConfig,
    RuntimeConfig,
    RuntimeContext,
    RuntimeExecutor,
)
from feapder.core.serialization import ParserRegistry, callback as callback_decorator
from feapder.core.task_runtime import RedisTaskSource
from feapder.pipelines import BasePipeline
from feapder.queue.base import QueueFullError, QueueGovernanceConfig


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(scope="module")
def local_redis_p4():
    redis_bin = shutil.which("redis-server")
    if not redis_bin:
        pytest.skip("redis-server not available in PATH")
    port = _find_free_port()
    tmpdir = tempfile.mkdtemp(prefix="feapder_p4_redis_")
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
        proc.terminate()
        pytest.fail("Local redis-server failed to start for Phase 4 tests")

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
        except Exception:
            proc.kill()
        shutil.rmtree(tmpdir, ignore_errors=True)


class _StubDownloader:
    manages_transport_defaults = True

    def open(self, ctx=None):
        pass

    def download(self, request):
        return Response(url=request.url, status_code=200, content=b"ok")

    def close(self, response=None):
        pass


# ===========================================================================
# 1. TaskSpider unified Runtime V2 default kernel & whole-tree ack/nack
# ===========================================================================


def test_p4_task_spider_runs_on_runtime_v2_by_default_with_whole_tree_ack_and_nack():
    orig_threads = setting.SPIDER_THREAD_COUNT
    events = []
    saved = []

    class _MemPipe(BasePipeline):
        def save_items(self, table, items):
            saved.extend((table, dict(r)) for r in items)
            return True

    class _TaskItem(Item):
        __table_name__ = "task_items"

        def __init__(self, tid, stage):
            self.tid = tid
            self.stage = stage

    source = InMemoryTaskSource(
        [
            {"id": "t1", "url": "https://example.com/root/1"},
            {"id": "t2", "url": "https://example.com/fail/2"},
            {"id": "t3", "url": "https://example.com/explicit/3"},
        ],
        max_retries=0,
    )

    child_done_before_ack = {}

    class MyTaskSpider(TaskSpider):
        __custom_setting__ = dict(ITEM_PIPELINES=[], SPIDER_MAX_RETRY_TIMES=0)

        def add_task(self):
            events.append("add_task")

        def start_requests(self, task):
            yield Request(task["url"], task_id=task["id"])

        def parse(self, request, response):
            tid = request.task_id
            if "/root/" in request.url:
                # Task 1 must NOT be acked until child request finishes!
                yield Request(
                    "https://example.com/child/1",
                    callback=self.parse_child,
                    task_id=tid,
                )
            elif "/fail/" in request.url:
                raise RuntimeError("fatal task parse error")
            elif "/explicit/" in request.url:
                yield _TaskItem(tid, "explicit")
                # Explicit legacy update_task_state routes cleanly into V2 TaskSource
                self.update_task_state(tid, state=1)

        def parse_child(self, request, response):
            # Parent is acked, child is still running -> task t1 must still be doing (state=2)!
            child_done_before_ack["state_during_child"] = source.get_state(request.task_id)
            yield _TaskItem(request.task_id, "child_done")

    spider = MyTaskSpider(
        task_source=source,
        queue_backend="memory",
        thread_count=2,
        check_task_interval=0.02,
        pipelines=[_MemPipe()],
        downloader_factory=lambda use_session: _StubDownloader(),
        begin_callback=lambda: events.append("begin"),
        end_callback=lambda: events.append("end"),
    )
    assert spider._use_runtime_v2 is True

    spider.run()

    assert events == ["begin", "add_task", "end"]
    assert child_done_before_ack["state_during_child"] == 2
    assert source.get_state("t1") == 1  # auto-acked after whole tree finished
    assert source.get_state("t2") == -1  # permanently nacked after dead-letter
    assert source.get_state("t3") == 1  # explicit update_task_state routed to V2 source
    assert ("task_items", {"tid": "t1", "stage": "child_done"}) in saved
    assert ("task_items", {"tid": "t3", "stage": "explicit"}) in saved
    assert setting.SPIDER_THREAD_COUNT == orig_threads


def test_p4_task_spider_multi_parser_and_redis_task_source(local_redis_p4):
    port, client = local_redis_p4
    client.flushdb()

    source = RedisTaskSource("p4:task_seeds", redis_client=client)
    source.add_tasks(
        [
            {"id": "r1", "url": "https://example.com/p_a", "parser_name": "ParserA"},
            {"id": "r2", "url": "https://example.com/p_b", "parser_name": "ParserB"},
        ]
    )
    seen = []

    class ParserA(TaskParser):
        def start_requests(self, task):
            yield Request(task["url"], tag="A")

        def parse(self, request, response):
            seen.append((request.tag, request.url))

    class ParserB(TaskParser):
        def start_requests(self, task):
            yield Request(task["url"], tag="B")

        def parse(self, request, response):
            seen.append((request.tag, request.url))

    spider = TaskSpider(
        task_source=source,
        queue_backend="memory",
        thread_count=2,
        check_task_interval=0.02,
        pipelines=[],
        downloader_factory=lambda use_session: _StubDownloader(),
    )
    spider.add_parser(ParserA)
    spider.add_parser(ParserB)
    spider.run()

    assert sorted(seen) == [
        ("A", "https://example.com/p_a"),
        ("B", "https://example.com/p_b"),
    ]
    counts = source.task_counts()
    assert counts["todo"] == 0
    assert counts["doing"] == 0
    assert counts["failed"] == 0


# ===========================================================================
# 2. BatchSpider unified Runtime V2 kernel with BatchCoordinator
# ===========================================================================


def test_p4_batch_spider_runs_on_runtime_v2_with_batch_coordinator_and_multi_batch_reset(monkeypatch):
    monkeypatch.delenv("batch_date", raising=False)
    fake_now = {"t": 1700000000.0}

    source = InMemoryTaskSource(
        [
            {"id": "b1", "url": "https://example.com/item/1"},
            {"id": "b2", "url": "https://example.com/item/2"},
        ]
    )
    coordinator = InMemoryBatchCoordinator(
        "daily_catalog",
        batch_interval_days=1.0,
        clock=lambda: fake_now["t"],
    )

    seen_batches = []

    class CatalogBatchSpider(BatchSpider):
        __custom_setting__ = dict(ITEM_PIPELINES=[])

        def start_requests(self, task):
            yield Request(task["url"], tid=task["id"])

        def parse(self, request, response):
            seen_batches.append((self.batch_date, request.tid))

    spider1 = CatalogBatchSpider(
        task_source=source,
        batch_coordinator=coordinator,
        queue_backend="memory",
        thread_count=2,
        check_task_interval=0.02,
        pipelines=[],
        downloader_factory=lambda use_session: _StubDownloader(),
        clock=lambda: fake_now["t"],
    )
    assert spider1._use_runtime_v2 is True
    spider1.run()

    # Batch 1 completed cleanly without mutating process-global os.environ
    assert "batch_date" not in os.environ
    assert len(coordinator.history) == 1
    assert coordinator.history[0].is_done is True
    assert coordinator.history[0].done_count == 2
    assert coordinator.history[0].total_count == 2
    assert len(seen_batches) == 2
    batch1_date = coordinator.history[0].batch_date
    assert all(bd == batch1_date for bd, _ in seen_batches)

    # Running again BEFORE batch_interval elapses does NOT open Batch 2
    assert coordinator.next_batch_at(now=fake_now["t"]) == pytest.approx(
        1700000000.0 + 86400.0
    )
    spider_early = CatalogBatchSpider(
        task_source=source,
        batch_coordinator=coordinator,
        queue_backend="memory",
        thread_count=1,
        check_task_interval=0.02,
        pipelines=[],
        downloader_factory=lambda use_session: _StubDownloader(),
        clock=lambda: fake_now["t"],
    )
    spider_early.run()
    assert len(coordinator.history) == 1
    assert len(seen_batches) == 2

    # Advance clock by > 1 day -> Batch 2 opens, resets TaskSource, and runs with new batch_date
    fake_now["t"] += 86401.0
    spider2 = CatalogBatchSpider(
        task_source=source,
        batch_coordinator=coordinator,
        queue_backend="memory",
        thread_count=2,
        check_task_interval=0.02,
        pipelines=[],
        downloader_factory=lambda use_session: _StubDownloader(),
        clock=lambda: fake_now["t"],
    )
    spider2.run()

    assert len(coordinator.history) == 2
    assert coordinator.history[1].is_done is True
    assert coordinator.history[1].batch_date != batch1_date
    assert len(seen_batches) == 4
    batch2_rows = [tid for bd, tid in seen_batches if bd == coordinator.history[1].batch_date]
    assert sorted(batch2_rows) == ["b1", "b2"]


# ===========================================================================
# 3. Partitioned Queue V2 + priority fairness anti-starvation (Memory & Redis)
# ===========================================================================


def test_p4_partitioned_queue_sharding_backpressure_dlq_and_priority_fairness(local_redis_p4):
    port, client = local_redis_p4
    client.flushdb()

    # A. Priority fairness anti-starvation on single-partition & multi-partition queues
    fair_q = PartitionedQueueBackend.in_memory(
        num_partitions=1,
        enable_priority_fairness=True,
        high_priority_threshold=100,
        high_priority_burst_limit=2,
    )
    for i in range(10):
        fair_q.enqueue(
            f"hi_{i}",
            f'{{"schema_version":2,"url":"https://example.com/hi/{i}"}}',
            priority=10,
        )
    for i in range(3):
        fair_q.enqueue(
            f"norm_{i}",
            f'{{"schema_version":2,"url":"https://example.com/norm/{i}"}}',
            priority=300,
        )

    claimed_order = []
    for _ in range(7):
        batch = fair_q.claim("w1", lease_seconds=10.0, count=1)
        assert len(batch) == 1
        claimed_order.append(batch[0].request_id)
        fair_q.ack(batch[0].request_id, batch[0].lease_token)

    # Burst limit is 2 -> within first 7 claims, at least 2 normal tasks MUST be served!
    normal_served = [rid for rid in claimed_order if rid.startswith("norm_")]
    high_served = [rid for rid in claimed_order if rid.startswith("hi_")]
    assert len(normal_served) >= 2
    assert len(high_served) >= 4
    assert claimed_order[2].startswith("norm_")

    # B. Real Redis multi-partition sharding, global backpressure, DLQ & child progress
    rq = PartitionedQueueBackend.redis(
        "p4_sharded",
        num_partitions=4,
        redis_client=client,
        governance=QueueGovernanceConfig(max_queue_size=6),
        enable_priority_fairness=True,
        high_priority_burst_limit=2,
    )
    try:
        for i in range(6):
            prio = 10 if i % 2 == 0 else 300
            assert (
                rq.enqueue(
                    f"task_{i}",
                    f'{{"schema_version":2,"url":"https://example.com/{i}"}}',
                    priority=prio,
                    max_retries=0,
                )
                is True
            )

        # Global max_queue_size=6 enforced across all partitions!
        with pytest.raises(QueueFullError):
            rq.enqueue(
                "task_overflow",
                '{"schema_version":2,"url":"https://example.com/overflow"}',
            )

        # Verify Redis keys were distributed across multiple distinct partition hash tags
        all_keys = client.keys("fq:{p4_sharded:p*}:*")
        hash_tags = {k.split("}")[0] for k in all_keys}
        assert len(hash_tags) >= 2

        st = rq.stats()
        assert st.ready == 6
        assert st.active == 6
        assert len(rq.partition_stats()) == 4

        # Claim one, enqueue a child (potentially cross-partition!), dead-letter one, replay it
        leases = rq.claim("worker_1", lease_seconds=10.0, count=2)
        assert len(leases) == 2

        # Dead-letter first lease
        assert rq.nack(leases[0].request_id, leases[0].lease_token, error="err", force_dead=True) == 2
        dls = rq.get_dead_letters(limit=10)
        assert len(dls) == 1
        assert dls[0].request_id == leases[0].request_id

        # Enqueue child for second lease (now active=5 < max_queue_size=6)
        child_status = rq.enqueue_child_with_progress(
            leases[1].request_id,
            "child_cross_part_1",
            '{"schema_version":2,"url":"https://example.com/child"}',
            lease_token=leases[1].lease_token,
            priority=300,
        )
        assert child_status == 1
        assert "child_cross_part_1" in rq.get_task_progress(leases[1].request_id)["children"]
        assert rq.ack(leases[1].request_id, leases[1].lease_token) is True

        # Replay dead-letter back into ready
        assert rq.replay_dead_letter(leases[0].request_id) is True
        assert rq.stats().dead == 0
    finally:
        rq.close()

    # C. End-to-end RuntimeExecutor with queue_partitions=4 & enable_priority_fairness=True
    seen_urls = []

    class _ShardedParser(BaseParser):
        name = "sharded_p"

        def start_requests(self):
            for idx in range(8):
                yield Request(
                    f"https://example.com/s/{idx}",
                    priority=10 if idx < 4 else 300,
                )

        def parse(self, request, response):
            seen_urls.append(request.url)

    ctx = RuntimeContext(
        RuntimeConfig(
            spider_name="sharded_exec",
            thread_count=2,
            queue_partitions=4,
            enable_priority_fairness=True,
            high_priority_burst_limit=2,
        ),
        parser_registry=ParserRegistry([_ShardedParser()]),
        pipelines=[],
        downloader_factory=lambda use_session: _StubDownloader(),
    )
    assert isinstance(ctx.queue, PartitionedQueueBackend)
    ex = RuntimeExecutor(ctx)
    ex.run_blocking(seed=True)
    assert ex.status == "succeeded"
    assert len(seen_urls) == 8


# ===========================================================================
# 4. Default Runtime V2 & strict MigrationError for unsupported legacy args
# ===========================================================================


def test_p4_default_runtime_v2_and_strict_migration_errors():
    orig_retries = setting.SPIDER_MAX_RETRY_TIMES
    seen = []

    class DefaultV2Air(AirSpider):
        __custom_setting__ = dict(ITEM_PIPELINES=[], SPIDER_MAX_RETRY_TIMES=77)

        def start_requests(self):
            yield Request("https://example.com/default_v2")

        def parse(self, request, response):
            seen.append(request.url)

    air = DefaultV2Air(
        thread_count=1,
        downloader_factory=lambda use_session: _StubDownloader(),
    )
    assert air._use_runtime_v2 is True
    air.run()
    assert seen == ["https://example.com/default_v2"]
    # Zero mutation to global feapder.setting!
    assert setting.SPIDER_MAX_RETRY_TIMES == orig_retries

    # Default Spider uses Runtime V2
    sp_default = Spider(queue_backend="memory")
    assert sp_default._use_runtime_v2 is True

    # Unsupported legacy args MUST raise MigrationError (never silently ignored!)
    with pytest.raises(MigrationError, match="delete_keys"):
        Spider(queue_backend="memory", delete_keys=("old*",))

    with pytest.raises(MigrationError, match="wait_lock"):
        Spider(queue_backend="memory", wait_lock=False)

    with pytest.raises(MigrationError, match="batch_interval"):
        Spider(queue_backend="memory", batch_interval=1)

    with pytest.raises(MigrationError, match="unsupported legacy parameter"):
        Spider(queue_backend="memory", obsolete_param=True)

    with pytest.raises(MigrationError, match="unsupported legacy parameter"):
        AirSpider(obsolete_air_flag=123)

    src = InMemoryTaskSource()
    with pytest.raises(MigrationError, match="related_redis_key"):
        TaskSpider(task_source=src, queue_backend="memory", related_redis_key="other")

    with pytest.raises(MigrationError, match="related_batch_record"):
        TaskSpider(task_source=src, queue_backend="memory", related_batch_record="other_br")

    with pytest.raises(MigrationError, match="delete_keys"):
        BatchSpider(
            task_source=src,
            batch_coordinator=InMemoryBatchCoordinator("b"),
            queue_backend="memory",
            delete_keys=True,
        )

    # Unsupported legacy __custom_setting__ keys raise MigrationError
    class _BadLegacySettingSpider(AirSpider):
        __custom_setting__ = dict(COLLECTOR_TASK_COUNT=10)

    with pytest.raises(MigrationError, match="COLLECTOR_TASK_COUNT"):
        _BadLegacySettingSpider()

    class _PickleSettingSpider(Spider):
        __custom_setting__ = dict(USE_PICKLE=True)

    with pytest.raises(MigrationError, match="USE_PICKLE"):
        _PickleSettingSpider(queue_backend="memory")


# ===========================================================================
# 5. Legacy Scheduler in feapder.legacy & zero global setting below Runtime
# ===========================================================================


def test_p4_legacy_scheduler_location_and_zero_global_setting_below_runtime():
    from feapder.core.scheduler import Scheduler as CompatScheduler
    from feapder.legacy import Scheduler as LegacyScheduler

    assert CompatScheduler is LegacyScheduler
    src_path = Path(inspect.getsourcefile(LegacyScheduler)).resolve()
    assert src_path.parts[-3:] == ("feapder", "legacy", "scheduler.py")

    repo_root = Path(__file__).resolve().parent.parent

    # 1. Queue V2, Control Plane, and TaskRuntime must NEVER import feapder.setting
    strict_setting_free_files = (
        list((repo_root / "feapder" / "queue").glob("*.py"))
        + list((repo_root / "feapder" / "control").glob("*.py"))
        + [repo_root / "feapder" / "core" / "task_runtime.py"]
    )
    for py_file in strict_setting_free_files:
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert not alias.name.startswith("feapder.setting"), (
                        f"Forbidden global setting import in {py_file}: {alias.name}"
                    )
            elif isinstance(node, ast.ImportFrom):
                mod = node.module or ""
                assert not mod.startswith("feapder.setting"), (
                    f"Forbidden global setting import in {py_file}: from {mod}"
                )
                if mod == "feapder":
                    for alias in node.names:
                        assert alias.name != "setting", (
                            f"Forbidden global setting import in {py_file}: from feapder import setting"
                        )

    # 2. feapder/core/runtime.py may ONLY import feapder.setting inside RuntimeConfig.from_setting()
    runtime_file = repo_root / "feapder" / "core" / "runtime.py"
    rt_tree = ast.parse(runtime_file.read_text(encoding="utf-8"), filename=str(runtime_file))

    def _collect_setting_imports(node, current_fn=None):
        found = []
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            current_fn = node.name
        if isinstance(node, ast.Import):
            for alias in node.names:
                if alias.name.startswith("feapder.setting"):
                    found.append((current_fn, node.lineno))
        elif isinstance(node, ast.ImportFrom):
            mod = node.module or ""
            if mod.startswith("feapder.setting") or (
                mod == "feapder" and any(a.name == "setting" for a in node.names)
            ):
                found.append((current_fn, node.lineno))
        for child in ast.iter_child_nodes(node):
            found.extend(_collect_setting_imports(child, current_fn))
        return found

    rt_imports = _collect_setting_imports(rt_tree)
    assert all(fn == "from_setting" for fn, _ in rt_imports), (
        f"feapder/core/runtime.py imported feapder.setting outside RuntimeConfig.from_setting: {rt_imports}"
    )
