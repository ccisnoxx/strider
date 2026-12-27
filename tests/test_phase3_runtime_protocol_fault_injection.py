# -*- coding: utf-8 -*-
"""
Phase 3 Fault-Injection & Runtime Protocol Tightening Test Suite (FI-13 .. FI-20).

Covers every Phase 3 decision (D12-D19):
- FI-13 (D12): TaskResult conflict checks enqueued_children & staged_events, L2 children_replayable
               snapshot persistence, and atomic Redis/InMemory reset_task_progress child guard.
- FI-14 (D13): strict_callbacks=True default across all entrypoints, top-level @strider.callback /
               @strider.download_midware, class/param allowlists, and deprecated opt-out.
- FI-15 (D14): Formal create_seed_parser/close_seed_parser lifecycle for factory, RunParser,
               and shared parsers in TaskBatchRunner (run_state, batch_date, zero leaks, shared lock).
- FI-16 (D15): Structured RequestExecutionError attributing recursive request_sync failures to the
               exact failing child Request/Parser/Response/stage and releasing browser handles.
- FI-17 (D16): Durable Event Outbox (InMemory + real Redis Lua), PostCommit/Compensation/TaskState/
               Notification events, deterministic compensation Request IDs, and callable gate.
- FI-18 (D17): QueueBackend explicit QueueCapabilities fail-fast negotiation and honest
               PartitionedQueueBackend multi-shard atomic_child_enqueue reporting.
- FI-19 (D18): Distributed mode rejects default/local in-memory item dedup and validates real
               RedisItemDedup cross-context sharing + lifecycle close.
- FI-20 (D19): Shared redis_key / REDIS_KEY no longer silently relaxes strict_run_id=False.
"""

import shutil
import socket
import subprocess
import tempfile
import threading
import time
import warnings

import pytest
import redis

import strider
from strider import (
    AirSpider,
    BaseParser,
    BatchSpider,
    CompensationEvent,
    InMemoryBatchCoordinator,
    InMemoryEventOutboxStore,
    InMemoryTaskSource,
    Item,
    MigrationError,
    NotificationEvent,
    PartitionedQueueBackend,
    PostCommitEvent,
    QueueCapabilities,
    QueueCapabilityError,
    QueueResetConflictError,
    RedisEventOutboxStore,
    RedisItemDedup,
    Request,
    RequestExecutionError,
    Response,
    RunParser,
    Spider,
    TaskSpider,
    TaskStateEvent,
    WorkerParser,
)
from strider.core.events import EventStatus
from strider.core.legacy_adapter import LegacySpiderAdapter
from strider.core.runtime import (
    PipelineConfig,
    RedisConfig,
    RetryConfig,
    RuntimeConfig,
    RuntimeContext,
    RuntimeExecutor,
    _InMemoryItemDedup,
)
from strider.core.serialization import DeserializationError, ParserRegistry
from strider.core.task_runtime import TaskBatchRunner
from strider.dedup import Dedup
from strider.network.downloader.base import Downloader
from strider.pipelines import BasePipeline
from strider.queue.base import (
    InMemoryLeaseQueue,
    QueueBackend,
    QueueState,
    QueueStats,
)
from strider.queue.redis_lease import RedisLeaseQueue


class _StubDownloader(Downloader):
    def __init__(self, handler=None):
        self._handler = handler

    def download(self, request):
        if self._handler is not None:
            return self._handler(request)
        return Response.from_dict(
            {
                "url": request.url,
                "status_code": 200,
                "headers": {},
                "cookies": {},
                "content": b"ok",
            }
        )

    def close(self):
        pass


class _SimpleItem(Item):
    __table_name__ = "p3_items"

    def __init__(self, key: str, val: str = "v"):
        self.key = key
        self.val = val


class _RecordingPipe(BasePipeline):
    pipeline_id = "p3_rec"

    def __init__(self, pid: str = "p3_rec", fail_first: int = 0):
        self.pipeline_id = pid
        self.fail_first = fail_first
        self.calls = 0
        self.rows = []
        self.closed = False

    def save_items(self, table, items):
        self.calls += 1
        if self.calls <= self.fail_first:
            raise RuntimeError(f"injected sink failure #{self.calls}")
        for row in items:
            self.rows.append((table, dict(row)))
        return True

    def close(self):
        self.closed = True


@pytest.fixture(scope="module")
def local_redis_p3():
    redis_bin = shutil.which("redis-server")
    if not redis_bin:
        pytest.skip("redis-server not installed")
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()

    tmpdir = tempfile.mkdtemp(prefix="strider_p3_redis_")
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
    client = redis.Redis(host="127.0.0.1", port=port, decode_responses=True)
    deadline = time.time() + 5.0
    while time.time() < deadline:
        try:
            if client.ping():
                break
        except Exception:
            time.sleep(0.05)
    else:
        proc.terminate()
        pytest.fail("Failed starting local redis-server for Phase 3 tests")

    try:
        yield port, client
    finally:
        try:
            client.close()
        except Exception:
            pass
        proc.terminate()
        try:
            proc.wait(timeout=3)
        except Exception:
            proc.kill()
        shutil.rmtree(tmpdir, ignore_errors=True)


# ===========================================================================
# FI-13 (D12): TaskResult Conflict Checks Children & Events + L2 Children Snapshot
# ===========================================================================


def test_fi13_task_result_conflict_checks_children_and_events_plus_l2_children_persistence(
    local_redis_p3,
):
    port, client = local_redis_p3
    client.flushdb()

    # A. Non-replayable TaskResult (legacy custom pipeline item):
    #    Attempt 1 enqueues children A/B, then sink fails -> L2 snapshot persisted children A/B.
    #    Attempt 2 mutates parse output to children C/D -> MUST NOT enqueue C/D; goes to conflict DLQ!
    child_visited = []
    parse_attempt = {"n": 0}
    custom_pipe = _RecordingPipe("custom_fail1", fail_first=1)

    class _CustomItem(Item):
        __table_name__ = "custom_tbl"

        def __init__(self, v):
            self.v = v
            self.pipelines = [custom_pipe]

    class DivergingChildrenParser(BaseParser):
        def start_requests(self):
            yield Request("https://example.com/parent", request_id="req_fi13_parent")

        def parse(self, request, response):
            if request.url.endswith("/parent"):
                parse_attempt["n"] += 1
                if parse_attempt["n"] == 1:
                    yield Request("https://example.com/child/A", callback="parse_child")
                    yield Request("https://example.com/child/B", callback="parse_child")
                    yield _CustomItem("v1")
                else:
                    yield Request("https://example.com/child/C", callback="parse_child")
                    yield Request("https://example.com/child/D", callback="parse_child")
                    yield _CustomItem("v2")

        @strider.callback
        def parse_child(self, request, response):
            child_visited.append(request.url)
            return []

    q1 = InMemoryLeaseQueue()
    ctx1 = RuntimeContext(
        RuntimeConfig(
            spider_name="fi13_l2",
            thread_count=1,
            retry=RetryConfig(max_retries=3, retry_delay_seconds=0.0, lease_seconds=10.0),
            pipeline=PipelineConfig(allow_legacy_item_pipelines=True),
            result_conflict_policy="reset_progress",  # Even under reset_progress, children NEVER reset!
        ),
        queue=q1,
        parser_registry=ParserRegistry([DivergingChildrenParser()]),
        pipelines=[],
        downloader_factory=lambda use_session: _StubDownloader(),
    )
    RuntimeExecutor(ctx1).run_blocking(seed=True)

    # Only A and B ran; C and D were NEVER enqueued; parent dead-lettered on conflict!
    assert sorted(child_visited) == [
        "https://example.com/child/A",
        "https://example.com/child/B",
    ]
    dls = q1.get_dead_letters()
    assert len(dls) == 1
    assert dls[0].request_id == "req_fi13_parent"
    assert "children" in (dls[0].last_error or "").lower() or "conflict" in (dls[0].last_error or "").lower()

    # B. Atomic reset_task_progress guard in BOTH InMemoryLeaseQueue and real RedisLeaseQueue (Lua)
    mem_q = InMemoryLeaseQueue()
    mem_q.enqueue("p_guard", '{"url":"https://example.com/pg"}')
    lease_m = mem_q.claim("w1", lease_seconds=10.0, count=1)[0]
    assert mem_q.record_pipeline_committed("p_guard", "sink_1", lease_token=lease_m.lease_token)
    assert mem_q.enqueue_child_with_progress(
        "p_guard", "c_guard", '{"url":"https://example.com/cg"}', lease_token=lease_m.lease_token
    ) == 1
    with pytest.raises(QueueResetConflictError):
        mem_q.reset_task_progress("p_guard", lease_token=lease_m.lease_token)
    # Sink progress MUST remain intact after rejected reset
    assert mem_q.get_task_progress("p_guard")["pipelines"] == ["sink_1"]
    assert mem_q.get_task_progress("p_guard")["children"] == ["c_guard"]

    rq = RedisLeaseQueue("fi13_redis_guard", host="127.0.0.1", port=port)
    try:
        rq.enqueue("rp_guard", '{"url":"https://example.com/rpg"}')
        lease_r = rq.claim("w1", lease_seconds=10.0, count=1)[0]
        assert rq.record_pipeline_committed("rp_guard", "rsink_1", lease_token=lease_r.lease_token)
        assert rq.save_task_result("rp_guard", '{"result_id":"r1","request_id":"rp_guard","payload_digest":"d1"}', lease_token=lease_r.lease_token)[0] == "saved"
        assert rq.enqueue_child_with_progress(
            "rp_guard", "rc_guard", '{"url":"https://example.com/rcg"}', lease_token=lease_r.lease_token
        ) == 1
        with pytest.raises(QueueResetConflictError):
            rq.reset_task_progress("rp_guard", lease_token=lease_r.lease_token)
        # Redis Lua MUST have refused to delete progress_sinks and progress_result
        assert rq.get_task_progress("rp_guard")["pipelines"] == ["rsink_1"]
        assert rq.get_task_result("rp_guard") is not None

        # Without children, reset_task_progress succeeds cleanly
        rq.enqueue("rp_clean", '{"url":"https://example.com/clean"}')
        claimed_all = rq.claim("w1", lease_seconds=10.0, count=5)
        lease_c = [l for l in claimed_all if l.request_id == "rp_clean"][0]
        assert rq.record_pipeline_committed("rp_clean", "rsink_c", lease_token=lease_c.lease_token)
        assert rq.reset_task_progress("rp_clean", lease_token=lease_c.lease_token) is True
        assert rq.get_task_progress("rp_clean")["pipelines"] == []
    finally:
        rq.close()

    # C. Staged Outbox event is also an irrevocable side effect preventing reset_progress
    outbox = InMemoryEventOutboxStore()
    ev = PostCommitEvent("noop", {"x": 1}).bind_context(
        run_id="r_ev", request_id="req_ev_conflict", parser_name="P", scope="post_commit", logical_index=0
    )
    outbox.stage_events([ev])
    ev_attempts = {"n": 0}

    class EvConflictParser(BaseParser):
        def start_requests(self):
            yield Request("https://example.com/evp", request_id="req_ev_conflict")

        def parse(self, request, response):
            ev_attempts["n"] += 1
            yield _SimpleItem("k", f"v{ev_attempts['n']}")

    # 保留同运行的冲突保护，同时验证异运行的同名请求不借用其发布证据。
    for run_id, expected in [("other", QueueState.SUCCEEDED), ("r_ev", QueueState.DEAD)]:
        q_ev = InMemoryLeaseQueue()
        ev_attempts["n"] = 0
        pipe_ev = _RecordingPipe("ev_pipe", fail_first=1)
        ctx_ev = RuntimeContext(
            RuntimeConfig(
                spider_name="fi13_ev",
                thread_count=1,
                retry=RetryConfig(max_retries=2, retry_delay_seconds=0.0),
                persist_task_result=False,  # force re-parse to test digest change against staged_events
                result_conflict_policy="reset_progress",
            ),
            run_id=run_id, queue=q_ev,
            parser_registry=ParserRegistry([EvConflictParser()]),
            pipelines=[pipe_ev],
            downloader_factory=lambda use_session: _StubDownloader(),
            event_outbox=outbox,
            event_handlers={"noop": lambda e: None},
        )
        RuntimeExecutor(ctx_ev).run_blocking(seed=True)
        assert q_ev.get_request_state("req_ev_conflict") == expected
        if run_id == "other":
            assert outbox.get_event(ev.event_id).attempts == 0


# ===========================================================================
# FI-14 (D13): strict_callbacks=True Default Across All Entrypoints
# ===========================================================================


def test_fi14_strict_callbacks_default_enabled_across_all_entrypoints():
    class UndecoratedAir(AirSpider):
        __custom_setting__ = dict(ITEM_PIPELINES=[])

        def start_requests(self):
            yield Request("https://example.com/a", callback="hidden_cb")

        def hidden_cb(self, request, response):
            return []

    # 1. Default strict_callbacks=True rejects undecorated callback with migration hint
    air_strict = UndecoratedAir(
        pipelines=[],
        downloader_factory=lambda use_session: _StubDownloader(),
    )
    assert air_strict._runtime_adapter.registry.strict is True
    with pytest.raises(DeserializationError, match="@strider.callback"):
        air_strict._runtime_adapter.registry.validate_callback("UndecoratedAir", "hidden_cb")

    # 2. Spider, TaskSpider, BatchSpider, LegacySpiderAdapter all default strict_callbacks=True
    sp_default = Spider(queue_backend="memory")
    assert sp_default._v2_strict_callbacks is True
    ts_default = TaskSpider(task_source=InMemoryTaskSource(), queue_backend="memory")
    assert ts_default._v2_strict_callbacks is True
    bs_default = BatchSpider(
        task_source=InMemoryTaskSource(),
        batch_coordinator=InMemoryBatchCoordinator("b"),
        queue_backend="memory",
    )
    assert bs_default._v2_strict_callbacks is True
    adapter_default = LegacySpiderAdapter(UndecoratedAir, pipelines=[])
    assert adapter_default.registry.strict is True
    adapter_default.context.close()

    # 3. Decorated (@strider.callback / @strider.download_midware), class __allowed_callbacks__,
    #    and explicit allowed_callbacks param all work under strict=True
    visited = []

    class AllowedAir(AirSpider):
        __custom_setting__ = dict(ITEM_PIPELINES=[])
        __allowed_callbacks__ = ("class_allowed_cb",)

        def start_requests(self):
            yield Request(
                "https://example.com/dec",
                callback="decorated_cb",
                download_midware="decorated_mw",
            )
            yield Request("https://example.com/cls", callback="class_allowed_cb")
            yield Request("https://example.com/param", callback="param_allowed_cb")

        @strider.download_midware
        def decorated_mw(self, request):
            visited.append("mw")
            return request

        @strider.callback
        def decorated_cb(self, request, response):
            visited.append("dec")
            return []

        def class_allowed_cb(self, request, response):
            visited.append("cls")
            return []

        def param_allowed_cb(self, request, response):
            visited.append("param")
            return []

    air_ok = AllowedAir(
        pipelines=[],
        allowed_callbacks=["param_allowed_cb"],
        downloader_factory=lambda use_session: _StubDownloader(),
    )
    air_ok.run()
    assert sorted(visited) == ["cls", "dec", "mw", "param"]

    # 4. Explicit strict_callbacks=False emits DeprecationWarning and permits legacy discovery
    legacy_ran = []

    class LegacyAir(AirSpider):
        __custom_setting__ = dict(ITEM_PIPELINES=[])

        def start_requests(self):
            yield Request("https://example.com/leg", callback="unmarked_cb")

        def unmarked_cb(self, request, response):
            legacy_ran.append(request.url)
            return []

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        air_leg = LegacyAir(
            strict_callbacks=False,
            pipelines=[],
            downloader_factory=lambda use_session: _StubDownloader(),
        )
        air_leg.run()
    assert legacy_ran == ["https://example.com/leg"]
    assert any(issubclass(w.category, DeprecationWarning) for w in caught)


# ===========================================================================
# FI-15 (D14): Seed Parser Lifecycle & Shared Lock in TaskBatchRunner
# ===========================================================================


def test_fi15_seed_parser_lifecycle_run_state_batch_date_and_shared_lock():
    # A. Factory parser across 2 batches & 20 tasks:
    #    - start_callback run_state & _v2_batch_date propagate to BOTH seed & worker parsers
    #    - ONLY 1 seed parser instance created (no per-task leak!), opened once, closed on exit
    #    - add_task() invoked for factory parser
    factory_metrics = {
        "created": 0,
        "opened": 0,
        "closed": 0,
        "add_task_calls": 0,
        "seed_run_states": [],
        "seed_batch_dates": [],
        "worker_run_states": [],
        "worker_batch_dates": [],
    }

    class _FactoryTaskParser(BaseParser):
        name = "fac_task_p"

        def __init__(self):
            factory_metrics["created"] += 1
            self.token = None

        def start_callback(self):
            self.token = "secret_run_state_token"

        def open(self):
            factory_metrics["opened"] += 1

        def close(self):
            factory_metrics["closed"] += 1

        def add_task(self):
            factory_metrics["add_task_calls"] += 1

        def start_requests(self, task):
            factory_metrics["seed_run_states"].append(self.token)
            factory_metrics["seed_batch_dates"].append(getattr(self, "_v2_batch_date", None))
            yield Request(task["url"], task_id=task["id"])

        def parse(self, request, response):
            factory_metrics["worker_run_states"].append(self.token)
            factory_metrics["worker_batch_dates"].append(getattr(self, "_v2_batch_date", None))
            return []

    reg_fac = ParserRegistry(strict=True)
    reg_fac.register_factory(_FactoryTaskParser, name="fac_task_p")
    # Subtract registration probe instance
    probe_created = factory_metrics["created"]
    probe_closed = factory_metrics["closed"]
    assert probe_created == 1 and probe_closed == 1

    clock = [1700000000.0]
    src_fac = InMemoryTaskSource(
        [{"id": f"ft_{i}", "url": f"https://example.com/ft/{i}"} for i in range(10)]
    )
    coord_fac = InMemoryBatchCoordinator(
        "fac_batch", batch_interval_seconds=0.0, clock=lambda: clock[0]
    )
    runner_fac = TaskBatchRunner(
        RuntimeConfig(spider_name="fi15_fac", thread_count=2),
        parser_registry=reg_fac,
        task_source=src_fac,
        batch_coordinator=coord_fac,
        max_batches=2,
        auto_start_next_batch=True,
        check_task_interval=0.01,
        pipelines=[],
        downloader_factory=lambda use_session: _StubDownloader(),
        clock=lambda: clock[0],
    )
    runner_fac.run_blocking()

    assert runner_fac.batches_run == 2
    assert factory_metrics["add_task_calls"] == 1
    # 20 task dispatches across 2 batches -> all saw run_state & non-empty batch_date
    assert len(factory_metrics["seed_run_states"]) == 20
    assert all(s == "secret_run_state_token" for s in factory_metrics["seed_run_states"])
    assert all(bool(bd) for bd in factory_metrics["seed_batch_dates"])
    assert len(factory_metrics["worker_run_states"]) == 20
    assert all(s == "secret_run_state_token" for s in factory_metrics["worker_run_states"])
    assert all(bool(bd) for bd in factory_metrics["worker_batch_dates"])
    # Instances created after probe: 1 primary + 1 seed + <=2 worker instances (NEVER 20!)
    net_created = factory_metrics["created"] - probe_created
    net_closed = factory_metrics["closed"] - probe_closed
    assert net_created <= 4
    assert net_closed == net_created  # 100% closed, zero leaks!

    # B. RunParser with custom create_seed_parser & add_task(run_state)
    rp_events = []

    class _TaskWorkerParser(WorkerParser):
        def open(self):
            rp_events.append(f"open:{self.worker_id}")

        def close(self):
            rp_events.append(f"close:{self.worker_id}")

        def start_requests(self, task):
            rp_events.append(f"seed:{self.run_state['env']}:{task['id']}")
            yield Request(task["url"], task_id=task["id"])

        def parse(self, request, response):
            rp_events.append(f"parse:{self.run_state['env']}:{request.task_id}")
            return []

    class _TaskRunParser(RunParser):
        name = "rp_task"
        worker_parser_cls = _TaskWorkerParser

        def start(self):
            rp_events.append("rp_start")
            return {"env": "prod_rp"}

        def add_task(self, run_state=None):
            rp_events.append(f"rp_add_task:{run_state['env']}")

        def create_seed_parser(self, run_state=None):
            rp_events.append(f"rp_create_seed:{run_state['env']}")
            return _TaskWorkerParser(worker_id="custom_seed", run_state=run_state)

        def finish(self, run_state=None):
            rp_events.append(f"rp_finish:{run_state['env']}")

    src_rp = InMemoryTaskSource([{"id": "rp1", "url": "https://example.com/rp1"}])
    runner_rp = TaskBatchRunner(
        RuntimeConfig(spider_name="fi15_rp", thread_count=1),
        parser_registry=ParserRegistry([_TaskRunParser()]),
        task_source=src_rp,
        check_task_interval=0.01,
        pipelines=[],
        downloader_factory=lambda use_session: _StubDownloader(),
    )
    runner_rp.run_blocking()
    assert "rp_start" in rp_events
    assert "rp_add_task:prod_rp" in rp_events
    assert "rp_create_seed:prod_rp" in rp_events
    assert "open:custom_seed" in rp_events
    assert "seed:prod_rp:rp1" in rp_events
    assert "parse:prod_rp:rp1" in rp_events
    assert "close:custom_seed" in rp_events
    assert "rp_finish:prod_rp" in rp_events
    assert src_rp.get_state("rp1") == 1

    # C. Shared non-thread-safe parser: start_requests(task) MUST hold shared_lock
    #    so it NEVER races concurrently with ParserWorker.parse()!
    overlap_detected = {"count": 0}
    active_inside = {"n": 0}
    probe_lock = threading.Lock()

    class _SharedLockTaskParser(BaseParser):
        name = "shared_lock_p"
        thread_safe = False

        def start_requests(self, task):
            with probe_lock:
                active_inside["n"] += 1
                if active_inside["n"] > 1:
                    overlap_detected["count"] += 1
            time.sleep(0.005)
            with probe_lock:
                active_inside["n"] -= 1
            yield Request(task["url"], task_id=task["id"])

        def parse(self, request, response):
            with probe_lock:
                active_inside["n"] += 1
                if active_inside["n"] > 1:
                    overlap_detected["count"] += 1
            time.sleep(0.005)
            with probe_lock:
                active_inside["n"] -= 1
            return []

    src_sh = InMemoryTaskSource(
        [{"id": f"sh_{i}", "url": f"https://example.com/sh/{i}"} for i in range(12)]
    )
    runner_sh = TaskBatchRunner(
        RuntimeConfig(spider_name="fi15_shared", thread_count=3),
        parser_registry=ParserRegistry([_SharedLockTaskParser()]),
        task_source=src_sh,
        min_task_count=100,
        task_limit=2,
        check_task_interval=0.01,
        pipelines=[],
        downloader_factory=lambda use_session: _StubDownloader(),
    )
    runner_sh.run_blocking()
    assert overlap_detected["count"] == 0
    assert src_sh.task_counts()["done"] == 12


# ===========================================================================
# FI-16 (D15): Structured RequestExecutionError for Cross-Parser request_sync
# ===========================================================================


def test_fi16_sync_subrequest_structured_exception_attributes_exact_parser():
    hook_calls = []
    put_back_browsers = []

    class _FakeRenderDL(Downloader):
        def download(self, request):
            resp = Response.from_dict(
                {
                    "url": request.url,
                    "status_code": 200,
                    "headers": {},
                    "cookies": {},
                    "content": b"child_render_html",
                }
            )
            resp.browser = f"browser_for:{request.url}"
            return resp

        def put_back(self, browser):
            put_back_browsers.append(browser)

        def close(self):
            pass

    class _ParentParserA(BaseParser):
        name = "ParserA"

        def start_requests(self):
            yield Request("https://example.com/parent_a", parser_name="ParserA", request_id="req_fi16")

        def parse(self, request, response):
            yield Request(
                "https://example.com/child_b",
                parser_name="ParserB",
                callback="parse_b",
                request_sync=True,
                render=True,
            )

        def exception_request(self, request, response, e):
            hook_calls.append(("ParserA.exception", request.url, type(e).__name__))

        def failed_request(self, request, response, e):
            hook_calls.append(("ParserA.failed", request.url, type(e).__name__))

    class _ChildParserB(BaseParser):
        name = "ParserB"

        @strider.callback
        def parse_b(self, request, response):
            raise ValueError("child_b_boom")

        def exception_request(self, request, response, e):
            hook_calls.append(
                (
                    "ParserB.exception",
                    request.url,
                    response.text if response is not None else None,
                    type(e).__name__,
                    str(e),
                )
            )
            request.is_abandoned = True
            yield request

        def failed_request(self, request, response, e):
            hook_calls.append(
                (
                    "ParserB.failed",
                    request.url,
                    response.text if response is not None else None,
                    type(e).__name__,
                )
            )

    q = InMemoryLeaseQueue()
    hook_events = []
    ctx = RuntimeContext(
        RuntimeConfig(
            spider_name="fi16_sync_err",
            thread_count=1,
            retry=RetryConfig(max_retries=2, retry_delay_seconds=0.0),
        ),
        queue=q,
        parser_registry=ParserRegistry([_ParentParserA(), _ChildParserB()]),
        pipelines=[],
        downloader_factory=lambda use_session: _StubDownloader(),
        render_downloader_factory=lambda: _FakeRenderDL(),
        hook_event_sink=hook_events.append,
    )
    RuntimeExecutor(ctx).run_blocking(seed=True)

    # ParserA MUST NOT be blamed; ParserB received exact failing child Request, Response, and ValueError!
    assert not any(c[0].startswith("ParserA") for c in hook_calls)
    assert (
        "ParserB.exception",
        "https://example.com/child_b",
        "child_render_html",
        "ValueError",
        "child_b_boom",
    ) in hook_calls
    assert (
        "ParserB.failed",
        "https://example.com/child_b",
        "child_render_html",
        "ValueError",
    ) in hook_calls
    # Child browser handle released cleanly
    assert put_back_browsers == ["browser_for:https://example.com/child_b"]
    # HookEvent records real failing parser + parent metadata
    exc_ev = [e for e in hook_events if e.hook_type == "exception_request"][0]
    assert exc_ev.parser_name == "ParserB"
    assert exc_ev.details["parent_parser_name"] == "ParserA"
    assert exc_ev.details["stage"] == "callback"
    assert exc_ev.details["sync_depth"] == 1
    assert issubclass(RequestExecutionError, Exception)


# ===========================================================================
# FI-17 (D16): Durable Event Outbox (InMemory & Redis Lua), Compensation IDs & Callable Gate
# ===========================================================================


def test_fi17_durable_event_outbox_redis_and_memory_plus_compensation_and_callable_gate(
    local_redis_p3,
):
    port, client = local_redis_p3
    client.flushdb()

    # A. Bare callable rejected by default across parse(), start_requests(), exception_request()
    class BareCallableParser(BaseParser):
        def start_requests(self):
            yield Request("https://example.com/cb_test", request_id="req_bare_cb")

        def parse(self, request, response):
            yield lambda: None

    q_bare = InMemoryLeaseQueue()
    ctx_bare = RuntimeContext(
        RuntimeConfig(
            spider_name="fi17_bare",
            retry=RetryConfig(max_retries=2, retry_delay_seconds=0.0),
        ),
        queue=q_bare,
        parser_registry=ParserRegistry([BareCallableParser()]),
        pipelines=[],
        downloader_factory=lambda use_session: _StubDownloader(),
    )
    RuntimeExecutor(ctx_bare).run_blocking(seed=True)
    # Rejected immediately as non-retryable MigrationError -> dead-lettered on attempt 1
    dls = q_bare.get_dead_letters()
    assert len(dls) == 1
    assert dls[0].attempts == 1
    assert "RuntimeEvent" in (dls[0].last_error or "")

    # B. Durable PostCommitEvent + retry + DLQ + replay on real RedisEventOutboxStore
    r_outbox = RedisEventOutboxStore("fi17_redis_outbox", host="127.0.0.1", port=port)
    try:
        ev1 = PostCommitEvent("send_webhook", {"order": 42}, max_attempts=3).bind_context(
            run_id="r1", request_id="req1", parser_name="P", scope="post_commit", logical_index=0
        )
        # Idempotent stage_events deduplicates retries on the same idempotency_key
        n1, ids1 = r_outbox.stage_events([ev1])
        n2, ids2 = r_outbox.stage_events([ev1])
        assert n1 == 1 and n2 == 0 and ids1 == ids2
        assert r_outbox.has_staged_for_request("req1") is True

        # Claim -> fail once -> requeued -> fail twice more -> DEAD -> replay -> SUCCEEDED
        c1 = r_outbox.claim_events(worker_id="ew1", limit=5, lease_seconds=5.0)
        assert len(c1) == 1 and c1[0].attempts == 1
        assert r_outbox.nack_event(c1[0].event.event_id, "wrong_tok") == 0
        assert r_outbox.nack_event(c1[0].event.event_id, c1[0].lease_token, delay_seconds=0.0, error="net blip") == 1

        c2 = r_outbox.claim_events(worker_id="ew1", limit=5, lease_seconds=0.15)
        assert len(c2) == 1 and c2[0].attempts == 2
        # Lease expiry reap -> requeues since attempts (2) < max_attempts (3)
        time.sleep(0.2)
        requeued, dead = r_outbox.reap_expired(retry_delay_seconds=0.0, limit=10)
        assert requeued == 1 and dead == 0

        c3 = r_outbox.claim_events(worker_id="ew1", limit=5, lease_seconds=5.0)
        assert len(c3) == 1 and c3[0].attempts == 3
        assert r_outbox.nack_event(c3[0].event.event_id, c3[0].lease_token, delay_seconds=0.0, error="down") == 2
        assert r_outbox.stats()["dead"] == 1
        assert len(r_outbox.get_dead_events()) == 1

        # Replay dead event -> succeeds
        assert r_outbox.replay_dead_event(ev1.event_id, reset_attempts=True) is True
        c4 = r_outbox.claim_events(worker_id="ew1", limit=5, lease_seconds=5.0)
        assert len(c4) == 1 and c4[0].attempts == 1
        assert r_outbox.ack_event(c4[0].event.event_id, c4[0].lease_token) is True
        assert r_outbox.stats()["succeeded"] == 1
        assert r_outbox.get_event(ev1.event_id).status == EventStatus.SUCCEEDED
    finally:
        r_outbox.close()

    # C. End-to-end RuntimeExecutor PostCommitEvent & NotificationEvent with handler retry + drain
    delivered = []
    flaky_calls = {"n": 0}

    def _flaky_handler(event):
        flaky_calls["n"] += 1
        if flaky_calls["n"] == 1:
            raise RuntimeError("transient webhook failure")
        delivered.append((event.event_type, event.handler_name, event.payload))

    class EventEmittingParser(BaseParser):
        def start_requests(self):
            yield Request("https://example.com/ev_ok", request_id="req_ev_ok")

        def parse(self, request, response):
            yield PostCommitEvent("flaky_hook", {"id": 99}, max_attempts=3)
            yield NotificationEvent("ops", {"msg": "done"})

    outbox_e2e = InMemoryEventOutboxStore()
    ctx_e2e = RuntimeContext(
        RuntimeConfig(
            spider_name="fi17_e2e",
            event_outbox_poll_interval=0.01,
            event_outbox_retry_backoff_seconds=0.01,
            event_outbox_drain_timeout_seconds=3.0,
        ),
        queue=InMemoryLeaseQueue(),
        parser_registry=ParserRegistry([EventEmittingParser()]),
        pipelines=[],
        downloader_factory=lambda use_session: _StubDownloader(),
        event_outbox=outbox_e2e,
        event_handlers={
            "flaky_hook": _flaky_handler,
            "notify:ops": lambda e: delivered.append((e.event_type, e.handler_name, e.payload)),
        },
    )
    RuntimeExecutor(ctx_e2e).run_blocking(seed=True)
    assert flaky_calls["n"] == 2
    assert outbox_e2e.stats()["succeeded"] == 2
    assert ("post_commit", "flaky_hook", {"id": 99}) in delivered
    assert ("notification", "notify:ops", {"msg": "done", "channel": "ops"}) in delivered

    # D. TaskStateEvent + deterministic Compensation Request tracked in TaskBatchRunner tree
    comp_seen = []
    comp_events = []

    class CompAndStateTaskSpider(TaskSpider):
        __custom_setting__ = dict(ITEM_PIPELINES=[], SPIDER_MAX_RETRY_TIMES=0)

        def start_requests(self, task):
            yield Request(task["url"], task_id=task["id"])

        def parse(self, request, response):
            if request.url.endswith("/fail_with_comp"):
                raise RuntimeError("need compensation")
            yield TaskStateEvent(request.task_id, state=1, reason="explicit_via_event")

        @strider.callback
        def parse_comp(self, request, response):
            comp_seen.append((request.request_id, source_t.get_state("t_comp")))
            return []

        def exception_request(self, request, response, e):
            yield Request(
                "https://example.com/comp_endpoint",
                callback="parse_comp",
                task_id=request.task_id,
            )
            yield CompensationEvent("comp_audit", {"url": request.url})

    source_t = InMemoryTaskSource(
        [
            {"id": "t_ev_state", "url": "https://example.com/ok_state"},
            {"id": "t_comp", "url": "https://example.com/fail_with_comp"},
        ]
    )
    sp_comp = CompAndStateTaskSpider(
        task_source=source_t,
        queue_backend="memory",
        check_task_interval=0.01,
        pipelines=[],
        downloader_factory=lambda use_session: _StubDownloader(),
        event_handlers={"comp_audit": lambda ev: comp_events.append(ev.payload)},
    )
    sp_comp.run()

    assert source_t.get_state("t_ev_state") == 1
    assert len(comp_seen) == 1
    comp_req_id, state_during_comp = comp_seen[0]
    assert comp_req_id.startswith("cmp_")
    # Source task stayed in doing (2) while compensation request was executing!
    assert state_during_comp == 2
    assert comp_events == [{"url": "https://example.com/fail_with_comp"}]


# ===========================================================================
# FI-18 (D17): QueueBackend Explicit Capability Negotiation
# ===========================================================================


def test_fi18_queue_backend_capability_negotiation_fail_fast_and_partitioned_honesty(
    local_redis_p3,
):
    port, client = local_redis_p3
    client.flushdb()

    # 1. Minimal custom QueueBackend without declaring capabilities MUST fail fast
    class _MinimalCustomQueue(QueueBackend):
        def enqueue(self, request_id, payload_json, *, priority=300, delay_seconds=0.0, max_retries=3):
            return True

        def claim(self, worker_id, *, lease_seconds=60.0, count=1):
            return []

        def renew(self, request_id, lease_token, *, lease_seconds=60.0):
            return False

        def ack(self, request_id, lease_token):
            return False

        def nack(self, request_id, lease_token, *, delay_seconds=0.0, error="", force_dead=False):
            return 0

        def reap_expired(self, *, retry_delay_seconds=0.0, limit=100):
            return 0, 0

        def stats(self):
            return QueueStats()

        def get_dead_letters(self, limit=100):
            return []

    mq = _MinimalCustomQueue()
    assert mq.capabilities == QueueCapabilities()

    # Direct calls on unimplemented default methods MUST NOT silently return True/"saved"
    with pytest.raises(QueueCapabilityError):
        mq.save_task_result("r1", "{}")
    with pytest.raises(QueueCapabilityError):
        mq.record_pipeline_committed("r1", "p1")
    with pytest.raises(QueueCapabilityError):
        mq.verify_lease("r1", "tok")

    # RuntimeContext startup fails fast listing missing capabilities
    with pytest.raises(QueueCapabilityError) as exc_info:
        RuntimeContext(
            RuntimeConfig(spider_name="fi18_min"),
            queue=mq,
            pipelines=[_RecordingPipe("alo_cap")],
        )
    msg = str(exc_info.value)
    for expected_cap in (
        "fencing",
        "durable_progress",
        "durable_task_result",
        "uncertainty_parking",
        "atomic_child_enqueue",
    ):
        assert expected_cap in msg

    # Explicit opt-in allow_degraded_queue_capabilities=True allows degraded startup
    ctx_deg = RuntimeContext(
        RuntimeConfig(
            spider_name="fi18_deg",
            allow_degraded_queue_capabilities=True,
        ),
        queue=mq,
        pipelines=[],
    )
    ctx_deg.close()

    # 2. Honest capabilities on InMemoryLeaseQueue, RedisLeaseQueue, and PartitionedQueueBackend
    assert InMemoryLeaseQueue().capabilities.atomic_child_enqueue is True
    assert InMemoryLeaseQueue().capabilities.distributed is False

    rq = RedisLeaseQueue("fi18_caps_rq", host="127.0.0.1", port=port)
    try:
        assert rq.capabilities.atomic_child_enqueue is True
        assert rq.capabilities.distributed is True
    finally:
        rq.close()

    pq_single = PartitionedQueueBackend.in_memory(
        num_partitions=1, enable_priority_fairness=False
    )
    assert pq_single.capabilities.atomic_child_enqueue is True

    pq_multi = PartitionedQueueBackend.in_memory(
        num_partitions=3, enable_priority_fairness=True
    )
    assert pq_multi.capabilities.atomic_child_enqueue is False
    assert pq_multi.capabilities.durable_progress is True
    assert pq_multi.capabilities.uncertainty_parking is True

    # Default require_atomic_child_enqueue=None permits multi-shard partitioned queue with warning
    ctx_pm = RuntimeContext(
        RuntimeConfig(spider_name="fi18_pm"),
        queue=pq_multi,
        pipelines=[],
    )
    ctx_pm.close()

    # Explicit require_atomic_child_enqueue=True fails fast on multi-shard partitioned queue
    with pytest.raises(QueueCapabilityError, match="atomic_child_enqueue"):
        RuntimeContext(
            RuntimeConfig(spider_name="fi18_pm_strict", require_atomic_child_enqueue=True),
            queue=pq_multi,
            pipelines=[],
        )


# ===========================================================================
# FI-19 (D18): Distributed Mode Rejects In-Memory Item Dedup + RedisItemDedup
# ===========================================================================


def test_fi19_distributed_mode_rejects_in_memory_item_dedup_and_redis_item_dedup_works(
    local_redis_p3,
):
    port, client = local_redis_p3
    client.flushdb()

    # 1. Redis queue + enable_item_dedup=True without distributed backend -> MigrationError!
    rq = RedisLeaseQueue("fi19_dedup_q", host="127.0.0.1", port=port)
    try:
        with pytest.raises(MigrationError, match="distributed item_dedup"):
            RuntimeContext(
                RuntimeConfig(
                    spider_name="fi19_fail",
                    queue_backend="redis",
                    pipeline=PipelineConfig(enable_item_dedup=True),
                ),
                queue=rq,
                pipelines=[],
            )

        # 2. Explicitly injecting process-local dedup in distributed mode -> MigrationError!
        with pytest.raises(MigrationError, match="Process-local item_dedup"):
            RuntimeContext(
                RuntimeConfig(
                    spider_name="fi19_local_inj",
                    queue_backend="redis",
                    pipeline=PipelineConfig(enable_item_dedup=True),
                ),
                queue=rq,
                item_dedup=_InMemoryItemDedup(),
                pipelines=[],
            )

        with pytest.raises(MigrationError, match="Process-local item_dedup"):
            RuntimeContext(
                RuntimeConfig(
                    spider_name="fi19_lite_inj",
                    queue_backend="redis",
                    pipeline=PipelineConfig(enable_item_dedup=True),
                ),
                queue=rq,
                item_dedup=Dedup(filter_type=Dedup.LiteFilter),
                pipelines=[],
            )

        # 3. worker_group_id also triggers distributed dedup gate
        with pytest.raises(MigrationError, match="distributed item_dedup"):
            RuntimeContext(
                RuntimeConfig(
                    spider_name="fi19_wg",
                    worker_group_id="wg_prod",
                    pipeline=PipelineConfig(enable_item_dedup=True),
                ),
                queue=InMemoryLeaseQueue(),
                pipelines=[],
            )

        # 4. Explicit opt-in allow_in_memory_item_dedup=True warns and succeeds
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            ctx_opt = RuntimeContext(
                RuntimeConfig(
                    spider_name="fi19_opt",
                    queue_backend="redis",
                    pipeline=PipelineConfig(
                        enable_item_dedup=True, allow_in_memory_item_dedup=True
                    ),
                ),
                queue=rq,
                pipelines=[],
            )
            ctx_opt.close()
        assert any(issubclass(w.category, DeprecationWarning) for w in caught)

        # 5. item_dedup_backend="redis" auto-constructs isolated RedisItemDedup with TTL
        ctx_auto = RuntimeContext(
            RuntimeConfig(
                spider_name="fi19_auto_redis",
                queue_backend="redis",
                redis=RedisConfig(host="127.0.0.1", port=port),
                pipeline=PipelineConfig(
                    enable_item_dedup=True,
                    item_dedup_backend="redis",
                    item_dedup_ttl_seconds=60.0,
                ),
            ),
            queue=rq,
            pipelines=[],
        )
        assert isinstance(ctx_auto.item_dedup, RedisItemDedup)
        assert ctx_auto.item_dedup.get("fp_1") == 0
        ctx_auto.item_dedup.add(["fp_1", "fp_2"], skip_check=True)
        assert ctx_auto.item_dedup.get("fp_1") == 1
        assert ctx_auto.item_dedup.get(["fp_1", "fp_3"]) == [1, 0]
        assert client.pttl(ctx_auto.item_dedup.redis_key) > 0
        ctx_auto.close()
    finally:
        rq.close()

    # 6. Cross-context deduplication via shared RedisItemDedup
    d_a = RedisItemDedup(namespace="fi19_shared_ns", host="127.0.0.1", port=port, ttl_seconds=120.0)
    d_b = RedisItemDedup(namespace="fi19_shared_ns", host="127.0.0.1", port=port, ttl_seconds=120.0)
    try:
        pipe_a = _RecordingPipe("pa")
        pipe_b = _RecordingPipe("pb")

        class DupParser(BaseParser):
            def start_requests(self):
                yield Request("https://example.com/dup_item")

            def parse(self, request, response):
                yield _SimpleItem("same_key", "same_val")

        ctx_a = RuntimeContext(
            RuntimeConfig(
                spider_name="fi19_worker_a",
                worker_group_id="wg_shared",
                pipeline=PipelineConfig(enable_item_dedup=True),
            ),
            queue=InMemoryLeaseQueue(),
            parser_registry=ParserRegistry([DupParser()]),
            pipelines=[pipe_a],
            item_dedup=d_a,
            downloader_factory=lambda use_session: _StubDownloader(),
        )
        RuntimeExecutor(ctx_a).run_blocking(seed=True)

        ctx_b = RuntimeContext(
            RuntimeConfig(
                spider_name="fi19_worker_b",
                worker_group_id="wg_shared",
                pipeline=PipelineConfig(enable_item_dedup=True),
            ),
            queue=InMemoryLeaseQueue(),
            parser_registry=ParserRegistry([DupParser()]),
            pipelines=[pipe_b],
            item_dedup=d_b,
            downloader_factory=lambda use_session: _StubDownloader(),
        )
        RuntimeExecutor(ctx_b).run_blocking(seed=True)

        assert len(pipe_a.rows) == 1
        assert len(pipe_b.rows) == 0  # Deduplicated across separate RuntimeContexts via Redis!
    finally:
        d_a.close()
        d_b.close()


# ===========================================================================
# FI-20 (D19): Shared redis_key Enforces strict_run_id=True by Default
# ===========================================================================


def test_fi20_shared_redis_key_enforces_strict_run_id_by_default(local_redis_p3):
    port, client = local_redis_p3
    client.flushdb()

    # 1. Spider / TaskSpider / BatchSpider with explicit redis_key keep strict_run_id=True
    assert Spider(redis_key="fi20_shared_q", queue_backend="memory")._v2_strict_run_id is True
    assert (
        TaskSpider(
            redis_key="fi20_shared_q",
            task_source=InMemoryTaskSource(),
            queue_backend="memory",
        )._v2_strict_run_id
        is True
    )
    assert (
        BatchSpider(
            redis_key="fi20_shared_q",
            task_source=InMemoryTaskSource(),
            batch_coordinator=InMemoryBatchCoordinator("b20"),
            queue_backend="memory",
        )._v2_strict_run_id
        is True
    )

    # 2. Run B with different run_id on the SAME Redis queue rejects Run A's task!
    shared_rq = RedisLeaseQueue("fi20_cross_run_q", host="127.0.0.1", port=port)
    rows_b = []
    try:
        class CrossRunSpider(Spider):
            __custom_setting__ = dict(ITEM_PIPELINES=[])

            def start_requests(self):
                yield Request("https://example.com/from_run_a", request_id="req_run_a_1")

            def parse(self, request, response):
                rows_b.append(request.url)
                return []

        # Seed as Run A without running workers
        sp_a = CrossRunSpider(
            redis_key="fi20_cross_run_q",
            run_id="run_A_owner",
            queue=shared_rq,
            pipelines=[],
            downloader_factory=lambda use_session: _StubDownloader(),
        )
        adapter_a = sp_a._ensure_runtime_adapter()
        adapter_a.executor.seed_start_requests()
        assert shared_rq.stats().ready == 1

        # Run B (different run_id, default strict_run_id=True) MUST NOT execute Run A's task
        sp_b = CrossRunSpider(
            redis_key="fi20_cross_run_q",
            run_id="run_B_other",
            queue=shared_rq,
            auto_start_requests=False,
            pipelines=[],
            downloader_factory=lambda use_session: _StubDownloader(),
        )
        sp_b.run_blocking(timeout=5.0)
        assert rows_b == []
        dls = shared_rq.get_dead_letters()
        assert len(dls) == 1
        assert "RunIdMismatchError" in (dls[0].last_error or "")

        # 3. Cooperating worker sharing the SAME explicit run_id succeeds cleanly
        assert shared_rq.replay_dead_letter("req_run_a_1", reset_attempts=True) is True
        sp_a2 = CrossRunSpider(
            redis_key="fi20_cross_run_q",
            run_id="run_A_owner",
            queue=shared_rq,
            auto_start_requests=False,
            pipelines=[],
            downloader_factory=lambda use_session: _StubDownloader(),
        )
        sp_a2.run_blocking(timeout=5.0)
        assert rows_b == ["https://example.com/from_run_a"]
        assert shared_rq.get_request_state("req_run_a_1") == QueueState.SUCCEEDED
    finally:
        shared_rq.close()


# ===========================================================================
# Phase 3 Independent Risk Review Regression Tests (P0-1 .. P3-2)
# ===========================================================================


def test_p3_review_p0_1_task_state_event_explicit_no_auto_ack_race_and_crash_recovery():
    # 1. parse() yields TaskStateEvent(tid, state=-1) -> MUST NOT be overwritten to state=1 by auto-ACK!
    #    parse() yields TaskStateEvent(tid, state=0) on attempt 1 -> requeues and succeeds on attempt 2!
    #    failed_request() yields TaskStateEvent(tid, state=1) -> succeeds with bound lease_token!
    #    start_requests(task) yields TaskStateEvent(tid, state=-1) + PostCommitEvent -> works & survives crash!
    attempts_by_tid = {"t_requeue": 0}
    seed_events_delivered = []

    class TaskStateEventSpider(TaskSpider):
        __custom_setting__ = dict(ITEM_PIPELINES=[], SPIDER_MAX_RETRY_TIMES=0)

        def start_requests(self, task):
            tid = task["id"]
            if tid == "t_seed_fail":
                yield TaskStateEvent(tid, state=-1, reason="rejected_at_seed")
                yield PostCommitEvent("seed_audit", {"tid": tid})
                return
            yield Request(task["url"], task_id=tid)

        def parse(self, request, response):
            tid = request.task_id
            if tid == "t_fail_explicit":
                yield TaskStateEvent(tid, state=-1, reason="biz_reject")
            elif tid == "t_requeue":
                attempts_by_tid["t_requeue"] += 1
                if attempts_by_tid["t_requeue"] == 1:
                    yield TaskStateEvent(tid, state=0, reason="requeue_once")
                else:
                    yield TaskStateEvent(tid, state=1, reason="done_second")
            elif tid == "t_failed_hook_ack":
                raise RuntimeError("trigger failed_request override")

        def failed_request(self, request, response, e):
            if request.task_id == "t_failed_hook_ack":
                yield TaskStateEvent(request.task_id, state=1, reason="recovered_in_failed_hook")

    src = InMemoryTaskSource(
        [
            {"id": "t_fail_explicit", "url": "https://example.com/fe"},
            {"id": "t_requeue", "url": "https://example.com/rq"},
            {"id": "t_failed_hook_ack", "url": "https://example.com/fha"},
            {"id": "t_seed_fail", "url": "https://example.com/sf"},
        ],
        max_retries=5,
    )
    outbox = InMemoryEventOutboxStore()
    sp = TaskStateEventSpider(
        task_source=src,
        queue_backend="memory",
        check_task_interval=0.01,
        pipelines=[],
        downloader_factory=lambda use_session: _StubDownloader(),
        event_outbox=outbox,
        event_handlers={"seed_audit": lambda ev: seed_events_delivered.append(ev.payload)},
    )
    sp.run()

    assert src.get_state("t_fail_explicit") == -1
    assert attempts_by_tid["t_requeue"] == 2
    assert src.get_state("t_requeue") == 1
    assert src.get_state("t_failed_hook_ack") == 1
    assert src.get_state("t_seed_fail") == -1
    assert seed_events_delivered == [{"tid": "t_seed_fail"}]
    assert outbox.stats()["dead"] == 0

    # 2. Crash recovery between stage_dispatch and _publish_dispatch MUST preserve start_requests RuntimeEvents
    from strider.core.task_dispatch import InMemoryTaskDispatchStore, TaskDispatchRecord, TaskDispatchStatus

    src_rec = InMemoryTaskSource([{"id": "t_crash_ev", "url": "https://example.com/ce"}])
    claimed = src_rec.claim_tasks(limit=1, owner_id="w_crash", lease_seconds=60.0)
    assert len(claimed) == 1
    dstore = InMemoryTaskDispatchStore()
    outbox_rec = InMemoryEventOutboxStore()
    delivered_rec = []

    class DummySeedParser(BaseParser):
        name = "DummySeedParser"

        def parse(self, request, response):
            return []

    runner = TaskBatchRunner(
        RuntimeConfig(spider_name="p0_1_recover"),
        parser_registry=ParserRegistry([DummySeedParser()]),
        task_source=src_rec,
        dispatch_store=dstore,
        queue=InMemoryLeaseQueue(),
        pipelines=[],
        event_outbox=outbox_rec,
        event_handlers={"crash_ev": lambda ev: delivered_rec.append(ev.payload)},
    )
    staged_ev = PostCommitEvent("crash_ev", {"survived": True}).bind_context(
        run_id=runner.context.run_id,
        request_id="req_ce",
        parser_name="DummySeedParser",
        scope="task_seed",
        logical_index=0,
    )
    dstore.stage_dispatch(
        TaskDispatchRecord(
            dispatch_id="dsp_crash_ev",
            run_id=runner.context.run_id,
            batch_id="",
            task_id=claimed[0].task_id,
            task_stable_key=claimed[0].task_id,
            claim_token=claimed[0].lease_token,
            status=TaskDispatchStatus.STAGED,
            request_events=(),
            item_events=(),
            event_events=(staged_ev.to_dict(),),
        )
    )
    recovered = runner.recover_unfinished_dispatches()
    assert recovered == 1
    assert outbox_rec.stats()["pending"] == 1
    runner.context.close()


def test_p3_review_p1_1_p2_1_event_outbox_dispatcher_survives_store_blip_and_fast_stop():
    from strider.core.events import EventHandlerRegistry, EventOutboxDispatcher

    # P1-1: Transient store error on ack_event MUST NOT kill the dispatcher thread!
    class FlakyAckOutbox(InMemoryEventOutboxStore):
        def __init__(self):
            super().__init__()
            self.ack_calls = 0

        def ack_event(self, event_id, lease_token):
            self.ack_calls += 1
            if self.ack_calls == 1:
                raise RuntimeError("transient Redis ack blip")
            return super().ack_event(event_id, lease_token)

    store = FlakyAckOutbox()
    handled = []
    reg = EventHandlerRegistry({"h": lambda ev: handled.append(ev.payload["i"])})
    disp = EventOutboxDispatcher(
        store,
        reg,
        poll_interval=0.01,
        lease_seconds=0.1,
        retry_backoff_seconds=0.01,
    )
    disp.start()
    try:
        ev1 = PostCommitEvent("h", {"i": 1}).bind_context(
            run_id="r", request_id="q1", parser_name="P", scope="s", logical_index=0
        )
        ev2 = PostCommitEvent("h", {"i": 2}).bind_context(
            run_id="r", request_id="q2", parser_name="P", scope="s", logical_index=1
        )
        store.stage_events([ev1])
        disp.wake()
        time.sleep(0.05)
        # Thread MUST still be alive after first ack_event threw!
        assert disp._thread is not None and disp._thread.is_alive()
        store.stage_events([ev2])
        disp.wake()
        deadline = time.time() + 2.0
        while store.stats()["succeeded"] < 2 and time.time() < deadline:
            time.sleep(0.02)
        assert store.stats()["succeeded"] == 2
        assert 2 in handled
    finally:
        disp.stop(drain_timeout=1.0)

    # P2-1: stop(drain_timeout=3.0) returns immediately when remaining PENDING event is delayed in future
    delayed_store = InMemoryEventOutboxStore()
    delayed_ev = PostCommitEvent("slow_fail", {"x": 1}, max_attempts=3).bind_context(
        run_id="r", request_id="qd", parser_name="P", scope="s", logical_index=0
    )
    delayed_store.stage_events([delayed_ev])
    claimed = delayed_store.claim_events(worker_id="w", limit=1, lease_seconds=5.0)
    delayed_store.nack_event(claimed[0].event.event_id, claimed[0].lease_token, delay_seconds=60.0, error="later")
    assert delayed_store.stats()["pending"] == 1
    assert delayed_store.due_pending_count() == 0

    disp2 = EventOutboxDispatcher(delayed_store, EventHandlerRegistry(), poll_interval=0.01)
    disp2.start()
    t0 = time.monotonic()
    disp2.stop(drain_timeout=3.0)
    elapsed = time.monotonic() - t0
    assert elapsed < 0.8


def test_p3_review_p1_2_p1_3_capabilities_degraded_partitioned_and_memory_bloomfilter():
    from strider.dedup.bloomfilter import BloomFilter

    # P1-2 A: persist_task_result=False with durable_task_result=False queue executes without error
    class NoResultOrAtomicChildQueue(InMemoryLeaseQueue):
        @property
        def capabilities(self):
            return QueueCapabilities(
                durable_progress=True,
                durable_task_result=False,
                atomic_child_enqueue=False,
                fencing=True,
                completed_tombstones=True,
                uncertainty_parking=True,
                request_state_inspection=True,
                dead_letter_replay=True,
                distributed=False,
            )

        def get_task_result(self, request_id):
            raise QueueCapabilityError("not supported")

        def save_task_result(self, request_id, result_json, *, lease_token=None, overwrite=False):
            raise QueueCapabilityError("not supported")

        def enqueue_child_with_progress(self, *args, **kwargs):
            raise QueueCapabilityError("not supported")

    seen = []

    class ChildCapParser(BaseParser):
        def start_requests(self):
            yield Request("https://example.com/parent_cap")

        def parse(self, request, response):
            seen.append(request.url)
            if request.url.endswith("/parent_cap"):
                yield Request("https://example.com/child_cap")

    ctx_cap = RuntimeContext(
        RuntimeConfig(
            spider_name="p1_2_caps",
            persist_task_result=False,
            require_atomic_child_enqueue=False,
        ),
        queue=NoResultOrAtomicChildQueue(),
        parser_registry=ParserRegistry([ChildCapParser()]),
        pipelines=[],
        downloader_factory=lambda use_session: _StubDownloader(),
    )
    RuntimeExecutor(ctx_cap).run_blocking(seed=True)
    assert sorted(seen) == ["https://example.com/child_cap", "https://example.com/parent_cap"]

    # P1-2 B: PartitionedQueueBackend propagates _allow_degraded_fallback to all internal shards
    class BareShard(QueueBackend):
        def enqueue(self, request_id, payload_json, *, priority=300, delay_seconds=0.0, max_retries=3):
            return True

        def claim(self, worker_id, *, lease_seconds=60.0, count=1):
            return []

        def renew(self, request_id, lease_token, *, lease_seconds=60.0):
            return False

        def ack(self, request_id, lease_token):
            return False

        def nack(self, request_id, lease_token, *, delay_seconds=0.0, error="", force_dead=False):
            return 0

        def reap_expired(self, *, retry_delay_seconds=0.0, limit=100):
            return 0, 0

        def stats(self):
            return QueueStats()

        def get_dead_letters(self, limit=100):
            return []

    pq_bare = PartitionedQueueBackend(
        lambda _idx, _band: BareShard(), num_partitions=2, enable_priority_fairness=False
    )
    ctx_pq_deg = RuntimeContext(
        RuntimeConfig(spider_name="p1_2_pq_deg", allow_degraded_queue_capabilities=True),
        queue=pq_bare,
        pipelines=[],
    )
    assert all(s._allow_degraded_fallback is True for s in pq_bare._all_shards)
    assert pq_bare.get_task_progress("r1") == {"children": [], "pipelines": []}
    ctx_pq_deg.close()

    # P1-3: BloomFilter(BASE_MEMORY) is accurately rejected in distributed mode
    # (tested both via bitarray_type and via MemoryBitArray instance without requiring optional `bitarray` C ext)
    from strider.dedup.bitarray import MemoryBitArray

    mem_bf_typed = object.__new__(BloomFilter)
    mem_bf_typed.bitarray_type = BloomFilter.BASE_MEMORY
    with pytest.raises(MigrationError, match="Process-local item_dedup"):
        RuntimeContext(
            RuntimeConfig(
                spider_name="p1_3_bf_typed",
                worker_group_id="wg_dist",
                pipeline=PipelineConfig(enable_item_dedup=True),
            ),
            queue=InMemoryLeaseQueue(),
            item_dedup=mem_bf_typed,
            pipelines=[],
        )

    mem_bf_ba = object.__new__(BloomFilter)
    mem_bf_ba.bitarray = object.__new__(MemoryBitArray)
    with pytest.raises(MigrationError, match="Process-local item_dedup"):
        RuntimeContext(
            RuntimeConfig(
                spider_name="p1_3_bf_ba",
                worker_group_id="wg_dist",
                pipeline=PipelineConfig(enable_item_dedup=True),
            ),
            queue=InMemoryLeaseQueue(),
            item_dedup=mem_bf_ba,
            pipelines=[],
        )


def test_p3_review_p1_4_p2_2_save_task_result_exists_refresh_and_validate_false_guard():
    # P1-4: Concurrent save_task_result=="exists" with non-replayable stored TaskResult & committed sink
    #       MUST refresh progress and dead-letter instead of mixing old children with new buckets!
    class RaceExistsQueue(InMemoryLeaseQueue):
        def __init__(self):
            super().__init__()
            self._raced = False

        def save_task_result(self, request_id, result_json, *, lease_token=None, overwrite=False):
            if not self._raced and not overwrite:
                self._raced = True
                # Simulate another attempt having already committed a sink chunk & saved L2 result
                self._progress_sinks.setdefault(request_id, set()).add("default:p3_rec:chunk0")
                stored = (
                    '{"result_id":"res_old","request_id":"req_race","payload_digest":"old_digest",'
                    '"children":[{"child_id":"old_c","payload_json":"{}","priority":300}],'
                    '"item_events":[],"replayable":false,"children_digest":"old_cd",'
                    '"children_replayable":true,"post_commit_events":[]}'
                )
                self._progress_result[request_id] = stored
                return "exists", stored
            return super().save_task_result(
                request_id, result_json, lease_token=lease_token, overwrite=overwrite
            )

    class RaceParser(BaseParser):
        def start_requests(self):
            yield Request("https://example.com/race", request_id="req_race")

        def parse(self, request, response):
            yield _SimpleItem("k_new", "v_new")

    q_race = RaceExistsQueue()
    pipe_race = _RecordingPipe("race_p")
    ctx_race = RuntimeContext(
        RuntimeConfig(
            spider_name="p1_4_race",
            retry=RetryConfig(max_retries=2, retry_delay_seconds=0.0),
            result_conflict_policy="dead_letter",
        ),
        queue=q_race,
        parser_registry=ParserRegistry([RaceParser()]),
        pipelines=[pipe_race],
        downloader_factory=lambda use_session: _StubDownloader(),
    )
    RuntimeExecutor(ctx_race).run_blocking(seed=True)
    assert q_race.get_request_state("req_race") == QueueState.DEAD
    assert pipe_race.rows == []

    # P2-2: validate() returning False on retry AFTER child enqueued MUST NOT silently ACK!
    val_attempts = {"n": 0}
    pipe_v = _RecordingPipe("val_fail1", fail_first=1)

    class MutatingValidateParser(BaseParser):
        def start_requests(self):
            yield Request("https://example.com/vparent", request_id="req_vparent")

        def validate(self, request, response):
            if request.url.endswith("/vparent"):
                val_attempts["n"] += 1
                if val_attempts["n"] >= 2:
                    return False
            return True

        def parse(self, request, response):
            if request.url.endswith("/vparent"):
                yield Request("https://example.com/vchild")
                yield _SimpleItem("vk", "vv")

    q_val = InMemoryLeaseQueue()
    ctx_val = RuntimeContext(
        RuntimeConfig(
            spider_name="p2_2_val",
            retry=RetryConfig(max_retries=3, retry_delay_seconds=0.0),
            persist_task_result=False,  # force re-validate on retry
        ),
        queue=q_val,
        parser_registry=ParserRegistry([MutatingValidateParser()]),
        pipelines=[pipe_v],
        downloader_factory=lambda use_session: _StubDownloader(),
    )
    RuntimeExecutor(ctx_val).run_blocking(seed=True)
    assert q_val.get_request_state("req_vparent") == QueueState.DEAD


def test_p3_review_p1_5_p2_3_p2_4_p2_5_p2_6_p3_1_p3_2_lifecycle_and_edge_fixes():
    # P1-5 A: TaskBatchRunner closes seed parser strictly BEFORE RunParser.finish(run_state)
    order = []

    class OrderWorkerParser(WorkerParser):
        def close(self):
            order.append(f"close:{self.worker_id}")

        def start_requests(self, task):
            yield Request(task["url"], task_id=task["id"])

        def parse(self, request, response):
            return []

    class OrderRunParser(RunParser):
        name = "order_rp"
        worker_parser_cls = OrderWorkerParser

        def start(self):
            order.append("rp_start")
            return {"active": True}

        def create_seed_parser(self, run_state=None):
            return OrderWorkerParser(worker_id="seed_inst", run_state=run_state)

        def finish(self, run_state=None):
            order.append("rp_finish")

    src_o = InMemoryTaskSource([{"id": "o1", "url": "https://example.com/o1"}])
    runner_o = TaskBatchRunner(
        RuntimeConfig(spider_name="p1_5_order", thread_count=1),
        parser_registry=ParserRegistry([OrderRunParser()]),
        task_source=src_o,
        check_task_interval=0.01,
        pipelines=[],
        downloader_factory=lambda use_session: _StubDownloader(),
    )
    runner_o.run_blocking()
    assert order.index("close:seed_inst") < order.index("rp_finish")

    # P1-5 B: Early stop after ensure_parsers_started still invokes end_callback/close
    early_events = []

    class EarlyStopParser(BaseParser):
        def start_callback(self):
            early_events.append("start")

        def end_callback(self):
            early_events.append("end")

    ctx_es = RuntimeContext(
        RuntimeConfig(spider_name="p1_5_early"),
        queue=InMemoryLeaseQueue(),
        parser_registry=ParserRegistry([EarlyStopParser()]),
        pipelines=[],
    )
    ex_es = RuntimeExecutor(ctx_es)
    ex_es.ensure_parsers_started()
    ex_es.stop()
    ex_es.run_blocking(seed=False)
    assert early_events == ["start", "end"]

    # P2-4: exception_request yielding a NEW Request with is_abandoned=True MUST NOT enqueue it
    abandoned_enqueued = []

    class AbandonNewReqParser(BaseParser):
        def start_requests(self):
            yield Request("https://example.com/fail_ab", request_id="req_ab")

        def parse(self, request, response):
            if request.url.endswith("/should_not_run"):
                abandoned_enqueued.append(request.url)
                return []
            raise RuntimeError("boom")

        def exception_request(self, request, response, e):
            new_req = Request("https://example.com/should_not_run")
            new_req.is_abandoned = True
            yield new_req

    q_ab = InMemoryLeaseQueue()
    ctx_ab = RuntimeContext(
        RuntimeConfig(
            spider_name="p2_4_ab",
            retry=RetryConfig(max_retries=3, retry_delay_seconds=0.0),
        ),
        queue=q_ab,
        parser_registry=ParserRegistry([AbandonNewReqParser()]),
        pipelines=[],
        downloader_factory=lambda use_session: _StubDownloader(),
    )
    RuntimeExecutor(ctx_ab).run_blocking(seed=True)
    assert abandoned_enqueued == []
    assert q_ab.get_request_state("req_ab") == QueueState.DEAD

    # P2-5: Explicit allowed_callbacks=["extra_cb"] preserves explicitly overridden `parse`
    p25_ran = []

    class ParseAndExtraAir(AirSpider):
        __custom_setting__ = dict(ITEM_PIPELINES=[])

        def start_requests(self):
            yield Request("https://example.com/default_parse")
            yield Request("https://example.com/extra", callback="extra_cb")

        def parse(self, request, response):
            p25_ran.append("parse")

        def extra_cb(self, request, response):
            p25_ran.append("extra_cb")

    ParseAndExtraAir(
        allowed_callbacks=["extra_cb"],
        pipelines=[],
        downloader_factory=lambda use_session: _StubDownloader(),
    ).run()
    assert sorted(p25_ran) == ["extra_cb", "parse"]

    # P2-6: Spider.__init__ validates preview_cfg parameters eagerly
    with pytest.raises(ValueError, match="result_conflict_policy"):
        Spider(queue_backend="memory", result_conflict_policy="invalid_policy")
    with pytest.raises(ValueError, match="item_dedup_backend"):
        Spider(queue_backend="memory", item_dedup_backend="invalid_backend")

    # P3-1: sync_depth RecursionError is force_dead on attempt 1 (no wasted retries)
    sync_attempts = {"n": 0}

    class InfiniteSyncParser(BaseParser):
        def start_requests(self):
            yield Request("https://example.com/s0", request_id="req_sync_loop")

        def parse(self, request, response):
            if request.url.endswith("/s0"):
                sync_attempts["n"] += 1
            yield Request("https://example.com/s_next", request_sync=True)

    q_sl = InMemoryLeaseQueue()
    ctx_sl = RuntimeContext(
        RuntimeConfig(
            spider_name="p3_1_depth",
            retry=RetryConfig(max_retries=5, retry_delay_seconds=0.0),
        ),
        queue=q_sl,
        parser_registry=ParserRegistry([InfiniteSyncParser()]),
        pipelines=[],
        downloader_factory=lambda use_session: _StubDownloader(),
    )
    RuntimeExecutor(ctx_sl).run_blocking(seed=True)
    assert sync_attempts["n"] == 1
    dls_sl = q_sl.get_dead_letters()
    assert len(dls_sl) == 1 and dls_sl[0].attempts == 1

    # P3-2: allow_legacy_item_pipelines=True requires uncertainty_parking capability eagerly
    class NoUncertaintyQueue(InMemoryLeaseQueue):
        @property
        def capabilities(self):
            return QueueCapabilities(
                durable_progress=True,
                durable_task_result=True,
                atomic_child_enqueue=True,
                fencing=True,
                completed_tombstones=True,
                uncertainty_parking=False,
                request_state_inspection=True,
                dead_letter_replay=True,
                distributed=False,
            )

    with pytest.raises(QueueCapabilityError, match="uncertainty_parking"):
        RuntimeContext(
            RuntimeConfig(
                spider_name="p3_2_unc",
                pipeline=PipelineConfig(allow_legacy_item_pipelines=True),
            ),
            queue=NoUncertaintyQueue(),
            pipelines=[],
        )
