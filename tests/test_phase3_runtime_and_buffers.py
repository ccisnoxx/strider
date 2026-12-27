# -*- coding: utf-8 -*-
"""
Phase 3 regression & fault-injection tests covering:
- Per-sink isolated executors, deadlines, circuit breakers, and deferred Queue close
- Two-level RunParser / WorkerParser lifecycle and factory parser start_callback state propagation
- Fail-fast start_callback error handling and rollback symmetry
- Strict post-worker-exit execution of end_callback and shared parser close()
- ParserRegistry default strict=True and structured HookEvent recording
- Classic RequestBuffer multi-batch callback/order preservation on partial failure
- Classic ItemBuffer AirSpider retry batch restoration and per-instance dedup/redis_db isolation
- MemoryDB ignore_max_size=True locking and consumer wakeup under concurrency
- Security residuals: Item.__repr__, SecretRef, RedactedException, Queue last_error redaction,
  and QueueFieldEncryptor AEAD encryption + key rotation
"""

import collections
import json
import threading
import time
from unittest.mock import MagicMock

import pytest

import strider.buffer.request_buffer as request_buffer_mod
import strider.setting as setting
from strider import Item, Request, Response
from strider.buffer.item_buffer import ItemBuffer
from strider.buffer.request_buffer import AirSpiderRequestBuffer, RequestBuffer
from strider.core.base_parser import BaseParser, RunParser, WorkerParser
from strider.core.runtime import (
    HookEvent,
    PipelineConfig,
    RetryConfig,
    RuntimeConfig,
    RuntimeContext,
    RuntimeExecutor,
    SinkCircuitOpenError,
    SinkTimeoutError,
)
from strider.core.serialization import (
    DeserializationError,
    ParserRegistry,
    callback as callback_decorator,
    deserialize_request_v2,
    download_midware as midware_decorator,
    serialize_request_v2,
)
from strider.db.memorydb import MemoryDB
from strider.pipelines import BasePipeline
from strider.queue.base import InMemoryLeaseQueue
from strider.utils.redact import (
    QueueFieldEncryptor,
    RedactedException,
    SecretRef,
    redact_value,
)


class _StubDownloader:
    manages_transport_defaults = True

    def open(self, ctx=None):
        pass

    def download(self, request):
        return Response(url=request.url, status_code=200, content=b"ok")

    def close(self, response=None):
        pass


# ===========================================================================
# 1. Per-sink isolation, deadline, circuit breaker & deferred queue close
# ===========================================================================


def test_p3_per_sink_isolation_deadline_circuit_breaker_and_deferred_queue_close(request):
    sink_a_started = threading.Event()
    sink_a_release = threading.Event()
    sink_b_rows = []
    sink_a_rows = []
    sink_a_threads = set()
    sink_b_threads = set()
    fail_mode = {"hang": True}

    class _SlowOrHungSinkA(BasePipeline):
        pipeline_id = "sink_a"

        def save_items(self, table, items):
            sink_a_threads.add(threading.get_ident())
            if fail_mode["hang"]:
                sink_a_started.set()
                sink_a_release.wait(timeout=5.0)
                return False
            sink_a_rows.extend(items)
            return True

    class _FastSinkB(BasePipeline):
        pipeline_id = "sink_b"

        def save_items(self, table, items):
            sink_b_threads.add(threading.get_ident())
            sink_b_rows.extend(items)
            return True

    sink_a = _SlowOrHungSinkA()
    sink_b = _FastSinkB()

    class _TrackedQueue(InMemoryLeaseQueue):
        def __init__(self):
            super().__init__()
            self.closed_event = threading.Event()

        def close(self):
            self.closed_event.set()
            super().close()

    queue = _TrackedQueue()

    class _RoutingItem(Item):
        __table_name__ = "events"

        def __init__(self, tag, route_name):
            self.tag = tag
            self.pipeline_routes = route_name

    cfg = RuntimeConfig(
        spider_name="per_sink_test",
        thread_count=2,
        pipeline=PipelineConfig(
            sink_timeout_seconds=0.15,
            circuit_breaker_failure_threshold=2,
            circuit_breaker_recovery_seconds=0.25,
            sink_close_timeout_seconds=0.1,
        ),
    )
    ctx = RuntimeContext(
        cfg,
        queue=queue,
        pipelines=[],
        pipeline_routes={"sink_a": [sink_a], "sink_b": [sink_b]},
    )

    # 提前断言失败也要释放阻塞点并收回非守护线程。正常路径仍先验证延迟关闭。
    def cleanup_sinks():
        sink_a_release.set()
        ctx.close()

    request.addfinalizer(cleanup_sinks)

    # Worker 1 starts committing to hung Sink A (will time out after 0.15s)
    err_holder = []

    def _commit_a(req_id):
        try:
            ctx.commit_items(
                [_RoutingItem(req_id, "sink_a")],
                request_id=req_id,
                lease_token="",
                committed_pipelines=set(),
            )
        except Exception as exc:
            err_holder.append(exc)

    t1 = threading.Thread(target=_commit_a, args=("req_a1",))
    t1.start()
    assert sink_a_started.wait(timeout=2.0)

    # While Sink A is hung, Sink B MUST commit immediately without blocking!
    t_b0 = time.monotonic()
    ok_b = ctx.commit_items(
        [_RoutingItem("b1", "sink_b")],
        request_id="req_b1",
        lease_token="",
        committed_pipelines=set(),
    )
    elapsed_b = time.monotonic() - t_b0
    assert ok_b is True
    assert elapsed_b < 0.12
    assert sink_b_rows == [{"tag": "b1"}]
    assert sink_a_threads != sink_b_threads

    t1.join(timeout=2.0)
    assert len(err_holder) == 1
    assert isinstance(err_holder[0], SinkTimeoutError)

    # Second timeout on Sink A trips circuit breaker OPEN (threshold=2)
    with pytest.raises(SinkTimeoutError):
        ctx.commit_items(
            [_RoutingItem("req_a2", "sink_a")],
            request_id="req_a2",
            lease_token="",
            committed_pipelines=set(),
        )

    health = {h["sink_id"]: h for h in ctx.sink_health()}
    assert any(h["state"] == "open" for h in health.values())

    # Third call while OPEN fails fast with SinkCircuitOpenError (no 0.15s wait)
    t_open = time.monotonic()
    with pytest.raises(SinkCircuitOpenError):
        ctx.commit_items(
            [_RoutingItem("req_a3", "sink_a")],
            request_id="req_a3",
            lease_token="",
            committed_pipelines=set(),
        )
    assert time.monotonic() - t_open < 0.05

    # Closing context while Sink A thread is STILL hung MUST defer queue.close()!
    ctx.close()
    assert ctx.sink_shutdown_incomplete is True
    assert not queue.closed_event.is_set()

    # Releasing hung Sink A thread triggers deferred queue.close() automatically
    fail_mode["hang"] = False
    sink_a_release.set()
    assert queue.closed_event.wait(timeout=2.0)

    # Separately verify circuit breaker HALF_OPEN -> CLOSED recovery on a fresh context
    fail_flag = {"fail": True}
    recovered_rows = []

    class _FlakySink(BasePipeline):
        pipeline_id = "flaky"

        def save_items(self, table, items):
            if fail_flag["fail"]:
                raise RuntimeError("transient db blip")
            recovered_rows.extend(items)
            return True

    ctx2 = RuntimeContext(
        RuntimeConfig(
            spider_name="cb_recover",
            pipeline=PipelineConfig(
                sink_timeout_seconds=1.0,
                circuit_breaker_failure_threshold=1,
                circuit_breaker_recovery_seconds=0.12,
            ),
        ),
        queue=InMemoryLeaseQueue(),
        pipelines=[_FlakySink()],
    )
    try:
        class _SimpleItem(Item):
            __table_name__ = "t"

            def __init__(self, v):
                self.v = v

        with pytest.raises(RuntimeError, match="transient db blip"):
            ctx2.commit_items(
                [_SimpleItem(1)],
                request_id="r1",
                lease_token="",
                committed_pipelines=set(),
            )
        with pytest.raises(SinkCircuitOpenError):
            ctx2.commit_items(
                [_SimpleItem(2)],
                request_id="r2",
                lease_token="",
                committed_pipelines=set(),
            )
        fail_flag["fail"] = False
        time.sleep(0.15)
        assert (
            ctx2.commit_items(
                [_SimpleItem(3)],
                request_id="r3",
                lease_token="",
                committed_pipelines=set(),
            )
            is True
        )
        assert recovered_rows == [{"v": 3}]
        assert ctx2.sink_health()[0]["state"] == "closed"
    finally:
        ctx2.close()


# ===========================================================================
# 2. Two-level RunParser / WorkerParser lifecycle
# ===========================================================================


def test_p3_two_level_run_parser_and_worker_parser_lifecycle():
    lifecycle = []
    lifecycle_lock = threading.Lock()
    observed_tokens = []
    worker_ids_seen = set()

    class _DetailWorkerParser(WorkerParser):
        def open(self):
            with lifecycle_lock:
                lifecycle.append(f"worker_open:{self.worker_id}")

        def parse(self, request, response):
            with lifecycle_lock:
                worker_ids_seen.add(self.worker_id)
                observed_tokens.append((request.url, self.run_state["token"]))
            return []

        def close(self):
            with lifecycle_lock:
                lifecycle.append(f"worker_close:{self.worker_id}")

    class _DemoRunParser(RunParser):
        name = "demo_run_parser"
        worker_parser_cls = _DetailWorkerParser

        def start(self):
            with lifecycle_lock:
                lifecycle.append("run_start")
            return {"token": "jwt_from_run_start"}

        def seed(self, run_state):
            with lifecycle_lock:
                lifecycle.append(f"run_seed:{run_state['token']}")
            for idx in range(4):
                yield Request(f"https://example.com/item/{idx}")

        def finish(self, run_state):
            with lifecycle_lock:
                lifecycle.append(f"run_finish:{run_state['token']}")

        def close(self):
            with lifecycle_lock:
                lifecycle.append("run_close")

    registry = ParserRegistry([_DemoRunParser()])
    ctx = RuntimeContext(
        RuntimeConfig(spider_name="two_level", thread_count=2),
        queue=InMemoryLeaseQueue(),
        parser_registry=registry,
        pipelines=[],
        downloader_factory=lambda use_session: _StubDownloader(),
    )
    executor = RuntimeExecutor(ctx)
    executor.run_blocking(seed=True)

    assert executor.status == "succeeded"
    assert len(observed_tokens) == 4
    assert all(tok == "jwt_from_run_start" for _, tok in observed_tokens)
    assert lifecycle[0] == "run_start"
    assert lifecycle[1] == "run_seed:jwt_from_run_start"
    assert lifecycle[-2] == "run_finish:jwt_from_run_start"
    assert lifecycle[-1] == "run_close"
    # Every worker_close MUST happen before run_finish!
    finish_idx = lifecycle.index("run_finish:jwt_from_run_start")
    close_indices = [i for i, e in enumerate(lifecycle) if e.startswith("worker_close:")]
    assert len(close_indices) >= 1
    assert all(ci < finish_idx for ci in close_indices)


# ===========================================================================
# 3. Factory parser start_callback state propagation
# ===========================================================================


def test_p3_factory_parser_propagates_start_callback_state_to_seed_workers_and_end_callback():
    seen_in_seed = []
    seen_in_workers = []
    seen_in_end = []
    instance_ids = {"primary": None, "workers": set()}
    lock = threading.Lock()

    class _AuthFactoryParser(BaseParser):
        name = "auth_factory"

        def __init__(self):
            self.token = None

        def start_callback(self):
            instance_ids["primary"] = id(self)
            self.token = "session_token_999"

        def start_requests(self):
            seen_in_seed.append(self.token)
            yield Request("https://example.com/a")
            yield Request("https://example.com/b")

        def parse(self, request, response):
            with lock:
                instance_ids["workers"].add(id(self))
                seen_in_workers.append((request.url, self.token))
            return []

        def end_callback(self):
            seen_in_end.append((id(self), self.token))

    registry = ParserRegistry()
    registry.register_factory(_AuthFactoryParser)
    ctx = RuntimeContext(
        RuntimeConfig(spider_name="factory_state", thread_count=2),
        queue=InMemoryLeaseQueue(),
        parser_registry=registry,
        pipelines=[],
        downloader_factory=lambda use_session: _StubDownloader(),
    )
    executor = RuntimeExecutor(ctx)
    executor.run_blocking(seed=True)

    assert executor.status == "succeeded"
    assert seen_in_seed == ["session_token_999"]
    assert len(seen_in_workers) == 2
    assert all(tok == "session_token_999" for _, tok in seen_in_workers)
    assert seen_in_end == [(instance_ids["primary"], "session_token_999")]
    assert instance_ids["primary"] not in instance_ids["workers"]


# ===========================================================================
# 4. start_callback failure terminates Run by default & rolls back cleanly
# ===========================================================================


def test_p3_start_callback_failure_aborts_run_and_rolls_back_started_parsers():
    events = []

    class _GoodParser(BaseParser):
        name = "good_p"

        def start_callback(self):
            events.append("good:start")

        def start_requests(self):
            events.append("good:seed")
            return []

        def end_callback(self):
            events.append("good:end")

        def close(self):
            events.append("good:close")

    class _BrokenLoginParser(BaseParser):
        name = "broken_p"

        def start_callback(self):
            events.append("broken:start")
            raise RuntimeError("login failed password=topsecret")

        def end_callback(self):
            events.append("broken:end")

        def close(self):
            events.append("broken:close")

    reg = ParserRegistry([_GoodParser(), _BrokenLoginParser()])
    ctx = RuntimeContext(
        RuntimeConfig(spider_name="start_fail_default", thread_count=1),
        queue=InMemoryLeaseQueue(),
        parser_registry=reg,
        pipelines=[],
    )
    ex = RuntimeExecutor(ctx)
    with pytest.raises(RuntimeError, match="login failed"):
        ex.run_blocking(seed=True)

    assert ex.status == "failed"
    assert "good:seed" not in events
    assert "good:end" in events
    assert "good:close" in events
    assert "broken:end" not in events
    assert "broken:close" in events

    # Explicit opt-out: fail_on_start_callback_error=False allows run to proceed
    events.clear()
    ctx_opt = RuntimeContext(
        RuntimeConfig(
            spider_name="start_fail_optout",
            thread_count=1,
            fail_on_start_callback_error=False,
        ),
        queue=InMemoryLeaseQueue(),
        parser_registry=ParserRegistry([_GoodParser(), _BrokenLoginParser()]),
        pipelines=[],
    )
    ex_opt = RuntimeExecutor(ctx_opt)
    ex_opt.run_blocking(seed=True)
    assert ex_opt.status == "succeeded"
    assert "good:seed" in events


# ===========================================================================
# 5. end_callback and shared parser close() wait strictly for hung workers
# ===========================================================================


def test_p3_end_callback_and_shared_parser_close_wait_for_hung_workers():
    worker_inside = threading.Event()
    release_worker = threading.Event()
    finished_events = []
    closed_event = threading.Event()

    class _HungSharedParser(BaseParser):
        name = "hung_shared"

        def start_requests(self):
            yield Request("https://example.com/hang")

        def parse(self, request, response):
            worker_inside.set()
            release_worker.wait(timeout=5.0)
            finished_events.append("parse_done")
            return []

        def end_callback(self):
            finished_events.append("end_callback")

        def close(self):
            finished_events.append("parser_close")
            closed_event.set()

    ctx = RuntimeContext(
        RuntimeConfig(
            spider_name="hung_end_cb",
            thread_count=1,
            grace_period_seconds=0.1,
            retry=RetryConfig(lease_seconds=10.0),
        ),
        queue=InMemoryLeaseQueue(),
        parser_registry=ParserRegistry([_HungSharedParser()]),
        pipelines=[],
        downloader_factory=lambda use_session: _StubDownloader(),
    )
    ex = RuntimeExecutor(ctx)
    handle = ex.start_run(seed=True)

    assert worker_inside.wait(timeout=2.0)
    handle.stop(graceful=False)
    handle.join(timeout=2.0)

    # Grace period expired with worker STILL alive: end_callback & close MUST NOT have run!
    assert ex.shutdown_incomplete is True
    assert finished_events == []
    assert not closed_event.is_set()

    # Release hung worker -> parse finishes, then end_callback, then parser.close()
    release_worker.set()
    assert closed_event.wait(timeout=2.0)
    assert finished_events == ["parse_done", "end_callback", "parser_close"]


# ===========================================================================
# 6. ParserRegistry strict default & structured HookEvent persistence
# ===========================================================================


def test_p3_parser_registry_defaults_to_strict_and_hook_events_recorded():
    class _StrictDefaultParser(BaseParser):
        name = "strict_default_p"

        def start_requests(self):
            yield lambda: None
            yield Request("https://example.com/ok")
            yield Request("https://example.com/fail", callback="parse_fail")

        def parse(self, request, response):
            def _post_cb():
                raise ValueError("callback err api_key=my_secret_123")

            yield _post_cb

        @callback_decorator
        def parse_fail(self, request, response):
            raise RuntimeError("boom token=bearer_secret_456")

        @midware_decorator
        def allowed_mw(self, request):
            return request

        def undecorated_helper(self, request, response):
            return []

        def parse_secret(self, request, response):
            return []

    reg = ParserRegistry([_StrictDefaultParser()])
    assert reg.strict is True

    # Canonical parse + decorated @callback / @download_midware allowed
    reg.validate_callback("strict_default_p", None)
    reg.validate_callback("strict_default_p", "parse")
    reg.validate_callback("strict_default_p", "parse_fail")
    reg.validate_midware("strict_default_p", "allowed_mw")

    # Arbitrary undecorated methods blocked by default
    with pytest.raises(DeserializationError):
        reg.validate_callback("strict_default_p", "undecorated_helper")
    with pytest.raises(DeserializationError):
        reg.validate_callback("strict_default_p", "parse_secret")
    with pytest.raises(DeserializationError):
        reg.validate_midware("strict_default_p", "undecorated_helper")

    sink_events = []
    ctx = RuntimeContext(
        RuntimeConfig(
            spider_name="hook_events_test",
            thread_count=1,
            retry=RetryConfig(max_retries=0, retry_delay_seconds=0.0),
            allow_non_durable_callbacks=True,
        ),
        queue=InMemoryLeaseQueue(),
        parser_registry=reg,
        pipelines=[],
        downloader_factory=lambda use_session: _StubDownloader(),
        hook_event_sink=lambda ev: sink_events.append(ev),
    )
    ex = RuntimeExecutor(ctx)
    ex.run_blocking(seed=True)
    assert ex.result is not None
    assert ex.result.execution_status == "succeeded"
    assert ex.result.delivery_status == "partial_failure"
    assert ex.result.succeeded == 1
    assert ex.result.dead == 1
    assert ex.status == "partial_failure"

    recorded = ctx.get_hook_events()
    assert len(recorded) == len(sink_events)
    hook_types = {ev.hook_type for ev in recorded}
    assert {"seed_callback", "post_commit_callback", "exception_request", "failed_request"} <= hook_types

    # Verify secrets inside callback/hook errors were scrubbed in HookEvent
    for ev in recorded:
        assert isinstance(ev, HookEvent)
        dumped = json.dumps(ev.to_dict())
        assert "my_secret_123" not in dumped
        assert "bearer_secret_456" not in dumped


# ===========================================================================
# 7. Classic RequestBuffer multi-batch callback & order preservation
# ===========================================================================


def test_p3_request_buffer_multibatch_partial_failure_preserves_order_and_callbacks(monkeypatch):
    monkeypatch.setattr(setting, "REQUEST_FILTER_ENABLE", False)
    monkeypatch.setattr(request_buffer_mod, "MAX_URL_COUNT", 1)

    zadd_calls = []
    fail_second = {"flag": True}

    class _FlakySecondBatchRedis:
        def zadd(self, table, items, scores):
            zadd_calls.append(len(items))
            if len(zadd_calls) == 2 and fail_second["flag"]:
                raise ConnectionError("batch 2 transient failure")

        def zrem(self, table, items):
            pass

    rb = object.__new__(RequestBuffer)
    rb._stop_event = threading.Event()
    rb._flush_lock = threading.Lock()
    rb._is_adding_to_db = False
    rb._table_request = "demo:z_requests"
    rb._requests_deque = collections.deque()
    rb._del_requests_deque = collections.deque()
    rb._db = _FlakySecondBatchRedis()

    cb_log = []
    cb1 = lambda: cb_log.append("cb1")
    cb2 = lambda: cb_log.append("cb2")

    r1 = Request("https://example.com/1")
    r2 = Request("https://example.com/2")
    r3 = Request("https://example.com/3")
    r4 = Request("https://example.com/4")

    # Batch 1: [r1, cb1, r2] (size 2 > MAX_URL_COUNT=1) -> succeeds
    # Batch 2: [r3, cb2, r4] -> fails on zadd
    for obj in (r1, cb1, r2, r3, cb2, r4):
        rb._requests_deque.append(obj)

    rb.flush()

    # Batch 1's cb1 ran ONCE and was NOT rolled back!
    assert cb_log == ["cb1"]
    # Batch 2 was rolled back preserving EXACT relative order [r3, cb2, r4]
    assert list(rb._requests_deque) == [r3, cb2, r4]

    # Retry after Redis recovers: cb1 MUST NOT execute a second time; cb2 runs once
    fail_second["flag"] = False
    rb.flush()
    assert cb_log == ["cb1", "cb2"]
    assert len(rb._requests_deque) == 0


# ===========================================================================
# 8. Classic ItemBuffer retry rollback & per-instance dedup/redis_db isolation
# ===========================================================================


def test_p3_item_buffer_retry_batch_rollback_and_instance_isolation(monkeypatch):
    monkeypatch.setattr(setting, "ITEM_PIPELINES", [])
    monkeypatch.setattr(setting, "ITEM_FILTER_ENABLE", False)
    monkeypatch.setattr(setting, "EXPORT_DATA_MAX_RETRY_TIMES", 3)
    monkeypatch.setattr(setting, "EXPORT_DATA_MAX_FAILED_TIMES", 100)

    # Part A: AirSpider retry batch survives unexpected exception intact (not lost or mutated)
    saved = []
    attempts = {"n": 0}

    class _FlakyPipe(BasePipeline):
        def save_items(self, table, items):
            attempts["n"] += 1
            if attempts["n"] == 1:
                return False
            saved.extend(items)
            return True

    class _AirItem(Item):
        __table_name__ = "air_tbl"

        def __init__(self, idx):
            self.idx = idx

    air_buf = ItemBuffer(redis_key="air_spider")
    air_buf._pipelines = [_FlakyPipe()]
    air_buf.put_item(_AirItem(1))
    air_buf.put_item(_AirItem(2))
    air_buf.flush()
    assert air_buf.get_items_count() == 1
    assert len(air_buf._get_air_retry_batches()) == 1

    # Inject unexpected exception during retry flush inside __pick_items
    orig_pick = air_buf._ItemBuffer__pick_items

    def _exploding_pick(items, is_update_item=False):
        if items:
            items.pop(0)  # simulate partial consumption before crash!
        raise RuntimeError("unexpected crash mid-pick")

    monkeypatch.setattr(air_buf, "_ItemBuffer__pick_items", _exploding_pick)
    air_buf.flush()

    # Retry batch MUST be restored with ALL 2 items intact!
    assert len(air_buf._get_air_retry_batches()) == 1
    assert len(air_buf._get_air_retry_batches()[0]["items"]) == 2

    # Recover and flush -> both items commit cleanly
    monkeypatch.setattr(air_buf, "_ItemBuffer__pick_items", orig_pick)
    air_buf.flush()
    assert sorted(r["idx"] for r in saved) == [1, 2]
    assert air_buf.get_items_count() == 0

    # Part B: Per-instance dedup and redis_db isolation (zero class-level state pollution)
    created_dedups = []
    created_redises = []

    class _FakeDedup:
        BloomFilter = 1

        def __init__(self, **kwargs):
            self.kwargs = kwargs
            created_dedups.append(self)

    class _FakeRedisDB:
        def __init__(self):
            created_redises.append(self)

    monkeypatch.setattr(setting, "ITEM_FILTER_ENABLE", True)
    monkeypatch.setattr(setting, "REQUEST_FILTER_ENABLE", True)
    monkeypatch.setattr("strider.buffer.item_buffer.Dedup", _FakeDedup)
    monkeypatch.setattr("strider.buffer.item_buffer.RedisDB", _FakeRedisDB)
    monkeypatch.setattr("strider.buffer.request_buffer.Dedup", _FakeDedup)
    monkeypatch.setattr(ItemBuffer, "dedup", None)
    monkeypatch.setattr(ItemBuffer, "_ItemBuffer__redis_db", None)
    monkeypatch.setattr(AirSpiderRequestBuffer, "dedup", None)

    buf1 = ItemBuffer(redis_key="spider_one")
    buf2 = ItemBuffer(redis_key="spider_two")
    assert buf1.dedup is not buf2.dedup
    assert buf1.redis_db is not buf2.redis_db
    assert ItemBuffer.dedup is None
    assert ItemBuffer._ItemBuffer__redis_db is None

    req_buf1 = AirSpiderRequestBuffer(db=MagicMock(), dedup_name="rb_one")
    req_buf2 = AirSpiderRequestBuffer(db=MagicMock(), dedup_name="rb_two")
    assert req_buf1.dedup is not req_buf2.dedup
    assert AirSpiderRequestBuffer.dedup is None


# ===========================================================================
# 9. MemoryDB ignore_max_size=True thread safety & immediate consumer wakeup
# ===========================================================================


def test_p3_memorydb_ignore_max_size_thread_safe_and_wakes_consumer(monkeypatch):
    monkeypatch.setattr(setting, "TASK_MAX_CACHED_SIZE", 2)
    db = MemoryDB()

    # Part A: Blocked consumer in get() wakes up immediately on add(..., ignore_max_size=True)
    received = []
    started = threading.Event()
    wake_elapsed = {}

    def _consumer():
        started.set()
        t0 = time.monotonic()
        item = db.get()
        wake_elapsed["sec"] = time.monotonic() - t0
        received.append(item)

    ct = threading.Thread(target=_consumer)
    ct.start()
    assert started.wait(timeout=1.0)
    time.sleep(0.03)
    db.add((1, "wake_me"), ignore_max_size=True)
    ct.join(timeout=2.0)

    assert received == [(1, "wake_me")]
    assert wake_elapsed["sec"] < 0.35

    # Part B: High-concurrency stress with ignore_max_size=True beyond maxsize
    producers = 4
    per_producer = 150
    total_expected = producers * per_producer
    collected = []
    col_lock = threading.Lock()
    done_producing = threading.Event()
    errors = []

    def _prod(pid):
        try:
            for i in range(per_producer):
                db.add((i % 10, f"p{pid}-{i}"), ignore_max_size=True)
        except Exception as exc:
            errors.append(exc)

    def _cons():
        try:
            while True:
                item = db.get()
                if item is not None:
                    with col_lock:
                        collected.append(item)
                        if len(collected) >= total_expected:
                            return
                elif done_producing.is_set():
                    with col_lock:
                        if len(collected) >= total_expected:
                            return
        except Exception as exc:
            errors.append(exc)

    c_threads = [threading.Thread(target=_cons) for _ in range(2)]
    p_threads = [threading.Thread(target=_prod, args=(p,)) for p in range(producers)]
    for t in c_threads + p_threads:
        t.start()
    for t in p_threads:
        t.join(timeout=5.0)
    done_producing.set()
    for t in c_threads:
        t.join(timeout=5.0)

    assert errors == []
    assert len(collected) == total_expected
    assert len(set(collected)) == total_expected


# ===========================================================================
# 10. Security residuals: Item.__repr__, SecretRef, RedactedException,
#     Queue last_error redaction & QueueFieldEncryptor AEAD encryption
# ===========================================================================


def test_p3_security_residuals_item_repr_queue_last_error_and_field_encryption():
    # 1. Item.__repr__ redacts sensitive fields while keeping benign fields
    class _AccountItem(Item):
        __table_name__ = "accounts"

    item = _AccountItem(
        username="alice",
        password="my_db_password_99",
        access_token="tok_super_secret",
        cookie="sid=raw_cookie_val",
        url="https://user:urlpass@example.com/api?api_key=k_secret&page=1",
    )
    rep = repr(item)
    assert "alice" in rep
    assert "my_db_password_99" not in rep
    assert "tok_super_secret" not in rep
    assert "raw_cookie_val" not in rep
    assert "urlpass" not in rep
    assert "k_secret" not in rep

    # 2. SecretRef & RedactedException
    secret = SecretRef("super_secret_api_key", name="api")
    assert "super_secret_api_key" not in repr(secret)
    assert "super_secret_api_key" not in str(secret)
    assert redact_value({"k": secret}) == {"k": "***"}
    assert secret.reveal() == "super_secret_api_key"

    red_exc = RedactedException(
        RuntimeError("auth failed Authorization: Bearer eyJ_secret_jwt password=pw123")
    )
    assert "eyJ_secret_jwt" not in str(red_exc)
    assert "pw123" not in str(red_exc)

    # 3. Queue V2 last_error automatically scrubs credentials
    q = InMemoryLeaseQueue()
    q.enqueue("req_sec_err", '{"schema_version":2,"url":"https://example.com"}', max_retries=0)
    lease = q.claim("w1", lease_seconds=5.0)[0]
    q.nack(
        lease.request_id,
        lease.lease_token,
        error="Failed redis://admin:s3cr3t@10.0.0.1:6379 Bearer top_jwt_tok",
        force_dead=True,
    )
    dls = q.get_dead_letters()
    assert len(dls) == 1
    assert "s3cr3t" not in dls[0].last_error
    assert "top_jwt_tok" not in dls[0].last_error

    # 4. QueueFieldEncryptor AEAD encryption + fail-closed + key rotation + Runtime end-to-end
    old_key = QueueFieldEncryptor.generate_key()
    new_key = QueueFieldEncryptor.generate_key()
    enc_old = QueueFieldEncryptor(SecretRef(old_key, name="old_k"))
    enc_rotated = QueueFieldEncryptor([new_key, old_key])
    enc_wrong = QueueFieldEncryptor(QueueFieldEncryptor.generate_key())

    req = Request(
        "https://example.com/private",
        method="POST",
        headers={"Authorization": "Bearer live_jwt_xyz", "X-Normal": "v1"},
        cookies={"sessionid": "cookie_secret_abc"},
        data=b"\x00raw_secret_bytes",
        json={"secret_payload": "hidden_json_val"},
        auth=("alice", "http_basic_pass"),
        proxy_auth=("puser", "proxy_pass_777"),
        proxies={"https": "http://u:proxy_url_pw@proxy.local:8080"},
    )
    encoded = serialize_request_v2(
        req, request_id="req_enc_1", run_id="run_enc_1", field_encryptor=enc_old
    )
    for leaked in (
        "live_jwt_xyz",
        "cookie_secret_abc",
        "raw_secret_bytes",
        "hidden_json_val",
        "http_basic_pass",
        "proxy_pass_777",
        "proxy_url_pw",
    ):
        assert leaked not in encoded

    # Fail-closed without encryptor or with wrong key
    with pytest.raises(DeserializationError):
        deserialize_request_v2(encoded)
    with pytest.raises(DeserializationError):
        deserialize_request_v2(encoded, field_encryptor=enc_wrong)

    # Seamless decryption with rotated [new_key, old_key]
    restored = deserialize_request_v2(encoded, field_encryptor=enc_rotated)
    assert restored.requests_kwargs["headers"] == {
        "Authorization": "Bearer live_jwt_xyz",
        "X-Normal": "v1",
    }
    assert restored.requests_kwargs["cookies"] == {"sessionid": "cookie_secret_abc"}
    assert restored.requests_kwargs["data"] == b"\x00raw_secret_bytes"
    assert restored.requests_kwargs["json"] == {"secret_payload": "hidden_json_val"}
    assert restored.requests_kwargs["auth"] == ("alice", "http_basic_pass")
    assert restored.requests_kwargs["proxy_auth"] == ("puser", "proxy_pass_777")
    assert restored.requests_kwargs["proxies"] == {
        "https": "http://u:proxy_url_pw@proxy.local:8080"
    }

    # End-to-end RuntimeContext with field_encryptor keeps Queue payload encrypted at rest
    seen_headers = []

    class _EncParser(BaseParser):
        name = "enc_p"

        def start_requests(self):
            yield Request(
                "https://example.com/secret",
                headers={"Authorization": "Bearer e2e_secret_99"},
                cookies={"sid": "e2e_cookie_88"},
            )

        def parse(self, request, response):
            seen_headers.append(
                (
                    request.requests_kwargs.get("headers"),
                    request.requests_kwargs.get("cookies"),
                )
            )
            return []

    enc_q = InMemoryLeaseQueue(field_encryptor=enc_rotated)
    raw_enqueued = []
    orig_enqueue = enc_q.enqueue

    def _spy_enqueue(request_id, payload_json, **kwargs):
        raw_enqueued.append(payload_json)
        return orig_enqueue(request_id, payload_json, **kwargs)

    enc_q.enqueue = _spy_enqueue

    ctx_enc = RuntimeContext(
        RuntimeConfig(spider_name="enc_e2e", thread_count=1),
        queue=enc_q,
        parser_registry=ParserRegistry([_EncParser()]),
        pipelines=[],
        downloader_factory=lambda use_session: _StubDownloader(),
        field_encryptor=enc_rotated,
    )
    ex_enc = RuntimeExecutor(ctx_enc)
    ex_enc.run_blocking(seed=True)
    assert ex_enc.status == "succeeded"
    assert len(raw_enqueued) == 1
    assert "e2e_secret_99" not in raw_enqueued[0]
    assert "e2e_cookie_88" not in raw_enqueued[0]
    assert seen_headers == [
        ({"Authorization": "Bearer e2e_secret_99"}, {"sid": "e2e_cookie_88"})
    ]
