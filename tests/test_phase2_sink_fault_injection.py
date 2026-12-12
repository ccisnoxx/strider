# -*- coding: utf-8 -*-
"""
Phase 2 data-correctness, compatibility, and deterministic fault-injection tests:
- FI-07: Queued vs in-flight Sink timeout, cooperative deadline/cancel, delivery_guarantee routing
- FI-08: Progress persistence failures (bounded local retry, no swallowed exception,
         Uncertainty store on InMemory / real Redis Lua / PartitionedQueue, reconciliation)
- FI-09: pipeline_factory unified inside _SinkRouter (timeout, circuit breaker, concurrency, close)
- FI-10: Static pipeline_routes, default MigrationError on legacy item.pipelines,
         bounded LRU pool under 100,000 ephemeral legacy Pipeline instances
- FI-11: Stable order-independent pipeline_id, pipeline_config_version, duplicate rejection,
         and require_idempotent_sinks admission control
- FI-12: Shared ID length boundaries (run_id <= 64, request_id <= 128, pipeline_id <= 255)
"""

import shutil
import socket
import subprocess
import tempfile
import threading
import time
import warnings
from unittest.mock import MagicMock

import pytest
import redis

from strider import (
    BaseParser,
    InMemoryTaskSource,
    Item,
    MigrationError,
    PartitionedQueueBackend,
    Request,
    Response,
    SinkCommitResult,
    SinkCommitStatus,
    SinkCommitUncertaintyError,
    SinkInFlightTimeoutError,
    TaskSpider,
    UncertaintyRecord,
)
from strider.core.runtime import (
    PipelineConfig,
    RetryConfig,
    RuntimeConfig,
    RuntimeContext,
    RuntimeExecutor,
    SinkCircuitOpenError,
    SinkTimeoutError,
    resolve_pipeline_id,
)
from strider.core.serialization import ParserRegistry
from strider.pipelines import (
    BasePipeline,
    DELIVERY_GUARANTEE_AT_LEAST_ONCE,
    DELIVERY_GUARANTEE_NATIVE_IDEMPOTENT,
    DELIVERY_GUARANTEE_TRANSACTIONAL,
    resolve_delivery_guarantee,
)
from strider.pipelines.mysql_pipeline import MysqlPipeline
from strider.pipelines.receipt import (
    CommitResult,
    InMemoryReceiptStore,
    MysqlReceiptStore,
    SinkExecutionContext,
    TransactionalPipeline,
    get_sink_execution_context,
    sink_execution_context,
)
from strider.queue.base import (
    InMemoryLeaseQueue,
    QueueGovernanceConfig,
    QueueLimitError,
    QueueState,
)
from strider.queue.redis_lease import RedisLeaseQueue


class StubDownloader:
    manages_transport_defaults = True

    def open(self, ctx=None):
        pass

    def download(self, request):
        return Response(url=request.url, status_code=200, content=b"ok")

    def close(self, response=None):
        pass


class SimpleItem(Item):
    __table_name__ = "p2_items"

    def __init__(self, key, val, *, routes=None):
        self.key = key
        self.val = val
        if routes is not None:
            self.pipeline_routes = routes


class RecordingAtLeastOncePipe(BasePipeline):
    def __init__(self, pipeline_id="rec_alo"):
        self.pipeline_id = pipeline_id
        self.rows = []
        self.closed = False

    def save_items(self, table, items):
        for row in items:
            self.rows.append((table, dict(row)))
        return True

    def close(self):
        self.closed = True


class NativeIdempotentPipe(BasePipeline):
    """Simulated external Sink with target-system native idempotency key deduplication."""

    def __init__(self, pipeline_id="native_idem", *, on_write=None):
        self.pipeline_id = pipeline_id
        self._on_write = on_write
        self._seen_keys = set()
        self.rows = []
        self.write_calls = 0
        self.closed = False

    def save_items(self, table, items):
        raise AssertionError("Native idempotent sink must use write_with_idempotency_keys")

    def write_with_idempotency_keys(
        self,
        table,
        items,
        *,
        idempotency_keys,
        execution_context,
        operation="save",
        update_keys=(),
    ):
        self.write_calls += 1
        if self._on_write is not None:
            self._on_write(self.write_calls, execution_context)
        for key, row in zip(idempotency_keys, items):
            if key in self._seen_keys:
                continue
            self._seen_keys.add(key)
            self.rows.append((table, dict(row)))
        return True

    def close(self):
        self.closed = True


@pytest.fixture(scope="module")
def local_redis_p2():
    redis_bin = shutil.which("redis-server")
    if not redis_bin:
        pytest.skip("redis-server not installed")
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()

    tmpdir = tempfile.mkdtemp(prefix="strider_p2_redis_")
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
        pytest.fail("Failed starting local redis-server for Phase 2 tests")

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
# 1. FI-07: Queued vs In-Flight Sink Timeout, Cooperative Cancel & MysqlPipeline
# ===========================================================================


def test_fi07_in_flight_timeout_routes_by_delivery_guarantee_and_queued_timeout_retries():
    # A. Non-idempotent (at_least_once) Sink: in-flight timeout followed by late external commit
    #    MUST pause automatic retry (park in UNCERTAIN) and NEVER double-write!
    entered = threading.Event()
    release = threading.Event()
    saw_cancel = threading.Event()
    alo_rows = []
    alo_calls = [0]

    class SlowLateCommitPipe(BasePipeline):
        pipeline_id = "slow_alo"

        def save_items(self, table, items):
            alo_calls[0] += 1
            ctx = get_sink_execution_context()
            entered.set()
            # Wait until caller times out and sets cancel_event
            if ctx is not None and ctx.cancel_event is not None:
                if ctx.cancel_event.wait(timeout=2.0):
                    saw_cancel.set()
            release.wait(timeout=2.0)
            # Simulate external DB actually committing AFTER caller gave up!
            alo_rows.extend(items)
            return True

    class SingleItemParser(BaseParser):
        def start_requests(self):
            yield Request("https://example.com/fi07-alo", request_id="req_fi07_alo")

        def parse(self, request, response):
            yield SimpleItem("k1", "v1")

    q_alo = InMemoryLeaseQueue()
    hook_events = []
    ctx_alo = RuntimeContext(
        RuntimeConfig(
            spider_name="fi07_alo",
            thread_count=1,
            retry=RetryConfig(max_retries=3, retry_delay_seconds=0.0, lease_seconds=30.0),
            pipeline=PipelineConfig(
                sink_timeout_seconds=0.10,
                circuit_breaker_failure_threshold=10,
                sink_close_timeout_seconds=2.0,
            ),
        ),
        queue=q_alo,
        parser_registry=ParserRegistry([SingleItemParser()]),
        pipelines=[SlowLateCommitPipe()],
        downloader_factory=lambda use_session: StubDownloader(),
        hook_event_sink=hook_events.append,
    )

    def _release_after_cancel():
        assert entered.wait(timeout=2.0)
        assert saw_cancel.wait(timeout=2.0)
        release.set()

    rel_thread = threading.Thread(target=_release_after_cancel)
    rel_thread.start()
    RuntimeExecutor(ctx_alo).run_blocking(seed=True)
    rel_thread.join(timeout=2.0)

    # External write happened ONCE; automatic retry was PAUSED (parked in UNCERTAIN, NOT retried!)
    assert saw_cancel.is_set()
    assert alo_calls[0] == 1
    assert alo_rows == [{"key": "k1", "val": "v1"}]
    assert ctx_alo.uncertain_count == 1
    assert q_alo.stats().uncertain == 1
    assert q_alo.stats().dead == 0
    assert q_alo.get_request_state("req_fi07_alo") == QueueState.UNCERTAIN
    uncertains = q_alo.get_uncertainties()
    assert len(uncertains) == 1
    assert uncertains[0].in_flight_timeout is True
    assert uncertains[0].pipeline_id == "default:slow_alo"
    assert any(ev.hook_type == "sink_commit_uncertainty" for ev in hook_events)

    # Operator confirms external commit succeeded -> mark_completed settles to SUCCEEDED!
    assert q_alo.resolve_uncertainty("req_fi07_alo", action="mark_completed") is True
    assert q_alo.stats().uncertain == 0
    assert q_alo.get_request_state("req_fi07_alo") == QueueState.SUCCEEDED

    # B. Native-idempotent Sink: in-flight timeout followed by late external commit
    #    MUST record audit event AND safely NACK-retry without creating duplicate rows!
    idem_entered = threading.Event()
    idem_release = threading.Event()

    def _slow_first_write(call_num, exec_ctx):
        if call_num == 1:
            idem_entered.set()
            if exec_ctx.cancel_event is not None:
                exec_ctx.cancel_event.wait(timeout=2.0)
            idem_release.wait(timeout=2.0)

    idem_pipe = NativeIdempotentPipe("slow_idem", on_write=_slow_first_write)
    assert (
        resolve_delivery_guarantee(idem_pipe) == DELIVERY_GUARANTEE_NATIVE_IDEMPOTENT
    )

    class IdemParser(BaseParser):
        def start_requests(self):
            yield Request("https://example.com/fi07-idem", request_id="req_fi07_idem")

        def parse(self, request, response):
            yield SimpleItem("k_idem", "v_idem")

    q_idem = InMemoryLeaseQueue()
    idem_events = []
    ctx_idem = RuntimeContext(
        RuntimeConfig(
            spider_name="fi07_idem",
            thread_count=1,
            retry=RetryConfig(max_retries=3, retry_delay_seconds=0.0, lease_seconds=30.0),
            pipeline=PipelineConfig(
                sink_timeout_seconds=0.10,
                circuit_breaker_failure_threshold=10,
                sink_close_timeout_seconds=2.0,
            ),
        ),
        queue=q_idem,
        parser_registry=ParserRegistry([IdemParser()]),
        pipelines=[idem_pipe],
        downloader_factory=lambda use_session: StubDownloader(),
        hook_event_sink=idem_events.append,
    )

    def _release_idem():
        assert idem_entered.wait(timeout=2.0)
        time.sleep(0.05)
        idem_release.set()

    t_rel = threading.Thread(target=_release_idem)
    t_rel.start()
    RuntimeExecutor(ctx_idem).run_blocking(seed=True)
    t_rel.join(timeout=2.0)

    # Task converged to SUCCEEDED with ZERO duplicates despite in-flight timeout!
    assert q_idem.stats().uncertain == 0
    assert q_idem.stats().dead == 0
    assert q_idem.get_request_state("req_fi07_idem") == QueueState.SUCCEEDED
    assert idem_pipe.rows == [("p2_items", {"key": "k_idem", "val": "v_idem"})]
    assert any(ev.hook_type == "sink_commit_uncertainty" for ev in idem_events)

    # C. Queued timeout (writer NEVER invoked) raises plain SinkTimeoutError, NOT Uncertainty!
    block_first = threading.Event()
    first_entered = threading.Event()
    queued_written = []

    class BlockFirstPipe(BasePipeline):
        pipeline_id = "block_first"

        def save_items(self, table, items):
            if items[0]["key"] == "blocker":
                first_entered.set()
                block_first.wait(timeout=2.0)
            queued_written.append(items[0]["key"])
            return True

    q_queued = InMemoryLeaseQueue()
    ctx_q = RuntimeContext(
        RuntimeConfig(
            spider_name="fi07_queued",
            pipeline=PipelineConfig(
                sink_timeout_seconds=0.10,
                sink_queue_maxsize=2,
                circuit_breaker_failure_threshold=10,
                sink_close_timeout_seconds=2.0,
            ),
        ),
        queue=q_queued,
        pipelines=[BlockFirstPipe()],
    )
    blocker_exc = []
    t_block = threading.Thread(
        target=lambda: _capture_exc(
            blocker_exc,
            lambda: ctx_q.commit_items(
                [SimpleItem("blocker", "1")],
                request_id="req_block",
                lease_token="",
                committed_pipelines=set(),
            ),
        )
    )
    t_block.start()
    try:
        assert first_entered.wait(timeout=2.0)
        # The callers share a timeout but may wake in either order. Keep the
        # writer blocked until both callers have observed their own deadlines.
        with pytest.raises(SinkTimeoutError) as exc_info:
            ctx_q.commit_items(
                [SimpleItem("queued_item", "2")],
                request_id="req_queued",
                lease_token="",
                committed_pipelines=set(),
            )
        assert not isinstance(exc_info.value, SinkCommitUncertaintyError)
        t_block.join(timeout=2.0)
        assert len(blocker_exc) == 1 and isinstance(blocker_exc[0], SinkInFlightTimeoutError)
    finally:
        block_first.set()
        ctx_q.close()
    assert "queued_item" not in queued_written

    # D. MysqlPipeline cooperative cancellation & socket timeout bounding
    fake_db = MagicMock()
    mpipe = MysqlPipeline(db=fake_db, pipeline_id="mysql_coop")
    cancel_ev = threading.Event()
    cancel_ev.set()
    with sink_execution_context(
        run_id="r_coop",
        request_id="req_coop",
        fencing_token=1,
        deadline=time.monotonic() + 10.0,
        cancel_event=cancel_ev,
    ):
        with pytest.raises(TimeoutError, match="cancel_event"):
            mpipe.save_items("orders", [{"id": 1}])
        with pytest.raises(TimeoutError, match="cancel_event"):
            mpipe.update_items("orders", [{"id": 1}], update_keys=("id",))
    assert fake_db.add_batch.call_count == 0

    # Expired deadline before commit_with_receipts raises TimeoutError without opening tx
    fake_store = MagicMock(spec=MysqlReceiptStore)
    expired_ctx = SinkExecutionContext(
        run_id="r_coop",
        request_id="req_coop",
        fencing_token=1,
        deadline=time.monotonic() - 1.0,
    )
    with pytest.raises(TimeoutError, match="deadline exceeded"):
        mpipe.commit_with_receipts(
            "orders",
            [{"id": 1}],
            operation="save",
            execution_context=expired_ctx,
            receipt_store=fake_store,
            pipeline_name="default:mysql_coop",
            item_keys=["k1"],
        )
    assert fake_store.execute_batch_in_transaction.call_count == 0

    # Live socket timeout is bounded to remaining deadline and restored in finally
    timeout_history = []

    class FakeSocket:
        def __init__(self):
            self._t = 30.0

        def gettimeout(self):
            return self._t

        def settimeout(self, val):
            timeout_history.append(val)
            self._t = val

    fake_conn = MagicMock()
    fake_conn._sock = FakeSocket()
    fake_cursor = MagicMock()

    def _run_biz(
        *, run_id, request_id, item_keys, pipeline_name, fencing_token, business_fn
    ):
        business_fn(fake_conn, fake_cursor, [0])
        return "committed", [0]

    fake_store.execute_batch_in_transaction.side_effect = _run_biz
    active_ctx = SinkExecutionContext(
        run_id="r_coop",
        request_id="req_coop",
        fencing_token=1,
        deadline=time.monotonic() + 0.5,
    )
    cres = mpipe.commit_with_receipts(
        "orders",
        [{"id": 1}],
        operation="save",
        execution_context=active_ctx,
        receipt_store=fake_store,
        pipeline_name="default:mysql_coop",
        item_keys=["k1"],
    )
    assert cres.ok is True
    assert len(timeout_history) == 2
    assert 0.05 <= timeout_history[0] <= 0.6
    assert timeout_history[1] == 30.0


def _capture_exc(holder, fn):
    try:
        fn()
    except Exception as exc:
        holder.append(exc)


# ===========================================================================
# 2. FI-08: Progress Persistence Failure -> Bounded Retry + Uncertainty Store
# ===========================================================================


def test_fi08_progress_persist_failure_never_swallowed_and_reconciles_cleanly(
    local_redis_p2,
):
    port, client = local_redis_p2
    client.flushdb()

    # A. Transient record_pipeline_committed failure succeeds on local retry -> ACKed!
    class TransientProgressQueue(InMemoryLeaseQueue):
        def __init__(self, fail_times: int):
            super().__init__()
            self.fail_times = fail_times
            self.prog_calls = 0

        def record_pipeline_committed(self, request_id, pipeline_id, *, lease_token=None):
            self.prog_calls += 1
            if self.prog_calls <= self.fail_times:
                raise RuntimeError("transient Redis blip")
            return super().record_pipeline_committed(
                request_id, pipeline_id, lease_token=lease_token
            )

    class SimpleParser(BaseParser):
        def start_requests(self):
            yield Request("https://example.com/fi08", request_id="req_fi08_1")

        def parse(self, request, response):
            yield SimpleItem("p1", "ok")

    q_transient = TransientProgressQueue(fail_times=1)
    pipe_ok = RecordingAtLeastOncePipe("transient_pipe")
    ctx_t = RuntimeContext(
        RuntimeConfig(
            spider_name="fi08_transient",
            pipeline=PipelineConfig(
                progress_persist_retries=2, progress_persist_backoff_seconds=0.01
            ),
        ),
        queue=q_transient,
        parser_registry=ParserRegistry([SimpleParser()]),
        pipelines=[pipe_ok],
        downloader_factory=lambda use_session: StubDownloader(),
    )
    RuntimeExecutor(ctx_t).run_blocking(seed=True)
    assert q_transient.prog_calls == 2
    assert q_transient.get_request_state("req_fi08_1") == QueueState.SUCCEEDED
    assert len(pipe_ok.rows) == 1

    # B. Persistent progress failure on at_least_once Sink:
    #    NEVER swallowed, NEVER ACKed -> parked in UNCERTAIN -> replay reconciles cleanly!
    q_perm = TransientProgressQueue(fail_times=3)  # fails all 3 local attempts (1 + 2 retries)
    pipe_alo = RecordingAtLeastOncePipe("perm_alo")
    ctx_p = RuntimeContext(
        RuntimeConfig(
            spider_name="fi08_perm_alo",
            retry=RetryConfig(max_retries=5, retry_delay_seconds=0.0, lease_seconds=30.0),
            pipeline=PipelineConfig(
                progress_persist_retries=2, progress_persist_backoff_seconds=0.01
            ),
        ),
        queue=q_perm,
        parser_registry=ParserRegistry([SimpleParser()]),
        pipelines=[pipe_alo],
        downloader_factory=lambda use_session: StubDownloader(),
    )
    RuntimeExecutor(ctx_p).run_blocking(seed=True)
    assert q_perm.prog_calls == 3
    assert q_perm.get_request_state("req_fi08_1") == QueueState.UNCERTAIN
    assert q_perm.stats().uncertain == 1
    assert q_perm.stats().dead == 0
    assert len(pipe_alo.rows) == 1  # Auto-retry PAUSED!
    recs = q_perm.get_uncertainties()
    assert len(recs) == 1
    assert recs[0].pipeline_id == "default:perm_alo"
    assert recs[0].table == "p2_items"
    assert recs[0].in_flight_timeout is False
    assert recs[0].payload is not None

    # Operator resolves via "replay" once backend is healthy
    assert q_perm.resolve_uncertainty("req_fi08_1", action="replay") is True
    assert q_perm.get_request_state("req_fi08_1") == QueueState.READY
    ctx_p2 = RuntimeContext(
        RuntimeConfig(spider_name="fi08_perm_alo_replay"),
        queue=q_perm,
        parser_registry=ParserRegistry([SimpleParser()]),
        pipelines=[pipe_alo],
        downloader_factory=lambda use_session: StubDownloader(),
        run_id=ctx_p.run_id,
    )
    RuntimeExecutor(ctx_p2).run_blocking(seed=False)
    assert q_perm.get_request_state("req_fi08_1") == QueueState.SUCCEEDED
    assert q_perm.stats().uncertain == 0

    # Also verify structured commit_items_result() returns SinkCommitResult directly
    q_direct = TransientProgressQueue(fail_times=5)
    q_direct.enqueue("req_direct_u", '{"url":"https://example.com/du"}')
    direct_lease = q_direct.claim("dw1", lease_seconds=10.0, count=1)[0]
    ctx_direct = RuntimeContext(
        RuntimeConfig(
            spider_name="fi08_direct_res",
            pipeline=PipelineConfig(
                progress_persist_retries=1, progress_persist_backoff_seconds=0.01
            ),
        ),
        queue=q_direct,
        pipelines=[RecordingAtLeastOncePipe("direct_alo")],
    )
    try:
        res_u = ctx_direct.commit_items_result(
            [SimpleItem("d1", "v1")],
            request_id=direct_lease.request_id,
            lease_token=direct_lease.lease_token,
            committed_pipelines=set(),
            lease=direct_lease,
        )
        assert isinstance(res_u, SinkCommitResult)
        assert res_u.status == SinkCommitStatus.COMMITTED_BUT_PROGRESS_UNKNOWN
        assert res_u.in_flight_timeout is False
        assert res_u.delivery_guarantee == DELIVERY_GUARANTEE_AT_LEAST_ONCE
    finally:
        ctx_direct.close()

    # C. Persistent progress failure on native_idempotent Sink -> NACK retries cleanly with 0 duplicates!
    q_idem = TransientProgressQueue(fail_times=3)
    idem_pipe = NativeIdempotentPipe("perm_idem")
    ctx_i = RuntimeContext(
        RuntimeConfig(
            spider_name="fi08_perm_idem",
            retry=RetryConfig(max_retries=3, retry_delay_seconds=0.0, lease_seconds=30.0),
            pipeline=PipelineConfig(
                progress_persist_retries=2, progress_persist_backoff_seconds=0.01
            ),
        ),
        queue=q_idem,
        parser_registry=ParserRegistry([SimpleParser()]),
        pipelines=[idem_pipe],
        downloader_factory=lambda use_session: StubDownloader(),
    )
    RuntimeExecutor(ctx_i).run_blocking(seed=True)
    assert q_idem.get_request_state("req_fi08_1") == QueueState.SUCCEEDED
    assert q_idem.stats().uncertain == 0
    assert idem_pipe.write_calls == 2
    assert idem_pipe.rows == [("p2_items", {"key": "p1", "val": "ok"})]

    # D. Real RedisLeaseQueue AND PartitionedQueueBackend atomic Uncertainty Lua lifecycle
    rq = RedisLeaseQueue("p2_uncertain_q", host="127.0.0.1", port=port)
    try:
        rq.enqueue("req_ru_1", '{"url":"https://example.com/ru1"}')
        rq.enqueue("req_ru_2", '{"url":"https://example.com/ru2"}')
        l1, l2 = rq.claim("w1", lease_seconds=0.2, count=2)
        u1 = UncertaintyRecord(
            run_id="run_ru",
            request_id=l1.request_id,
            pipeline_id="default:p_a",
            progress_key="pk_1",
            table="orders",
            chunk_digest="abc123",
            reason="progress write lost",
        )
        # Wrong token rejected atomically
        assert rq.record_uncertainty(l1.request_id, "wrong_tok", u1) is False
        assert rq.record_uncertainty(l1.request_id, l1.lease_token, u1) is True
        assert rq.get_request_state(l1.request_id) == QueueState.UNCERTAIN
        assert rq.stats().uncertain == 1
        assert rq.stats().processing == 1

        # Wait past lease expiry -> reaper reclaims l2, MUST NOT touch uncertain l1!
        time.sleep(0.3)
        requeued, dead = rq.reap_expired(limit=10)
        assert requeued == 1 and dead == 0
        assert rq.get_request_state(l1.request_id) == QueueState.UNCERTAIN

        got = rq.get_uncertainties()
        assert len(got) == 1 and got[0].request_id == l1.request_id
        assert got[0].payload == '{"url":"https://example.com/ru1"}'
        assert got[0].pipeline_id == "default:p_a"

        # Resolve via replay -> moves back to READY
        assert rq.resolve_uncertainty(l1.request_id, action="replay") is True
        assert rq.get_request_state(l1.request_id) == QueueState.READY
        assert rq.stats().uncertain == 0

        # Park again and resolve via mark_completed -> SUCCEEDED tombstone!
        l_again = rq.claim("w2", lease_seconds=5.0, count=2)
        target_l = [x for x in l_again if x.request_id == l1.request_id][0]
        assert rq.record_uncertainty(target_l.request_id, target_l.lease_token, u1) is True
        assert rq.resolve_uncertainty(l1.request_id, action="mark_completed") is True
        assert rq.get_request_state(l1.request_id) == QueueState.SUCCEEDED
        assert rq.stats().uncertain == 0
    finally:
        rq.close()

    # PartitionedQueueBackend delegates Uncertainty cleanly across shards
    pq = PartitionedQueueBackend.in_memory(num_partitions=3, enable_priority_fairness=True)
    pq.enqueue("req_pu_1", '{"url":"https://example.com/pu1"}', priority=10)
    pl = pq.claim("pw1", lease_seconds=5.0, count=1)[0]
    pu = UncertaintyRecord(
        run_id="run_pu",
        request_id="req_pu_1",
        pipeline_id="default:p_part",
        progress_key="pk_part",
        table="orders",
        chunk_digest="dig",
        reason="partition progress fail",
    )
    assert pq.record_uncertainty("req_pu_1", pl.lease_token, pu) is True
    assert pq.get_request_state("req_pu_1") == QueueState.UNCERTAIN
    assert pq.stats().uncertain == 1
    assert len(pq.get_uncertainties()) == 1
    assert pq.resolve_uncertainty("req_pu_1", action="mark_completed") is True
    assert pq.get_request_state("req_pu_1") == QueueState.SUCCEEDED
    assert pq.stats().uncertain == 0

    # E. TaskSpider stops retrying source task when request enters UNCERTAIN
    ts_src = InMemoryTaskSource([{"id": "ts_u1", "url": "https://example.com/tsu1"}])
    ts_q = TransientProgressQueue(fail_times=10)
    ts_pipe = RecordingAtLeastOncePipe("ts_alo")

    class UncertainTaskSpider(TaskSpider):
        __custom_setting__ = dict(ITEM_PIPELINES=[])

        def start_requests(self, task):
            yield Request(task["url"])

        def parse(self, request, response):
            yield SimpleItem("t1", "v1")

    tsp = UncertainTaskSpider(
        task_source=ts_src,
        queue=ts_q,
        pipelines=[ts_pipe],
        check_task_interval=0.01,
        downloader_factory=lambda use_session: StubDownloader(),
    )
    tsp.run()
    assert ts_q.stats().uncertain == 1
    assert ts_src.get_state("ts_u1") == -1
    assert len(ts_pipe.rows) == 1


# ===========================================================================
# 3. FI-09: pipeline_factory Unified Inside _SinkRouter
# ===========================================================================


def test_fi09_pipeline_factory_unified_in_sink_router_with_timeout_breaker_and_close():
    created_pipes = []
    hang_entered = threading.Event()
    hang_release = threading.Event()
    fail_mode = {"hang": True}

    class FactoryPipe(BasePipeline):
        pipeline_id = "factory_primary"

        def __init__(self, slot_num):
            self.slot_num = slot_num
            self.rows = []
            self.closed = False

        def save_items(self, table, items):
            if fail_mode["hang"]:
                hang_entered.set()
                hang_release.wait(timeout=2.0)
                return False
            self.rows.extend(items)
            return True

        def close(self):
            self.closed = True

    def _make_factory_pipes():
        p = FactoryPipe(len(created_pipes))
        created_pipes.append(p)
        return [p]

    healthy_route_pipe = RecordingAtLeastOncePipe("healthy_side")
    cfg = RuntimeConfig(
        spider_name="fi09_factory",
        thread_count=2,
        pipeline=PipelineConfig(
            sink_concurrency=2,
            sink_timeout_seconds=0.10,
            circuit_breaker_failure_threshold=2,
            circuit_breaker_recovery_seconds=5.0,
            sink_close_timeout_seconds=1.0,
        ),
    )
    ctx = RuntimeContext(
        cfg,
        queue=InMemoryLeaseQueue(),
        pipeline_factory=_make_factory_pipes,
        pipeline_routes={"healthy": [healthy_route_pipe]},
    )
    # 2 slot pipelines created upfront and registered in _SinkRouter!
    assert len(created_pipes) == 2
    assert len(ctx.sink_health()) == 3  # 2 factory slots + 1 healthy route

    # Hung factory pipeline times out via _SinkRouter (does NOT hang ParserWorker forever)
    # Use the SAME request_id twice to hit the same slot and trip its breaker OPEN
    with pytest.raises(SinkTimeoutError):
        ctx.commit_items(
            [SimpleItem("f1", "1")],
            request_id="req_factory_slot",
            lease_token="",
            committed_pipelines=set(),
        )
    # Healthy side route remains completely unaffected while factory sink is blocked!
    t0 = time.monotonic()
    assert (
        ctx.commit_items(
            [SimpleItem("h1", "ok", routes="healthy")],
            request_id="req_healthy_1",
            lease_token="",
            committed_pipelines=set(),
        )
        is True
    )
    assert time.monotonic() - t0 < 0.08
    assert healthy_route_pipe.rows == [("p2_items", {"key": "h1", "val": "ok"})]

    # Second timeout on same slot opens circuit breaker -> third fails fast with SinkCircuitOpenError
    with pytest.raises(SinkTimeoutError):
        ctx.commit_items(
            [SimpleItem("f2", "2")],
            request_id="req_factory_slot",
            lease_token="",
            committed_pipelines=set(),
        )
    t_cb = time.monotonic()
    with pytest.raises(SinkCircuitOpenError):
        ctx.commit_items(
            [SimpleItem("f3", "3")],
            request_id="req_factory_slot",
            lease_token="",
            committed_pipelines=set(),
        )
    assert time.monotonic() - t_cb < 0.05

    hang_release.set()
    ctx.close()
    assert all(p.closed for p in created_pipes)
    assert healthy_route_pipe.closed is True

    # Also verify TaskSpider with pipeline_factory commits BOTH seed items and parse items via _SinkRouter
    ts_created = []

    class RecordingFactoryPipe(BasePipeline):
        pipeline_id = "ts_factory_p"

        def __init__(self):
            self.rows = []
            self.closed = False

        def save_items(self, table, items):
            self.rows.extend(items)
            return True

        def close(self):
            self.closed = True

    def _ts_factory():
        p = RecordingFactoryPipe()
        ts_created.append(p)
        return [p]

    class FactoryTaskSpider(TaskSpider):
        __custom_setting__ = dict(ITEM_PIPELINES=[])

        def start_requests(self, task):
            yield SimpleItem(task["id"], "seed")
            yield Request(task["url"], tid=task["id"])

        def parse(self, request, response):
            yield SimpleItem(request.tid, "parsed")

    ts_src = InMemoryTaskSource([{"id": "ft1", "url": "https://example.com/ft1"}])
    sp = FactoryTaskSpider(
        task_source=ts_src,
        queue_backend="memory",
        pipeline_factory=_ts_factory,
        sink_concurrency=1,
        check_task_interval=0.01,
        downloader_factory=lambda use_session: StubDownloader(),
    )
    sp.run()
    assert len(ts_created) == 1
    assert ts_created[0].closed is True
    assert sorted(r["val"] for r in ts_created[0].rows) == ["parsed", "seed"]
    assert ts_src.get_state("ft1") == 1


# ===========================================================================
# 4. FI-10: Static pipeline_routes & Bounded 100k Legacy item.pipelines Pool
# ===========================================================================


def test_fi10_static_pipeline_routes_default_rejection_and_bounded_100k_legacy_pool():
    # A. Default mode rejects legacy item.pipelines with MigrationError
    class LegacyPipeItem(Item):
        __table_name__ = "legacy_tbl"

        def __init__(self, v, pipe):
            self.v = v
            self.pipelines = [pipe]

    ctx_strict = RuntimeContext(
        RuntimeConfig(spider_name="fi10_strict"),
        queue=InMemoryLeaseQueue(),
        pipelines=[],
    )
    try:
        with pytest.raises(MigrationError, match="item.pipeline_routes"):
            ctx_strict.commit_items(
                [LegacyPipeItem("x", RecordingAtLeastOncePipe("ephem"))],
                request_id="req_leg_1",
                lease_token="",
                committed_pipelines=set(),
            )
    finally:
        ctx_strict.close()

    # B. Static pipeline_routes fan-out, unknown route KeyError, conflict ValueError & TaskResult replay!
    primary_p = RecordingAtLeastOncePipe("primary_sink")
    audit_p = RecordingAtLeastOncePipe("audit_sink")
    factory_p = RecordingAtLeastOncePipe("factory_route_sink")

    class MultiRouteParser(BaseParser):
        def start_requests(self):
            yield Request("https://example.com/mr", request_id="req_mr_1")

        def parse(self, request, response):
            yield SimpleItem("k_multi", "v_multi", routes=("primary", "audit"))
            yield SimpleItem("k_fac", "v_fac", routes="fac_route")

    q_mr = InMemoryLeaseQueue()
    ctx_mr = RuntimeContext(
        RuntimeConfig(spider_name="fi10_static_routes"),
        queue=q_mr,
        parser_registry=ParserRegistry([MultiRouteParser()]),
        pipelines=[],
        pipeline_routes={
            "primary": [primary_p],
            "audit": audit_p,
            "fac_route": lambda: factory_p,
        },
        downloader_factory=lambda use_session: StubDownloader(),
    )
    RuntimeExecutor(ctx_mr).run_blocking(seed=True)
    assert primary_p.rows == [("p2_items", {"key": "k_multi", "val": "v_multi"})]
    assert audit_p.rows == [("p2_items", {"key": "k_multi", "val": "v_multi"})]
    assert factory_p.rows == [("p2_items", {"key": "k_fac", "val": "v_fac"})]
    assert primary_p.closed and audit_p.closed and factory_p.closed

    # Unknown route fails fast with KeyError; specifying both item.pipelines and pipeline_routes fails ValueError
    ctx_err = RuntimeContext(
        RuntimeConfig(spider_name="fi10_err"),
        queue=InMemoryLeaseQueue(),
        pipelines=[],
        pipeline_routes={"known": RecordingAtLeastOncePipe("k")},
    )
    try:
        with pytest.raises(KeyError, match="missing_route"):
            ctx_err.commit_items(
                [SimpleItem("k", "v", routes="missing_route")],
                request_id="r_unk",
                lease_token="",
                committed_pipelines=set(),
            )
        both_item = SimpleItem("k", "v", routes="known")
        both_item.pipelines = [RecordingAtLeastOncePipe("x")]
        with pytest.raises(ValueError, match="both legacy item.pipelines and static"):
            ctx_err.commit_items(
                [both_item],
                request_id="r_both",
                lease_token="",
                committed_pipelines=set(),
            )
    finally:
        ctx_err.close()

    # C. Startup limits max_pipeline_routes & max_sink_workers fail fast
    with pytest.raises(ValueError, match="max_pipeline_routes"):
        RuntimeContext(
            RuntimeConfig(
                spider_name="fi10_max_routes",
                pipeline=PipelineConfig(max_pipeline_routes=1),
            ),
            queue=InMemoryLeaseQueue(),
            pipelines=[],
            pipeline_routes={
                "r1": RecordingAtLeastOncePipe("p1"),
                "r2": RecordingAtLeastOncePipe("p2"),
            },
        )
    with pytest.raises(ValueError, match="max_sink_workers"):
        RuntimeContext(
            RuntimeConfig(
                spider_name="fi10_max_workers",
                pipeline=PipelineConfig(max_sink_workers=1),
            ),
            queue=InMemoryLeaseQueue(),
            pipelines=[
                RecordingAtLeastOncePipe("p1"),
                RecordingAtLeastOncePipe("p2"),
            ],
        )

    # D. Stress test: 100,000 ephemeral Pipeline instances under allow_legacy_item_pipelines=True!
    #    Verifies thread count strictly bounded <= max_legacy_custom_workers AND every instance closed!
    max_custom = 4
    total_instances = 100_000
    state_lock = threading.Lock()
    stats = {"saved": 0, "closed": 0, "open_now": 0, "max_open": 0}
    worker_threads_seen = set()

    class EphemeralPipe(BasePipeline):
        def __init__(self):
            with state_lock:
                stats["open_now"] += 1
                if stats["open_now"] > stats["max_open"]:
                    stats["max_open"] = stats["open_now"]
            self._closed = False

        def save_items(self, table, items):
            worker_threads_seen.add(threading.get_ident())
            with state_lock:
                stats["saved"] += len(items)
            return True

        def close(self):
            if not self._closed:
                self._closed = True
                with state_lock:
                    stats["closed"] += 1
                    stats["open_now"] -= 1

    ctx_100k = RuntimeContext(
        RuntimeConfig(
            spider_name="fi10_100k",
            pipeline=PipelineConfig(
                allow_legacy_item_pipelines=True,
                max_legacy_custom_workers=max_custom,
                sink_close_timeout_seconds=5.0,
            ),
        ),
        queue=InMemoryLeaseQueue(),
        pipelines=[],
    )
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        # Commit 100,000 items, each with a brand-new EphemeralPipe() instance,
        # in 1,000 chunks of 100 unique-pipeline items each (all 100,000 go through _get_custom_worker)
        batch_n = 100
        for b_idx in range(total_instances // batch_n):
            batch_items = [LegacyPipeItem(i, EphemeralPipe()) for i in range(batch_n)]
            assert (
                ctx_100k.commit_items(
                    batch_items,
                    request_id=f"req_100k_{b_idx}",
                    lease_token="",
                    committed_pipelines=set(),
                )
                is True
            )
    ctx_100k.close()

    assert any(issubclass(w.category, DeprecationWarning) for w in caught)
    assert len(worker_threads_seen) <= max_custom
    assert len(ctx_100k._sink_router._custom_workers) <= max_custom
    assert stats["saved"] == total_instances
    assert stats["closed"] == total_instances
    assert stats["open_now"] == 0
    # Open instances stay bounded (batch_n created per loop + at most max_custom cached)
    assert stats["max_open"] <= batch_n + max_custom + 32


# ===========================================================================
# 5. FI-11: Stable pipeline_id, Reorder Immunity & require_idempotent_sinks
# ===========================================================================


def test_fi11_stable_pipeline_id_reorder_immunity_and_idempotent_admission():
    # A. Pipeline order swap preserves pipeline_id, pipeline_config_version, and Receipt dedup!
    shared_receipts = InMemoryReceiptStore()
    pipe_a_1 = RecordingAtLeastOncePipe("sink_alpha")
    pipe_b_1 = RecordingAtLeastOncePipe("sink_beta")

    assert resolve_pipeline_id(pipe_a_1, "default") == "default:sink_alpha"
    assert resolve_pipeline_id(pipe_b_1, "default") == "default:sink_beta"

    ctx_ab = RuntimeContext(
        RuntimeConfig(spider_name="fi11_order"),
        queue=InMemoryLeaseQueue(),
        pipelines=[pipe_a_1, pipe_b_1],
        receipt_store=shared_receipts,
        run_id="run_fi11",
    )
    try:
        assert (
            ctx_ab.commit_items(
                [SimpleItem("ord_1", "100")],
                request_id="req_ord_1",
                lease_token="",
                committed_pipelines=set(),
            )
            is True
        )
        ver_ab = ctx_ab.pipeline_config_version
    finally:
        ctx_ab.close()

    # Reorder [Beta, Alpha] on restart / replay -> SAME pipeline_config_version, ZERO duplicate writes!
    pipe_a_2 = RecordingAtLeastOncePipe("sink_alpha")
    pipe_b_2 = RecordingAtLeastOncePipe("sink_beta")
    ctx_ba = RuntimeContext(
        RuntimeConfig(spider_name="fi11_order"),
        queue=InMemoryLeaseQueue(),
        pipelines=[pipe_b_2, pipe_a_2],
        receipt_store=shared_receipts,
        run_id="run_fi11",
    )
    try:
        assert ctx_ba.pipeline_config_version == ver_ab
        assert (
            ctx_ba.commit_items(
                [SimpleItem("ord_1", "100")],
                request_id="req_ord_1",
                lease_token="",
                committed_pipelines=set(),
            )
            is True
        )
    finally:
        ctx_ba.close()
    assert len(pipe_a_1.rows) == 1 and len(pipe_b_1.rows) == 1
    assert pipe_a_2.rows == [] and pipe_b_2.rows == []

    # B. Duplicate same-class pipelines without explicit pipeline_id fail fast at startup!
    class UnnamedPipe(BasePipeline):
        def save_items(self, table, items):
            return True

    with pytest.raises(ValueError, match="Duplicate pipeline_id"):
        RuntimeContext(
            RuntimeConfig(spider_name="fi11_dup"),
            queue=InMemoryLeaseQueue(),
            pipelines=[UnnamedPipe(), UnnamedPipe()],
        )

    # C. receipt_store without explicit pipeline_id emits DeprecationWarning when relaxed,
    #    and fails fast when require_idempotent_sinks=True
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        ctx_warn = RuntimeContext(
            RuntimeConfig(spider_name="fi11_warn"),
            queue=InMemoryLeaseQueue(),
            pipelines=[UnnamedPipe()],
            receipt_store=InMemoryReceiptStore(),
        )
        ctx_warn.close()
    assert any(issubclass(w.category, DeprecationWarning) for w in caught)

    # D. require_idempotent_sinks=True rejects at_least_once (including spoofed attribute!)
    #    and accepts verified transactional & native_idempotent sinks.
    class SpoofedPipe(BasePipeline):
        pipeline_id = "spoofed"
        delivery_guarantee = "transactional"  # does NOT implement TransactionalPipeline!

        def save_items(self, table, items):
            return True

    assert resolve_delivery_guarantee(SpoofedPipe()) == DELIVERY_GUARANTEE_AT_LEAST_ONCE
    with pytest.raises(ValueError, match="require_idempotent_sinks=True"):
        RuntimeContext(
            RuntimeConfig(spider_name="fi11_strict_reject", require_idempotent_sinks=True),
            queue=InMemoryLeaseQueue(),
            pipelines=[SpoofedPipe()],
        )

    class VerifiedTxPipe(TransactionalPipeline):
        pipeline_id = "verified_tx"

        def supports_receipt_store(self, receipt_store):
            return isinstance(receipt_store, InMemoryReceiptStore)

        def commit_with_receipts(
            self,
            table,
            items,
            *,
            operation,
            update_keys=(),
            execution_context,
            receipt_store,
            pipeline_name,
            item_keys,
        ):
            return CommitResult(ok=True, committed_count=len(items), status="committed")

        def save_items(self, table, items):
            return True

    mem_rs = InMemoryReceiptStore()
    tx_pipe = VerifiedTxPipe()
    assert resolve_delivery_guarantee(tx_pipe, mem_rs) == DELIVERY_GUARANTEE_TRANSACTIONAL
    ctx_strict_ok = RuntimeContext(
        RuntimeConfig(spider_name="fi11_strict_ok", require_idempotent_sinks=True),
        queue=InMemoryLeaseQueue(),
        pipelines=[tx_pipe, NativeIdempotentPipe("verified_idem")],
        receipt_store=mem_rs,
    )
    ctx_strict_ok.close()


# ===========================================================================
# 6. FI-12: Shared ID Length Bounds (pipeline_id <= 255, request_id <= 128, run_id <= 64)
# ===========================================================================


def test_fi12_id_length_boundaries_fail_fast():
    # pipeline_id > 255 fails fast at RuntimeContext startup
    too_long_pipe = RecordingAtLeastOncePipe("p" * 260)
    with pytest.raises(ValueError, match="pipeline_id length"):
        RuntimeContext(
            RuntimeConfig(spider_name="fi12_pid"),
            queue=InMemoryLeaseQueue(),
            pipelines=[too_long_pipe],
        )

    # request_id > 128 fails fast at Queue enqueue boundary
    q = InMemoryLeaseQueue()
    with pytest.raises(QueueLimitError, match="exceeds max_id_length=128"):
        q.enqueue("r" * 129, '{"url":"https://example.com/too_long"}')


# ===========================================================================
# 7. Phase 2 Risk-Review Regression Suite (P0-1..P0-2, P1-1..P1-6, P2-1..P2-3)
# ===========================================================================


def test_p2_review_p0_1_legacy_lru_no_use_after_close_and_isolated_breakers():
    # A. Single-threaded len(item.pipelines) > max_legacy_custom_workers MUST NOT
    #    close P1 before P1 runs!
    uac_errors = []
    saved = []
    closed_names = []

    class TrackedPipe(BasePipeline):
        def __init__(self, pid, *, fail=False):
            self.pipeline_id = pid
            self._fail = fail
            self._closed = False

        def save_items(self, table, items):
            if self._closed:
                uac_errors.append(self.pipeline_id)
                raise RuntimeError(f"Use-after-close on {self.pipeline_id}")
            if self._fail:
                raise RuntimeError(f"intentional failure on {self.pipeline_id}")
            saved.append(self.pipeline_id)
            return True

        def close(self):
            self._closed = True
            closed_names.append(self.pipeline_id)

    class MultiLegacyItem(Item):
        __table_name__ = "uac_tbl"

        def __init__(self, v, pipes):
            self.v = v
            self.pipelines = pipes

    ctx = RuntimeContext(
        RuntimeConfig(
            spider_name="p0_1_uac",
            pipeline=PipelineConfig(
                allow_legacy_item_pipelines=True,
                max_legacy_custom_workers=1,
                circuit_breaker_failure_threshold=1,
                circuit_breaker_recovery_seconds=30.0,
            ),
        ),
        queue=InMemoryLeaseQueue(),
        pipelines=[],
    )
    try:
        p1, p2 = TrackedPipe("lp1"), TrackedPipe("lp2")
        assert (
            ctx.commit_items(
                [MultiLegacyItem(1, [p1, p2])],
                request_id="req_uac_1",
                lease_token="",
                committed_pipelines=set(),
            )
            is True
        )
        assert uac_errors == []
        assert saved == ["lp1", "lp2"]

        # B. Circuit breaker isolation: tripping p_bad OPEN MUST NOT block unrelated p_good
        #    reusing the exact same single legacy worker thread!
        p_bad = TrackedPipe("lp_bad", fail=True)
        with pytest.raises(RuntimeError, match="intentional failure on lp_bad"):
            ctx.commit_items(
                [MultiLegacyItem(2, [p_bad])],
                request_id="req_bad_1",
                lease_token="",
                committed_pipelines=set(),
            )
        # Second call to p_bad trips fast with SinkCircuitOpenError
        with pytest.raises(SinkCircuitOpenError):
            ctx.commit_items(
                [MultiLegacyItem(3, [p_bad])],
                request_id="req_bad_2",
                lease_token="",
                committed_pipelines=set(),
            )
        # Unrelated p_good on the SAME single worker thread MUST succeed!
        p_good = TrackedPipe("lp_good")
        assert (
            ctx.commit_items(
                [MultiLegacyItem(4, [p_good])],
                request_id="req_good_1",
                lease_token="",
                committed_pipelines=set(),
            )
            is True
        )
        assert "lp_good" in saved
    finally:
        ctx.close()
    assert set(closed_names) >= {"lp1", "lp2", "lp_bad", "lp_good"}


def test_p2_review_p0_2_mysql_explicit_begin_and_two_layer_dbutils_socket_timeout():
    # A. MysqlReceiptStore.execute_batch_in_transaction calls conn.begin() explicitly,
    #    and on TimeoutError / 2013 force-closes raw connection instead of calling rollback().
    events = []

    class FakeRawPyMysqlConn:
        def __init__(self):
            self._read_timeout = 30.0
            self._write_timeout = 30.0
            self.sock_history = []
            self.force_closed = False

            class _Sock:
                def __init__(self, parent):
                    self._t = 30.0
                    self._parent = parent

                def gettimeout(self):
                    return self._t

                def settimeout(self, val):
                    self._parent.sock_history.append(val)
                    self._t = val

            self._sock = _Sock(self)

        def _force_close(self):
            self.force_closed = True
            events.append("force_close")

    class FakeSteadyConn:
        def __init__(self, raw):
            self._con = raw

    class FakePooledConn:
        def __init__(self, raw):
            self._con = FakeSteadyConn(raw)

        def begin(self):
            events.append("begin")

        def commit(self):
            events.append("commit")

        def rollback(self):
            events.append("rollback")

    class FakeCur:
        def execute(self, sql, params=None):
            return 1

        def executemany(self, sql, rows):
            return len(rows)

        def fetchone(self):
            return (1,)

        def fetchall(self):
            return []

    raw_ok = FakeRawPyMysqlConn()
    pooled_ok = FakePooledConn(raw_ok)
    fake_db = MagicMock()
    fake_db.get_connection.return_value = (pooled_ok, FakeCur())
    store = MysqlReceiptStore(mysqldb=fake_db)
    mpipe = MysqlPipeline(db=fake_db, pipeline_id="p0_2_mysql")

    # 1. Clean commit: conn.begin() called, 2-layer _con unwrapped, timeouts tightened & restored!
    active_ctx = SinkExecutionContext(
        run_id="r_p02",
        request_id="req_p02",
        fencing_token=1,
        deadline=time.monotonic() + 0.4,
    )
    res = mpipe.commit_with_receipts(
        "orders",
        [{"id": 1}],
        operation="save",
        execution_context=active_ctx,
        receipt_store=store,
        pipeline_name="default:p0_2_mysql",
        item_keys=["k1"],
    )
    assert res.ok is True
    assert events[:2] == ["begin", "commit"]
    assert raw_ok.force_closed is False
    assert raw_ok._read_timeout == 30.0
    assert raw_ok._write_timeout == 30.0
    assert len(raw_ok.sock_history) == 2
    assert 0.05 <= raw_ok.sock_history[0] <= 0.5
    assert raw_ok.sock_history[1] == 30.0

    # 2. Timeout inside business DML: raw connection MUST be force-closed (never returned dirty),
    #    and SteadyDB rollback() MUST NOT be invoked!
    events.clear()
    raw_bad = FakeRawPyMysqlConn()
    pooled_bad = FakePooledConn(raw_bad)

    class TimeoutCur(FakeCur):
        def executemany(self, sql, rows):
            if "INSERT IGNORE INTO `strider_sink_receipts`" in sql:
                return len(rows)
            raise TimeoutError("simulated read timeout mid-DML")

    fake_db.get_connection.return_value = (pooled_bad, TimeoutCur())
    with pytest.raises(TimeoutError, match="simulated read timeout"):
        mpipe.commit_with_receipts(
            "orders",
            [{"id": 2}],
            operation="save",
            execution_context=SinkExecutionContext(
                run_id="r_p02",
                request_id="req_p02_b",
                fencing_token=1,
                deadline=time.monotonic() + 0.4,
            ),
            receipt_store=store,
            pipeline_name="default:p0_2_mysql",
            item_keys=["k2"],
        )
    assert raw_bad.force_closed is True
    assert "begin" in events
    assert "force_close" in events
    assert "rollback" not in events


def test_p2_review_p1_1_redis_dead_letter_ttl_preserves_uncertain_payload_and_completed_ttl(
    local_redis_p2,
):
    port, client = local_redis_p2
    client.flushdb()

    rq = RedisLeaseQueue(
        "p2_p1_1_ttl",
        host="127.0.0.1",
        port=port,
        governance=QueueGovernanceConfig(
            dead_letter_ttl_seconds=0.25,
            completed_tombstone_ttl_seconds=60.0,
        ),
    )
    try:
        rq.enqueue("req_u_keep", '{"url":"https://example.com/u_keep"}')
        rq.enqueue("req_d_expire", '{"url":"https://example.com/d_expire"}')
        leases = {l.request_id: l for l in rq.claim("w1", lease_seconds=5.0, count=2)}

        # Park req_u_keep in UNCERTAIN and NACK req_d_expire directly to DEAD -> active == 0!
        u_rec = UncertaintyRecord(
            run_id="r_ttl",
            request_id="req_u_keep",
            pipeline_id="default:p",
            progress_key="pk",
            table="t",
            chunk_digest="d",
            reason="progress failed",
        )
        assert rq.record_uncertainty("req_u_keep", leases["req_u_keep"].lease_token, u_rec) is True
        assert (
            rq.nack(
                "req_d_expire",
                leases["req_d_expire"].lease_token,
                error="dead",
                force_dead=True,
            )
            == 2
        )
        assert rq.stats().active == 0 and rq.stats().uncertain == 1 and rq.stats().dead == 1

        # Wait PAST dead_letter_ttl_seconds (0.25s) -> payload_key MUST NOT expire while UNCERTAIN exists!
        time.sleep(0.40)
        recs = rq.get_uncertainties()
        assert len(recs) == 1
        assert recs[0].payload == '{"url":"https://example.com/u_keep"}'

        # Replaying MUST succeed, PERSIST shared keys, and yield full payload on claim!
        assert rq.resolve_uncertainty("req_u_keep", action="replay") is True
        reclaimed = rq.claim("w2", lease_seconds=5.0, count=1)
        assert len(reclaimed) == 1 and reclaimed[0].request_id == "req_u_keep"
        assert reclaimed[0].payload == '{"url":"https://example.com/u_keep"}'

        # Re-park and mark_completed -> completed_key MUST have positive PEXPIRE TTL!
        assert rq.record_uncertainty("req_u_keep", reclaimed[0].lease_token, u_rec) is True
        assert rq.resolve_uncertainty("req_u_keep", action="mark_completed") is True
        assert client.pttl(rq.key_completed) > 0
    finally:
        rq.close()


def test_p2_review_p1_2_p1_3_p1_4_p1_5_p1_6_p2_1_p2_2_p2_3():
    # P1-2: TaskResult.pipeline_config_version mismatch with committed_pipelines raises TaskResultConflictError
    clock_offset = 0.0
    q_ver = InMemoryLeaseQueue(clock=lambda: time.time() + clock_offset)
    pipe_v1 = RecordingAtLeastOncePipe("sink_v1")
    fail_second = {"fail": True}

    class FlakySecondPipe(BasePipeline):
        pipeline_id = "sink_v1_b"

        def save_items(self, table, items):
            if fail_second["fail"]:
                return False
            return True

    class VerParser(BaseParser):
        def start_requests(self):
            yield Request("https://example.com/ver", request_id="req_ver_1")

        def parse(self, request, response):
            yield SimpleItem("vk", "vv")

    ctx_v1 = RuntimeContext(
        RuntimeConfig(
            spider_name="p1_2_ver",
            retry=RetryConfig(max_retries=2, retry_delay_seconds=60.0, lease_seconds=30.0),
        ),
        queue=q_ver,
        parser_registry=ParserRegistry([VerParser()]),
        pipelines=[pipe_v1, FlakySecondPipe()],
        downloader_factory=lambda use_session: StubDownloader(),
        run_id="run_p1_2",
    )
    # Run attempt 1 directly via worker: pipe_v1 commits progress, FlakySecondPipe fails -> delayed retry
    RuntimeExecutor(ctx_v1).seed_start_requests()
    from strider.core.runtime import ParserWorker

    w1 = ParserWorker("w1", ctx_v1, threading.Event())
    l1 = q_ver.claim("w1", lease_seconds=30.0, count=1)[0]
    w1.process_lease(l1)
    assert len(q_ver.get_task_progress("req_ver_1")["pipelines"]) == 1
    ctx_v1.close()

    # Restart with RENAMED sink ("sink_v2") -> pipeline_config_version changed!
    # Under default dead_letter policy, MUST move to DEAD (TaskResultConflictError), NOT double-write!
    pipe_v2 = RecordingAtLeastOncePipe("sink_v2")
    assert q_ver.get_request_state("req_ver_1") == QueueState.DELAYED
    clock_offset = 61.0
    ctx_v2 = RuntimeContext(
        RuntimeConfig(
            spider_name="p1_2_ver",
            result_conflict_policy="dead_letter",
            retry=RetryConfig(max_retries=2, retry_delay_seconds=0.0, lease_seconds=30.0),
        ),
        queue=q_ver,
        parser_registry=ParserRegistry([VerParser()]),
        pipelines=[pipe_v2],
        downloader_factory=lambda use_session: StubDownloader(),
        run_id="run_p1_2",
    )
    RuntimeExecutor(ctx_v2).run_blocking(seed=False)
    assert q_ver.get_request_state("req_ver_1") == QueueState.DEAD
    assert pipe_v2.rows == []  # Did NOT silently double-write!

    # P1-3: TaskBatchRunner seed Item in-flight timeout on at_least_once Sink pauses auto-retry (state=-1)
    seed_entered = threading.Event()
    seed_release = threading.Event()
    seed_calls = [0]

    class SlowSeedAloPipe(BasePipeline):
        pipeline_id = "slow_seed_alo"

        def save_items(self, table, items):
            seed_calls[0] += 1
            seed_entered.set()
            seed_release.wait(timeout=2.0)
            return True

    class SeedTimeoutTaskSpider(TaskSpider):
        __custom_setting__ = dict(ITEM_PIPELINES=[])

        def start_requests(self, task):
            yield SimpleItem(task["id"], "seed_item")
            yield Request(task["url"])

        def parse(self, request, response):
            return []

    src_seed_to = InMemoryTaskSource([{"id": "st1", "url": "https://example.com/st1"}], max_retries=5)
    seed_hooks = []
    sp_st = SeedTimeoutTaskSpider(
        task_source=src_seed_to,
        queue_backend="memory",
        pipelines=[SlowSeedAloPipe()],
        sink_timeout_seconds=0.08,
        max_dispatch_retries=5,
        check_task_interval=0.01,
        downloader_factory=lambda use_session: StubDownloader(),
        hook_event_sink=seed_hooks.append,
    )
    t_rel_seed = threading.Thread(
        target=lambda: (seed_entered.wait(timeout=2.0), time.sleep(0.15), seed_release.set())
    )
    t_rel_seed.start()
    sp_st.run()
    t_rel_seed.join(timeout=2.0)
    assert seed_calls[0] == 1  # Never retried!
    assert src_seed_to.get_state("st1") == -1
    assert any(ev.hook_type == "sink_commit_uncertainty" for ev in seed_hooks)

    # P1-4: stop_event interrupting an IN-FLIGHT write returns COMMITTED_BUT_PROGRESS_UNKNOWN
    sh_entered = threading.Event()
    sh_release = threading.Event()

    class ShutdownInFlightPipe(BasePipeline):
        pipeline_id = "sh_inflight"

        def save_items(self, table, items):
            sh_entered.set()
            sh_release.wait(timeout=2.0)
            return True

    ctx_sh = RuntimeContext(
        RuntimeConfig(
            spider_name="p1_4_sh",
            pipeline=PipelineConfig(sink_timeout_seconds=5.0, sink_close_timeout_seconds=2.0),
        ),
        queue=InMemoryLeaseQueue(),
        pipelines=[ShutdownInFlightPipe()],
    )
    stop_ev = threading.Event()
    res_holder = []
    t_sh = threading.Thread(
        target=lambda: res_holder.append(
            ctx_sh.commit_items_result(
                [SimpleItem("sh1", "v")],
                request_id="req_sh",
                lease_token="",
                committed_pipelines=set(),
                stop_event=stop_ev,
            )
        )
    )
    t_sh.start()
    assert sh_entered.wait(timeout=2.0)
    stop_ev.set()
    t_sh.join(timeout=2.0)
    sh_release.set()
    ctx_sh.close()
    assert len(res_holder) == 1
    assert res_holder[0].status == SinkCommitStatus.COMMITTED_BUT_PROGRESS_UNKNOWN
    assert res_holder[0].in_flight_timeout is True

    # P1-5: Duck-typed non-TransactionalPipeline rejected; mismatched wrapper store rejected
    class DuckTxPipe(BasePipeline):
        pipeline_id = "duck_tx"

        def supports_receipt_store(self, receipt_store):
            return True

        def commit_with_receipts(self, *args, **kwargs):
            return CommitResult(ok=True)

        def save_items(self, table, items):
            return True

    rs1 = InMemoryReceiptStore()
    rs2 = InMemoryReceiptStore()
    assert resolve_delivery_guarantee(DuckTxPipe(), rs1) == DELIVERY_GUARANTEE_AT_LEAST_ONCE
    with pytest.raises(ValueError, match="require_idempotent_sinks=True"):
        RuntimeContext(
            RuntimeConfig(spider_name="p1_5_duck", require_idempotent_sinks=True),
            queue=InMemoryLeaseQueue(),
            pipelines=[DuckTxPipe()],
            receipt_store=rs1,
        )

    from strider.pipelines.receipt import IdempotentPipelineWrapper

    wrapped_mismatch = IdempotentPipelineWrapper(
        RecordingAtLeastOncePipe("mismatched"), rs2, pipeline_name="default:mismatched"
    )
    with pytest.raises(ValueError, match="different receipt_store"):
        RuntimeContext(
            RuntimeConfig(spider_name="p1_5_mismatch"),
            queue=InMemoryLeaseQueue(),
            pipelines=[wrapped_mismatch],
            receipt_store=rs1,
        )

    # P2-1: Factory startup validation failure closes ALL factory-created pipelines
    closed_on_fail = []

    class CloseTrackPipe(BasePipeline):
        def __init__(self, pid):
            self.pipeline_id = pid

        def save_items(self, table, items):
            return True

        def close(self):
            closed_on_fail.append(self.pipeline_id)

    with pytest.raises(ValueError, match="Duplicate pipeline_id"):
        RuntimeContext(
            RuntimeConfig(spider_name="p2_1_cleanup"),
            queue=InMemoryLeaseQueue(),
            pipeline_factory=lambda: [CloseTrackPipe("dup"), CloseTrackPipe("dup")],
        )
    assert closed_on_fail == ["dup", "dup"]

    # P2-2: NativeIdempotentPipe WITH receipt_store scopes idempotency_keys per request_id
    #       so two distinct requests with identical row payloads do NOT falsely collide!
    seen_native_keys = []

    class KeyInspectNativePipe(BasePipeline):
        pipeline_id = "key_inspect"

        def save_items(self, table, items):
            return True

        def write_with_idempotency_keys(
            self,
            table,
            items,
            *,
            idempotency_keys,
            execution_context,
            operation="save",
            update_keys=(),
        ):
            seen_native_keys.append((execution_context.request_id, tuple(idempotency_keys)))
            return True

    ctx_p22 = RuntimeContext(
        RuntimeConfig(spider_name="p2_2_scope"),
        queue=InMemoryLeaseQueue(),
        pipelines=[KeyInspectNativePipe()],
        receipt_store=InMemoryReceiptStore(),
        run_id="run_p22",
    )
    try:
        ctx_p22.commit_items(
            [SimpleItem("same_k", "same_v")],
            request_id="req_A",
            lease_token="",
            committed_pipelines=set(),
        )
        ctx_p22.commit_items(
            [SimpleItem("same_k", "same_v")],
            request_id="req_B",
            lease_token="",
            committed_pipelines=set(),
        )
    finally:
        ctx_p22.close()
    assert len(seen_native_keys) == 2
    assert seen_native_keys[0][1] != seen_native_keys[1][1]

    # P2-3: ParserWorker retries transient queue.record_uncertainty failure and parks cleanly!
    class FlakyParkQueue(InMemoryLeaseQueue):
        def __init__(self):
            super().__init__()
            self.park_calls = 0

        def record_pipeline_committed(self, request_id, pipeline_id, *, lease_token=None):
            raise RuntimeError("progress write failed")

        def record_uncertainty(self, request_id, lease_token, record):
            self.park_calls += 1
            if self.park_calls == 1:
                raise RuntimeError("transient park failure")
            return super().record_uncertainty(request_id, lease_token, record)

    q_fp = FlakyParkQueue()
    ctx_fp = RuntimeContext(
        RuntimeConfig(
            spider_name="p2_3_park",
            pipeline=PipelineConfig(
                progress_persist_retries=1,
                progress_persist_backoff_seconds=0.01,
            ),
        ),
        queue=q_fp,
        parser_registry=ParserRegistry([VerParser()]),
        pipelines=[RecordingAtLeastOncePipe("fp_alo")],
        downloader_factory=lambda use_session: StubDownloader(),
    )
    RuntimeExecutor(ctx_fp).run_blocking(seed=True)
    assert q_fp.park_calls == 2
    assert q_fp.get_request_state("req_ver_1") == QueueState.UNCERTAIN
    assert ctx_fp.uncertain_count == 1
