# -*- coding: utf-8 -*-
"""
Targeted regression and fault-injection tests verifying the remaining 9 [P2] and
4 [P3] findings (#22, #23, #25, #26, #27, #28, #29, #30, #31, #32, #33, #34,
#35, #36) from the independent read-only code review of Review Round 2 fixes.
"""

import json
import shutil
import socket
import subprocess
import tempfile
import threading
import time
import types
import unittest.mock as mock
import uuid

import pytest
import redis

from strider.control.execution import (
    DockerExecutionBackend,
    ExecutionBackend,
    ExecutionProbeResult,
    HostAgentExecutionBackend,
    SpawnedExecution,
    TerminateResult,
)
from strider.control.models import ActivationStage, RunCommand, RunRecord, RunStatus
from strider.control.store import (
    InMemoryCommandQueue,
    InMemoryRunStore,
    RedisRunStore,
    RunStore,
)
from strider.control.supervisor import WorkerSupervisor
from strider.control.worker_entry import _execute_worker_detailed
from strider.core.base_parser import BaseParser
from strider.core.events import (
    DEFERRED_CHILD_PUBLISH_HANDLER,
    EventBackpressureRetryError,
    EventHandlerRegistry,
    EventOutboxDispatcher,
    InMemoryEventOutboxStore,
    RuntimeEvent,
)
from strider.network.item import Item
from strider.core.lease_processor import (
    ChildPublishStatus,
    ChildRequestPublisher,
    CommitCoordinator,
    PreparedLeaseOutput,
)
from strider.core.runtime import (
    PipelineConfig,
    RetryConfig,
    RunResult,
    RuntimeConfig,
    RuntimeContext,
    RuntimeExecutor,
)
from strider.core.serialization import (
    DeserializationError,
    ParserRegistry,
    deserialize_request_v2,
    safe_dumps,
    serialize_request_v2,
)
from strider.core.spiders.batch_spider import BatchSpider
from strider.core.spiders.spider import Spider
from strider.core.spiders.task_spider import TaskSpider
from strider.core.task_dispatch import (
    InMemoryTaskDispatchStore,
    MysqlTaskDispatchStore,
    TaskDispatchDuplicateConflictError,
    TaskDispatchRecord,
    TaskDispatchStatus,
)
from strider.core.task_runtime import (
    InMemoryBatchCoordinator,
    InMemoryTaskSource,
    TaskBatchRunner,
)
from strider.network.request import FingerprintPolicy, Request
from strider.pipelines import BasePipeline
from strider.pipelines.mysql_pipeline import InsertPolicy, MysqlPipeline
from strider.pipelines.receipt import SinkExecutionContext
from strider.queue.base import (
    InMemoryLeaseQueue,
    QueueGovernanceConfig,
    QueueLimitError,
)


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


@pytest.fixture(scope="module")
def local_redis_p2p3():
    redis_bin = shutil.which("redis-server")
    if not redis_bin:
        pytest.skip("redis-server binary not available")
    port = _find_free_port()
    tmpdir = tempfile.mkdtemp(prefix="strider_p2p3_redis_")
    proc = subprocess.Popen(
        [
            redis_bin,
            "--port",
            str(port),
            "--save",
            "",
            "--appendonly",
            "no",
            "--dir",
            tmpdir,
            "--loglevel",
            "warning",
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    client = redis.Redis(host="127.0.0.1", port=port, socket_timeout=5.0)
    try:
        deadline = time.time() + 5.0
        while time.time() < deadline:
            try:
                if client.ping():
                    break
            except Exception:
                time.sleep(0.05)
        else:
            pytest.skip("local redis-server failed to start")
        yield client
    finally:
        try:
            client.close()
        except Exception:
            pass
        proc.terminate()
        try:
            proc.wait(timeout=3.0)
        except Exception:
            proc.kill()
        shutil.rmtree(tmpdir, ignore_errors=True)


# ---------------------------------------------------------------------------
# P2-22: TaskBatchRunner seed & reap permanent failures recorded in RunResult
# ---------------------------------------------------------------------------


def test_p2_22_task_batch_runner_seed_and_reap_failures_recorded_in_run_result():
    # Case A: start_requests permanent failure -> delivery_status != "complete"
    class FailingSeedParser(BaseParser):
        name = "fail_seed"

        def start_requests(self, task):
            raise RuntimeError("seed boom")

    src_a = InMemoryTaskSource([{"id": "t1"}])
    runner_a = TaskBatchRunner(
        RuntimeConfig(spider_name="p2_22_a", thread_count=1, keep_alive=False),
        task_source=src_a,
        parser_registry=ParserRegistry([FailingSeedParser()]),
        queue=InMemoryLeaseQueue(),
        pipelines=[],
        max_dispatch_retries=1,
        check_task_interval=0.01,
    )
    runner_a.run_blocking()
    assert runner_a.result is not None
    assert runner_a.result.execution_status == "succeeded"
    assert runner_a.result.delivery_status == "failed"
    assert runner_a.result.dead >= 1

    # Case B: seed Item hits non-idempotent SinkCommitUncertaintyError -> uncertain recorded
    class DemoItem(Item):
        __table_name__ = "demo_t"

        def __init__(self, k: str):
            self.k = k

    class SeedItemParser(BaseParser):
        name = "seed_item"

        def start_requests(self, task):
            yield DemoItem("v1")

    class UncertainPipe(BasePipeline):
        pipeline_id = "uncertain_seed"

        def save_items(self, table, items):
            time.sleep(0.15)
            return True

    src_b = InMemoryTaskSource([{"id": "t_unc"}])
    runner_b = TaskBatchRunner(
        RuntimeConfig(
            spider_name="p2_22_b",
            thread_count=1,
            keep_alive=False,
            pipeline=PipelineConfig(sink_timeout_seconds=0.04, sink_close_timeout_seconds=1.0),
        ),
        task_source=src_b,
        parser_registry=ParserRegistry([SeedItemParser()]),
        queue=InMemoryLeaseQueue(),
        pipelines=[UncertainPipe()],
        max_dispatch_retries=3,
        check_task_interval=0.01,
    )
    runner_b.run_blocking()
    assert runner_b.result is not None
    assert runner_b.result.uncertain >= 1
    assert runner_b.result.delivery_status == "uncertain"

    # Case C: reap_expired_tasks() directly dead-letters a task -> recorded in RunResult
    class NoOpParser(BaseParser):
        name = "noop"

        def start_requests(self, task):
            return []

    class ReapDeadSource(InMemoryTaskSource):
        def __init__(self):
            super().__init__([])
            self._reaped = False

        def task_counts(self, **kwargs):
            if not self._reaped:
                return {"total": 1, "todo": 0, "doing": 1, "done": 0, "failed": 0}
            return {"total": 1, "todo": 0, "doing": 0, "done": 0, "failed": 1}

        def reap_expired_tasks(self, *, limit: int = 100):
            if not self._reaped:
                self._reaped = True
                return (0, 1)
            return (0, 0)

    runner_c = TaskBatchRunner(
        RuntimeConfig(spider_name="p2_22_c", thread_count=1, keep_alive=False),
        task_source=ReapDeadSource(),
        parser_registry=ParserRegistry([NoOpParser()]),
        queue=InMemoryLeaseQueue(),
        pipelines=[],
        check_task_interval=0.01,
    )
    runner_c.run_blocking()
    assert runner_c.result is not None
    assert runner_c.result.dead >= 1
    assert runner_c.result.delivery_status == "failed"


# ---------------------------------------------------------------------------
# P2-23: MysqlTaskDispatchStore fresh ReadView conflict recheck on INSERT IGNORE=0
# ---------------------------------------------------------------------------


def test_p2_23_mysql_dispatch_register_child_fresh_readview_conflict_check():
    store = MysqlTaskDispatchStore(mock.MagicMock())
    store.ensure_schema = lambda: None  # type: ignore[method-assign]

    tx_counter = [0]

    class _FakeCursor:
        def __init__(self, tx_idx: int):
            self.tx_idx = tx_idx
            self._next = None

        def execute(self, sql, params=None):
            if "INSERT IGNORE" in sql:
                return 0  # unique collision with concurrently committed row
            if f"FROM `{store._tree_table}` WHERE" in sql:
                self._next = ("dsp_a", "PENDING")
                return 1
            if f"FROM `{store._dispatch_table}` WHERE" in sql:
                self._next = ("task_a", "tok_a", "PUBLISHED", "skey_a", "b1", 1, 0)
                return 1
            if "LEFT JOIN" in sql:
                # Tx #1 (stale REPEATABLE READ snapshot) cannot see concurrent row -> None!
                # Tx #2 (fresh ReadView) sees conflicting task_b!
                if self.tx_idx == 1:
                    self._next = None
                else:
                    self._next = ("dsp_b", "PENDING", "task_b", "skey_b", "b1", 1, 0)
                return 1
            return 0

        def fetchone(self):
            v = self._next
            self._next = None
            return v

        def fetchall(self):
            return []

    def _fake_run_tx(op):
        tx_counter[0] += 1
        return op(mock.MagicMock(), _FakeCursor(tx_counter[0]))

    store._run_tx = _fake_run_tx

    with pytest.raises(TaskDispatchDuplicateConflictError):
        store.register_child_enqueuing("run_rr", "parent_a", "shared_child")
    assert tx_counter[0] == 2

    tx_counter[0] = 0
    with pytest.raises(TaskDispatchDuplicateConflictError):
        store.register_child_enqueued("run_rr", "parent_a", "shared_child")
    assert tx_counter[0] == 2


# ---------------------------------------------------------------------------
# P2-25: EventOutboxDispatcher backpressure retry backoff & no busy loop
# ---------------------------------------------------------------------------


def test_p2_25_outbox_dispatcher_backpressure_backoff_no_busy_loop():
    store = InMemoryEventOutboxStore()
    reg = EventHandlerRegistry()
    calls = [0]

    def _always_full(ev: RuntimeEvent):
        calls[0] += 1
        raise EventBackpressureRetryError("queue full", delay_seconds=0.005)

    reg.register("bp_handler", _always_full)
    events = [
        RuntimeEvent(
            event_id=f"ev_bp_{i}",
            event_type="deferred_child",
            handler_name="bp_handler",
            payload={"idx": i},
            idempotency_key=f"k_bp_{i}",
        )
        for i in range(20)
    ]
    store.stage_events(events)

    observed_delays = []
    orig_nack = store.nack_event

    def _spy_nack(*args, **kwargs):
        observed_delays.append(kwargs.get("delay_seconds"))
        return orig_nack(*args, **kwargs)

    store.nack_event = _spy_nack  # type: ignore[method-assign]

    disp = EventOutboxDispatcher(
        store,
        reg,
        poll_interval=0.04,
        batch_size=16,
    )
    # Batch 1: all 16 backpressured -> base delay 5ms, consecutive count becomes 1
    p1 = disp.drain_once()
    assert p1 == 16
    assert disp._last_batch_non_backpressure == 0
    assert disp._last_batch_backpressure == 16
    assert disp._consecutive_backpressure_batches == 1
    assert observed_delays[0] == pytest.approx(0.005)

    # Batch 2 (remaining 4 due events): backoff doubles to 10ms, consecutive count becomes 2
    p2 = disp.drain_once()
    assert p2 == 4
    assert disp._consecutive_backpressure_batches == 2
    assert observed_delays[-1] == pytest.approx(0.010)

    # Background loop must sleep (NOT busy-spin) when all events hit backpressure
    calls[0] = 0
    disp.start()
    time.sleep(0.14)
    disp.stop(drain_timeout=0.1)
    # At poll_interval=0.04s over 0.14s, backed-off polls should stay bounded (far below busy-loop)
    assert calls[0] < 160


# ---------------------------------------------------------------------------
# P2-26: R1 deferred children enforce max_children_per_task
# ---------------------------------------------------------------------------


def test_p2_26_deferred_children_enforce_max_children_per_task():
    q = InMemoryLeaseQueue(
        governance=QueueGovernanceConfig(max_queue_size=1, max_children_per_task=2)
    )
    q.enqueue("p1", '{"schema_version":2}')
    dstore = InMemoryTaskDispatchStore()
    rec = TaskDispatchRecord(
        dispatch_id="dsp_26",
        run_id="run_26",
        batch_id="",
        task_id="t_26",
        task_stable_key="t_26",
        claim_token="tok_26",
        status=TaskDispatchStatus.STAGED,
        request_events=({"request_id": "p1", "payload_json": "{}"},),
    )
    dstore.stage_dispatch(rec)
    dstore.mark_published("dsp_26", claim_token="tok_26")

    ctx = RuntimeContext(
        RuntimeConfig(spider_name="p2_26", thread_count=1, keep_alive=False),
        run_id="run_26",
        queue=q,
        pipelines=[],
        parser_registry=ParserRegistry(),
        on_child_enqueuing=lambda p, c: dstore.register_child_enqueuing("run_26", p, c),
        on_child_enqueue_aborted=lambda p, c: dstore.register_child_enqueue_aborted(
            "run_26", p, c
        ),
        on_child_enqueued=lambda p, c: dstore.register_child_enqueued("run_26", p, c),
    )
    ctx._on_events_staged = lambda: None
    try:
        lease = q.claim("w1", lease_seconds=30.0)[0]
        pub = ChildRequestPublisher(context=ctx)
        coord = CommitCoordinator(
            context=ctx,
            child_publisher=pub,
            commit_items_fn=lambda *a, **kw: True,
        )
        task_stub = mock.MagicMock(lease=lease, parser_name="p")
        prepared = PreparedLeaseOutput(
            status="ready",
            child_entries=[
                {"child_id": "c1", "payload_json": "{}", "priority": 300},
                {"child_id": "c2", "payload_json": "{}", "priority": 300},
                {"child_id": "c3", "payload_json": "{}", "priority": 300},
            ],
            enqueued_children=set(),
            committed_pipelines=set(),
            buckets=[],
            bound_events=[],
            callbacks=[],
            result_digest="d",
        )
        with pytest.raises(QueueLimitError):
            coord.commit(task_stub, prepared)
        # All 3 unstaged deferred child nodes must be rolled back from TaskDispatchStore
        for cid in ("c1", "c2", "c3"):
            assert dstore.get_node_owner("run_26", cid) is None
    finally:
        ctx.close()


# ---------------------------------------------------------------------------
# P2-27: D2 fingerprint sequence round-trip & FingerprintPolicy.version validation
# ---------------------------------------------------------------------------


def test_p2_27_d2_fingerprint_sequence_roundtrip_and_version_validation():
    req_tuple = Request(
        "https://example.com/search",
        method="POST",
        params=[("a", "1"), ("a", "2")],
        data=[("k", "v1"), ("k", "v2")],
    )
    fp_before = req_tuple.compute_fingerprint()
    raw_v2 = serialize_request_v2(req_tuple, request_id="req_seq", run_id="run_seq")
    restored = deserialize_request_v2(raw_v2)
    assert restored.compute_fingerprint() == fp_before

    # Whitespace-trimmed valid versions normalize cleanly
    assert FingerprintPolicy(version=" v2 ").version == "v2"
    assert FingerprintPolicy(version="v1 ").version == "v1"

    with pytest.raises(ValueError):
        FingerprintPolicy(version="v99")

    # Invalid serialized version rejected
    bad_payload = safe_dumps(
        {
            "schema_version": 2,
            "url": "https://example.com/bad",
            "fingerprint_policy": {"include_method": True, "version": "v99"},
        }
    )
    with pytest.raises(DeserializationError):
        deserialize_request_v2(bad_payload)

    # Legacy serialized payload omitting "version" defaults safely to "v1"
    legacy_payload = safe_dumps(
        {
            "schema_version": 2,
            "url": "https://example.com/legacy",
            "fingerprint_policy": {"include_method": True},
        }
    )
    legacy_req = deserialize_request_v2(legacy_payload)
    assert legacy_req.fingerprint_policy.version == "v1"


# ---------------------------------------------------------------------------
# P2-28 & P3-33: Same-supervisor stop, terminate-failure -> STOPPING, RunStore base CAS
# ---------------------------------------------------------------------------


class _RetryingCasRunStore(RunStore):
    """Minimal RunStore subclass that invokes transition updater twice to expose stale closure flags."""

    def __init__(self, clock):
        self._clock = clock
        self._runs = {}
        self._simulate_retry = False

    def server_time(self) -> float:
        return float(self._clock())

    def create(self, record: RunRecord) -> RunRecord:
        self._runs[record.run_id] = RunRecord.from_dict(record.to_dict())
        return RunRecord.from_dict(record.to_dict())

    def get(self, run_id: str):
        rec = self._runs.get(run_id)
        return RunRecord.from_dict(rec.to_dict()) if rec else None

    def save(self, record: RunRecord) -> None:
        self._runs[record.run_id] = RunRecord.from_dict(record.to_dict())

    def list_runs(self, limit=50, *, offset=0, status=None):
        runs = [RunRecord.from_dict(r.to_dict()) for r in self._runs.values()]
        if status is not None:
            runs = [r for r in runs if r.status == status]
        return runs[offset : offset + limit]

    def transition(self, run_id: str, *, expected_statuses, updater):
        rec = self._runs.get(run_id)
        if rec is None:
            return None, False
        if expected_statuses is not None and rec.status not in expected_statuses:
            return RunRecord.from_dict(rec.to_dict()), False
        if self._simulate_retry:
            # First CAS attempt sees passing copy, then concurrent update bumps owner_epoch
            first_copy = RunRecord.from_dict(rec.to_dict())
            updater(first_copy)
            rec.owner_epoch = int(rec.owner_epoch or 0) + 10
        cur_copy = RunRecord.from_dict(rec.to_dict())
        res = updater(cur_copy)
        if res is False:
            return RunRecord.from_dict(rec.to_dict()), False
        self._runs[run_id] = cur_copy
        return RunRecord.from_dict(cur_copy.to_dict()), True


@pytest.mark.parametrize("kind", ["memory", "redis", "custom_cas_base"])
def test_p2_28_and_p3_33_same_supervisor_stop_and_base_runstore_cas_safety(
    kind, local_redis_p2p3
):
    now = [100.0]
    if kind == "memory":
        store = InMemoryRunStore(clock=lambda: now[0])
    elif kind == "redis":
        store = RedisRunStore(
            local_redis_p2p3, namespace=f"p2_28_{uuid.uuid4().hex[:8]}"
        )
    else:
        store = _RetryingCasRunStore(clock=lambda: now[0])

    store.create_run_record(
        RunRecord(run_id="r_28", spider_name="s", status=RunStatus.QUEUED)
    )
    claimed, ok = store.claim_owner(
        "r_28",
        supervisor_id="sup-a",
        host_id="host-a",
        owner_lease_seconds=60.0,
        activation_token="tok",
        execution_backend="kubernetes_job",
    )
    assert ok and claimed is not None
    _, intent_ok = store.record_launch_intent(
        "r_28",
        "sup-a",
        claimed.owner_epoch,
        execution_backend="kubernetes_job",
        execution_ref="k8s:default/job-r28-e1",
    )
    assert intent_ok is True

    # Another supervisor CANNOT claim termination while lease is active
    _, other_ok = store.claim_termination(
        "r_28",
        expected_owner_epoch=claimed.owner_epoch,
        terminator_id="sup-b",
        expected_execution_ref="k8s:default/job-r28-e1",
    )
    assert other_ok is False

    # Same supervisor restarted (no local handle) CAN stop via _handle_stop even before lease expires!
    class _StubRemoteBackend(ExecutionBackend):
        def __init__(self, verified: bool):
            self.verified = verified
            self.calls = []

        @property
        def backend_name(self) -> str:
            return "kubernetes_job"

        @property
        def supports_remote_termination(self) -> bool:
            return True

        def spawn(self, **kwargs) -> SpawnedExecution:
            raise AssertionError("not used")

        def probe(self, record: RunRecord) -> ExecutionProbeResult:
            return ExecutionProbeResult(alive=True, verified=True)

        def terminate(
            self, record: RunRecord, *, grace_period_seconds: float = 5.0
        ) -> TerminateResult:
            self.calls.append(record.execution_ref)
            return TerminateResult(terminated=self.verified, verified=self.verified)

    # First test transient terminate() failure -> RUNNING MUST transition to STOPPING
    fail_be = _StubRemoteBackend(verified=False)
    sup_fail = WorkerSupervisor(
        store,
        InMemoryCommandQueue(),
        {"s": "mod:fn"},
        supervisor_id="sup-a",
        execution_backend=fail_be,
    )
    sup_fail._handle_stop(RunCommand(run_id="r_28", action="stop"))
    assert fail_be.calls == ["k8s:default/job-r28-e1"]
    rec_mid = store.get("r_28")
    assert rec_mid is not None and rec_mid.status == RunStatus.STOPPING

    # Retry stop with verified terminate() -> cleanly settles to STOPPED!
    ok_be = _StubRemoteBackend(verified=True)
    sup_ok = WorkerSupervisor(
        store,
        InMemoryCommandQueue(),
        {"s": "mod:fn"},
        supervisor_id="sup-a",
        execution_backend=ok_be,
    )
    sup_ok._handle_stop(RunCommand(run_id="r_28", action="stop"))
    rec_end = store.get("r_28")
    assert rec_end is not None and rec_end.status == RunStatus.STOPPED

    if kind == "custom_cas_base":
        # Verify P3-33: base RunStore refuses expired takeover of SPAWNED and resets CAS flags on retry
        store.create_run_record(
            RunRecord(
                run_id="r_spawned",
                spider_name="s",
                status=RunStatus.RUNNING,
                owner_epoch=1,
                supervisor_id="sup-a",
                activation_stage=ActivationStage.SPAWNED.value,
                owner_lease_expires_at=10.0,
            )
        )
        _, tk_ok = store.claim_owner(
            "r_spawned",
            "sup-b",
            "host-b",
            30.0,
            allow_expired_takeover=True,
        )
        assert tk_ok is False

        store.create_run_record(
            RunRecord(
                run_id="r_cas",
                spider_name="s",
                status=RunStatus.RUNNING,
                owner_epoch=1,
                supervisor_id="sup-a",
                owner_lease_expires_at=10.0,
            )
        )
        store._simulate_retry = True
        _, cas_ok = store.record_launch_intent(
            "r_cas",
            "sup-a",
            1,
            execution_backend="kubernetes_job",
            execution_ref="k8s:default/x",
        )
        assert cas_ok is False


# ---------------------------------------------------------------------------
# P2-29: DockerExecutionBackend & HostAgentExecutionBackend deterministic launch intent
# ---------------------------------------------------------------------------


def test_p2_29_docker_and_host_agent_deterministic_launch_intent():
    # 1. DockerExecutionBackend
    docker_cmds = []

    def _docker_runner(cmd, stdin_b, timeout):
        docker_cmds.append(list(cmd))
        return subprocess.CompletedProcess(cmd, 0, b"cid_det_1\n", b"")

    docker_be = DockerExecutionBackend("strider:test", command_runner=_docker_runner)
    planned_d = docker_be.prepare_execution_ref(run_id="run_A", owner_epoch=2)
    assert planned_d is not None and planned_d.startswith("docker:strider-run-")
    ex_d = docker_be.spawn(
        run_id="run_A",
        target="mod:fn",
        bootstrap_envelope={"parameters": {}},
        owner_epoch=2,
        activation_token="tok",
        activation_timeout_seconds=5.0,
        env={},
    )
    assert ex_d.execution_ref == "docker:cid_det_1"
    assert "--name" in docker_cmds[0]
    name_idx = docker_cmds[0].index("--name")
    assert f"docker:{docker_cmds[0][name_idx + 1]}" == planned_d

    # 2. HostAgentExecutionBackend
    agent_bodies = []

    def _agent_transport(method, url, headers, body, timeout):
        agent_bodies.append(json.loads(body.decode("utf-8")) if body else {})
        return 200, json.dumps({"pid": 1234}).encode("utf-8")

    agent_be = HostAgentExecutionBackend(
        shared_secret="secret",
        endpoint_url="http://agent.local:8787",
        http_transport=_agent_transport,
    )
    planned_a = agent_be.prepare_execution_ref(run_id="run_B", owner_epoch=3)
    assert planned_a == "agent:run_B:3"
    ex_a = agent_be.spawn(
        run_id="run_B",
        target="mod:fn",
        bootstrap_envelope={"parameters": {}},
        owner_epoch=3,
        activation_token="tok",
        activation_timeout_seconds=5.0,
        env={},
    )
    assert ex_a.execution_ref == planned_a
    assert agent_bodies[0]["execution_ref"] == planned_a


# ---------------------------------------------------------------------------
# P2-30: MysqlPipeline UPSERT 0 < affected < n_reserved & DBUtils client_flag unwrap
# ---------------------------------------------------------------------------


def test_p2_30_mysql_upsert_partial_ignored_and_dbutils_client_flag_unwrap():
    def _make_pipe(executemany_returns, conn_obj):
        cursor = mock.MagicMock()
        cursor.executemany.side_effect = list(executemany_returns)
        cursor.fetchall.return_value = []
        cursor.warning_count = 0
        cursor.connection = conn_obj

        to_db = mock.MagicMock()
        to_db.get_connection.return_value = (conn_obj, cursor)
        pipe = MysqlPipeline(insert_policy=InsertPolicy.UPSERT)
        pipe._to_db = to_db
        from strider.pipelines.receipt import MysqlReceiptStore

        store = MysqlReceiptStore(to_db)
        store._schema_ready = True
        ctx = SinkExecutionContext(
            run_id="run_m30",
            request_id="req_m30",
            fencing_token=1,
        )
        return pipe, store, ctx

    # Case A: n_reserved=10, affected=2 under CLIENT_FOUND_ROWS=0 -> partial_ignored & committed_count <= 2
    raw_c0 = types.SimpleNamespace(client_flag=0, commit=lambda: None, rollback=lambda: None)
    pipe_a, store_a, ctx_a = _make_pipe([10, 2], raw_c0)
    rows10 = [{"id": i, "val": i} for i in range(10)]
    keys10 = [f"k{i}" for i in range(10)]
    res_a = pipe_a.commit_with_receipts(
        "items",
        rows10,
        operation="save",
        execution_context=ctx_a,
        receipt_store=store_a,
        pipeline_name="mysql",
        item_keys=keys10,
    )
    assert res_a.ok is True
    assert res_a.breakdown_ambiguous is True
    assert res_a.status == "partial_ignored"
    assert res_a.committed_count == 2
    assert res_a.affected_rows == 2

    # Case B: DBUtils-style nested wrapper exposing client_flag=2 (CLIENT_FOUND_ROWS) on raw inner conn
    raw_inner = types.SimpleNamespace(client_flag=2)
    steady = types.SimpleNamespace(_con=raw_inner)
    pooled = types.SimpleNamespace(
        _con=steady, commit=lambda: None, rollback=lambda: None
    )
    pipe_b, store_b, ctx_b = _make_pipe([2, 3], pooled)
    res_b = pipe_b.commit_with_receipts(
        "items",
        [{"id": 1}, {"id": 2}],
        operation="save",
        execution_context=ctx_b,
        receipt_store=store_b,
        pipeline_name="mysql",
        item_keys=["k1", "k2"],
    )
    assert res_b.ok is True
    assert res_b.breakdown_ambiguous is True
    assert res_b.inserted_count is None
    assert res_b.updated_count is None


# ---------------------------------------------------------------------------
# P2-31: worker_entry duck-typed allow_partial_success, direct RunResult, & pre-close capture
# ---------------------------------------------------------------------------


def test_p2_31_worker_entry_duck_typed_allow_partial_direct_result_and_pre_close(
    monkeypatch,
):
    # 1. Target returns a RunResult directly
    def _direct_failed_target(**kwargs):
        return RunResult(
            execution_status="succeeded", delivery_status="failed", dead=1
        )

    monkeypatch.setattr(
        "strider.control.worker_entry._load_target", lambda spec: _direct_failed_target
    )
    rc1, st1, _, rr1 = _execute_worker_detailed("mod:direct", "r1", {})
    assert rc1 == 1 and st1 == RunStatus.FAILED and rr1 is not None and rr1["dead"] == 1

    # 2. Custom runner with non-RunResult .result attr + duck-typed executor (allow_partial_success=True)
    #    + .close() clearing internal state
    class _DuckRunner:
        def __init__(self):
            self.result = "arbitrary_non_runresult_string"
            self.executor = types.SimpleNamespace(
                result=RunResult(
                    execution_status="succeeded",
                    delivery_status="partial_failure",
                    succeeded=2,
                    dead=1,
                ),
                context=types.SimpleNamespace(
                    config=types.SimpleNamespace(allow_partial_success=True)
                ),
            )

        def run(self):
            pass

        def close(self):
            self.executor.result = None

    monkeypatch.setattr(
        "strider.control.worker_entry._load_target",
        lambda spec: (lambda **kwargs: _DuckRunner()),
    )
    rc2, st2, _, rr2 = _execute_worker_detailed("mod:duck", "r2", {})
    assert rc2 == 0 and st2 == RunStatus.SUCCEEDED
    assert rr2 is not None and rr2["delivery_status"] == "partial_failure"


# ---------------------------------------------------------------------------
# P2-32: Spider / BatchSpider / TaskSpider consistent .result exposure
# ---------------------------------------------------------------------------


def test_p2_32_spider_adapters_consistent_result_on_early_stop_begin_error_and_monitor():
    # 1. Spider: pre-start stop -> stopped/incomplete
    class DemoSpider(Spider):
        def start_requests(self):
            return []

    sp_stop = DemoSpider(
        use_runtime_v2=True,
        queue_backend="memory",
        redis_key="p2_32_stop",
        pipelines=[],
    )
    sp_stop.stop_spider()
    sp_stop.run()
    assert sp_stop.result is not None
    assert sp_stop.result.execution_status == "stopped"
    assert sp_stop.result.delivery_status == "incomplete"

    # 2. Spider: _begin_callback raises -> failed/failed (not None!)
    sp_err = DemoSpider(
        use_runtime_v2=True,
        queue_backend="memory",
        redis_key="p2_32_err",
        pipelines=[],
        begin_callback=lambda: (_ for _ in ()).throw(RuntimeError("begin boom")),
    )
    with pytest.raises(RuntimeError, match="begin boom"):
        sp_err.run()
    assert sp_err.result is not None
    assert sp_err.result.execution_status == "failed"
    assert sp_err.result.delivery_status == "failed"

    # 3. Spider: start_monitor_task() with _v2_queue is None preserves .result!
    sp_mon = DemoSpider(
        use_runtime_v2=True,
        queue_backend="memory",
        redis_key="p2_32_mon",
        pipelines=[],
        keep_alive=False,
    )
    sp_mon.start_monitor_task()
    assert sp_mon.result is not None
    assert sp_mon.result.execution_status == "succeeded"

    # 4. TaskSpider: pre-start stop & _begin_callback error
    class DemoTaskSpider(TaskSpider):
        def start_requests(self, task):
            return []

    ts_stop = DemoTaskSpider(
        use_runtime_v2=True,
        queue_backend="memory",
        redis_key="p2_32_ts_stop",
        pipelines=[],
        task_source=InMemoryTaskSource([]),
    )
    ts_stop.stop()
    ts_stop.run()
    assert ts_stop.result is not None
    assert ts_stop.result.execution_status == "stopped"

    ts_err = DemoTaskSpider(
        use_runtime_v2=True,
        queue_backend="memory",
        redis_key="p2_32_ts_err",
        pipelines=[],
        task_source=InMemoryTaskSource([]),
        begin_callback=lambda: (_ for _ in ()).throw(RuntimeError("ts begin boom")),
    )
    with pytest.raises(RuntimeError, match="ts begin boom"):
        ts_err.run()
    assert ts_err.result is not None
    assert ts_err.result.execution_status == "failed"

    # 5. BatchSpider: pre-start stop & _begin_callback error
    class DemoBatchSpider(BatchSpider):
        def start_requests(self, task):
            return []

    bs_stop = DemoBatchSpider(
        use_runtime_v2=True,
        queue_backend="memory",
        redis_key="p2_32_bs_stop",
        pipelines=[],
        task_source=InMemoryTaskSource([]),
        batch_coordinator=InMemoryBatchCoordinator("demo_batch"),
    )
    bs_stop.stop()
    bs_stop.run()
    assert bs_stop.result is not None
    assert bs_stop.result.execution_status == "stopped"

    bs_err = DemoBatchSpider(
        use_runtime_v2=True,
        queue_backend="memory",
        redis_key="p2_32_bs_err",
        pipelines=[],
        task_source=InMemoryTaskSource([]),
        batch_coordinator=InMemoryBatchCoordinator("demo_batch"),
        begin_callback=lambda: (_ for _ in ()).throw(RuntimeError("bs begin boom")),
    )
    with pytest.raises(RuntimeError, match="bs begin boom"):
        bs_err.run()
    assert bs_err.result is not None
    assert bs_err.result.execution_status == "failed"


# ---------------------------------------------------------------------------
# P3-34, P3-35, P3-36: SELF_SKIPPED metrics, registry isolation, worker.start failure
# ---------------------------------------------------------------------------


def test_p3_34_35_36_self_skipped_metrics_registry_isolation_and_worker_start_failure():
    # P3-34: SELF_SKIPPED records enqueue_attempted & enqueue_duplicate consistently
    q34 = InMemoryLeaseQueue()
    q34.enqueue("self_req", "{}")
    ctx34 = RuntimeContext(
        RuntimeConfig(spider_name="p3_34", thread_count=1, keep_alive=False),
        queue=q34,
        pipelines=[],
        parser_registry=ParserRegistry(),
    )
    try:
        lease = q34.claim("w1", lease_seconds=30.0)[0]
        pub = ChildRequestPublisher(context=ctx34)
        st = pub.publish_child(
            lease,
            "self_req",
            "{}",
            priority=300,
            max_retries=1,
            enqueued_children=set(),
        )
        assert st == ChildPublishStatus.SELF_SKIPPED
        assert ctx34.enqueue_attempted == 1
        assert ctx34.enqueue_duplicate == 1
        assert ctx34.enqueue_inserted == 0
    finally:
        ctx34.close()

    # P3-35: Reusing external EventHandlerRegistry across two runs binds DEFERRED_CHILD_PUBLISH_HANDLER to Run 2
    shared_reg = EventHandlerRegistry()
    q1 = InMemoryLeaseQueue()
    ctx1 = RuntimeContext(
        RuntimeConfig(spider_name="p3_35_1", thread_count=1, keep_alive=False),
        queue=q1,
        pipelines=[],
        parser_registry=ParserRegistry(),
        event_handler_registry=shared_reg,
    )
    ctx1.close()

    q2 = InMemoryLeaseQueue()
    ctx2 = RuntimeContext(
        RuntimeConfig(spider_name="p3_35_2", thread_count=1, keep_alive=False),
        queue=q2,
        pipelines=[],
        parser_registry=ParserRegistry(),
        event_handler_registry=shared_reg,
    )
    try:
        assert shared_reg.get(DEFERRED_CHILD_PUBLISH_HANDLER) is None
        h2 = ctx2.event_handlers.get(DEFERRED_CHILD_PUBLISH_HANDLER)
        assert h2 is not None
        h2(
            RuntimeEvent(
                event_id="ev_35",
                event_type="deferred_child",
                handler_name=DEFERRED_CHILD_PUBLISH_HANDLER,
                payload={"child_id": "c_35", "payload_json": "{}"},
            )
        )
        assert q2.stats().ready == 1
        assert q1.stats().ready == 0
    finally:
        ctx2.close()

    # P3-36: ParserWorker.start() failing mid-loop still triggers deferred finalize once started worker exits
    entered_w0 = threading.Event()
    release_w0 = threading.Event()
    q36 = InMemoryLeaseQueue()
    q36.enqueue(
        "r_block",
        serialize_request_v2(
            Request("https://example.com/b", parser_name="slow"),
            request_id="r_block",
            run_id="run_36",
        ),
    )

    class _SlowParser(BaseParser):
        name = "slow"

        def parse(self, request, response):
            entered_w0.set()
            release_w0.wait(timeout=3.0)

    class _StubDl:
        def download(self, req):
            return types.SimpleNamespace(status_code=200, text="ok", content=b"ok", url=req.url)

        def close(self):
            pass

    ctx36 = RuntimeContext(
        RuntimeConfig(
            spider_name="p3_36",
            thread_count=2,
            keep_alive=False,
            grace_period_seconds=0.05,
            retry=RetryConfig(max_retries=1, lease_seconds=30.0),
        ),
        run_id="run_36",
        queue=q36,
        pipelines=[],
        parser_registry=ParserRegistry([_SlowParser()]),
        downloader_factory=lambda use_session: _StubDl(),
    )
    ex36 = RuntimeExecutor(ctx36)

    start_calls = [0]
    orig_start = threading.Thread.start

    def _fail_second_worker(self_thread):
        if "p3_36-worker-" in (self_thread.name or ""):
            start_calls[0] += 1
            if start_calls[0] == 2:
                # Wait until worker 0 is actively executing inside parse() so grace period expires
                entered_w0.wait(timeout=2.0)
                raise RuntimeError("OS thread creation failed on worker-1")
        return orig_start(self_thread)

    with mock.patch.object(threading.Thread, "start", _fail_second_worker):
        with pytest.raises(RuntimeError, match="OS thread creation failed"):
            ex36.run_blocking(seed=False)

    # Worker 0 is still alive -> deferred close armed, context NOT closed prematurely
    assert ctx36._closed is False
    # Release worker 0 -> _remaining_workers must drop from 1 to 0 and trigger _finalize_run_resources()!
    release_w0.set()
    deadline = time.time() + 3.0
    while time.time() < deadline and not ctx36._closed:
        time.sleep(0.02)
    assert ctx36._closed is True
