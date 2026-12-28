# -*- coding: utf-8 -*-
"""
Targeted regression and fault-injection tests covering the remaining 9 [P2] and
7 [P3] findings (#12, #14, #15, #17, #18, #20, #21, #22, #23, #25, #26, #27,
#28, #29, #30, #31) from the second independent code review.
"""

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
from strider.control.models import RunCommand, RunRecord, RunStatus
from strider.control.store import InMemoryCommandQueue, InMemoryRunStore, RunStore
from strider.control.supervisor import WorkerSupervisor
from strider.control.worker_entry import _extract_result_and_executor
from strider.core.base_parser import BaseParser
from strider.core.events import (
    DEFERRED_CHILD_PUBLISH_HANDLER,
    EventBackpressureRetryError,
    EventHandlerRegistry,
    EventOutboxDispatcher,
    InMemoryEventOutboxStore,
    RedisEventOutboxStore,
    RuntimeEvent,
)
from strider.core.lease_processor import (
    ChildPublishStatus,
    ChildRequestPublisher,
    CommitCoordinator,
    LoadedLeaseTask,
    PreparedLeaseOutput,
)
from strider.core.runtime import (
    RunResult,
    RuntimeConfig,
    RuntimeContext,
    RuntimeExecutor,
)
from strider.core.serialization import ParserRegistry
from strider.core.spiders.batch_spider import BatchSpider
from strider.core.spiders.spider import Spider
from strider.core.spiders.task_spider import TaskSpider
from strider.core.task_dispatch import (
    InMemoryTaskDispatchStore,
    RedisTaskDispatchStore,
    TaskDispatchRecord,
    TaskDispatchStatus,
)
from strider.core.task_runtime import (
    InMemoryBatchCoordinator,
    InMemoryTaskSource,
    TaskBatchRunner,
)
from strider.network.request import Request
from strider.queue.base import (
    InMemoryLeaseQueue,
    QueueFullError,
    QueueGovernanceConfig,
    QueueLimitError,
)


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


@pytest.fixture(scope="module")
def local_redis_v2_p2p3():
    redis_bin = shutil.which("redis-server")
    if not redis_bin:
        pytest.skip("redis-server binary not available")
    port = _find_free_port()
    tmpdir = tempfile.mkdtemp(prefix="strider_v2_p2p3_redis_")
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
    client = redis.Redis(
        host="127.0.0.1", port=port, decode_responses=True, socket_timeout=5.0
    )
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
# #12 [P2] & #26 [P3]: Unified max_children_per_task, self-skip & retry accounting
# ---------------------------------------------------------------------------


def test_p2_12_and_p3_26_unified_child_cap_self_skip_and_retry():
    q = InMemoryLeaseQueue(governance=QueueGovernanceConfig(max_children_per_task=1))
    outbox = InMemoryEventOutboxStore()
    registry = ParserRegistry()

    class DummyParser(BaseParser):
        name = "p"

        def parse(self, request, response):
            return []

    registry.register(DummyParser(), name="p")
    cfg = RuntimeConfig(spider_name="p2_12")
    ctx = RuntimeContext(
        config=cfg,
        queue=q,
        parser_registry=registry,
        event_outbox=outbox,
        run_id="run_p2_12",
    )
    # Mark active event dispatcher so QueueFullError defers into Outbox
    ctx._on_events_staged = lambda: None

    # 1) #12: Child 1 hits QueueFullError -> deferred; Child 2 would succeed directly,
    #    but unified cap (max_children_per_task=1) must block Child 2 BEFORE publish!
    q.enqueue("parent_1", "{}", priority=300)
    lease = q.claim("w1", lease_seconds=30.0, count=1)[0]
    parent_req = Request("https://example.com/root", request_id="parent_1")
    task1 = LoadedLeaseTask(lease=lease, request=parent_req, parser_name="p")

    publisher = ChildRequestPublisher(ctx)
    orig_enqueue_child = q.enqueue_child_with_progress
    publish_calls = []

    def _flaky_enqueue_child(parent_id, child_id, payload, **kw):
        publish_calls.append(child_id)
        if child_id == "c1":
            raise QueueFullError("queue full on c1")
        return orig_enqueue_child(parent_id, child_id, payload, **kw)

    q.enqueue_child_with_progress = _flaky_enqueue_child
    coordinator = CommitCoordinator(ctx, publisher, lambda *a, **kw: True)
    prepared = PreparedLeaseOutput(
        status="ready",
        child_entries=[
            {"child_id": "c1", "payload_json": "{}", "priority": 300},
            {"child_id": "c2", "payload_json": "{}", "priority": 300},
        ],
        enqueued_children=set(),
    )
    with pytest.raises(QueueLimitError):
        coordinator.commit(task1, prepared)
    # c2 must NOT have been published because c1 already consumed the unified cap of 1
    assert publish_calls == ["c1"]
    assert q.get_request_state("c2") is None

    # 2) #26: Self-skipped child does not consume quota; retry skips already-persisted child
    q.enqueue_child_with_progress = orig_enqueue_child
    q2 = InMemoryLeaseQueue(governance=QueueGovernanceConfig(max_children_per_task=1))
    ctx2 = RuntimeContext(
        config=RuntimeConfig(spider_name="p3_26"),
        queue=q2,
        parser_registry=registry,
        event_outbox=InMemoryEventOutboxStore(),
        run_id="run_p3_26",
    )
    q2.enqueue("parent_2", "{}", priority=300)
    lease2 = q2.claim("w1", lease_seconds=30.0, count=1)[0]
    parent_req2 = Request("https://example.com/root2", request_id="parent_2")
    task2 = LoadedLeaseTask(lease=lease2, request=parent_req2, parser_name="p")

    pub2 = ChildRequestPublisher(ctx2)
    coord2 = CommitCoordinator(ctx2, pub2, lambda *a, **kw: True)
    enqueued_set = set()
    res_self = pub2.publish_child(
        lease2,
        "parent_2",
        "{}",
        priority=300,
        max_retries=3,
        enqueued_children=enqueued_set,
        use_non_atomic_fallback=False,
        compensation_mode=False,
        defer_on_full=False,
    )
    assert res_self == ChildPublishStatus.SELF_SKIPPED
    assert "parent_2" not in enqueued_set

    # Self-skipped parent_2 must NOT consume max_children_per_task=1, so real_c1 succeeds
    prep_self_and_real = PreparedLeaseOutput(
        status="ready",
        child_entries=[
            {"child_id": "parent_2", "payload_json": "{}", "priority": 300},
            {"child_id": "real_c1", "payload_json": "{}", "priority": 300},
        ],
        enqueued_children=set(),
    )
    outcome_first = coord2.commit(task2, prep_self_and_real)
    assert outcome_first.status == "acked"
    assert "parent_2" not in prep_self_and_real.enqueued_children
    assert "real_c1" in prep_self_and_real.enqueued_children

    # Retry scenario: prepared.enqueued_children already has "real_c1" from prior attempt;
    # re-running commit with duplicate [real_c1, real_c1] must NOT double-count enqueue_duplicate!
    q2.enqueue("parent_3", "{}", priority=300)
    lease3 = q2.claim("w1", lease_seconds=30.0, count=1)[0]
    task3 = LoadedLeaseTask(
        lease=lease3,
        request=Request("https://example.com/root3", request_id="parent_3"),
        parser_name="p",
    )
    dup_before = ctx2.enqueue_duplicate
    prep_retry = PreparedLeaseOutput(
        status="ready",
        child_entries=[
            {"child_id": "real_c1", "payload_json": "{}", "priority": 300},
            {"child_id": "real_c1", "payload_json": "{}", "priority": 300},
        ],
        enqueued_children={"real_c1"},
    )
    outcome_retry = coord2.commit(task3, prep_retry)
    assert outcome_retry.status == "acked"
    assert ctx2.enqueue_duplicate == dup_before


# ---------------------------------------------------------------------------
# #14 [P2] & #25 [P3]: Outbox deferred detection & backpressure backoff
# ---------------------------------------------------------------------------


def test_p2_14_and_p3_25_outbox_deferred_detection_and_backpressure_backoff():
    q = InMemoryLeaseQueue()
    outbox = InMemoryEventOutboxStore()
    registry = ParserRegistry()

    class DummyParser(BaseParser):
        name = "p"

        def parse(self, request, response):
            return []

    registry.register(DummyParser(), name="p")
    ctx = RuntimeContext(
        config=RuntimeConfig(spider_name="p2_14"),
        queue=q,
        parser_registry=registry,
        event_outbox=outbox,
        run_id="run_p2_14",
    )

    # #14: Stage deferred_child directly into Outbox (simulating crash/restart or sibling worker
    # where local in-memory _deferred_child_event_ids is empty).
    ev = RuntimeEvent(
        event_type="deferred_child",
        handler_name=DEFERRED_CHILD_PUBLISH_HANDLER,
        payload={"child_id": "c_deferred"},
        run_id="run_p2_14",
        request_id="parent_x",
        event_id="ev_def_1",
    )
    outbox.stage_events([ev])
    assert ctx.has_pending_deferred_children(include_outbox=False) is False
    assert ctx.has_pending_deferred_children(include_outbox=True) is True

    # #25: Backpressure backoff must NOT be reset by empty drain_once() while event is delayed
    handlers = EventHandlerRegistry()
    attempts = [0]

    def _bp_handler(event: RuntimeEvent):
        attempts[0] += 1
        if attempts[0] == 1:
            raise EventBackpressureRetryError("queue full", delay_seconds=0.12)

    handlers.register(DEFERRED_CHILD_PUBLISH_HANDLER, _bp_handler)
    dispatcher = EventOutboxDispatcher(
        outbox,
        handlers,
        poll_interval=0.05,
        retry_backoff_seconds=0.05,
    )
    processed = dispatcher.drain_once()
    assert processed == 1
    assert dispatcher.is_in_backpressure_backoff() is True
    bp_before = dispatcher._consecutive_backpressure_batches
    assert bp_before >= 1

    # Immediate empty drain while event is still delayed must preserve backoff state
    assert dispatcher.drain_once() == 0
    assert dispatcher._consecutive_backpressure_batches == bp_before
    assert dispatcher.is_in_backpressure_backoff() is True

    # Wait until event becomes due, drain succeeds, then empty drain clears backoff
    time.sleep(0.16)
    assert dispatcher.drain_once() == 1
    assert ctx.has_pending_deferred_children(include_outbox=True) is False
    assert dispatcher.drain_once() == 0
    assert dispatcher.is_in_backpressure_backoff() is False


def test_p2_14_redis_has_active_event_type(local_redis_v2_p2p3):
    ns = f"p2_14_redis_{uuid.uuid4().hex[:8]}"
    store = RedisEventOutboxStore(namespace=ns, redis_client=local_redis_v2_p2p3)
    assert store.has_active_event_type("deferred_child") is False

    # Stage >64 non-matching events followed by a deferred_child event to test chunked scan
    noise = [
        RuntimeEvent(
            event_type="notification",
            handler_name="h_noise",
            payload={"idx": i},
            run_id="r_redis",
            request_id=f"req_{i}",
            event_id=f"ev_noise_{i}",
        )
        for i in range(70)
    ]
    deferred = RuntimeEvent(
        event_type="deferred_child",
        handler_name=DEFERRED_CHILD_PUBLISH_HANDLER,
        payload={"child_id": "c_late"},
        run_id="r_redis",
        request_id="req_parent",
        event_id="ev_def_late",
    )
    store.stage_events(noise + [deferred])
    assert store.has_active_event_type("deferred_child") is True

    # Claim all 71 so deferred_child moves from ready -> leased; must still report True
    claimed = store.claim_events(worker_id="w_redis", lease_seconds=30.0, limit=100)
    def_rec = next(r for r in claimed if r.event.event_id == "ev_def_late")
    assert store.has_active_event_type("deferred_child") is True

    # ACK deferred_child -> now only notification remains
    assert store.ack_event(def_rec.event.event_id, def_rec.lease_token) is True
    assert store.has_active_event_type("deferred_child") is False
    assert store.has_active_event_type("notification") is True


# ---------------------------------------------------------------------------
# #15 [P2]: active_tasks > 0 beats partial_failure under allow_partial_success
# ---------------------------------------------------------------------------


def test_p2_15_active_tasks_precedes_partial_failure_under_allow_partial_success():
    q = InMemoryLeaseQueue()
    registry = ParserRegistry()

    class DummyParser(BaseParser):
        name = "p"

        def parse(self, request, response):
            return []

    registry.register(DummyParser(), name="p")
    cfg = RuntimeConfig(spider_name="p2_15", allow_partial_success=True)
    ctx = RuntimeContext(
        config=cfg,
        queue=q,
        parser_registry=registry,
        event_outbox=InMemoryEventOutboxStore(),
        run_id="run_p2_15",
    )
    ctx.record_success()
    ctx.record_anonymous_dead(1)
    # Leave 1 active task still in queue
    q.enqueue("still_active_req", "{}", priority=300)

    executor = RuntimeExecutor(ctx)
    res, resolved = executor._compute_run_result("succeeded")
    assert res.delivery_status == "incomplete"
    assert resolved == "incomplete"


# ---------------------------------------------------------------------------
# #17 [P2]: Transient nack_task exhausting retries records delivery evidence
# ---------------------------------------------------------------------------


def test_p2_17_transient_nack_exhausted_to_terminal_records_delivery_evidence():
    q = InMemoryLeaseQueue()
    source = InMemoryTaskSource(
        [{"id": 1, "url": "https://example.com/1"}],
        max_retries=0,
    )
    dstore = InMemoryTaskDispatchStore()
    registry = ParserRegistry()

    class TaskSeedParser(BaseParser):
        name = "p"

        def start_requests(self, task):
            yield Request(task["url"], parser_name="p")

        def parse(self, request, response):
            return []

    registry.register(TaskSeedParser(), name="p")
    runner = TaskBatchRunner(
        RuntimeConfig(spider_name="p2_17", thread_count=1),
        parser_registry=registry,
        task_source=source,
        dispatch_store=dstore,
        queue=q,
        run_id="run_p2_17",
    )

    # Simulate transient enqueue error during _publish_dispatch: nack_task(permanent=False)
    # exhausts max_retries=0 inside TaskSource so task transitions to terminal state=-1.
    q.enqueue = mock.Mock(side_effect=RuntimeError("transient queue outage"))
    tasks = source.claim_tasks(limit=1, lease_seconds=30.0)
    assert len(tasks) == 1
    runner._dispatch_task_record(tasks[0])

    assert source.get_task_lease_state(tasks[0].task_id)[0] == -1
    dead_ev, _, _ = runner.context.get_delivery_evidence()
    assert dead_ev >= 1


# ---------------------------------------------------------------------------
# #18 [P2]: Concurrent TaskStateEvent staging refcount & rollback safety
# ---------------------------------------------------------------------------


def test_p2_18_concurrent_task_state_staging_refcount_and_rollback():
    q = InMemoryLeaseQueue()
    source = InMemoryTaskSource([{"id": f"t{i}"} for i in range(1, 5)])
    tokens = {task.task_id: task.lease_token for task in source.claim_tasks()}
    dstore = InMemoryTaskDispatchStore()
    registry = ParserRegistry()

    class DummyParser(BaseParser):
        name = "p"

        def parse(self, request, response):
            return []

    registry.register(DummyParser(), name="p")
    runner = TaskBatchRunner(
        RuntimeConfig(spider_name="p2_18", thread_count=1),
        parser_registry=registry,
        task_source=source,
        dispatch_store=dstore,
        queue=q,
        run_id="run_p2_18",
    )

    def _make_dispatch(did: str, tid: str) -> None:
        rec = TaskDispatchRecord(
            dispatch_id=did,
            run_id="run_p2_18",
            batch_id="",
            task_id=tid,
            task_stable_key=tid,
            claim_token=tokens[tid],
            status=TaskDispatchStatus.STAGED,
            request_events=({"request_id": f"root_{did}", "payload": "{}"},),
        )
        assert dstore.stage_dispatch(rec)[0] == "staged"
        dstore.mark_published(did, claim_token=rec.claim_token)

    # Case 1: Worker A stages, Worker B stages & commits, Worker A rolls back -> stays explicit
    _make_dispatch("dsp_c1", "t1")
    assert runner._on_task_state_event_staged("t1", "dsp_c1", -1) is True
    assert runner._on_task_state_event_staged("t1", "dsp_c1", -1) is False
    runner._on_task_state_event_committed("t1", "dsp_c1")
    runner._on_task_state_event_rollback("t1", "dsp_c1")
    assert dstore.get_dispatch("dsp_c1").explicit_updated is True

    # Case 2: Both A and B fail -> only cleared when LAST staging rolls back
    _make_dispatch("dsp_c2", "t2")
    assert runner._on_task_state_event_staged("t2", "dsp_c2", -1) is True
    assert runner._on_task_state_event_staged("t2", "dsp_c2", -1) is False
    runner._on_task_state_event_rollback("t2", "dsp_c2")
    assert dstore.get_dispatch("dsp_c2").explicit_updated is True
    runner._on_task_state_event_rollback("t2", "dsp_c2")
    assert dstore.get_dispatch("dsp_c2").explicit_updated is False

    # Case 3: state == 0 bumps requeue_epoch; failure inside _bump_requeue_epoch rolls back cleanly
    _make_dispatch("dsp_c3", "t3")
    assert runner._on_task_state_event_staged("t3", "dsp_c3", 0) is True
    assert dstore.get_requeue_epoch("run_p2_18", "", "t3") >= 1
    runner._on_task_state_event_committed("t3", "dsp_c3")

    _make_dispatch("dsp_c4", "t4")
    with mock.patch.object(
        runner, "_bump_requeue_epoch", side_effect=RuntimeError("boom")
    ):
        with pytest.raises(RuntimeError, match="boom"):
            runner._on_task_state_event_staged("t4", "dsp_c4", 0)
    assert dstore.get_dispatch("dsp_c4").explicit_updated is False
    assert "dsp_c4" not in runner._explicit_staging_refs


# ---------------------------------------------------------------------------
# #27 [P3], #28 [P3], #29 [P3]: Redis dispatch run_id fence, ABORTED GC & batch_epoch
# ---------------------------------------------------------------------------


def test_p3_27_p3_28_p3_29_redis_dispatch_fence_aborted_gc_and_batch_epoch(
    local_redis_v2_p2p3,
):
    ns = f"p3_disp_{uuid.uuid4().hex[:8]}"
    rstore = RedisTaskDispatchStore(namespace=ns, redis_client=local_redis_v2_p2p3)
    mstore = InMemoryTaskDispatchStore()

    for label, store in (("memory", mstore), ("redis", rstore)):
        rec1 = TaskDispatchRecord(
            dispatch_id=f"d1_{label}",
            run_id="run_alpha",
            batch_id="b1",
            batch_epoch=7,
            task_id="task_1",
            task_stable_key="stable_1",
            claim_token="tok_1",
            status=TaskDispatchStatus.STAGED,
            request_events=({"request_id": f"root1_{label}", "payload": "{}"},),
        )
        store.stage_dispatch(rec1)
        store.mark_published(rec1.dispatch_id, claim_token="tok_1")
        assert (
            store.register_child_enqueuing(
                "run_alpha", f"root1_{label}", f"child1_{label}"
            )
            is True
        )

        # #29: list_dispatches_for_lease_renewal propagates batch_epoch
        refs = store.list_dispatches_for_lease_renewal("run_alpha")
        assert len(refs) == 1
        assert refs[0].dispatch_id == rec1.dispatch_id
        assert refs[0].batch_epoch == 7

        # #27: mark_explicit_updated & clear_explicit_updated enforce strict run_id fence
        # (including rejecting empty run_id="" against a non-empty dispatch.run_id)
        for bad_rid in ("wrong_run", ""):
            assert (
                store.mark_explicit_updated(
                    bad_rid, "task_1", dispatch_id=rec1.dispatch_id
                )
                is False
            )
        assert store.get_dispatch(rec1.dispatch_id).explicit_updated is False
        assert (
            store.mark_explicit_updated(
                "run_alpha", "task_1", dispatch_id=rec1.dispatch_id
            )
            is True
        )
        assert store.get_dispatch(rec1.dispatch_id).explicit_updated is True
        for bad_rid in ("wrong_run", ""):
            assert (
                store.clear_explicit_updated(bad_rid, rec1.dispatch_id) is False
            )
        assert store.get_dispatch(rec1.dispatch_id).explicit_updated is True
        assert (
            store.clear_explicit_updated("run_alpha", rec1.dispatch_id) is True
        )
        assert store.get_dispatch(rec1.dispatch_id).explicit_updated is False

    # #28: Redis stage_dispatch cleans ABORTED nodes of prior dispatch from req_nodes Hash
    assert (
        rstore.abort_dispatch(
            "d1_redis",
            claim_token="tok_1",
            reason="lease_lost",
            abort_pending_nodes=True,
        )
        is True
    )
    req_nodes_key = f"{rstore._req_nodes_prefix}:run_alpha"
    rec2 = TaskDispatchRecord(
        dispatch_id="d2_redis",
        run_id="run_alpha",
        batch_id="b1",
        batch_epoch=7,
        task_id="task_1",
        task_stable_key="stable_1",
        claim_token="tok_2",
        status=TaskDispatchStatus.STAGED,
        request_events=({"request_id": "root2_redis", "payload": "{}"},),
    )
    status2, _ = rstore.stage_dispatch(rec2)
    assert status2 == "staged"
    remaining_nodes = local_redis_v2_p2p3.hgetall(req_nodes_key)
    assert "root1_redis" not in remaining_nodes
    assert "child1_redis" not in remaining_nodes
    assert "root2_redis" in remaining_nodes


# ---------------------------------------------------------------------------
# #20 [P2] & #21 [P2]: Docker explicit --name & HostAgent host_id resolution
# ---------------------------------------------------------------------------


def test_p2_20_docker_explicit_name_skips_planned_ref():
    backend_explicit = DockerExecutionBackend(
        image="strider:test",
        extra_run_args=["--name", "shared-worker"],
        command_runner=lambda cmd, inp, timeout: types.SimpleNamespace(
            returncode=1, stdout=b"", stderr=b"conflict"
        ),
    )
    assert backend_explicit.prepare_execution_ref(run_id="r1", owner_epoch=1) is None

    backend_eq = DockerExecutionBackend(
        image="strider:test",
        extra_run_args=["--name=shared-worker"],
    )
    assert backend_eq.prepare_execution_ref(run_id="r1", owner_epoch=1) is None

    backend_auto = DockerExecutionBackend(image="strider:test")
    ref = backend_auto.prepare_execution_ref(run_id="r1", owner_epoch=2)
    assert ref is not None and ref.startswith("docker:strider-run-")

    # Under WorkerSupervisor, failed spawn with explicit --name must NOT call terminate()
    store = InMemoryRunStore()
    cmd_q = InMemoryCommandQueue()
    term_spy = mock.MagicMock(
        return_value=TerminateResult(terminated=True, verified=True)
    )
    backend_explicit.terminate = term_spy
    sup = WorkerSupervisor(
        store,
        cmd_q,
        {"sp": "mod:fn"},
        supervisor_id="sup_docker",
        host_id="host_1",
        execution_backend=backend_explicit,
    )
    store.save(
        RunRecord(
            run_id="run_doc_1",
            spider_name="sp",
            status=RunStatus.QUEUED,
            parameters={},
        )
    )
    cmd_q.publish(
        RunCommand(command_id="cmd_d1", action="start", run_id="run_doc_1")
    )
    sup.process_once()
    assert term_spy.call_count == 0
    assert store.get("run_doc_1").status == RunStatus.FAILED


def test_p2_21_host_agent_prepare_ref_host_id_and_legacy_backend_compat():
    backend = HostAgentExecutionBackend(
        shared_secret="secret-key",
        host_endpoint_resolver=lambda h: (
            "http://agent-a:9000" if h == "host-a" else None
        ),
    )
    assert (
        backend.prepare_execution_ref(
            run_id="r1", owner_epoch=1, host_id="host-missing"
        )
        is None
    )
    assert (
        backend.prepare_execution_ref(run_id="r1", owner_epoch=1, host_id="host-a")
        == "agent:r1:1"
    )

    # Under WorkerSupervisor with unresolved host_id, failed spawn marks FAILED (not STOPPING)
    store = InMemoryRunStore()
    cmd_q = InMemoryCommandQueue()
    sup = WorkerSupervisor(
        store,
        cmd_q,
        {"sp": "mod:fn"},
        supervisor_id="sup_ha",
        host_id="host-missing",
        execution_backend=backend,
    )
    store.save(
        RunRecord(
            run_id="run_ha_1",
            spider_name="sp",
            status=RunStatus.QUEUED,
            parameters={},
        )
    )
    cmd_q.publish(
        RunCommand(command_id="cmd_ha1", action="start", run_id="run_ha_1")
    )
    sup.process_once()
    rec = store.get("run_ha_1")
    assert rec.status == RunStatus.FAILED
    assert rec.execution_ref is None

    # Legacy 2-kwarg ExecutionBackend subclass remains compatible with _handle_start()
    class _LegacyBackend(ExecutionBackend):
        @property
        def backend_name(self) -> str:
            return "legacy_remote"

        @property
        def supports_remote_termination(self) -> bool:
            return True

        def prepare_execution_ref(self, *, run_id: str, owner_epoch: int):
            return f"legacy:{run_id}:{owner_epoch}"

        def spawn(self, **kwargs):
            return SpawnedExecution(
                execution_backend="legacy_remote",
                execution_ref=f"legacy:{kwargs['run_id']}:{kwargs['owner_epoch']}",
                pid=None,
                process_birth_time=None,
            )

        def probe(self, record: RunRecord) -> ExecutionProbeResult:
            return ExecutionProbeResult(alive=True, verified=True)

        def terminate(self, record: RunRecord, *, grace_period_seconds: float = 5.0):
            return TerminateResult(terminated=True, verified=True)

    store2 = InMemoryRunStore()
    cmd_q2 = InMemoryCommandQueue()
    sup2 = WorkerSupervisor(
        store2,
        cmd_q2,
        {"sp": "mod:fn"},
        supervisor_id="sup_leg",
        host_id="host-leg",
        execution_backend=_LegacyBackend(),
    )
    store2.save(
        RunRecord(
            run_id="run_leg_1",
            spider_name="sp",
            status=RunStatus.QUEUED,
            parameters={},
        )
    )
    cmd_q2.publish(
        RunCommand(command_id="cmd_leg1", action="start", run_id="run_leg_1")
    )
    sup2.process_once()
    rec2 = store2.get("run_leg_1")
    assert rec2.execution_ref == "legacy:run_leg_1:1"


# ---------------------------------------------------------------------------
# #22 [P2]: worker_entry rejects unrelated DTOs with .to_dict()
# ---------------------------------------------------------------------------


def test_p2_22_worker_entry_ignores_unrelated_result_dto():
    class _BusinessDto:
        def to_dict(self):
            return {"rows_written": 42, "table": "items"}

    real_res = RunResult(
        execution_status="succeeded",
        delivery_status="failed",
        succeeded=0,
        dead=1,
    )
    fake_exec = types.SimpleNamespace(
        result=real_res,
        context=types.SimpleNamespace(config=RuntimeConfig(spider_name="dto_test")),
    )
    wrapper = types.SimpleNamespace(result=_BusinessDto(), executor=fake_exec)

    extracted, exec_ref = _extract_result_and_executor(wrapper)
    assert exec_ref is fake_exec
    assert extracted is not None
    assert extracted["execution_status"] == "succeeded"
    assert extracted["delivery_status"] == "failed"
    assert extracted["dead"] == 1


# ---------------------------------------------------------------------------
# #23 [P2]: Spider.start_monitor_task unified RunResult for both queue modes
# ---------------------------------------------------------------------------


def test_p2_23_spider_start_monitor_task_result_both_queue_modes():
    class SeedSpider(Spider):
        def start_requests(self):
            yield Request("https://example.com/a", callback=self.parse)
            yield Request("https://example.com/b", callback=self.parse)

        def parse(self, request, response):
            return []

    # Mode A: _v2_queue is None (internal queue) -> active seeded tasks do NOT cause "incomplete"
    sp_a = SeedSpider(
        redis_key=f"sp_mon_a_{uuid.uuid4().hex[:8]}",
        use_runtime_v2=True,
        queue_backend="memory",
        pipelines=[],
        keep_alive=False,
        min_task_count=1,
    )
    sp_a.start_monitor_task()
    assert sp_a.result is not None
    assert sp_a.result.execution_status == "succeeded"
    assert sp_a.result.delivery_status == "complete"

    # Mode B: injected _v2_queue -> populates both spider.result and executor.result
    q_b = InMemoryLeaseQueue()
    sp_b = SeedSpider(
        redis_key=f"sp_mon_b_{uuid.uuid4().hex[:8]}",
        use_runtime_v2=True,
        queue_backend="memory",
        queue=q_b,
        pipelines=[],
        keep_alive=False,
        min_task_count=1,
    )
    sp_b.start_monitor_task()
    assert q_b.stats().active == 2
    assert sp_b.result is not None
    assert sp_b.result.execution_status == "succeeded"
    assert sp_b.result.delivery_status == "complete"
    assert sp_b.executor.result == sp_b.result

    # Mode C: exception in start_requests -> failed/failed on injected _v2_queue
    class BoomSpider(Spider):
        def start_requests(self):
            raise RuntimeError("seed failure")

    q_c = InMemoryLeaseQueue()
    sp_c = BoomSpider(
        redis_key=f"sp_mon_c_{uuid.uuid4().hex[:8]}",
        use_runtime_v2=True,
        queue_backend="memory",
        queue=q_c,
        pipelines=[],
        keep_alive=False,
    )
    with pytest.raises(RuntimeError, match="seed failure"):
        sp_c.start_monitor_task()
    assert sp_c.result is not None
    assert sp_c.result.execution_status == "failed"
    assert sp_c.result.delivery_status == "failed"

    # Mode D: pre-stopped spider -> stopped/incomplete
    sp_d = SeedSpider(
        redis_key=f"sp_mon_d_{uuid.uuid4().hex[:8]}",
        use_runtime_v2=True,
        queue_backend="memory",
        pipelines=[],
        keep_alive=False,
    )
    sp_d.stop_spider()
    sp_d.start_monitor_task()
    assert sp_d.result is not None
    assert sp_d.result.execution_status == "stopped"
    assert sp_d.result.delivery_status == "incomplete"


# ---------------------------------------------------------------------------
# #30 [P3]: Base RunStore CAS retry flag reset & no-op write avoidance
# ---------------------------------------------------------------------------


def test_p3_30_run_store_base_cas_retry_and_reject_no_write():
    class _CasTestRunStore(RunStore):
        def __init__(self):
            self._inner = InMemoryRunStore()
            self.write_count = 0
            self.inject_fence_on_retry = False

        def server_time(self) -> float:
            return self._inner.server_time()

        def save(self, record: RunRecord) -> None:
            self._inner.save(record)

        def create_run_record(self, record: RunRecord, *, max_active_runs=None) -> None:
            self._inner.create_run_record(record, max_active_runs=max_active_runs)

        def get(self, run_id: str):
            return self._inner.get(run_id)

        def count_active_runs(self) -> int:
            return self._inner.count_active_runs()

        def list_runs(self, *, limit: int = 100, offset: int = 0, status=None):
            return self._inner.list_runs(limit=limit, offset=offset, status=status)

        def transition(self, run_id, *, expected_statuses, updater):
            for attempt in range(2):
                cur = self._inner.get(run_id)
                if cur is None:
                    return None, False
                if expected_statuses is not None and cur.status not in expected_statuses:
                    return cur, False
                if updater(cur) is False:
                    return cur, False
                if self.inject_fence_on_retry and attempt == 0:
                    # Simulate concurrent terminator fencing epoch before CAS commit
                    fenced = self._inner.get(run_id)
                    fenced.termination_fenced_epoch = fenced.owner_epoch
                    self._inner.save(fenced)
                    continue
                self.write_count += 1
                self._inner.save(cur)
                return cur, True
            return self._inner.get(run_id), False

    store = _CasTestRunStore()
    store.save(
        RunRecord(
            run_id="run_cas_1",
            spider_name="sp",
            status=RunStatus.RUNNING,
            supervisor_id="sup_a",
            owner_epoch=2,
            activation_token="tok_a",
            owner_lease_expires_at=time.time() + 30.0,
        )
    )

    # CAS retry in renew_owner: attempt 1 sets renewed=True, then epoch gets fenced;
    # attempt 2 MUST reset renewed=False and return False with 0 writes!
    store.inject_fence_on_retry = True
    _, ok = store.renew_owner("run_cas_1", "sup_a", 2, 30.0)
    assert ok is False
    assert store.write_count == 0
    store.inject_fence_on_retry = False

    # Rejected calls on all base RunStore mutators must return False with 0 writes
    assert (
        store.record_launch_intent(
            "run_cas_1",
            "sup_wrong",
            2,
            execution_backend="k8s",
            execution_ref="k8s:ns/job",
        )[1]
        is False
    )
    assert (
        store.claim_termination(
            "run_cas_1", expected_owner_epoch=999, terminator_id="sup_b"
        )[1]
        is False
    )
    assert (
        store.confirm_worker_activation(
            "run_cas_1",
            "sup_wrong",
            2,
            pid=123,
            process_birth_time=1.0,
            activation_token="tok_a",
            owner_lease_seconds=30.0,
        )[1]
        is False
    )
    assert (
        store.release_owner(
            "run_cas_1", "sup_wrong", 2, final_status=RunStatus.STOPPED
        )[1]
        is False
    )
    assert (
        store.record_worker_heartbeat(
            "run_cas_1", activation_token="wrong_tok", owner_epoch=2
        )
        is False
    )
    assert store.write_count == 0


# ---------------------------------------------------------------------------
# #31 [P3]: Supervisor aborts before spawn() when STOPPING observed in launch intent
# ---------------------------------------------------------------------------


def test_p3_31_supervisor_aborts_before_spawn_when_stopping_after_launch_intent():
    store = InMemoryRunStore()
    cmd_q = InMemoryCommandQueue()
    spawn_spy = mock.MagicMock()

    class _RemoteBackend(ExecutionBackend):
        @property
        def backend_name(self) -> str:
            return "kubernetes_job"

        @property
        def supports_remote_termination(self) -> bool:
            return True

        def prepare_execution_ref(self, *, run_id: str, owner_epoch: int, host_id=None):
            return f"k8s:default/job-{run_id}-e{owner_epoch}"

        def spawn(self, **kwargs):
            spawn_spy(**kwargs)
            return SpawnedExecution(
                execution_backend="kubernetes_job",
                execution_ref=f"k8s:default/job-{kwargs['run_id']}-e{kwargs['owner_epoch']}",
                pid=None,
                process_birth_time=None,
            )

        def probe(self, record: RunRecord) -> ExecutionProbeResult:
            return ExecutionProbeResult(alive=False, verified=True)

        def terminate(self, record: RunRecord, *, grace_period_seconds: float = 5.0):
            return TerminateResult(terminated=True, verified=True)

    orig_record_intent = store.record_launch_intent

    def _stopping_record_intent(run_id, *args, **kwargs):
        # Simulate user stop_run() arriving between claim_owner and record_launch_intent
        store.transition(
            run_id,
            expected_statuses=(RunStatus.RUNNING,),
            updater=lambda r: setattr(r, "status", RunStatus.STOPPING),
        )
        return orig_record_intent(run_id, *args, **kwargs)

    store.record_launch_intent = _stopping_record_intent

    sup = WorkerSupervisor(
        store,
        cmd_q,
        {"sp": "mod:fn"},
        supervisor_id="sup_stop",
        host_id="host_1",
        execution_backend=_RemoteBackend(),
    )
    store.save(
        RunRecord(
            run_id="run_stop_31",
            spider_name="sp",
            status=RunStatus.QUEUED,
            parameters={},
        )
    )
    cmd_q.publish(
        RunCommand(command_id="cmd_s31", action="start", run_id="run_stop_31")
    )
    sup.process_once()

    assert spawn_spy.call_count == 0
    rec = store.get("run_stop_31")
    assert rec.status == RunStatus.STOPPED


# ---------------------------------------------------------------------------
# Follow-up hardening tests for the 7 audit findings
# ---------------------------------------------------------------------------


def test_followup_p2_drain_once_resets_batch_state_on_error_no_busy_spin():
    outbox = InMemoryEventOutboxStore()
    handlers = EventHandlerRegistry()
    handlers.register("h_ok", lambda ev: None)
    ev = RuntimeEvent(
        event_type="notification",
        handler_name="h_ok",
        payload={"k": 1},
        run_id="r_spin",
        request_id="req_1",
        event_id="ev_spin_1",
    )
    outbox.stage_events([ev])
    dispatcher = EventOutboxDispatcher(
        outbox,
        handlers,
        poll_interval=0.04,
        batch_size=1,
    )
    # Full batch completes -> _last_batch_non_backpressure == _batch_size == 1
    assert dispatcher.drain_once() == 1
    assert dispatcher._last_batch_non_backpressure == 1

    # Transient claim_events failure MUST reset per-batch state so _loop() sleeps
    claim_calls = [0]

    def _failing_claim(**kwargs):
        claim_calls[0] += 1
        raise RuntimeError("transient redis outage")

    outbox.claim_events = _failing_claim
    assert dispatcher.drain_once() == 0
    assert dispatcher._last_batch_non_backpressure == 0
    assert dispatcher._last_batch_backpressure == 0
    assert dispatcher._last_backpressure_delay == 0.0
    assert dispatcher._last_next_pending_delay is None

    # Verify background _loop() sleeps poll_interval instead of busy-spinning
    claim_calls[0] = 0
    dispatcher.start()
    try:
        time.sleep(0.14)
    finally:
        dispatcher.stop(drain_timeout=0.5)
    assert 1 <= claim_calls[0] <= 8


def test_followup_p2_task_state_rollback_serialized_against_concurrent_stage():
    q = InMemoryLeaseQueue()
    source = InMemoryTaskSource([{"id": "t1"}])
    token = source.claim_tasks()[0].lease_token
    dstore = InMemoryTaskDispatchStore()
    registry = ParserRegistry()

    class DummyParser(BaseParser):
        name = "p"

        def parse(self, request, response):
            return []

    registry.register(DummyParser(), name="p")
    runner = TaskBatchRunner(
        RuntimeConfig(spider_name="toctou_p2", thread_count=1),
        parser_registry=registry,
        task_source=source,
        dispatch_store=dstore,
        queue=q,
        run_id="run_toctou",
    )
    rec = TaskDispatchRecord(
        dispatch_id="dsp_toctou",
        run_id="run_toctou",
        batch_id="",
        task_id="t1",
        task_stable_key="t1",
        claim_token=token,
        status=TaskDispatchStatus.STAGED,
        request_events=({"request_id": "root_1", "payload": "{}"},),
    )
    assert dstore.stage_dispatch(rec)[0] == "staged"
    dstore.mark_published("dsp_toctou", claim_token=token)

    # Worker A stages successfully
    assert runner._on_task_state_event_staged("t1", "dsp_toctou", -1) is True

    # Pause Worker A inside clear_explicit_updated while Worker B attempts to stage & commit
    entered_clear = threading.Event()
    release_clear = threading.Event()
    orig_clear = dstore.clear_explicit_updated

    def _blocking_clear(run_id, dispatch_id, **kwargs):
        entered_clear.set()
        assert release_clear.wait(timeout=3.0)
        return orig_clear(run_id, dispatch_id, **kwargs)

    dstore.clear_explicit_updated = _blocking_clear

    b_newly = []

    def _worker_a_rollback():
        runner._on_task_state_event_rollback("t1", "dsp_toctou")

    def _worker_b_stage_and_commit():
        assert entered_clear.wait(timeout=3.0)
        # Worker B must block on per-dispatch lock until Worker A's clear finishes!
        newly = runner._on_task_state_event_staged("t1", "dsp_toctou", -1)
        b_newly.append(newly)
        runner._on_task_state_event_committed("t1", "dsp_toctou")

    ta = threading.Thread(target=_worker_a_rollback)
    tb = threading.Thread(target=_worker_b_stage_and_commit)
    ta.start()
    tb.start()
    assert entered_clear.wait(timeout=3.0)
    time.sleep(0.03)
    # While A is inside clear_explicit_updated, B must NOT have acquired mark yet
    assert b_newly == []
    release_clear.set()
    ta.join(timeout=3.0)
    tb.join(timeout=3.0)

    assert b_newly == [True]
    assert dstore.get_dispatch("dsp_toctou").explicit_updated is True


def test_followup_p2_run_store_terminal_and_reconcile_cas_retry_safe():
    class _CasStore(RunStore):
        def __init__(self):
            self._inner = InMemoryRunStore()
            self.write_count = 0
            self.on_first_attempt = None

        def server_time(self) -> float:
            return self._inner.server_time()

        def save(self, record: RunRecord) -> None:
            self._inner.save(record)

        def create_run_record(self, record: RunRecord, *, max_active_runs=None) -> None:
            self._inner.create_run_record(record, max_active_runs=max_active_runs)

        def get(self, run_id: str):
            return self._inner.get(run_id)

        def count_active_runs(self) -> int:
            return self._inner.count_active_runs()

        def list_runs(self, *, limit: int = 100, offset: int = 0, status=None):
            return self._inner.list_runs(limit=limit, offset=offset, status=status)

        def transition(self, run_id, *, expected_statuses, updater):
            for attempt in range(2):
                cur = self._inner.get(run_id)
                if cur is None:
                    return None, False
                if expected_statuses is not None and cur.status not in expected_statuses:
                    return cur, False
                if updater(cur) is False:
                    return cur, False
                if self.on_first_attempt is not None and attempt == 0:
                    self.on_first_attempt(run_id)
                    continue
                self.write_count += 1
                self._inner.save(cur)
                return cur, True
            return self._inner.get(run_id), False

    now = time.time()
    store = _CasStore()
    store.save(
        RunRecord(
            run_id="run_tr_1",
            spider_name="sp",
            status=RunStatus.RUNNING,
            supervisor_id="sup_a",
            owner_epoch=3,
            activation_token="tok_3",
            owner_lease_expires_at=now - 10.0,
        )
    )

    # 1) record_worker_terminal CAS conflict: epoch advances before retry -> False + 0 writes
    def _bump_epoch(rid):
        r = store._inner.get(rid)
        r.owner_epoch = 4
        store._inner.save(r)

    store.on_first_attempt = _bump_epoch
    _, ok_term = store.record_worker_terminal(
        "run_tr_1",
        activation_token="tok_3",
        owner_epoch=3,
        status=RunStatus.SUCCEEDED,
        exit_code=0,
    )
    assert ok_term is False
    assert store.write_count == 0

    # 2) reconcile_expired_run CAS conflict: lease gets renewed before retry -> False + 0 writes
    def _renew_lease(rid):
        r = store._inner.get(rid)
        r.owner_lease_expires_at = time.time() + 60.0
        store._inner.save(r)

    store.on_first_attempt = _renew_lease
    _, ok_rec = store.reconcile_expired_run("run_tr_1", expected_owner_epoch=4)
    assert ok_rec is False
    assert store.write_count == 0

    # 3) Direct rejected calls perform 0 writes
    store.on_first_attempt = None
    assert (
        store.record_worker_terminal(
            "run_tr_1",
            activation_token="wrong",
            owner_epoch=4,
            status=RunStatus.SUCCEEDED,
            exit_code=0,
        )[1]
        is False
    )
    assert (
        store.reconcile_expired_run("run_tr_1", expected_owner_epoch=999)[1]
        is False
    )
    assert store.write_count == 0


def test_followup_p3_outbox_fail_closed_and_redis_atomic_scan(local_redis_v2_p2p3):
    # 1) fail_closed=True on Outbox error prevents premature idle exit
    q = InMemoryLeaseQueue()
    outbox = InMemoryEventOutboxStore()
    registry = ParserRegistry()

    class DummyParser(BaseParser):
        name = "p"

        def parse(self, request, response):
            return []

    registry.register(DummyParser(), name="p")
    ctx = RuntimeContext(
        config=RuntimeConfig(spider_name="fc_test"),
        queue=q,
        parser_registry=registry,
        event_outbox=outbox,
        run_id="run_fc",
    )
    outbox.has_active_event_type = mock.Mock(side_effect=ConnectionError("redis down"))
    assert ctx.has_pending_deferred_children(include_outbox=True, fail_closed=False) is False
    assert ctx.has_pending_deferred_children(include_outbox=True, fail_closed=True) is True

    # 2) Redis atomic Lua scan finds deferred_child past 150 non-matching events
    ns = f"atomic_scan_{uuid.uuid4().hex[:8]}"
    rstore = RedisEventOutboxStore(namespace=ns, redis_client=local_redis_v2_p2p3)
    noise = [
        RuntimeEvent(
            event_type="notification",
            handler_name="h_n",
            payload={"i": i},
            run_id="r_scan",
            request_id=f"req_{i}",
            event_id=f"ev_n_{i}",
        )
        for i in range(150)
    ]
    target = RuntimeEvent(
        event_type="deferred_child",
        handler_name=DEFERRED_CHILD_PUBLISH_HANDLER,
        payload={"child_id": "c_tail"},
        run_id="r_scan",
        request_id="req_p",
        event_id="ev_tail_def",
    )
    rstore.stage_events(noise + [target])
    assert rstore.has_active_event_type("deferred_child") is True
    # Claim half of the noise events; deferred_child shifts ranks and stays detectable atomically
    rstore.claim_events(worker_id="w1", lease_seconds=30.0, limit=80)
    assert rstore.has_active_event_type("deferred_child") is True
    # Claim remaining including deferred_child and ACK it -> now False
    rest = rstore.claim_events(worker_id="w1", lease_seconds=30.0, limit=100)
    def_rec = next(r for r in rest if r.event.event_id == "ev_tail_def")
    assert rstore.has_active_event_type("deferred_child") is True
    assert rstore.ack_event(def_rec.event.event_id, def_rec.lease_token) is True
    assert rstore.has_active_event_type("deferred_child") is False


def test_followup_p3_spider_keyboard_interrupt_maps_to_stopped():
    class InterruptMonitorSpider(Spider):
        def start_requests(self):
            raise KeyboardInterrupt()

        def parse(self, request, response):
            return []

    q_inj = InMemoryLeaseQueue()
    sp_mon = InterruptMonitorSpider(
        redis_key=f"sp_kb_mon_{uuid.uuid4().hex[:8]}",
        use_runtime_v2=True,
        queue_backend="memory",
        queue=q_inj,
        pipelines=[],
        keep_alive=False,
    )
    with pytest.raises(KeyboardInterrupt):
        sp_mon.start_monitor_task()
    assert sp_mon.result is not None
    assert sp_mon.result.execution_status == "stopped"
    assert sp_mon.result.delivery_status == "incomplete"
    assert sp_mon.executor.error is None

    class InterruptRunSpider(Spider):
        def start_requests(self):
            return []

        def parse(self, request, response):
            return []

    def _kb_begin():
        raise KeyboardInterrupt()

    sp_run = InterruptRunSpider(
        redis_key=f"sp_kb_run_{uuid.uuid4().hex[:8]}",
        use_runtime_v2=True,
        queue_backend="memory",
        pipelines=[],
        begin_callback=_kb_begin,
    )
    with pytest.raises(KeyboardInterrupt):
        sp_run.run()
    assert sp_run.result is not None
    assert sp_run.result.execution_status == "stopped"
    assert sp_run.result.delivery_status == "incomplete"


# ---------------------------------------------------------------------------
# Follow-up round 2 hardening tests (2 P2 + 2 P3)
# ---------------------------------------------------------------------------


def test_followup2_p2_refcounted_dispatch_lock_cleanup_and_requeue_rollback_preserves_exc():
    q = InMemoryLeaseQueue()
    source = InMemoryTaskSource([{"id": f"t{i}"} for i in range(1, 3)])
    tokens = {task.task_id: task.lease_token for task in source.claim_tasks()}
    dstore = InMemoryTaskDispatchStore()
    registry = ParserRegistry()

    class DummyParser(BaseParser):
        name = "p"

        def parse(self, request, response):
            return []

    registry.register(DummyParser(), name="p")
    runner = TaskBatchRunner(
        RuntimeConfig(spider_name="rc_lock_p2", thread_count=1),
        parser_registry=registry,
        task_source=source,
        dispatch_store=dstore,
        queue=q,
        run_id="run_rc_lock",
    )
    for did, tid in (("dsp_rc_1", "t1"), ("dsp_rc_2", "t2")):
        rec = TaskDispatchRecord(
            dispatch_id=did,
            run_id="run_rc_lock",
            batch_id="",
            task_id=tid,
            task_stable_key=tid,
            claim_token=tokens[tid],
            status=TaskDispatchStatus.STAGED,
            request_events=({"request_id": f"root_{did}", "payload": "{}"},),
        )
        assert dstore.stage_dispatch(rec)[0] == "staged"
        dstore.mark_published(did, claim_token=rec.claim_token)

    # 1) Refcounted per-dispatch lock keeps active waiter pinned and pops cleanly at 0
    assert runner._on_task_state_event_staged("t1", "dsp_rc_1", -1) is True
    assert runner._explicit_dispatch_locks == {}

    entered_clear = threading.Event()
    release_clear = threading.Event()
    observed_refcount = []
    orig_clear = dstore.clear_explicit_updated

    def _blocking_clear(run_id, dispatch_id, **kwargs):
        entered_clear.set()
        assert release_clear.wait(timeout=3.0)
        entry = runner._explicit_dispatch_locks.get(dispatch_id)
        observed_refcount.append(entry[1] if entry is not None else 0)
        return orig_clear(run_id, dispatch_id, **kwargs)

    dstore.clear_explicit_updated = _blocking_clear
    ta = threading.Thread(
        target=lambda: runner._on_task_state_event_rollback("t1", "dsp_rc_1")
    )
    tb = threading.Thread(
        target=lambda: runner._on_task_state_event_staged("t1", "dsp_rc_1", -1)
    )
    ta.start()
    assert entered_clear.wait(timeout=3.0)
    tb.start()
    # Wait until tb registers itself as a waiter on the same refcounted lock entry
    deadline = time.time() + 2.0
    while time.time() < deadline:
        entry = runner._explicit_dispatch_locks.get("dsp_rc_1")
        if entry is not None and entry[1] >= 2:
            break
        time.sleep(0.005)
    release_clear.set()
    ta.join(timeout=3.0)
    tb.join(timeout=3.0)
    assert observed_refcount == [2]
    assert runner._explicit_dispatch_locks == {}
    assert dstore.get_dispatch("dsp_rc_1").explicit_updated is True

    # 2) state == 0 rollback failure MUST preserve original _bump_requeue_epoch exception
    dstore.clear_explicit_updated = mock.Mock(side_effect=ConnectionError("rb_boom"))
    with mock.patch.object(
        runner, "_bump_requeue_epoch", side_effect=RuntimeError("requeue_boom")
    ):
        with pytest.raises(RuntimeError, match="requeue_boom"):
            runner._on_task_state_event_staged("t2", "dsp_rc_2", 0)
    assert runner._explicit_dispatch_locks == {}


def test_followup2_p2_run_blocking_outbox_outage_backs_off_without_waking_dispatcher():
    q = InMemoryLeaseQueue()
    outbox = InMemoryEventOutboxStore()
    registry = ParserRegistry()

    class EmptyParser(BaseParser):
        name = "p"

        def start_requests(self):
            return []

        def parse(self, request, response):
            return []

    registry.register(EmptyParser(), name="p")
    ctx = RuntimeContext(
        config=RuntimeConfig(spider_name="outbox_backoff", thread_count=1),
        queue=q,
        parser_registry=registry,
        event_outbox=outbox,
        run_id="run_outbox_backoff",
    )
    query_calls = [0]

    def _failing_has_type(ev_type: str) -> bool:
        query_calls[0] += 1
        raise ConnectionError("outbox unreachable")

    outbox.has_active_event_type = _failing_has_type
    executor = RuntimeExecutor(ctx)

    wake_calls = [0]
    orig_wake = EventOutboxDispatcher.wake

    def _counted_wake(self_disp):
        wake_calls[0] += 1
        return orig_wake(self_disp)

    with mock.patch.object(EventOutboxDispatcher, "wake", _counted_wake):
        t = threading.Thread(target=lambda: executor.run_blocking(seed=True))
        t.start()
        # Wait long enough for idle check to hit Outbox outage multiple times if it spun at 100Hz
        time.sleep(0.35)
        assert t.is_alive() is True
        wake_during_outage = wake_calls[0]
        executor.stop(graceful=True)
        t.join(timeout=5.0)
        assert t.is_alive() is False

    assert executor.result is not None
    assert executor.result.execution_status == "stopped"
    # Backed off at ~0.2s per check (<= 5 calls in 0.35s, nowhere near 35+ at 100Hz)
    assert 1 <= query_calls[0] <= 6
    # Outbox outage branch must NOT wake the dispatcher during the outage
    assert wake_during_outage == 0


def test_followup2_p3_batch_and_task_spider_keyboard_interrupt_maps_to_stopped():
    def _kb_begin():
        raise KeyboardInterrupt()

    class KbTaskSpider(TaskSpider):
        def start_requests(self, task):
            return []

        def parse(self, request, response):
            return []

    ts = KbTaskSpider(
        use_runtime_v2=True,
        queue_backend="memory",
        redis_key=f"kb_ts_{uuid.uuid4().hex[:8]}",
        pipelines=[],
        task_source=InMemoryTaskSource([]),
        begin_callback=_kb_begin,
    )
    with pytest.raises(KeyboardInterrupt):
        ts.run()
    assert ts.result is not None
    assert ts.result.execution_status == "stopped"
    assert ts.result.delivery_status == "incomplete"
    assert ts.executor.error is None

    class KbBatchSpider(BatchSpider):
        def start_requests(self, task):
            return []

        def parse(self, request, response):
            return []

    bs = KbBatchSpider(
        use_runtime_v2=True,
        queue_backend="memory",
        redis_key=f"kb_bs_{uuid.uuid4().hex[:8]}",
        pipelines=[],
        task_source=InMemoryTaskSource([]),
        batch_coordinator=InMemoryBatchCoordinator(f"kb_batch_{uuid.uuid4().hex[:8]}"),
        begin_callback=_kb_begin,
    )
    with pytest.raises(KeyboardInterrupt):
        bs.run()
    assert bs.result is not None
    assert bs.result.execution_status == "stopped"
    assert bs.result.delivery_status == "incomplete"
    assert bs.executor.error is None


# ---------------------------------------------------------------------------
# Follow-up round 3 hardening tests (final 2 P3 fixes)
# ---------------------------------------------------------------------------


def test_followup3_p3_task_batch_runner_pre_start_base_exception_and_exception_state():
    # Case A: KeyboardInterrupt during pre-start ensure_parsers_started -> stopped/incomplete
    class KbStartParser(BaseParser):
        name = "p_kb"

        def start_callback(self):
            raise KeyboardInterrupt()

        def parse(self, request, response):
            return []

    reg_a = ParserRegistry()
    reg_a.register(KbStartParser(), name="p_kb")
    runner_a = TaskBatchRunner(
        RuntimeConfig(spider_name="pre_kb", thread_count=1),
        parser_registry=reg_a,
        task_source=InMemoryTaskSource([]),
        dispatch_store=InMemoryTaskDispatchStore(),
        queue=InMemoryLeaseQueue(),
        run_id="run_pre_kb",
    )
    with pytest.raises(KeyboardInterrupt):
        runner_a.run_blocking()
    assert runner_a.result is not None
    assert runner_a.result.execution_status == "stopped"
    assert runner_a.result.delivery_status == "incomplete"
    assert runner_a.executor.error is None

    # Case B: Exception during pre-start start_callback -> failed/failed & executor.error set
    class ErrStartParser(BaseParser):
        name = "p_err"

        def start_callback(self):
            raise RuntimeError("init boom")

        def parse(self, request, response):
            return []

    reg_b = ParserRegistry()
    reg_b.register(ErrStartParser(), name="p_err")
    runner_b = TaskBatchRunner(
        RuntimeConfig(
            spider_name="pre_err",
            thread_count=1,
            fail_on_start_callback_error=True,
        ),
        parser_registry=reg_b,
        task_source=InMemoryTaskSource([]),
        dispatch_store=InMemoryTaskDispatchStore(),
        queue=InMemoryLeaseQueue(),
        run_id="run_pre_err",
    )
    with pytest.raises(RuntimeError, match="init boom"):
        runner_b.run_blocking()
    assert runner_b.result is not None
    assert runner_b.result.execution_status == "failed"
    assert runner_b.result.delivery_status == "failed"
    assert isinstance(runner_b.executor.error, RuntimeError)

    # Case C: start_run() itself raises KeyboardInterrupt (handle is None fallback) -> stopped
    class OkParser(BaseParser):
        name = "p_ok"

        def parse(self, request, response):
            return []

    reg_c = ParserRegistry()
    reg_c.register(OkParser(), name="p_ok")
    runner_c = TaskBatchRunner(
        RuntimeConfig(spider_name="pre_start_run_kb", thread_count=1),
        parser_registry=reg_c,
        task_source=InMemoryTaskSource([]),
        dispatch_store=InMemoryTaskDispatchStore(),
        queue=InMemoryLeaseQueue(),
        run_id="run_pre_sr_kb",
    )
    with mock.patch.object(
        runner_c.executor, "start_run", side_effect=KeyboardInterrupt()
    ):
        with pytest.raises(KeyboardInterrupt):
            runner_c.run_blocking()
    assert runner_c.result is not None
    assert runner_c.result.execution_status == "stopped"
    assert runner_c.result.delivery_status == "incomplete"
    assert runner_c.executor.error is None


def test_followup3_p3_batch_and_task_spider_finally_closes_owned_resources_on_end_callback_error():
    closed_events = []

    class _OwnedDispatchStore(InMemoryTaskDispatchStore):
        def close(self) -> None:
            closed_events.append("dispatch_store")
            super().close()

    class _OwnedTaskSource(InMemoryTaskSource):
        def create_default_dispatch_store(self):
            return _OwnedDispatchStore()

        def close(self) -> None:
            closed_events.append("task_source")
            super().close()

    class _OwnedBatchCoordinator(InMemoryBatchCoordinator):
        def close(self) -> None:
            closed_events.append("batch_coordinator")
            super().close()

    def _begin_boom():
        raise RuntimeError("begin boom")

    def _end_boom():
        raise RuntimeError("end boom")

    # 1) BatchSpider: begin_callback fails + end_callback fails -> ALL 3 owned resources close
    class OwnedBatchSpider(BatchSpider):
        def start_requests(self, task):
            return []

        def parse(self, request, response):
            return []

    bs = OwnedBatchSpider(
        use_runtime_v2=True,
        queue_backend="memory",
        redis_key=f"owned_bs_{uuid.uuid4().hex[:8]}",
        pipelines=[],
        task_source=_OwnedTaskSource([]),
        batch_coordinator=_OwnedBatchCoordinator(f"owned_bc_{uuid.uuid4().hex[:8]}"),
        begin_callback=_begin_boom,
        end_callback=_end_boom,
    )
    bs._v2_owned_task_source = True
    bs._v2_owned_batch_coordinator = True
    with pytest.raises(RuntimeError, match="end boom"):
        bs.run()
    assert closed_events == ["dispatch_store", "task_source", "batch_coordinator"]
    assert bs.result is not None
    assert bs.result.execution_status == "failed"

    # 2) TaskSpider: begin_callback fails + end_callback fails -> BOTH owned resources close
    closed_events.clear()

    class OwnedTaskSpider(TaskSpider):
        def start_requests(self, task):
            return []

        def parse(self, request, response):
            return []

    ts = OwnedTaskSpider(
        use_runtime_v2=True,
        queue_backend="memory",
        redis_key=f"owned_ts_{uuid.uuid4().hex[:8]}",
        pipelines=[],
        task_source=_OwnedTaskSource([]),
        begin_callback=_begin_boom,
        end_callback=_end_boom,
    )
    ts._v2_owned_task_source = True
    with pytest.raises(RuntimeError, match="end boom"):
        ts.run()
    assert closed_events == ["dispatch_store", "task_source"]
    assert ts.result is not None
    assert ts.result.execution_status == "failed"


def test_followup4_p3_runner_active_exception_and_join_interrupt_teardown():
    # 1) Main loop Exception while handle is active -> execution_status="failed" & executor.error set
    class DummyParser(BaseParser):
        name = "p_act"

        def parse(self, request, response):
            return []

    source_err = InMemoryTaskSource([{"id": 1}])
    source_err.claim_tasks = mock.Mock(side_effect=RuntimeError("claim boom"))
    reg1 = ParserRegistry()
    reg1.register(DummyParser(), name="p_act")
    runner1 = TaskBatchRunner(
        RuntimeConfig(spider_name="act_err", thread_count=1),
        parser_registry=reg1,
        task_source=source_err,
        dispatch_store=InMemoryTaskDispatchStore(),
        queue=InMemoryLeaseQueue(),
        run_id="run_act_err",
    )
    with pytest.raises(RuntimeError, match="claim boom"):
        runner1.run_blocking()
    assert runner1.result is not None
    assert runner1.result.execution_status == "failed"
    assert runner1.result.delivery_status == "failed"
    assert isinstance(runner1.executor.error, RuntimeError)

    # 2) KeyboardInterrupt during finally handle.join() STILL stops bg threads & closes/defers dispatch_store
    closed_flag = [False]

    class _TrackedDispatchStore(InMemoryTaskDispatchStore):
        def close(self) -> None:
            closed_flag[0] = True
            super().close()

    class _OwnedSource(InMemoryTaskSource):
        def create_default_dispatch_store(self):
            return _TrackedDispatchStore()

    reg2 = ParserRegistry()
    reg2.register(DummyParser(), name="p_act")
    runner2 = TaskBatchRunner(
        RuntimeConfig(spider_name="join_kb", thread_count=1),
        parser_registry=reg2,
        task_source=_OwnedSource([]),
        queue=InMemoryLeaseQueue(),
        run_id="run_join_kb",
    )
    orig_start_run = runner2.executor.start_run
    captured_handle = []

    def _wrapped_start_run(*args, **kwargs):
        h = orig_start_run(*args, **kwargs)
        captured_handle.append(h)
        orig_join = h.join

        def _kb_join(timeout=None):
            raise KeyboardInterrupt()

        h.join = _kb_join
        h._orig_join = orig_join
        return h

    runner2.executor.start_run = _wrapped_start_run
    with pytest.raises(KeyboardInterrupt):
        runner2.run_blocking()

    assert runner2._bg_stop_event.is_set() is True
    # Wait for the real executor thread (which received stop()) to finish cleanly
    captured_handle[0]._orig_join(timeout=5.0)
    assert captured_handle[0].is_alive() is False
    assert closed_flag[0] is True
