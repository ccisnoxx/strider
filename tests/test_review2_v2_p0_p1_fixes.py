# -*- coding: utf-8 -*-
"""
Targeted fault-injection tests verifying the 2 [P0] and 6 [P1] findings
(plus directly coupled P2 fixes) surfaced by the second independent code review.
"""

import dataclasses
import hashlib
import shutil
import socket
import subprocess
import tempfile
import threading
import time
import unittest.mock as mock
import uuid

import pytest
import redis

from strider.control.execution import (
    ExecutionBackend,
    ExecutionProbeResult,
    SpawnedExecution,
    TerminateResult,
)
from strider.control.models import RunCommand, RunRecord, RunStatus
from strider.control.store import InMemoryCommandQueue, InMemoryRunStore
from strider.control.supervisor import WorkerSupervisor
from strider.core.base_parser import BaseParser
from strider.core.events import (
    DEFERRED_CHILD_PUBLISH_HANDLER,
    EventOutboxDispatcher,
    EventStatus,
    InMemoryEventOutboxStore,
    RuntimeEvent,
)
from strider.core.lease_processor import (
    ChildRequestPublisher,
    CommitCoordinator,
    PreparedLeaseOutput,
)
from strider.core.runtime import RuntimeConfig, RuntimeContext
from strider.core.serialization import ParserRegistry
from strider.core.task_dispatch import (
    InMemoryTaskDispatchStore,
    MysqlTaskDispatchStore,
    TaskDispatchRecord,
    TaskDispatchStatus,
)
from strider.core.task_runtime import InMemoryTaskSource, TaskBatchRunner
from strider.queue.base import (
    InMemoryLeaseQueue,
    QueueGovernanceConfig,
    QueueLimitError,
    QueueState,
)
from strider.queue.partitioned import PartitionedQueueBackend


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


@pytest.fixture(scope="module")
def local_redis_v2():
    redis_bin = shutil.which("redis-server")
    if not redis_bin:
        pytest.skip("redis-server binary not available")
    port = _find_free_port()
    tmpdir = tempfile.mkdtemp(prefix="strider_v2_p0p1_redis_")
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
# P0-1: -3 / -2 preserve staged until coordinator releases 'P' (no phantom tombstone)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("kind", ["memory", "redis"])
def test_v2_p0_1_staged_reject_preserves_payload_until_p_released_and_admit_rechecks(
    kind, local_redis_v2
):
    gov = QueueGovernanceConfig(
        completed_tombstone_ttl_seconds=3600.0,
        max_children_per_task=1,
    )
    if kind == "memory":
        pq = PartitionedQueueBackend.in_memory(
            num_partitions=1,
            governance=gov,
            child_affinity="parent_shard",
        )
    else:
        pq = PartitionedQueueBackend.redis(
            f"v2_p0_1_{uuid.uuid4().hex[:8]}",
            num_partitions=1,
            redis_client=local_redis_v2,
            governance=gov,
            child_affinity="parent_shard",
        )

    assert pq.enqueue("p1", "{}") is True
    l1 = pq.claim("w1", count=1, lease_seconds=0.05)[0]
    shard = pq._partitions[0]["normal"]

    # Path A: Worker 1 stages + confirms 'P' for c1, then p1 lease expires & Worker 2 reclaims p1.
    adm = pq.coordinator.admit_and_register(
        "c1",
        0,
        "normal",
        max_queue_size=100,
        strict_global=True,
        completed_ttl=3600.0,
    )
    assert adm.status == "admitted"
    assert (
        shard.enqueue_child_with_progress(
            "p1",
            "c1",
            "{}",
            lease_token=l1.lease_token,
            _publish_epoch=adm.epoch,
            _staged=True,
        )
        == 1
    )
    assert pq.coordinator.confirm_published("c1", expected_epoch=adm.epoch) is True

    # Expire l1 on shard (without running reconcile_coordinator_state yet!) and reclaim p1 by w2
    time.sleep(0.08)
    shard._reap_expired_detailed(_purge_staged=False)
    l2 = pq.claim("w2", count=1, lease_seconds=30.0)[0]
    assert l2.lease_token != l1.lease_token

    # Worker 1's stale activate returns -3 and MUST preserve staged[c1] until 'P' is released!
    assert (
        shard.activate_staged_publish(
            "c1",
            publish_epoch=adm.epoch,
            parent_request_id="p1",
            parent_lease_token=l1.lease_token,
        )
        == -3
    )
    assert shard.get_staged_publish_epoch("c1") == adm.epoch

    # Before Worker 1 releases 'P', Worker 2 calls enqueue_child_with_progress(p1, c1):
    # _admit_for_enqueue sees 'P' + staged -> hits -3 -> releases 'P' (mark_completed=False)
    # -> aborts staged -> admits fresh epoch and enqueues c1 cleanly (ZERO phantom tombstone)!
    assert (
        pq.enqueue_child_with_progress("p1", "c1", "{}", lease_token=l2.lease_token)
        == 1
    )
    assert pq.is_completed("c1") is False
    assert pq.get_request_state("c1") == QueueState.READY

    # Path C: c2 exceeds max_children_per_task=1 -> reconcile_coordinator_state catches
    # QueueLimitError, releases 'P' with mark_completed=False, and aborts staged (no tombstone!)
    adm2 = pq.coordinator.admit_and_register(
        "c2",
        0,
        "normal",
        max_queue_size=100,
        strict_global=True,
        completed_ttl=3600.0,
    )
    assert adm2.status == "admitted"
    # Stage directly on shard (simulating concurrent race before c1 entered parent_children)
    assert shard.enqueue("c2", "{}", _publish_epoch=adm2.epoch, _staged=True) is True
    # Inject parent metadata so activate hits -2 (max_children_per_task=1 already full with c1)
    if kind == "memory":
        shard._staged["c2"]["parent_request_id"] = "p1"
        shard._staged["c2"]["parent_lease_token"] = l2.lease_token
    else:
        import json as _json

        raw_s = _json.loads(shard._redis.hget(shard.key_staged, "c2").decode("utf-8"))
        raw_s["parent_request_id"] = "p1"
        raw_s["parent_lease_token"] = l2.lease_token
        shard._redis.hset(shard.key_staged, "c2", _json.dumps(raw_s))
    assert pq.coordinator.confirm_published("c2", expected_epoch=adm2.epoch) is True

    # Direct activate raises QueueLimitError while keeping staged intact
    with pytest.raises(QueueLimitError):
        shard.activate_staged_publish("c2", publish_epoch=adm2.epoch)
    assert shard.get_staged_publish_epoch("c2") == adm2.epoch

    # reconcile_coordinator_state releases 'P' with mark_completed=False AND aborts staged
    pq.reconcile_coordinator_state(limit=64)
    assert pq.is_completed("c2") is False
    assert shard.get_staged_publish_epoch("c2") is None
    assert pq.coordinator.lookup_route("c2") is None


# ---------------------------------------------------------------------------
# P0-2: stage_deferred_children pre-registers BEFORE wake so fast consumer never livelocks
# ---------------------------------------------------------------------------


def test_v2_p0_2_stage_deferred_children_fast_consumer_no_livelock_and_dead_notified():
    q = InMemoryLeaseQueue()
    outbox = InMemoryEventOutboxStore()
    dead_notified = []

    ctx = RuntimeContext(
        RuntimeConfig(spider_name="v2_p0_2", thread_count=1, keep_alive=False),
        run_id="run_p0_2",
        queue=q,
        event_outbox=outbox,
        pipelines=[],
        parser_registry=ParserRegistry(),
        on_task_finished=lambda rid, out, err: dead_notified.append((rid, out, err)),
    )
    disp = EventOutboxDispatcher(
        outbox,
        ctx.event_handlers,
        record_hook_event=ctx.record_hook_event,
    )
    # Force synchronous consumption inside wake() BEFORE stage_deferred_children returns!
    ctx._on_events_staged = disp.drain_once
    try:
        # Branch A: Fast successful consumption inside stage_runtime_events -> NO livelock!
        idem_ok = "run_p0_2:deferred_child:c_fast_ok"
        ev_ok_id = f"ev_def_{hashlib.sha256(idem_ok.encode('utf-8')).hexdigest()[:24]}"
        ev_ok = RuntimeEvent(
            event_id=ev_ok_id,
            event_type="deferred_child",
            handler_name=DEFERRED_CHILD_PUBLISH_HANDLER,
            payload={"parent_request_id": "p1", "child_id": "c_fast_ok", "payload_json": "{}"},
            idempotency_key=idem_ok,
            run_id="run_p0_2",
            request_id="p1",
        )
        assert ctx.stage_deferred_children([ev_ok]) == 1
        assert q.get_request_state("c_fast_ok") == QueueState.READY
        assert ctx.has_pending_deferred_children() is False
        assert ctx.is_deferred_child_pending("c_fast_ok") is False

        # Branch B: Immediate DEAD inside stage_runtime_events -> notify_task_finished called & no livelock!
        idem_bad = "run_p0_2:deferred_child:c_fast_dead"
        ev_bad_id = f"ev_def_{hashlib.sha256(idem_bad.encode('utf-8')).hexdigest()[:24]}"
        ev_bad = RuntimeEvent(
            event_id=ev_bad_id,
            event_type="deferred_child",
            handler_name=DEFERRED_CHILD_PUBLISH_HANDLER,
            # Malformed (empty payload_json) + max_attempts=1 -> immediate DEAD inside drain_once!
            payload={"parent_request_id": "p1", "child_id": "c_fast_dead", "payload_json": ""},
            idempotency_key=idem_bad,
            max_attempts=1,
            run_id="run_p0_2",
            request_id="p1",
        )
        assert ctx.stage_deferred_children([ev_bad]) == 1
        assert ctx.has_pending_deferred_children() is False
        assert any(rid == "c_fast_dead" and out == "dead" for rid, out, _ in dead_notified)
    finally:
        ctx.close()


# ---------------------------------------------------------------------------
# P1-3: PartitionedQueueBackend.reap_expired never purges confirmed 'P' staged into tombstone
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("kind", ["memory", "redis"])
def test_v2_p1_3_partitioned_reap_expired_preserves_confirmed_p_staged(
    kind, local_redis_v2
):
    gov = QueueGovernanceConfig(
        max_queue_size=1,
        completed_tombstone_ttl_seconds=3600.0,
        staged_publish_ttl_seconds=0.05,
    )
    if kind == "memory":
        pq = PartitionedQueueBackend.in_memory(
            num_partitions=1,
            governance=gov,
        )
    else:
        pq = PartitionedQueueBackend.redis(
            f"v2_p1_3_{uuid.uuid4().hex[:8]}",
            num_partitions=1,
            redis_client=local_redis_v2,
            governance=gov,
        )

    # Occupy shard capacity with blocker
    assert pq.enqueue("blocker", "{}") is True
    blk_lease = pq.claim("w1", count=1, lease_seconds=30.0)[0]
    shard = pq._partitions[0]["normal"]

    # Stage & confirm 'P' for req_p, then tighten shard max_queue_size=1 to simulate
    # transient full capacity at activation time while aged past staged_publish_ttl_seconds.
    adm = pq.coordinator.admit_and_register(
        "req_p",
        0,
        "normal",
        max_queue_size=10,
        strict_global=False,
        completed_ttl=3600.0,
    )
    assert adm.status == "admitted"
    assert shard.enqueue("req_p", "{}", _publish_epoch=adm.epoch, _staged=True) is True
    assert pq.coordinator.confirm_published("req_p", expected_epoch=adm.epoch) is True
    shard.governance = dataclasses.replace(shard.governance, max_queue_size=1)

    # Age past staged_publish_ttl_seconds while shard is full -> reap_expired MUST NOT purge req_p!
    time.sleep(0.08)
    pq.reap_expired()
    assert pq.is_completed("req_p") is False
    assert shard.get_staged_publish_epoch("req_p") == adm.epoch

    # Once blocker ACKs and frees capacity, reap_expired activates req_p cleanly!
    assert pq.ack("blocker", blk_lease.lease_token) is True
    pq.reap_expired()
    assert pq.get_request_state("req_p") == QueueState.READY
    assert pq.is_completed("req_p") is False


# ---------------------------------------------------------------------------
# P1-4: Redis self-heal activate_staged_publish writes parent progress:children & enforces limit
# ---------------------------------------------------------------------------


def test_v2_p1_4_redis_self_heal_activate_records_parent_progress_and_enforces_limit(
    local_redis_v2,
):
    gov = QueueGovernanceConfig(
        completed_tombstone_ttl_seconds=3600.0,
        max_children_per_task=1,
    )
    pq = PartitionedQueueBackend.redis(
        f"v2_p1_4_{uuid.uuid4().hex[:8]}",
        num_partitions=1,
        redis_client=local_redis_v2,
        governance=gov,
        child_affinity="parent_shard",
    )
    assert pq.enqueue("p1", "{}") is True
    pl = pq.claim("w1", count=1, lease_seconds=30.0)[0]
    shard = pq._partitions[0]["normal"]

    # Stage + confirm 'P' for same-shard child c1, then self-heal via reconcile_coordinator_state
    # (which calls shard.activate_staged_publish("c1", publish_epoch=ep) with parent_request_id=None!)
    adm1 = pq.coordinator.admit_and_register(
        "c1",
        0,
        "normal",
        max_queue_size=100,
        strict_global=True,
        completed_ttl=3600.0,
    )
    assert (
        shard.enqueue_child_with_progress(
            "p1",
            "c1",
            "{}",
            lease_token=pl.lease_token,
            _publish_epoch=adm1.epoch,
            _staged=True,
        )
        == 1
    )
    assert pq.coordinator.confirm_published("c1", expected_epoch=adm1.epoch) is True

    pq.reconcile_coordinator_state(limit=64)
    assert shard.get_request_state("c1") == QueueState.READY
    # MUST have recorded c1 in parent's progress:children SET!
    assert shard.has_child_progress("p1", "c1") is True

    # Now enqueue_child_with_progress for c2 MUST enforce max_children_per_task=1!
    with pytest.raises(QueueLimitError):
        pq.enqueue_child_with_progress("p1", "c2", "{}", lease_token=pl.lease_token)


# ---------------------------------------------------------------------------
# P1-5: Per-child inflight staging does NOT block unrelated worker abort
# ---------------------------------------------------------------------------


def test_v2_p1_5_per_child_inflight_staging_does_not_block_unrelated_abort():
    q = InMemoryLeaseQueue(governance=QueueGovernanceConfig(max_queue_size=1))
    q.enqueue("pA", '{"schema_version":2}')
    dstore = InMemoryTaskDispatchStore()
    rec = TaskDispatchRecord(
        dispatch_id="dsp_A",
        run_id="run_p1_5",
        batch_id="",
        task_id="tA",
        task_stable_key="tA",
        claim_token="tokA",
        status=TaskDispatchStatus.STAGED,
        request_events=({"request_id": "pA", "payload_json": "{}"},),
    )
    dstore.stage_dispatch(rec)
    dstore.mark_published("dsp_A", claim_token="tokA")

    ctx = RuntimeContext(
        RuntimeConfig(spider_name="v2_p1_5", thread_count=2, keep_alive=False),
        run_id="run_p1_5",
        queue=q,
        pipelines=[],
        parser_registry=ParserRegistry(),
        on_child_enqueuing=lambda p, c: dstore.register_child_enqueuing("run_p1_5", p, c),
        on_child_enqueue_aborted=lambda p, c: dstore.register_child_enqueue_aborted(
            "run_p1_5", p, c
        ),
        on_child_enqueued=lambda p, c: dstore.register_child_enqueued("run_p1_5", p, c),
    )
    ctx._on_events_staged = lambda: None
    try:
        # Simulate Worker 2 mid-staging an unrelated child cB
        in_stage_b = threading.Event()
        release_b = threading.Event()
        orig_stage = ctx.stage_runtime_events

        def _slow_stage_b(evs):
            in_stage_b.set()
            release_b.wait(timeout=3.0)
            return orig_stage(evs)

        ctx.stage_runtime_events = _slow_stage_b  # type: ignore[method-assign]
        ev_b = RuntimeEvent(
            event_id="ev_def_b",
            event_type="deferred_child",
            handler_name=DEFERRED_CHILD_PUBLISH_HANDLER,
            payload={"parent_request_id": "pB", "child_id": "cB", "payload_json": "{}"},
            idempotency_key="run_p1_5:deferred_child:cB",
        )
        t_b = threading.Thread(target=ctx.stage_deferred_children, args=([ev_b],))
        t_b.start()
        assert in_stage_b.wait(timeout=2.0)

        # cB IS pending, but unrelated cA1 MUST NOT be considered pending!
        assert ctx.is_deferred_child_pending("cB") is True
        assert ctx.is_deferred_child_pending("cA1") is False

        # Worker 1 fails during _commit_items -> _abort_unstaged_deferred_if_lease_valid MUST abort cA1!
        lease_a = q.claim("w1", lease_seconds=30.0)[0]
        pub = ChildRequestPublisher(context=ctx)
        coord = CommitCoordinator(
            context=ctx,
            child_publisher=pub,
            commit_items_fn=lambda *a, **kw: (_ for _ in ()).throw(RuntimeError("sink fail")),
        )
        prepared = PreparedLeaseOutput(
            status="ready",
            child_entries=[{"child_id": "cA1", "payload_json": "{}", "priority": 300}],
            enqueued_children=set(),
            committed_pipelines=set(),
            buckets=[],
            bound_events=[],
            callbacks=[],
            result_digest="d",
        )
        with pytest.raises(RuntimeError, match="sink fail"):
            coord.commit(mock.MagicMock(lease=lease_a, parser_name="p"), prepared)
        assert dstore.get_node_owner("run_p1_5", "cA1") is None

        release_b.set()
        t_b.join(timeout=2.0)
    finally:
        ctx.close()


# ---------------------------------------------------------------------------
# P1-6 & P2-19: _handle_stop remote failure never falls through to local PID kill
# ---------------------------------------------------------------------------


def test_v2_p1_6_handle_stop_remote_failure_never_falls_through_to_local_pid():
    class _UnreachableHostAgent(ExecutionBackend):
        @property
        def backend_name(self) -> str:
            return "host_agent"

        @property
        def supports_remote_termination(self) -> bool:
            return True

        def spawn(self, **kwargs) -> SpawnedExecution:
            raise AssertionError("not used")

        def probe(self, record: RunRecord) -> ExecutionProbeResult:
            return ExecutionProbeResult(alive=True, verified=False, reason="unreachable")

        def terminate(
            self, record: RunRecord, *, grace_period_seconds: float = 5.0
        ) -> TerminateResult:
            return TerminateResult(terminated=False, verified=False, reason="http_503")

    store = InMemoryRunStore()
    sup = WorkerSupervisor(
        store,
        InMemoryCommandQueue(),
        {"s": "mod:fn"},
        supervisor_id="sup-a",
        host_id="host-same",
        execution_backend=_UnreachableHostAgent(),
    )
    # Record has SAME host_id AND non-None remote PID (that does not exist locally!)
    store.create_run_record(
        RunRecord(
            run_id="r_ha",
            spider_name="s",
            status=RunStatus.RUNNING,
            supervisor_id="sup-a",
            host_id="host-same",
            owner_epoch=1,
            owner_lease_expires_at=time.time() + 60.0,
            pid=999999,
            execution_backend="host_agent",
            execution_ref="agent:r_ha:1",
        )
    )
    local_kill_called = [False]
    sup._terminate_orphaned_pid = lambda *a, **kw: (local_kill_called.__setitem__(0, True) or True)  # type: ignore[method-assign]

    sup._handle_stop(RunCommand(run_id="r_ha", action="stop"))
    rec = store.get("r_ha")
    assert local_kill_called[0] is False
    assert rec is not None and rec.status == RunStatus.STOPPING

    # P2-19: Local orphan PID failure also transitions RUNNING -> STOPPING (no early return!)
    store2 = InMemoryRunStore()
    sup2 = WorkerSupervisor(
        store2,
        InMemoryCommandQueue(),
        {"s": "mod:fn"},
        supervisor_id="sup-loc",
        host_id="host-loc",
    )
    store2.create_run_record(
        RunRecord(
            run_id="r_loc",
            spider_name="s",
            status=RunStatus.RUNNING,
            supervisor_id="sup-loc",
            host_id="host-loc",
            owner_epoch=1,
            owner_lease_expires_at=time.time() - 10.0,
            pid=12345,
            execution_backend="local_process",
        )
    )
    sup2._terminate_orphaned_pid = lambda *a, **kw: False  # type: ignore[method-assign]
    sup2._handle_stop(RunCommand(run_id="r_loc", action="stop"))
    rec2 = store2.get("r_loc")
    assert rec2 is not None and rec2.status == RunStatus.STOPPING


# ---------------------------------------------------------------------------
# P1-7: MySQL register_child_* locks parent row under FOR UPDATE & retries on migration
# ---------------------------------------------------------------------------


def test_v2_p1_7_mysql_register_child_locks_parent_row_and_handles_migration_or_abort():
    store = MysqlTaskDispatchStore(mock.MagicMock())
    store.ensure_schema = lambda: None  # type: ignore[method-assign]

    # Case A: Parent migrated from D1 -> D2 concurrently between discovery read and FOR UPDATE!
    inserted_dispatch_ids = []
    tx_n = [0]

    class _MigrationCursor:
        def __init__(self, tx_idx: int):
            self.tx_idx = tx_idx
            self._next = None

        def execute(self, sql, params=None):
            if "INSERT IGNORE" in sql:
                inserted_dispatch_ids.append(params[2])
                return 1
            if f"FROM `{store._tree_table}` WHERE" in sql and "FOR UPDATE" not in sql:
                self._next = ("D1", "PENDING") if self.tx_idx == 1 else ("D2", "PENDING")
                return 1
            if f"FROM `{store._dispatch_table}` WHERE" in sql:
                did = params[0]
                st = "ABORTED" if did == "D1" else "PUBLISHED"
                self._next = ("t1", f"tok_{did}", st, "skey1", "b1", 1, 0)
                return 1
            if f"FROM `{store._tree_table}` WHERE" in sql and "FOR UPDATE" in sql:
                # Locked current read reveals parent was migrated to D2!
                self._next = ("D2", "PENDING")
                return 1
            return 0

        def fetchone(self):
            v = self._next
            self._next = None
            return v

        def fetchall(self):
            return []

    def _run_tx_a(op):
        tx_n[0] += 1
        return op(mock.MagicMock(), _MigrationCursor(tx_n[0]))

    store._run_tx = _run_tx_a  # type: ignore[method-assign]
    assert store.register_child_enqueuing("run_mig", "p1", "c1") is True
    assert tx_n[0] == 2
    # Child MUST be attached to D2, NEVER superseded D1!
    assert inserted_dispatch_ids == ["D2"]

    # Case B: Parent concurrently aborted (abort_pending_nodes=True) -> locked read sees ABORTED -> False!
    inserted_b = []

    class _AbortedCursor:
        def __init__(self):
            self._next = None

        def execute(self, sql, params=None):
            if "INSERT IGNORE" in sql:
                inserted_b.append(params[2])
                return 1
            if f"FROM `{store._tree_table}` WHERE" in sql and "FOR UPDATE" not in sql:
                self._next = ("D1", "PENDING")
                return 1
            if f"FROM `{store._dispatch_table}` WHERE" in sql:
                self._next = ("t1", "tok1", "ABORTED", "skey1", "b1", 1, 0)
                return 1
            if f"FROM `{store._tree_table}` WHERE" in sql and "FOR UPDATE" in sql:
                self._next = ("D1", "ABORTED")
                return 1
            return 0

        def fetchone(self):
            v = self._next
            self._next = None
            return v

        def fetchall(self):
            return []

    store._run_tx = lambda op: op(mock.MagicMock(), _AbortedCursor())  # type: ignore[method-assign]
    assert store.register_child_enqueued("run_mig", "p1", "c2") is False
    assert inserted_b == []


# ---------------------------------------------------------------------------
# P1-8: _reconcile_orphaned_tracked_requests closes TOCTOU & propagates DEAD deferred event
# ---------------------------------------------------------------------------


def test_v2_p1_8_orphan_reconcile_toctou_recheck_and_dead_deferred_event():
    class _NoOpParser(BaseParser):
        name = "noop"

        def start_requests(self, task):
            return []

    # Path A: TOCTOU where c1 enters queue between initial get_request_state(None) and is_deferred_child_pending(False)
    src_a = InMemoryTaskSource([{"id": "t_toctou"}])
    claimed_a = src_a.claim_tasks(limit=1, owner_id="o", lease_seconds=60.0)[0]
    q_a = InMemoryLeaseQueue()
    dstore_a = InMemoryTaskDispatchStore()
    runner_a = TaskBatchRunner(
        RuntimeConfig(spider_name="v2_p1_8_a", thread_count=1, keep_alive=False),
        task_source=src_a,
        dispatch_store=dstore_a,
        parser_registry=ParserRegistry([_NoOpParser()]),
        queue=q_a,
        pipelines=[],
    )
    run_id_a = runner_a.context.run_id
    rec_a = TaskDispatchRecord(
        dispatch_id="dsp_toctou",
        run_id=run_id_a,
        batch_id="",
        task_id=claimed_a.task_id,
        task_stable_key=claimed_a.task_id,
        claim_token=claimed_a.lease_token,
        status=TaskDispatchStatus.STAGED,
        request_events=({"request_id": "p1", "payload_json": "{}"},),
    )
    dstore_a.stage_dispatch(rec_a)
    dstore_a.mark_published("dsp_toctou", claim_token=claimed_a.lease_token)
    dstore_a.register_child_enqueuing(run_id_a, "p1", "c_toctou")
    dstore_a.finish_node(run_id_a, "p1", "succeeded")

    # Hook is_deferred_child_pending so right before returning False, c_toctou is enqueued into q_a!
    orig_pending = runner_a.context.is_deferred_child_pending

    def _racy_pending(cid: str) -> bool:
        if cid == "c_toctou":
            q_a.enqueue("c_toctou", "{}")
            return False
        return orig_pending(cid)

    runner_a.context.is_deferred_child_pending = _racy_pending  # type: ignore[method-assign]
    try:
        runner_a._reconcile_orphaned_tracked_requests()
        # c_toctou MUST NOT be pruned, and task MUST still be in-progress (state=2)!
        owner = dstore_a.get_node_owner(run_id_a, "c_toctou")
        assert owner is not None and owner[2] == "PENDING"
        assert src_a._tasks[claimed_a.task_id]["state"] == 2
    finally:
        runner_a.context.close()

    # Path B: Durable deferred_child event is DEAD in Outbox -> MUST fail task (-1), NOT prune & ACK (1)!
    src_b = InMemoryTaskSource([{"id": "t_dead_def"}])
    claimed_b = src_b.claim_tasks(limit=1, owner_id="o", lease_seconds=60.0)[0]
    q_b = InMemoryLeaseQueue()
    outbox_b = InMemoryEventOutboxStore()
    dstore_b = InMemoryTaskDispatchStore()
    runner_b = TaskBatchRunner(
        RuntimeConfig(spider_name="v2_p1_8_b", thread_count=1, keep_alive=False),
        task_source=src_b,
        dispatch_store=dstore_b,
        parser_registry=ParserRegistry([_NoOpParser()]),
        queue=q_b,
        event_outbox=outbox_b,
        pipelines=[],
    )
    run_id_b = runner_b.context.run_id
    rec_b = TaskDispatchRecord(
        dispatch_id="dsp_dead_def",
        run_id=run_id_b,
        batch_id="",
        task_id=claimed_b.task_id,
        task_stable_key=claimed_b.task_id,
        claim_token=claimed_b.lease_token,
        status=TaskDispatchStatus.STAGED,
        request_events=({"request_id": "p2", "payload_json": "{}"},),
    )
    dstore_b.stage_dispatch(rec_b)
    dstore_b.mark_published("dsp_dead_def", claim_token=claimed_b.lease_token)
    dstore_b.register_child_enqueuing(run_id_b, "p2", "c_dead_def")
    dstore_b.finish_node(run_id_b, "p2", "succeeded")

    # Stage & dead-letter deterministic ev_def_<sha256> directly in outbox (simulating post-crash recovery)
    idem_dead = f"{run_id_b}:deferred_child:c_dead_def"
    ev_dead_id = f"ev_def_{hashlib.sha256(idem_dead.encode('utf-8')).hexdigest()[:24]}"
    outbox_b.stage_events(
        [
            RuntimeEvent(
                event_id=ev_dead_id,
                event_type="deferred_child",
                handler_name=DEFERRED_CHILD_PUBLISH_HANDLER,
                payload={"parent_request_id": "p2", "child_id": "c_dead_def", "payload_json": "{}"},
                idempotency_key=idem_dead,
                max_attempts=1,
            )
        ]
    )
    claimed_ev = outbox_b.claim_events(worker_id="w", limit=1, lease_seconds=30.0)[0]
    assert outbox_b.nack_event(ev_dead_id, claimed_ev.lease_token, force_dead=True) == 2
    assert outbox_b.get_event(ev_dead_id).status == EventStatus.DEAD

    try:
        runner_b._reconcile_orphaned_tracked_requests()
        # Task MUST be failed (-1), NEVER falsely ACKed (1)!
        assert src_b._tasks[claimed_b.task_id]["state"] == -1
    finally:
        runner_b.context.close()
