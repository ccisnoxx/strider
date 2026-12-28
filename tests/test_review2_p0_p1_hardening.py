# -*- coding: utf-8 -*-
"""
Targeted fault-injection and regression tests verifying all 4 [P0] and 14 [P1]
defects found during the independent read-only code review of Review Round 2 fixes.
"""

import shutil
import socket
import subprocess
import tempfile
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
from strider.control.models import ActivationStage, RunCommand, RunRecord, RunStatus
from strider.control.store import (
    InMemoryCommandQueue,
    InMemoryRunStore,
    RedisRunStore,
)
from strider.control.supervisor import WorkerSupervisor
from strider.core.base_parser import BaseParser
from strider.core.events import (
    DEFERRED_CHILD_PUBLISH_HANDLER,
    EventOutboxDispatcher,
    InMemoryEventOutboxStore,
    RedisEventOutboxStore,
    RuntimeEvent,
    TaskStateEvent,
)
from strider.core.lease_processor import (
    ChildRequestPublisher,
    CommitCoordinator,
    PreparedLeaseOutput,
)
from strider.core.runtime import (
    RetryConfig,
    RuntimeConfig,
    RuntimeContext,
    RuntimeExecutor,
)
from strider.core.serialization import ParserRegistry
from strider.core.task_dispatch import (
    InMemoryTaskDispatchStore,
    RedisTaskDispatchStore,
    TaskDispatchRecord,
    TaskDispatchStatus,
)
from strider.core.task_runtime import (
    InMemoryTaskSource,
    TaskBatchRunner,
)
from strider.network.request import Request
from strider.queue.base import (
    InMemoryLeaseQueue,
    QueueConnectionError,
    QueueFullError,
    QueueGovernanceConfig,
)
from strider.queue.partition_coordinator import (
    InMemoryPartitionCoordinator,
    RedisPartitionCoordinator,
)
from strider.queue.partitioned import PartitionedQueueBackend
from strider.queue.redis_lease import RedisLeaseQueue


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


@pytest.fixture(scope="module")
def local_redis_hardening():
    redis_bin = shutil.which("redis-server")
    if not redis_bin:
        pytest.skip("redis-server binary not available")
    port = _find_free_port()
    tmpdir = tempfile.mkdtemp(prefix="strider_r2_p0p1_redis_")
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
            "--loglevel",
            "warning",
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    client = redis.Redis(
        host="127.0.0.1",
        port=port,
        db=0,
        decode_responses=True,
        socket_timeout=5.0,
        socket_connect_timeout=5.0,
    )
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline:
        try:
            if client.ping():
                break
        except Exception:
            time.sleep(0.05)
    else:
        proc.terminate()
        shutil.rmtree(tmpdir, ignore_errors=True)
        pytest.fail("Timed out waiting for local redis-server")
    try:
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


def _make_dispatch(
    *,
    dispatch_id: str,
    run_id: str,
    task_id: str,
    claim_token: str,
    root_request_id: str,
    batch_id: str = "b1",
    batch_epoch: int = 1,
) -> TaskDispatchRecord:
    return TaskDispatchRecord(
        dispatch_id=dispatch_id,
        run_id=run_id,
        batch_id=batch_id,
        task_id=task_id,
        task_stable_key=task_id,
        claim_token=claim_token,
        status=TaskDispatchStatus.STAGED,
        request_events=(
            {"request_id": root_request_id, "payload_json": "{}", "priority": 300},
        ),
        batch_epoch=batch_epoch,
    )


# ---------------------------------------------------------------------------
# P0-1 & P2-20: evict_stale_route MUST NEVER evict PUBLISHED ("P") entries
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("kind", ["memory", "redis"])
def test_p0_1_evict_stale_route_never_evicts_published_entry(
    kind, local_redis_hardening
):
    now = [100.0]
    if kind == "memory":
        coord = InMemoryPartitionCoordinator(clock=lambda: now[0])
    else:
        coord = RedisPartitionCoordinator(
            f"p0_1_{uuid.uuid4().hex[:8]}", redis_client=local_redis_hardening
        )

    adm = coord.admit_and_register(
        "x",
        0,
        "normal",
        max_queue_size=10,
        strict_global=True,
        completed_ttl=60.0,
    )
    assert adm.status == "admitted"
    ep = adm.epoch

    if kind == "memory":
        now[0] = 200.0
        min_age = 60.0
    else:
        time.sleep(0.05)
        min_age = 0.01

    assert coord.confirm_published("x", expected_epoch=ep) is True

    # Even when age >= min_age AND allow_unconfirmed_evict=True, PUBLISHED ("P") MUST NOT be evicted!
    assert (
        coord.evict_stale_route(
            "x",
            min_age_seconds=min_age,
            expected_epoch=ep,
            allow_unconfirmed_evict=True,
        )
        is False
    )
    assert coord.active_count() == 1
    assert coord.lookup_route("x") == (0, "normal")

    # P2-20: Unconfirmed "R" and "L" reservations CAN be evicted with min_age=0 when allow_unconfirmed_evict=True
    adm_r = coord.admit_and_register(
        "r_orphan",
        0,
        "normal",
        max_queue_size=10,
        strict_global=True,
        completed_ttl=60.0,
    )
    assert adm_r.status == "admitted"
    assert (
        coord.evict_stale_route(
            "r_orphan",
            min_age_seconds=0.0,
            expected_epoch=adm_r.epoch,
            allow_unconfirmed_evict=True,
        )
        is True
    )
    adm_l = coord.re_admit_active_with_epoch(
        "l_orphan",
        partition=0,
        band="normal",
        max_queue_size=10,
        strict_global=True,
    )
    assert adm_l.status == "admitted"
    assert (
        coord.evict_stale_route(
            "l_orphan",
            min_age_seconds=0.0,
            expected_epoch=adm_l.epoch,
            allow_unconfirmed_evict=True,
        )
        is True
    )
    assert coord.active_count() == 1


# ---------------------------------------------------------------------------
# P0-2: RuntimeExecutor exit double-check + active_tasks > 0 guard in RunResult
# ---------------------------------------------------------------------------


def test_p0_2_runtime_executor_exit_double_check_and_active_guard():
    q = InMemoryLeaseQueue()
    q.enqueue("still_ready", '{"schema_version":2}')
    ctx = RuntimeContext(
        RuntimeConfig(spider_name="p0_2_active", thread_count=1, keep_alive=False),
        queue=q,
        pipelines=[],
        parser_registry=ParserRegistry(),
    )
    try:
        ex = RuntimeExecutor(ctx)
        res, resolved = ex._compute_run_result("succeeded")
        # Never report "complete" when active tasks remain in the queue!
        assert res.delivery_status == "incomplete"
        assert resolved == "incomplete"
        assert res.is_complete is False

        # Verify deferred_stage_seq advances monotonically on stage & publish
        seq0 = ctx.deferred_stage_seq()
        ev = RuntimeEvent(
            event_id="ev_def_seq",
            event_type="deferred_child",
            handler_name=DEFERRED_CHILD_PUBLISH_HANDLER,
            payload={
                "parent_request_id": "p1",
                "child_id": "c_seq",
                "payload_json": "{}",
            },
            idempotency_key=f"{ctx.run_id}:deferred_child:c_seq",
            run_id=ctx.run_id,
            request_id="p1",
        )
        ctx.stage_deferred_children([ev])
        seq1 = ctx.deferred_stage_seq()
        assert seq1 > seq0
        assert ctx.has_pending_deferred_children() is True
    finally:
        ctx.close()


# ---------------------------------------------------------------------------
# P0-3: TaskBatchRunner orphan reconcile must NOT prune R1 deferred child
# ---------------------------------------------------------------------------


def test_p0_3_task_batch_runner_orphan_reconcile_preserves_deferred_child():
    class BoundedChildParser(BaseParser):
        def start_requests(self, task):
            yield Request(
                "https://example.invalid/p", request_id="p_r1", auto_request=False
            )

        def parse(self, request, response):
            if request.request_id == "p_r1":
                yield Request(
                    "https://example.invalid/c", request_id="c_r1", auto_request=False
                )

    q = InMemoryLeaseQueue(governance=QueueGovernanceConfig(max_queue_size=1))
    src = InMemoryTaskSource([{"id": "t_r1", "state": 0}], lease_seconds=60.0)
    dstore = InMemoryTaskDispatchStore()
    runner = TaskBatchRunner(
        RuntimeConfig(
            spider_name="p0_3_runner",
            thread_count=1,
            keep_alive=False,
            retry=RetryConfig(max_retries=1, retry_delay_seconds=0.0),
        ),
        run_id="run_p0_3",
        queue=q,
        pipelines=[],
        parser_registry=ParserRegistry([BoundedChildParser()]),
        task_source=src,
        dispatch_store=dstore,
    )
    try:
        task = src.claim_tasks()[0]
        rec = _make_dispatch(
            dispatch_id="dsp_p0_3",
            run_id="run_p0_3",
            task_id=task.task_id,
            claim_token=task.lease_token,
            batch_epoch=task.batch_epoch,
            root_request_id="p_r1",
        )
        rec.request_events[0]["root_identity"] = "deferred-parent"
        assert q.enqueue("p_r1", "{}", _root_identity="deferred-parent")
        parent = q.claim("worker")[0]
        dstore.stage_dispatch(rec)
        dstore.mark_published("dsp_p0_3", claim_token=task.lease_token)
        # Simulate P1 pre-registering C1, deferring C1 to EventOutbox, then P1 ACKing
        assert dstore.register_child_enqueuing("run_p0_3", "p_r1", "c_r1") is True
        ev = RuntimeEvent(
            event_id="ev_def_p0_3",
            event_type="deferred_child",
            handler_name=DEFERRED_CHILD_PUBLISH_HANDLER,
            payload={
                "parent_request_id": "p_r1",
                "child_id": "c_r1",
                "payload_json": "{}",
                "priority": 300,
                "max_retries": 1,
            },
            idempotency_key="run_p0_3:deferred_child:c_r1",
            run_id="run_p0_3",
            request_id="p_r1",
        )
        runner.context.stage_deferred_children([ev])
        assert q.ack("p_r1", parent.lease_token)
        assert runner.context.notify_task_finished("p_r1", "succeeded")

        # Queue is empty, P1 is SUCCEEDED, C1 not in queue progress — orphan reconcile MUST NOT prune C1!
        assert q.get_request_state("c_r1") is None
        assert q.has_child_progress("p_r1", "c_r1") is False
        pruned = runner._reconcile_orphaned_tracked_requests()
        assert pruned == 0
        owner = dstore.get_node_owner("run_p0_3", "c_r1")
        assert owner is not None and owner[2] == "PENDING"
        assert src.get_state("t_r1") == 2
    finally:
        runner._close_seed_parsers()
        runner.context.close()


# ---------------------------------------------------------------------------
# P0-4: Stale lease must NEVER call _abort_unstaged_deferred on shared child
# ---------------------------------------------------------------------------


def test_p0_4_stale_lease_never_aborts_newer_lease_deferred_child():
    q = InMemoryLeaseQueue(governance=QueueGovernanceConfig(max_queue_size=1))
    q.enqueue("p1", '{"schema_version":2}')
    dstore = InMemoryTaskDispatchStore()
    rec = _make_dispatch(
        dispatch_id="dsp_p0_4",
        run_id="run_p0_4",
        task_id="t_p0_4",
        claim_token="tok_task",
        root_request_id="p1",
    )
    dstore.stage_dispatch(rec)
    dstore.mark_published("dsp_p0_4", claim_token="tok_task")

    ctx = RuntimeContext(
        RuntimeConfig(spider_name="p0_4", thread_count=1, keep_alive=False),
        run_id="run_p0_4",
        queue=q,
        pipelines=[],
        parser_registry=ParserRegistry(),
        on_child_enqueuing=lambda p, c: dstore.register_child_enqueuing("run_p0_4", p, c),
        on_child_enqueue_aborted=lambda p, c: dstore.register_child_enqueue_aborted("run_p0_4", p, c),
        on_child_enqueued=lambda p, c: dstore.register_child_enqueued("run_p0_4", p, c),
    )
    # Mark active event dispatcher so defer_on_full=True
    ctx._on_events_staged = lambda: None
    try:
        lease1 = q.claim("w1", lease_seconds=0.01)[0]
        # Force lease1 stale via reap + reclaim by worker 2, while worker 1 runs commit()
        # and simulates lease1 expiring right after deferring C1 (during _commit_items).
        def _commit_items_then_expire(*args, **kwargs):
            # Expire lease1 via real reap_expired() and let w2 reclaim p1!
            time.sleep(0.025)
            q.reap_expired()
            claimed2 = q.claim("w2", lease_seconds=60.0)
            assert len(claimed2) == 1 and claimed2[0].lease_token != lease1.lease_token
            lease1.is_stale = True
            return True

        pub = ChildRequestPublisher(context=ctx)
        coord = CommitCoordinator(
            context=ctx,
            child_publisher=pub,
            commit_items_fn=_commit_items_then_expire,
        )
        task_stub = mock.MagicMock()
        task_stub.lease = lease1
        task_stub.parser_name = "p"
        prepared = PreparedLeaseOutput(
            status="ready",
            child_entries=[{"child_id": "c1", "payload_json": "{}", "priority": 300}],
            enqueued_children=set(),
            committed_pipelines=set(),
            buckets=[],
            bound_events=[],
            callbacks=[],
            result_digest="d",
        )
        outcome = coord.commit(task_stub, prepared)
        assert outcome.status == "stale"
        # C1 MUST still be tracked as PENDING in TaskDispatchStore (never aborted by stale worker!)
        owner = dstore.get_node_owner("run_p0_4", "c1")
        assert owner is not None and owner[2] == "PENDING"
    finally:
        ctx.close()


# ---------------------------------------------------------------------------
# P1-5: Deferred child dead-lettering, idempotent replay, & reaped dead audit
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("kind", ["memory", "redis"])
def test_p1_5_deferred_child_event_dead_reap_and_idempotent_replay(
    kind, local_redis_hardening
):
    q = InMemoryLeaseQueue()
    if kind == "memory":
        outbox = InMemoryEventOutboxStore()
    else:
        outbox = RedisEventOutboxStore(
            f"p1_5_{uuid.uuid4().hex[:8]}", redis_client=local_redis_hardening
        )
    finished = []
    ctx = RuntimeContext(
        RuntimeConfig(spider_name="p1_5", thread_count=1, keep_alive=False),
        run_id="run_p1_5",
        queue=q,
        event_outbox=outbox,
        pipelines=[],
        parser_registry=ParserRegistry(),
        on_task_finished=lambda rid, out, err: finished.append((rid, out)),
    )
    try:
        # Path A: Malformed deferred_child event (missing payload_json) dies after 1 attempt ->
        # must clear _pending_deferred_child_ids AND call notify_task_finished(cid, "dead")!
        ev_dead = RuntimeEvent(
            event_id="ev_def_bad_1",
            event_type="deferred_child",
            handler_name=DEFERRED_CHILD_PUBLISH_HANDLER,
            payload={"parent_request_id": "p1", "child_id": "c_bad", "payload_json": ""},
            idempotency_key="run_p1_5:deferred_child:c_bad",
            max_attempts=1,
            run_id="run_p1_5",
            request_id="p1",
        )
        ctx.stage_deferred_children([ev_dead])
        assert ctx.has_pending_deferred_children() is True
        disp = EventOutboxDispatcher(
            outbox,
            ctx.event_handlers,
            record_hook_event=ctx.record_hook_event,
        )
        disp.drain_once()
        assert ctx.has_pending_deferred_children() is False
        assert ("c_bad", "dead") in finished

        # Path B: Re-staging the already-DEAD idempotent event must NOT leak c_bad back into pending!
        ctx.stage_deferred_children([ev_dead])
        assert ctx.has_pending_deferred_children() is False

        # Path C: Expired LEASED event at max_attempts reaped by drain_once() emits "dead" audit
        # and clears _pending_deferred_child_ids + records _unresolved_failed_event_ids!
        ev_reap = RuntimeEvent(
            event_id="ev_def_reap_1",
            event_type="deferred_child",
            handler_name=DEFERRED_CHILD_PUBLISH_HANDLER,
            payload={"parent_request_id": "p1", "child_id": "c_reap", "payload_json": "{}"},
            idempotency_key="run_p1_5:deferred_child:c_reap",
            max_attempts=1,
            run_id="run_p1_5",
            request_id="p1",
        )
        ctx.stage_deferred_children([ev_reap])
        assert ctx.has_pending_deferred_children() is True
        claimed = outbox.claim_events(worker_id="dead_w", limit=1, lease_seconds=0.01)
        assert len(claimed) == 1
        time.sleep(0.03)
        disp.drain_once()
        assert ctx.has_pending_deferred_children() is False
        assert ("c_reap", "dead") in finished
        _, _, failed_ev = ctx.get_delivery_evidence()
        assert failed_ev >= 2
    finally:
        ctx.close()


# ---------------------------------------------------------------------------
# P1-6 & P1-7: Staged capacity preservation & orphan staged reaping
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("kind", ["memory", "redis"])
def test_p1_6_and_p1_7_staged_capacity_preservation_and_orphan_reap(
    kind, local_redis_hardening
):
    now = [100.0]
    gov = QueueGovernanceConfig(max_queue_size=1, staged_publish_ttl_seconds=0.05)
    if kind == "memory":
        q = InMemoryLeaseQueue(governance=gov, clock=lambda: now[0])
    else:
        q = RedisLeaseQueue(
            f"p1_67_{uuid.uuid4().hex[:8]}",
            redis_client=local_redis_hardening,
            governance=gov,
        )

    # Create a dead letter d1 so replay_dead_letter can race with a staged entry
    assert q.enqueue("d1", "{}") is True
    dl = q.claim("w", count=1)[0]
    assert q.nack("d1", dl.lease_token, force_dead=True) == 2

    # Stage req1 occupying the sole capacity slot
    assert q.enqueue("req1", "{}", _publish_epoch=1, _staged=True) is True
    # P1-6: replay_dead_letter MUST account for staged entries and refuse with QueueFullError!
    with pytest.raises(QueueFullError):
        q.replay_dead_letter("d1")
    # Even if active somehow reached max_queue_size, activate_staged_publish must NOT delete staged!
    if kind == "memory":
        q._ready["blocker"] = 300
    else:
        local_redis_hardening.zadd(q.key_ready, {"blocker": 300})
    with pytest.raises(QueueFullError):
        q.activate_staged_publish("req1", publish_epoch=1)
    assert q.get_staged_publish_epoch("req1") == 1
    if kind == "memory":
        q._ready.pop("blocker", None)
    else:
        local_redis_hardening.zrem(q.key_ready, "blocker")

    # P1-7: Orphan staged entry expires and is reaped by reap_expired(), freeing capacity!
    if kind == "memory":
        now[0] = 101.0
    else:
        time.sleep(0.08)
    q.reap_expired()
    assert q.get_staged_publish_epoch("req1") is None
    assert q.enqueue("fresh_after_reap", "{}") is True


# ---------------------------------------------------------------------------
# P1-8, P1-9, P2-19: Same-shard child fencing, replay resync CAS, unconfirmed staged reject
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("kind", ["memory", "redis"])
def test_p1_8_and_p1_9_same_shard_child_fencing_and_replay_resync_cas(
    kind, local_redis_hardening
):
    gov = QueueGovernanceConfig(completed_tombstone_ttl_seconds=60.0)
    if kind == "memory":
        pq = PartitionedQueueBackend.in_memory(
            num_partitions=1,
            governance=gov,
            enable_priority_fairness=True,
            child_affinity="parent_shard",
        )
    else:
        pq = PartitionedQueueBackend.redis(
            f"p1_89_{uuid.uuid4().hex[:8]}",
            num_partitions=1,
            redis_client=local_redis_hardening,
            governance=gov,
            enable_priority_fairness=True,
            child_affinity="parent_shard",
        )

    # P1-8: Same-shard child whose parent lease expires AFTER confirm_published ->
    # self-healer gets -3 and releases coordinator active slot with mark_completed=False (NOT SUCCEEDED!)
    assert pq.enqueue("p1", "{}") is True
    pl = pq.claim("w1", count=1)[0]
    shard = pq._partitions[0]["normal"]
    assert (
        shard.enqueue_child_with_progress(
            "p1", "c_stale", "{}", lease_token=pl.lease_token, _publish_epoch=7, _staged=True
        )
        == 1
    )
    # Expire parent lease on shard before activation: -3 MUST preserve staged payload
    # until coordinator releases 'P' and calls abort_staged_publish!
    assert shard.ack("p1", pl.lease_token) is True
    assert shard.activate_staged_publish("c_stale", publish_epoch=7) == -3
    assert shard.get_request_state("c_stale") is None
    assert shard.get_staged_publish_epoch("c_stale") == 7
    assert shard.abort_staged_publish("c_stale", publish_epoch=7) is True
    assert shard.get_staged_publish_epoch("c_stale") is None

    # P1-9: Replay resync CAS must NOT overwrite a newer staged enqueue on another band!
    assert pq.enqueue("rx", '"v1"', priority=300) is True
    l_rx = pq.claim("w1", count=1)[0]
    assert pq.nack("rx", l_rx.lease_token, force_dead=True) == 2
    # Concurrently delete dead letter on normal band and admit+stage on high band (epoch E2)
    assert pq.delete_dead_letter("rx") is True
    high_shard = pq._partitions[0]["high"]
    adm_hi = pq.coordinator.admit_and_register(
        "rx",
        0,
        "high",
        max_queue_size=10,
        strict_global=True,
        completed_ttl=60.0,
    )
    assert adm_hi.status == "admitted"
    assert high_shard.enqueue("rx", '"v2"', priority=1, _publish_epoch=adm_hi.epoch, _staged=True) is True
    assert pq.coordinator.confirm_published("rx", expected_epoch=adm_hi.epoch) is True

    # Stale replay attempt targeting normal shard MUST be blocked (and CAS resync rejects mismatched epoch)
    st_r, ep_r = pq._readmit_inactive_for_replay(
        "rx",
        partition=0,
        band="normal",
        candidates=[(0, "normal", shard), (0, "high", high_shard)],
    )
    assert st_r == "already_active" and ep_r == 0
    assert pq.coordinator.lookup_route("rx") == (0, "high")
    # Direct CAS check on re_admit_active_with_epoch with wrong expected_epoch
    cas_res = pq.coordinator.re_admit_active_with_epoch(
        "rx",
        partition=0,
        band="normal",
        max_queue_size=10,
        strict_global=True,
        allow_resync=True,
        expected_epoch=adm_hi.epoch + 99,
    )
    assert cas_res.status == "already_active"
    assert pq.coordinator.lookup_route("rx") == (0, "high")


# ---------------------------------------------------------------------------
# P1-10 & P1-11: Redis v2 ownership migration & ABORTED parent child attachment
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("kind", ["memory", "redis"])
def test_p1_10_and_p1_11_dispatch_ownership_and_aborted_parent_child(
    kind, local_redis_hardening
):
    if kind == "memory":
        store = InMemoryTaskDispatchStore()
    else:
        store = RedisTaskDispatchStore(
            f"p1_1011_{uuid.uuid4().hex[:8]}", redis_client=local_redis_hardening
        )

    # P1-10: D1 aborts R -> D_B reclaims R -> Task A retries D2 -> D2 must NOT steal R from D_B!
    run_a = f"run_p1_10_{uuid.uuid4().hex[:6]}"
    d1 = _make_dispatch(
        dispatch_id="dsp_a1",
        run_id=run_a,
        task_id="task_a",
        claim_token="tok_a1",
        root_request_id="shared_r",
    )
    assert store.stage_dispatch(d1)[0] == "staged"
    assert store.abort_dispatch("dsp_a1", claim_token="tok_a1", abort_pending_nodes=True) is True

    db = _make_dispatch(
        dispatch_id="dsp_b1",
        run_id=run_a,
        task_id="task_b",
        claim_token="tok_b1",
        root_request_id="shared_r",
    )
    assert store.stage_dispatch(db)[0] == "staged"
    assert store.mark_published("dsp_b1", claim_token="tok_b1").action == "none"

    d2 = _make_dispatch(
        dispatch_id="dsp_a2",
        run_id=run_a,
        task_id="task_a",
        claim_token="tok_a2",
        root_request_id="fresh_a2",
    )
    assert store.stage_dispatch(d2)[0] == "staged"
    # shared_r MUST still belong to dsp_b1, and finishing it MUST converge dsp_b1!
    owner = store.get_node_owner(run_a, "shared_r")
    assert owner is not None and owner[0] == "dsp_b1"
    dec_b = store.finish_node(run_a, "shared_r", "succeeded")
    assert dec_b.action == "ack" and dec_b.dispatch_id == "dsp_b1"

    # P1-11: abort_dispatch(abort_pending_nodes=False) retains PENDING parent R1;
    # in-flight R1 attaches child C1, finishes R1, and reclaim D2 MUST migrate C1 (PENDING)!
    run_b = f"run_p1_11_{uuid.uuid4().hex[:6]}"
    da1 = _make_dispatch(
        dispatch_id="dsp_t1_1",
        run_id=run_b,
        task_id="t11",
        claim_token="tok1",
        root_request_id="r1",
    )
    assert store.stage_dispatch(da1)[0] == "staged"
    assert store.mark_published("dsp_t1_1", claim_token="tok1").action == "none"
    assert (
        store.abort_dispatch("dsp_t1_1", claim_token="tok1", abort_pending_nodes=False)
        is True
    )
    # R1 is still PENDING -> child C1 MUST attach cleanly even though dsp_t1_1 is ABORTED!
    assert store.register_child_enqueuing(run_b, "r1", "c1") is True
    assert store.register_child_enqueued(run_b, "r1", "c1") is True
    # R1 succeeds while dsp_t1_1 is ABORTED (no convergence)
    assert store.finish_node(run_b, "r1", "succeeded").action == "none"

    # Task reclaimed as dsp_t1_2: MUST migrate both r1 (SUCCEEDED) and c1 (PENDING) -> NO premature ACK!
    da2 = _make_dispatch(
        dispatch_id="dsp_t1_2",
        run_id=run_b,
        task_id="t11",
        claim_token="tok2",
        root_request_id="r1",
    )
    assert store.stage_dispatch(da2)[0] == "staged"
    assert store.mark_published("dsp_t1_2", claim_token="tok2").action == "none"
    c1_owner = store.get_node_owner(run_b, "c1")
    assert c1_owner is not None and c1_owner[0] == "dsp_t1_2" and c1_owner[2] == "PENDING"
    dec_c1 = store.finish_node(run_b, "c1", "dead", "child failed")
    assert dec_c1.action == "nack_dead" and dec_c1.dispatch_id == "dsp_t1_2"


# ---------------------------------------------------------------------------
# P1-12 & P1-13: Cross-epoch leftover cleanup & T2 explicit_updated rollback
# ---------------------------------------------------------------------------


def test_p1_12_and_p1_13_cross_epoch_cleanup_and_t2_rollback():
    class SimpleP(BaseParser):
        def start_requests(self, task):
            yield Request("https://example.invalid/p", auto_request=False)

    src = InMemoryTaskSource([{"id": "t1", "state": 0}], lease_seconds=60.0)
    dstore = InMemoryTaskDispatchStore()
    q = InMemoryLeaseQueue()
    # P1-12: Seed stale epoch=1 active dispatch AND newer epoch=3 active dispatch
    d_old = _make_dispatch(
        dispatch_id="dsp_ep1",
        run_id="run_p1_12",
        task_id="t_old",
        claim_token="tok_old",
        root_request_id="r_old",
        batch_epoch=1,
    )
    dstore.stage_dispatch(d_old)
    dstore.mark_published("dsp_ep1", claim_token="tok_old")

    d_new = _make_dispatch(
        dispatch_id="dsp_ep3",
        run_id="run_p1_12",
        task_id="t_new",
        claim_token="tok_new",
        root_request_id="r_new",
        batch_epoch=3,
    )
    dstore.stage_dispatch(d_new)
    dstore.mark_published("dsp_ep3", claim_token="tok_new")

    runner = TaskBatchRunner(
        RuntimeConfig(spider_name="p1_1213", thread_count=1, keep_alive=False),
        run_id="run_p1_12",
        queue=q,
        pipelines=[],
        parser_registry=ParserRegistry([SimpleP()]),
        task_source=src,
        dispatch_store=dstore,
    )
    try:
        # Runner is at epoch=2: recover_unfinished_dispatches MUST clean older epoch=1, preserve newer epoch=3
        runner._active_batch_epoch = 2
        assert dstore.count_active_dispatches("run_p1_12", batch_epoch=2) == 0
        runner.recover_unfinished_dispatches()
        assert dstore.get_dispatch("dsp_ep1").status == TaskDispatchStatus.ABORTED
        assert dstore.get_dispatch("dsp_ep3").status == TaskDispatchStatus.PUBLISHED

        # P1-13: stage_runtime_events fails in event_outbox.stage_events -> rolls back newly set explicit_updated!
        src.reset_for_new_batch(batch_epoch=2)
        src.add_task({"id": "t_t2"})
        token = next(t.lease_token for t in src.claim_tasks(batch_epoch=2) if t.task_id == "t_t2")
        d_t2 = _make_dispatch(
            dispatch_id="dsp_t2",
            run_id="run_p1_12",
            task_id="t_t2",
            claim_token=token,
            root_request_id="r_t2",
            batch_epoch=2,
        )
        dstore.stage_dispatch(d_t2)
        dstore.mark_published("dsp_t2", claim_token=token)
        ev_t2 = TaskStateEvent("t_t2", state=-1, reason="fail").bind_context(
            run_id="run_p1_12",
            request_id="r_t2",
            parser_name="SimpleP",
            scope="post_commit",
            logical_index=0,
        )
        ev_t2 = RuntimeEvent(
            event_id=ev_t2.event_id,
            event_type=ev_t2.event_type,
            handler_name=ev_t2.handler_name,
            payload={**(ev_t2.payload or {}), "dispatch_id": "dsp_t2"},
            idempotency_key=ev_t2.idempotency_key,
            run_id="run_p1_12",
            request_id="r_t2",
        )
        with mock.patch.object(
            runner.context.event_outbox,
            "stage_events",
            side_effect=RuntimeError("outbox down"),
        ):
            with pytest.raises(RuntimeError, match="outbox down"):
                runner.context.stage_runtime_events([ev_t2])
        # Newly set explicit_updated MUST have been rolled back to False so task does not deadlock!
        assert dstore.get_dispatch("dsp_t2").explicit_updated is False
    finally:
        runner._close_seed_parsers()
        runner.context.close()


# ---------------------------------------------------------------------------
# P1-14, P1-15, P2-24: Uncertain evidence isolation & finalized result lock
# ---------------------------------------------------------------------------


def test_p1_14_and_p1_15_uncertain_evidence_and_finalized_result_guard():
    q = InMemoryLeaseQueue()
    ctx = RuntimeContext(
        RuntimeConfig(
            spider_name="p1_1415",
            thread_count=1,
            keep_alive=False,
            allow_partial_success=True,
        ),
        queue=q,
        pipelines=[],
        parser_registry=ParserRegistry(),
    )
    try:
        ctx.record_success()
        ctx.record_uncertain(request_id="req_u1")
        ctx.notify_task_finished("req_u1", "uncertain", "sink timeout")
        rec_dead, rec_unc, _ = ctx.get_delivery_evidence()
        assert rec_dead == 0
        assert rec_unc == 1

        ex = RuntimeExecutor(ctx)
        # Even if queue.stats() disconnects at shutdown under allow_partial_success=True,
        # delivery_status MUST remain "uncertain" (NEVER promoted to "partial_success")!
        with mock.patch.object(
            q, "stats", side_effect=QueueConnectionError("stats offline")
        ):
            res_u, status_u = ex._compute_run_result("succeeded")
        assert res_u.delivery_status == "uncertain"
        assert res_u.dead == 0
        assert res_u.uncertain == 1
        assert status_u == "uncertain"

        # P2-24: dead=1 + missing_evidence under allow_partial_success=True must NOT promote!
        ctx._unresolved_uncertain_ids.clear()
        ctx._unresolved_dead_ids.add("req_d1")
        with mock.patch.object(
            q, "stats", side_effect=QueueConnectionError("stats offline")
        ):
            res_d, status_d = ex._compute_run_result("succeeded")
        assert res_d.delivery_status == "partial_failure"
        assert res_d.missing_evidence == ("queue_stats",)
        assert status_d == "partial_failure"

        # P1-15: Once finalized result is captured, a late non-finalized capture MUST NOT overwrite it!
        ex._execution_status = "succeeded"
        ctx._unresolved_dead_ids.clear()
        final_res = ex._capture_run_result(finalized=True)
        assert final_res.delivery_status == "complete"
        with mock.patch.object(
            q, "stats", side_effect=QueueConnectionError("closed")
        ):
            late_res = ex._capture_run_result(finalized=False)
        assert late_res == final_res
        assert ex.result == final_res
    finally:
        ctx.close()


# ---------------------------------------------------------------------------
# P1-16, P1-17, P1-18: Control plane activation fence, spawn cleanup, atomic backfill
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("kind", ["memory", "redis"])
def test_p1_16_confirm_worker_activation_blocked_by_termination_fence(
    kind, local_redis_hardening
):
    now = [100.0]
    if kind == "memory":
        store = InMemoryRunStore(clock=lambda: now[0])
    else:
        store = RedisRunStore(
            local_redis_hardening, namespace=f"p1_16_{uuid.uuid4().hex[:8]}"
        )

    rec = RunRecord(
        run_id="r_p1_16",
        spider_name="s",
        status=RunStatus.QUEUED,
        created_at=100.0,
    )
    store.create_run_record(rec)
    claimed, ok = store.claim_owner(
        "r_p1_16",
        supervisor_id="sup-a",
        host_id="host-a",
        owner_lease_seconds=0.1 if kind == "redis" else 10.0,
        activation_token="act_tok",
        execution_backend="kubernetes_job",
    )
    assert ok and claimed is not None
    _, intent_ok = store.record_launch_intent(
        "r_p1_16",
        "sup-a",
        claimed.owner_epoch,
        execution_backend="kubernetes_job",
        execution_ref="k8s:default/job-e1",
    )
    assert intent_ok is True

    if kind == "memory":
        now[0] = 120.0
    else:
        time.sleep(0.15)

    # Supervisor B claims termination -> sets termination_fenced_epoch = 1
    fenced_rec, term_ok = store.claim_termination(
        "r_p1_16",
        expected_owner_epoch=claimed.owner_epoch,
        terminator_id="sup-b",
        expected_execution_ref="k8s:default/job-e1",
    )
    assert term_ok is True and fenced_rec is not None
    old_exp = fenced_rec.owner_lease_expires_at

    # Supervisor A returns late from spawn() -> confirm_worker_activation MUST BE REJECTED!
    after_rec, conf_ok = store.confirm_worker_activation(
        "r_p1_16",
        "sup-a",
        claimed.owner_epoch,
        pid=None,
        process_birth_time=None,
        activation_token="act_tok",
        owner_lease_seconds=60.0,
        execution_backend="kubernetes_job",
        execution_ref="k8s:default/job-e1",
    )
    assert conf_ok is False
    assert after_rec is not None
    assert after_rec.owner_lease_expires_at == old_exp
    assert after_rec.activation_stage == ActivationStage.SPAWNED.value


def test_p1_17_c4_spawn_exception_verifies_remote_cleanup_before_failing():
    class _FlakyRemoteBackend(ExecutionBackend):
        @property
        def backend_name(self) -> str:
            return "kubernetes_job"

        @property
        def supports_remote_termination(self) -> bool:
            return True

        def __init__(self, *, term_verified: bool):
            self.term_verified = term_verified
            self.terminated_refs = []

        def prepare_execution_ref(self, *, run_id: str, owner_epoch: int):
            return f"k8s:default/job-{run_id}-e{owner_epoch}"

        def spawn(self, **kwargs) -> SpawnedExecution:
            raise TimeoutError("K8s API timeout after Job creation")

        def probe(self, record: RunRecord) -> ExecutionProbeResult:
            return ExecutionProbeResult(alive=True, verified=True)

        def terminate(
            self, record: RunRecord, *, grace_period_seconds: float = 5.0
        ) -> TerminateResult:
            self.terminated_refs.append(record.execution_ref)
            return TerminateResult(
                terminated=self.term_verified, verified=self.term_verified
            )

    # Case A: terminate() cannot verify remote deletion -> keep run STOPPING with execution_ref!
    store_a = InMemoryRunStore()
    cmd_a = InMemoryCommandQueue()
    backend_a = _FlakyRemoteBackend(term_verified=False)
    sup_a = WorkerSupervisor(
        store_a,
        cmd_a,
        {"s": "mod:fn"},
        supervisor_id="sup-a",
        execution_backend=backend_a,
    )
    store_a.create_run_record(
        RunRecord(run_id="r_orphan", spider_name="s", status=RunStatus.QUEUED)
    )
    sup_a._handle_start(RunCommand(run_id="r_orphan", action="start"))
    rec_a = store_a.get("r_orphan")
    assert backend_a.terminated_refs == ["k8s:default/job-r_orphan-e1"]
    assert rec_a is not None
    assert rec_a.status == RunStatus.STOPPING
    assert rec_a.execution_ref == "k8s:default/job-r_orphan-e1"

    # Case B: terminate() verifies remote deletion -> safe to transition to terminal FAILED!
    store_b = InMemoryRunStore()
    cmd_b = InMemoryCommandQueue()
    backend_b = _FlakyRemoteBackend(term_verified=True)
    sup_b = WorkerSupervisor(
        store_b,
        cmd_b,
        {"s": "mod:fn"},
        supervisor_id="sup-b",
        execution_backend=backend_b,
    )
    store_b.create_run_record(
        RunRecord(run_id="r_clean", spider_name="s", status=RunStatus.QUEUED)
    )
    sup_b._handle_start(RunCommand(run_id="r_clean", action="start"))
    rec_b = store_b.get("r_clean")
    assert backend_b.terminated_refs == ["k8s:default/job-r_clean-e1"]
    assert rec_b is not None
    assert rec_b.status == RunStatus.FAILED


def test_p1_18_redis_backfill_handles_stale_zset_terminal_cleanup_and_rolling_upgrade(
    local_redis_hardening,
):
    ns = f"p1_18_{uuid.uuid4().hex[:8]}"
    store = RedisRunStore(local_redis_hardening, namespace=ns)
    r = local_redis_hardening

    # 1. Inject a stale ghost member in runs:lease_exp so ZCARD(lease_exp)==1 >= SCARD(running)==1,
    #    PLUS a real legacy expired RUNNING run only in runs:status:running (missing from lease_exp),
    #    PLUS a terminal SUCCEEDED run erroneously lingering in runs:status:running.
    r.zadd(store._lease_exp_key, {"ghost_deleted_run": 9999999999.0})
    legacy_running = RunRecord(
        run_id="legacy_run_1",
        spider_name="s",
        status=RunStatus.RUNNING,
        owner_lease_expires_at=10.0,
        created_at=5.0,
    )
    r.set(store._run_key("legacy_run_1"), store._encode_record(legacy_running))
    r.sadd(store._status_keys[RunStatus.RUNNING], "legacy_run_1")

    legacy_done = RunRecord(
        run_id="legacy_done_1",
        spider_name="s",
        status=RunStatus.SUCCEEDED,
        owner_lease_expires_at=9999999999.0,
        created_at=5.0,
    )
    r.set(store._run_key("legacy_done_1"), store._encode_record(legacy_done))
    r.sadd(store._status_keys[RunStatus.RUNNING], "legacy_done_1")

    # Even though ZCARD(lease_exp) was non-zero, atomic Lua backfill MUST index legacy_run_1
    # AND purge legacy_done_1 from runs:status:running without adding it to runs:lease_exp!
    added = store.backfill_active_indexes(batch_size=1)
    assert added == 1
    assert r.zscore(store._lease_exp_key, "legacy_run_1") == 10.0
    assert r.zscore(store._lease_exp_key, "legacy_done_1") is None
    assert r.sismember(store._status_keys[RunStatus.RUNNING], "legacy_done_1") == 0

    # 2. Rolling-upgrade window: after cooldown elapses, a new legacy node write is discovered automatically!
    store._index_backfill_interval_seconds = 0.01
    time.sleep(0.02)
    legacy_running_2 = RunRecord(
        run_id="legacy_run_2",
        spider_name="s",
        status=RunStatus.RUNNING,
        owner_lease_expires_at=12.0,
        created_at=6.0,
    )
    r.set(store._run_key("legacy_run_2"), store._encode_record(legacy_running_2))
    r.sadd(store._status_keys[RunStatus.RUNNING], "legacy_run_2")

    expired = store.list_expired_active_runs(now=100.0)
    expired_ids = {rec.run_id for rec in expired}
    assert {"legacy_run_1", "legacy_run_2"}.issubset(expired_ids)
