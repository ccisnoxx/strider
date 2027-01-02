# -*- coding: utf-8 -*-
"""
Regression and fault-injection tests for Review Round 2 Stage 2 fixes:
- Q3: Stale same-shard producer fenced by publish_epoch & two-phase staged activation (Memory + Redis)
- Q4: Stale cross-band producer fenced across priority bands without exceeding max_queue_size (Memory + Redis)
- Q5: Dead-letter / uncertainty replay reservation ('L') isolated from concurrent enqueue (Memory + Redis)
- C3: RunResult preserves run-scoped delivery evidence across DLQ TTL purge & final stats() disconnects
- C4: Pre-spawn durable launch intent prevents duplicate Kubernetes Jobs on mid-spawn supervisor crash (Memory + Redis)
- C5: Atomic RunStore.claim_termination() prevents remote DELETE after concurrent lease renewal & fences late renewals (Memory + Redis)
- Upgrade safety: RedisRunStore.backfill_active_indexes() automatically indexes legacy active runs
- R1: Bounded queue child-enqueue deadlock resolved via durable deferred child publishing without burning retries
- R2: RuntimeExecutor tracks seeder & reaper threads alongside workers for shutdown_incomplete & deferred finalization
"""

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

from fixtures_kubernetes import job_transport

from strider.control.execution import KubernetesJobExecutionBackend
from strider.control.models import ActivationStage, RunRecord, RunStatus
from strider.control.service import RunService
from strider.control.store import (
    InMemoryCommandQueue,
    InMemoryRunStore,
    RedisCommandQueue,
    RedisRunStore,
)
from strider.control.supervisor import WorkerSupervisor
from strider.control.worker_entry import _execute_worker_detailed
from strider.core.base_parser import BaseParser
from strider.core.events import InMemoryEventOutboxStore
from strider.core.runtime import (
    RetryConfig,
    RuntimeConfig,
    RuntimeContext,
    RuntimeExecutor,
)
from strider.core.serialization import ParserRegistry
from strider.core.task_dispatch import InMemoryTaskDispatchStore
from strider.core.task_runtime import InMemoryTaskSource, TaskBatchRunner
from strider.network.request import Request
from strider.queue.base import (
    InMemoryLeaseQueue,
    QueueConnectionError,
    QueueFullError,
    QueueGovernanceConfig,
    QueueState,
    UncertaintyRecord,
)
from strider.queue.partitioned import PartitionedQueueBackend


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


@pytest.fixture(scope="module")
def local_redis_stage2():
    redis_bin = shutil.which("redis-server")
    if not redis_bin:
        pytest.skip("redis-server binary not available")
    port = _find_free_port()
    tmpdir = tempfile.mkdtemp(prefix="strider_r2_s2_redis_")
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
        proc.wait(timeout=3)
        shutil.rmtree(tmpdir, ignore_errors=True)
        pytest.fail("Failed to start local redis-server for Stage 2 tests")
    try:
        yield client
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
# Q3, Q4, Q5: Partitioned queue publish-epoch fencing & replay isolation
# ===========================================================================


@pytest.mark.parametrize("backend_kind", ["memory", "redis"])
def test_q3_stale_same_shard_producer_cannot_republish_completed_request(
    backend_kind, local_redis_stage2
):
    now = [100.0]
    gov = QueueGovernanceConfig(completed_tombstone_ttl_seconds=60.0)
    if backend_kind == "memory":
        pq = PartitionedQueueBackend.in_memory(
            num_partitions=1,
            clock=lambda: now[0],
            governance=gov,
            enable_priority_fairness=True,
        )
    else:
        pq = PartitionedQueueBackend.redis(
            f"s2_q3_{uuid.uuid4().hex[:8]}",
            num_partitions=1,
            redis_client=local_redis_stage2,
            governance=gov,
            enable_priority_fairness=True,
        )

    shard = pq._partitions[0]["normal"]
    orig_enqueue = shard.enqueue

    def _pause_producer_a(*args, **kwargs):
        if len(args) >= 2 and args[1] == '"A"':
            # While Producer A pauses before writing to shard, Producer B takes over,
            # publishes, claims, and ACKs request 'x'.
            assert pq.enqueue("x", '"B"') is True
            leases = pq.claim("wB", count=1)
            assert len(leases) == 1 and leases[0].payload == '"B"'
            assert pq.ack("x", leases[0].lease_token) is True
        return orig_enqueue(*args, **kwargs)

    with mock.patch.object(shard, "enqueue", side_effect=_pause_producer_a):
        a_accepted = pq.enqueue("x", '"A"')

    assert a_accepted is False
    assert pq.is_completed("x") is True
    assert pq.claim("w_late", count=2) == []
    assert pq.stats().active == 0
    assert pq.coordinator.active_count() == 0
    assert shard.get_staged_publish_epoch("x") is None


@pytest.mark.parametrize("backend_kind", ["memory", "redis"])
def test_q4_stale_cross_band_producer_fenced_under_max_queue_size(
    backend_kind, local_redis_stage2
):
    now = [100.0]
    gov = QueueGovernanceConfig(max_queue_size=1)
    if backend_kind == "memory":
        pq = PartitionedQueueBackend.in_memory(
            num_partitions=1,
            clock=lambda: now[0],
            governance=gov,
            enable_priority_fairness=True,
            high_priority_threshold=100,
        )
    else:
        pq = PartitionedQueueBackend.redis(
            f"s2_q4_{uuid.uuid4().hex[:8]}",
            num_partitions=1,
            redis_client=local_redis_stage2,
            governance=gov,
            enable_priority_fairness=True,
            high_priority_threshold=100,
        )
        pq._orphan_grace_seconds = 0.05

    normal_shard = pq._partitions[0]["normal"]
    orig_enqueue = normal_shard.enqueue

    def _pause_normal_writer(*args, **kwargs):
        if len(args) >= 2 and args[1] == '"A"':
            if backend_kind == "memory":
                now[0] += pq._orphan_grace_seconds + 1.0
            else:
                time.sleep(0.08)
            assert pq.enqueue("x", '"B"', priority=1) is True
        return orig_enqueue(*args, **kwargs)

    with mock.patch.object(normal_shard, "enqueue", side_effect=_pause_normal_writer):
        a_accepted = pq.enqueue("x", '"A"', priority=300)

    assert a_accepted is False
    assert pq.stats().active == 1
    assert pq.coordinator.active_count() == 1
    assert normal_shard.get_staged_publish_epoch("x") is None
    claimed = pq.claim("w", count=2)
    assert [(l.request_id, l.payload) for l in claimed] == [("x", '"B"')]


@pytest.mark.parametrize("backend_kind", ["memory", "redis"])
def test_q5_replay_reservation_isolated_from_concurrent_enqueue(
    backend_kind, local_redis_stage2
):
    gov = QueueGovernanceConfig(max_queue_size=1)
    if backend_kind == "memory":
        pq = PartitionedQueueBackend.in_memory(
            num_partitions=1,
            governance=gov,
            enable_priority_fairness=True,
        )
    else:
        pq = PartitionedQueueBackend.redis(
            f"s2_q5_{uuid.uuid4().hex[:8]}",
            num_partitions=1,
            redis_client=local_redis_stage2,
            governance=gov,
            enable_priority_fairness=True,
        )

    assert pq.enqueue("x", "{}", max_retries=0) is True
    lease = pq.claim("w", count=1)[0]
    assert pq.nack("x", lease.lease_token, force_dead=True) == 2
    assert pq.coordinator.active_count() == 0

    shard = pq._partitions[0]["normal"]
    orig_replay = shard.replay_dead_letter

    def _concurrent_enqueue_during_replay(*args, **kwargs):
        # Ordinary enqueue racing with replay MUST NOT release the 'L' replay reservation
        assert pq.enqueue("x", "{}") is False
        assert pq.coordinator.active_count() == 1
        return orig_replay(*args, **kwargs)

    with mock.patch.object(
        shard, "replay_dead_letter", side_effect=_concurrent_enqueue_during_replay
    ):
        assert pq.replay_dead_letter("x") is True

    assert pq.stats().active == 1
    assert pq.coordinator.active_count() == 1
    with pytest.raises(QueueFullError):
        pq.enqueue("y", "{}")

    # Also verify uncertainty replay isolation
    lease2 = pq.claim("w", count=1)[0]
    rec = UncertaintyRecord(
        request_id="x",
        run_id="r",
        pipeline_id="sink",
        progress_key="pk",
        table="t",
        chunk_digest="d",
        reason="timeout",
    )
    assert pq.record_uncertainty("x", lease2.lease_token, rec) is True
    orig_resolve = shard.resolve_uncertainty

    def _concurrent_enqueue_during_uncertain_replay(*args, **kwargs):
        assert pq.enqueue("x", "{}") is False
        assert pq.coordinator.active_count() == 1
        return orig_resolve(*args, **kwargs)

    with mock.patch.object(
        shard,
        "resolve_uncertainty",
        side_effect=_concurrent_enqueue_during_uncertain_replay,
    ):
        assert pq.resolve_uncertainty("x", action="replay") is True

    assert pq.stats().active == 1
    assert pq.coordinator.active_count() == 1
    with pytest.raises(QueueFullError):
        pq.enqueue("z", "{}")


@pytest.mark.parametrize("backend_kind", ["memory", "redis"])
def test_q3_crash_between_confirm_and_activate_self_heals_on_reconcile(
    backend_kind, local_redis_stage2
):
    if backend_kind == "memory":
        pq = PartitionedQueueBackend.in_memory(num_partitions=1, enable_priority_fairness=False)
    else:
        pq = PartitionedQueueBackend.redis(
            f"s2_heal_{uuid.uuid4().hex[:8]}",
            num_partitions=1,
            redis_client=local_redis_stage2,
            enable_priority_fairness=False,
        )
    shard = pq._partitions[0]["all"]
    admit = pq.coordinator.admit_and_register(
        "heal_req", 0, "all", max_queue_size=None, strict_global=True, completed_ttl=60.0
    )
    assert admit.status == "admitted"
    assert shard.enqueue(
        "heal_req", "{}", _publish_epoch=admit.epoch, _staged=True
    ) is True
    assert pq.coordinator.confirm_published("heal_req", expected_epoch=admit.epoch) is True
    # Crash before activate_staged_publish -> reconcile must promote staged to READY, NOT mark completed!
    assert pq.stats().active == 0
    assert pq.reconcile_coordinator_state(limit=16) == 0
    assert pq.get_request_state("heal_req") == QueueState.READY
    assert pq.coordinator.active_count() == 1
    claimed = pq.claim("w", count=1)
    assert len(claimed) == 1 and claimed[0].request_id == "heal_req"


# ===========================================================================
# C3: RunResult delivery evidence & stats() disconnect resilience
# ===========================================================================


class _C3FaultQueue(InMemoryLeaseQueue):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.fail_stats = False
        self.purged_event = threading.Event()

    def stats(self):
        if self.fail_stats:
            raise QueueConnectionError("simulated stats disconnect")
        return super().stats()

    def purge_expired_dead_letters(self, *args, **kwargs):
        n = super().purge_expired_dead_letters(*args, **kwargs)
        if n:
            self.purged_event.set()
        return n


class _C3FaultOutbox(InMemoryEventOutboxStore):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.fail_stats = False

    def stats(self):
        if self.fail_stats:
            raise RuntimeError("simulated outbox disconnect")
        return super().stats()


def c3_worker_target(run_id, parameters, stop_event):
    mode = parameters["mode"]
    gov = QueueGovernanceConfig(
        dead_letter_ttl_seconds=0.02 if mode == "purged" else None
    )
    q = _C3FaultQueue(governance=gov)
    outbox = _C3FaultOutbox()

    if mode in ("dead_unavailable", "purged"):
        q.enqueue("bad_payload", "{}")

    class C3ProbeParser(BaseParser):
        def start_requests(self):
            if mode == "purged":
                if not q.purged_event.wait(timeout=2.0):
                    raise TimeoutError("DLQ entry not purged")
            return []

        def parse(self, request, response):
            return []

        def end_callback(self):
            if mode in ("dead_unavailable", "clean_queue_unavailable"):
                q.fail_stats = True
            elif mode == "clean_outbox_unavailable":
                outbox.fail_stats = True

    ctx = RuntimeContext(
        RuntimeConfig(
            spider_name="c3_probe",
            thread_count=1,
            retry=RetryConfig(reap_interval_seconds=0.02),
            queue_governance=gov,
        ),
        queue=q,
        event_outbox=outbox,
        pipelines=[],
        run_id=run_id,
        parser_registry=ParserRegistry([C3ProbeParser()]),
    )
    return RuntimeExecutor(ctx)


def test_c3_run_result_resists_dlq_ttl_purge_and_stats_disconnect():
    # 1. Dead letter purged by TTL before finalization -> MUST still fail with dead >= 1
    rc, st, err, rr = _execute_worker_detailed(
        f"{__name__}:c3_worker_target", "c3_purged", {"mode": "purged"}
    )
    assert rc == 1 and st == RunStatus.FAILED
    assert rr is not None and rr["dead"] >= 1 and rr["delivery_status"] == "failed"

    # 2. Dead letter observed + final queue.stats() disconnects -> MUST still fail
    rc, st, err, rr = _execute_worker_detailed(
        f"{__name__}:c3_worker_target",
        "c3_dead_unavail",
        {"mode": "dead_unavailable"},
    )
    assert rc == 1 and st == RunStatus.FAILED
    assert rr is not None and rr["dead"] >= 1
    assert rr["delivery_status"] == "failed"
    assert "queue_stats" in rr.get("missing_evidence", [])

    # 3. No local failure observed + final queue.stats() disconnects -> MUST report unknown, NEVER complete
    rc, st, err, rr = _execute_worker_detailed(
        f"{__name__}:c3_worker_target",
        "c3_clean_q_unavail",
        {"mode": "clean_queue_unavailable"},
    )
    assert rc == 1 and st == RunStatus.FAILED
    assert rr is not None and rr["delivery_status"] == "unknown"
    assert "queue_stats" in rr.get("missing_evidence", [])

    # 4. No local failure observed + final event_outbox.stats() disconnects -> MUST report unknown, NEVER complete
    rc, st, err, rr = _execute_worker_detailed(
        f"{__name__}:c3_worker_target",
        "c3_clean_ev_unavail",
        {"mode": "clean_outbox_unavailable"},
    )
    assert rc == 1 and st == RunStatus.FAILED
    assert rr is not None and rr["delivery_status"] == "unknown"
    assert "event_outbox_stats" in rr.get("missing_evidence", [])


# ===========================================================================
# C4 & C5: Remote Kubernetes execution fencing & Redis legacy index backfill
# ===========================================================================


@pytest.mark.parametrize("backend_kind", ["memory", "redis"])
def test_c4_remote_launch_intent_prevents_duplicate_k8s_jobs_on_crash(
    backend_kind, local_redis_stage2
):
    class _CrashAfterPost(BaseException):
        pass

    now = [100.0]
    created_jobs = []
    job_states = {}

    def _k8s_transport(method, path, body):
        if method == "POST":
            name = body["metadata"]["name"]
            created_jobs.append(name)
            job_states[name] = {"status": {"active": 1}}
            if len(created_jobs) == 1:
                raise _CrashAfterPost()
            return 201, {}
        if method == "GET":
            name = path.rsplit("/", 1)[-1]
            if name in job_states:
                return 200, job_states[name]
            return 404, {}
        return 400, {}

    if backend_kind == "memory":
        store = InMemoryRunStore(clock=lambda: now[0])
        cq = InMemoryCommandQueue(clock=lambda: now[0])
        lease_s = 1.0
    else:
        ns = f"s2_c4_{uuid.uuid4().hex[:8]}"
        store = RedisRunStore(local_redis_stage2, namespace=ns)
        cq = RedisCommandQueue(local_redis_stage2, namespace=ns)
        lease_s = 1.0

    rid = RunService(store, cq).create_run("demo").run_id

    api = job_transport(_k8s_transport)

    def _make_sup(name):
        return WorkerSupervisor(
            store,
            cq,
            {"demo": f"{__name__}:c3_worker_target"},
            supervisor_id=name,
            host_id=name,
            owner_lease_seconds=lease_s,
            command_visibility_timeout=lease_s,
            remote_dead_grace_seconds=60.0,
            execution_backend=KubernetesJobExecutionBackend(
                "strider:test", api_transport=api
            ),
        )

    with pytest.raises(_CrashAfterPost):
        _make_sup("sup-A").process_once(timeout=0)

    mid = store.get(rid)
    assert mid is not None
    assert mid.activation_stage == ActivationStage.SPAWNED.value
    assert mid.execution_ref == f"k8s:default/{created_jobs[0]}"

    if backend_kind == "memory":
        now[0] += 2.0
    else:
        time.sleep(1.15)

    # Supervisor B re-receives start command after visibility timeout -> MUST NOT spawn 2nd Job
    _make_sup("sup-B").process_once(timeout=0)
    assert len(created_jobs) == 1
    after_b = store.get(rid)
    assert after_b is not None and after_b.status == RunStatus.RUNNING
    assert after_b.execution_ref == f"k8s:default/{created_jobs[0]}#uid-1"
    assert not after_b.launch_pending

    # Once Job #1 finishes on Kubernetes, reconciler probes it and recovers SUCCEEDED!
    job_states[created_jobs[0]] = {"status": {"succeeded": 1}}
    assert _make_sup("sup-B").reconcile_runs() == 1
    final = store.get(rid)
    assert final is not None and final.status == RunStatus.SUCCEEDED
    assert final.exit_code == 0


@pytest.mark.parametrize("backend_kind", ["memory", "redis"])
def test_c5_atomic_claim_termination_blocks_delete_on_concurrent_renewal_and_fences_late_renew(
    backend_kind, local_redis_stage2
):
    # Part 1: Supervisor A renews during B's probe() -> B MUST NOT issue DELETE!
    now = [100.0]
    if backend_kind == "memory":
        store = InMemoryRunStore(clock=lambda: now[0])
        cq = InMemoryCommandQueue(clock=lambda: now[0])
        lease_s = 30.0
        grace_s = 10.0
    else:
        ns = f"s2_c5a_{uuid.uuid4().hex[:8]}"
        store = RedisRunStore(local_redis_stage2, namespace=ns)
        cq = RedisCommandQueue(local_redis_stage2, namespace=ns)
        lease_s = 1.0
        grace_s = 0.1

    rid = RunService(store, cq).create_run("demo").run_id
    calls = []
    renew_results = []
    do_renew_on_get = [False]

    def _k8s_http(method, path, body):
        calls.append(method)
        if method == "POST":
            return 201, {}
        if method == "DELETE":
            return 202, {}
        if method == "GET" and do_renew_on_get[0]:
            do_renew_on_get[0] = False
            _, ok = store.renew_owner(rid, "sup-A", 1, 30.0)
            renew_results.append(ok)
        return 200, {"status": {"active": 1}}

    api = job_transport(_k8s_http)

    def _make_sup(name):
        return WorkerSupervisor(
            store,
            cq,
            {"demo": f"{__name__}:c3_worker_target"},
            supervisor_id=name,
            host_id=name,
            owner_lease_seconds=lease_s,
            remote_dead_grace_seconds=grace_s,
            execution_backend=KubernetesJobExecutionBackend(
                "strider:test", api_transport=api
            ),
        )

    _make_sup("sup-A").process_once(timeout=0)
    if backend_kind == "memory":
        now[0] += 100.0
    else:
        time.sleep(1.2)

    do_renew_on_get[0] = True
    changes = _make_sup("sup-B").reconcile_runs()
    assert renew_results == [True]
    assert "DELETE" not in calls
    assert changes == 0
    rec_after = store.get(rid)
    assert rec_after is not None and rec_after.status == RunStatus.RUNNING

    # Part 2: Once claim_termination succeeds, late renew_owner for that epoch MUST be rejected!
    if backend_kind == "memory":
        now[0] += 100.0
    else:
        # Expire the 30s lease directly via shorter renew or fresh run
        ns2 = f"s2_c5b_{uuid.uuid4().hex[:8]}"
        store = RedisRunStore(local_redis_stage2, namespace=ns2)
        cq = RedisCommandQueue(local_redis_stage2, namespace=ns2)
        rid = RunService(store, cq).create_run("demo").run_id
        store.claim_owner(
            rid,
            "sup-A",
            "host-A",
            0.1,
            activation_token="tok",
            execution_backend="kubernetes_job",
        )
        store.confirm_worker_activation(
            rid,
            "sup-A",
            1,
            pid=None,
            process_birth_time=None,
            activation_token="tok",
            owner_lease_seconds=0.1,
            execution_backend="kubernetes_job",
            execution_ref="k8s:default/job-b",
        )
        time.sleep(0.25)

    _, claimed_term = store.claim_termination(
        rid,
        expected_owner_epoch=1,
        terminator_id="sup-B",
        require_remote_grace_seconds=0.05,
    )
    assert claimed_term is True
    _, late_renew_ok = store.renew_owner(rid, "sup-A", 1, 30.0)
    assert late_renew_ok is False


def test_redis_run_store_backfills_legacy_active_indexes(local_redis_stage2):
    ns = f"s2_legacy_{uuid.uuid4().hex[:8]}"
    store = RedisRunStore(local_redis_stage2, namespace=ns)
    now = store.server_time()

    # Simulate legacy Redis data written before runs:lease_exp & runs:queued ZSET indexes existed
    legacy_running = RunRecord(
        run_id="legacy_run_1",
        spider_name="demo",
        status=RunStatus.RUNNING,
        supervisor_id="old-sup",
        host_id="old-host",
        owner_epoch=1,
        owner_lease_expires_at=now - 20.0,
        created_at=now - 60.0,
    )
    legacy_queued = RunRecord(
        run_id="legacy_queued_1",
        spider_name="demo",
        status=RunStatus.QUEUED,
        created_at=now - 50.0,
    )
    local_redis_stage2.set(
        store._run_key(legacy_running.run_id), store._encode_record(legacy_running)
    )
    local_redis_stage2.sadd(store._status_keys[RunStatus.RUNNING], legacy_running.run_id)
    local_redis_stage2.set(
        store._run_key(legacy_queued.run_id), store._encode_record(legacy_queued)
    )
    local_redis_stage2.sadd(store._status_keys[RunStatus.QUEUED], legacy_queued.run_id)

    assert local_redis_stage2.zcard(store._lease_exp_key) == 0
    assert local_redis_stage2.zcard(store._queued_key) == 0

    expired = store.list_expired_active_runs(now=now)
    queued = store.list_queued_runs_oldest()
    assert [r.run_id for r in expired] == ["legacy_run_1"]
    assert [r.run_id for r in queued] == ["legacy_queued_1"]
    assert local_redis_stage2.zcard(store._lease_exp_key) == 1
    assert local_redis_stage2.zcard(store._queued_key) == 1
    # Subsequent backfill is an O(1) no-op
    assert store.backfill_active_indexes() == 0


# ===========================================================================
# R1: Bounded queue child-enqueue deadlock & fanout without burning retries
# ===========================================================================


def test_r1_bounded_queue_child_fanout_completes_without_dead_letters():
    seen = []
    max_observed_active = [0]

    class FanoutParser(BaseParser):
        def start_requests(self):
            for i in range(2):
                yield Request(
                    f"https://example.invalid/p{i}",
                    auto_request=False,
                    request_id=f"p{i}",
                    priority=1,
                )

        def parse(self, request, response):
            seen.append(request.request_id)
            max_observed_active[0] = max(max_observed_active[0], q.stats().active)
            if request.request_id == "p0":
                for j in range(5):
                    cid = f"c0_{j}"
                    yield Request(
                        f"https://example.invalid/{cid}",
                        auto_request=False,
                        request_id=cid,
                        priority=500,
                    )
            elif request.request_id == "p1":
                yield Request(
                    "https://example.invalid/c1_0",
                    auto_request=False,
                    request_id="c1_0",
                    priority=500,
                )

    q = InMemoryLeaseQueue(governance=QueueGovernanceConfig(max_queue_size=2))
    ctx = RuntimeContext(
        RuntimeConfig(
            spider_name="r1_fanout",
            thread_count=1,
            retry=RetryConfig(max_retries=1, retry_delay_seconds=0.0),
            event_outbox_poll_interval=0.01,
        ),
        queue=q,
        parser_registry=ParserRegistry([FanoutParser()]),
        pipelines=[],
    )
    ex = RuntimeExecutor(ctx)
    ex.seed_start_requests()
    ex.run_blocking(seed=False)

    assert ex.result is not None
    assert ex.result.dead == 0
    assert ex.result.failed_events == 0
    assert ex.result.pending_events == 0
    assert ex.result.succeeded == 8
    assert ex.result.delivery_status == "complete"
    assert len(seen) == 8
    assert max_observed_active[0] <= 2


def test_r1_bounded_queue_with_task_dispatch_preserves_failure_propagation():
    src = InMemoryTaskSource([{"id": "1"}, {"id": "2"}])
    dispatch = InMemoryTaskDispatchStore()
    q = InMemoryLeaseQueue(governance=QueueGovernanceConfig(max_queue_size=2))

    class FailingChildTaskParser(BaseParser):
        def start_requests(self, task):
            tid = task["id"]
            yield Request(
                f"https://example.invalid/root/{tid}",
                auto_request=False,
                request_id=f"root_{tid}",
                priority=1,
            )

        def parse(self, request, response):
            if request.request_id.startswith("root_"):
                tid = request.request_id.split("_", 1)[1]
                yield Request(
                    f"https://example.invalid/child/{tid}",
                    auto_request=False,
                    request_id=f"child_{tid}",
                    priority=500,
                )
            elif request.request_id == "child_2":
                raise RuntimeError("child_2 business failure")

    runner = TaskBatchRunner(
        RuntimeConfig(
            spider_name="r1_task_bounded",
            thread_count=1,
            retry=RetryConfig(max_retries=0, retry_delay_seconds=0.0),
            event_outbox_poll_interval=0.01,
        ),
        queue=q,
        pipelines=[],
        parser_registry=ParserRegistry([FailingChildTaskParser()]),
        task_source=src,
        dispatch_store=dispatch,
        task_limit=2,
        check_task_interval=0.02,
    )
    runner.run_blocking()

    assert src.get_state("1") == 1
    assert src.get_state("2") == -1


# ===========================================================================
# R2: Unified owned thread lifecycle (seeder + reaper + workers)
# ===========================================================================


def test_r2_blocked_seeder_sets_shutdown_incomplete_and_defers_finalization():
    running = threading.Event()
    unblock = threading.Event()
    closed_events = []

    class BlockedSeedParser(BaseParser):
        def start_requests(self):
            running.set()
            unblock.wait(timeout=5.0)
            yield Request("https://example.invalid/after", auto_request=False)

        def parse(self, request, response):
            return []

        def end_callback(self):
            closed_events.append("end_callback")

        def close(self):
            closed_events.append("close")

    ctx = RuntimeContext(
        RuntimeConfig(
            spider_name="r2_slow_seed",
            thread_count=1,
            grace_period_seconds=0.25,
        ),
        queue=InMemoryLeaseQueue(),
        pipelines=[],
        parser_registry=ParserRegistry([BlockedSeedParser()]),
    )
    ex = RuntimeExecutor(ctx)
    handle = ex.start_run()
    try:
        assert running.wait(timeout=2.0)
        handle.stop(graceful=True)
        handle.join(timeout=3.0)

        assert handle.is_alive() is False
        assert ex._seed_thread is not None and ex._seed_thread.is_alive() is True
        assert ex._finalized is False
        assert ex.shutdown_incomplete is True
        assert ex.result is not None
        assert ex.result.shutdown_incomplete is True
        assert ex.result.delivery_status == "incomplete"
        assert closed_events == []
    finally:
        unblock.set()
        if ex._seed_thread is not None:
            ex._seed_thread.join(timeout=2.0)
        handle.join(timeout=2.0)

    # Once blocked seeder exits, deferred finalization MUST run automatically!
    assert ex._finalized is True
    assert "end_callback" in closed_events
    assert "close" in closed_events
    assert ctx._closed is True
