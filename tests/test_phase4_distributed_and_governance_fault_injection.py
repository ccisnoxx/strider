# -*- coding: utf-8 -*-
"""
Phase 4 Distributed Coordination, Control-Plane Governance & Redis Cluster
Fault-Injection Tests (FI-21 through FI-25 + D24).

Covers:
- FI-21: Concurrent cross-band duplicate enqueue on PartitionedQueueBackend (InMemory & real Redis)
         + O(1) persistent routing lookup from a fresh stateless client instance.
- FI-22: Strict global max_queue_size under concurrent producers (O(1) SCARD, zero full-shard
         stats() scans), idempotent active-quota release across ack/nack/reap/uncertainty/DLQ,
         and per_partition approximate quota mode.
- FI-23: child_affinity="parent_shard" single-shard atomic child enqueue (honest capability,
         stale lease zero-leak, cross-client lookup/completion) + cross-instance distributed
         fair scheduling via Redis PartitionCoordinator.
- FI-24: Control-plane distributed Redis rate limiting across 2 Flask app replicas, trusted_proxies
         X-Forwarded-For spoofing defense, PublicRunView vs AdminRunView tiered 401/403 auth,
         pluggable ExecutionBackend (Docker / K8s Job / HMAC-signed HostAgent), honest
         termination_unverified=True on lost remote host, network-partition orphan Sink fencing,
         and D24 require_queue_encryption + completed_tombstone_evictions telemetry.
- FI-25: Deterministic Redis Cluster CRC16 hash-slot validation across all Strider Lua stores
         + live 3-node Redis Cluster end-to-end test when STRIDER_REDIS_CLUSTER_URL is set.
"""

from concurrent.futures import ThreadPoolExecutor
import json
import os
import shutil
import socket
import subprocess
import tempfile
import threading
import time
import uuid

import pytest
import redis

from strider.control import (
    AdminRunView,
    DockerExecutionBackend,
    HostAgentExecutionBackend,
    KubernetesJobExecutionBackend,
    PublicRunView,
    RedisCommandQueue,
    RedisRunStore,
    RedisSlidingWindowRateLimiter,
    RunRecord,
    RunService,
    RunStatus,
    WorkerSupervisor,
    create_control_app,
    verify_host_agent_signature,
)
from strider.core.events import RedisEventOutboxStore, RuntimeEvent
from strider.core.runtime import RuntimeConfig, RuntimeContext
from strider.core.task_dispatch import RedisTaskDispatchStore
from strider.core.task_runtime import RedisTaskSource
from strider.pipelines import BasePipeline
from strider.pipelines.receipt import (
    IdempotentPipelineWrapper,
    InMemoryReceiptStore,
    StaleFencingTokenError,
    sink_execution_context,
)
from strider.queue import (
    InMemoryLeaseQueue,
    PartitionedQueueBackend,
    QueueFullError,
    QueueGovernanceConfig,
    QueueState,
    RedisLeaseQueue,
    UncertaintyRecord,
)
from strider.utils.redact import QueueFieldEncryptor


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _redis_crc16_slot(key: str) -> int:
    """Exact Redis Cluster CRC16-CCITT (XMODEM) hash-slot implementation."""
    start = key.find("{")
    if start != -1:
        end = key.find("}", start + 1)
        if end != -1 and end > start + 1:
            key = key[start + 1 : end]
    data = key.encode("utf-8")
    crc = 0
    for byte in data:
        crc ^= byte << 8
        for _ in range(8):
            if crc & 0x8000:
                crc = ((crc << 1) ^ 0x1021) & 0xFFFF
            else:
                crc = (crc << 1) & 0xFFFF
    return crc % 16384


@pytest.fixture(scope="module")
def local_redis_phase4():
    redis_bin = shutil.which("redis-server")
    if not redis_bin:
        pytest.skip("redis-server not installed")
    port = _find_free_port()
    tmpdir = tempfile.mkdtemp(prefix="strider_redis_p4_")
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
    ready = False
    while time.time() < deadline:
        try:
            if client.ping():
                ready = True
                break
        except Exception:
            time.sleep(0.05)
    if not ready:
        proc.terminate()
        proc.wait(timeout=3)
        shutil.rmtree(tmpdir, ignore_errors=True)
        pytest.fail("redis-server failed to start for Phase 4 tests")
    yield client, port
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


# ---------------------------------------------------------------------------
# FI-21: Atomic cross-band dedup + cross-client persistent routing registry
# ---------------------------------------------------------------------------


def test_fi21_partitioned_queue_atomic_cross_band_dedup_and_persistent_routing(
    local_redis_phase4,
):
    client, _ = local_redis_phase4
    qid = f"fi21_{uuid.uuid4().hex[:8]}"
    payload = json.dumps({"url": "https://example.com/fi21"})

    backends = [
        (
            "memory",
            PartitionedQueueBackend.in_memory(
                num_partitions=4,
                enable_priority_fairness=True,
                high_priority_threshold=100,
            ),
            None,
        ),
        (
            "redis",
            PartitionedQueueBackend.redis(
                qid,
                num_partitions=4,
                redis_client=client,
                enable_priority_fairness=True,
                high_priority_threshold=100,
            ),
            PartitionedQueueBackend.redis(
                qid,
                num_partitions=4,
                redis_client=client,
                enable_priority_fairness=True,
                high_priority_threshold=100,
            ),
        ),
    ]

    for label, pq, peer_pq in backends:
        for i in range(15):
            req_id = f"race_{label}_{i}"
            barrier = threading.Barrier(12)

            def _race(idx: int, rid: str = req_id) -> bool:
                barrier.wait(timeout=5.0)
                prio = 10 if idx % 2 == 0 else 300
                return pq.enqueue(rid, payload, priority=prio)

            with ThreadPoolExecutor(max_workers=12) as pool:
                outcomes = list(pool.map(_race, range(12)))

            assert sum(1 for ok in outcomes if ok) == 1, (
                f"{label}: expected exactly 1 winner across high/normal bands for {req_id}, got {outcomes}"
            )
            p_idx = pq.partition_for(req_id)
            in_high = pq._partitions[p_idx]["high"].is_active_or_dead(req_id)
            in_normal = pq._partitions[p_idx]["normal"].is_active_or_dead(req_id)
            assert (in_high ^ in_normal) is True, (
                f"{label}: {req_id} must live in strictly ONE band (high={in_high}, normal={in_normal})"
            )

        assert pq.stats().active == 15
        assert pq.coordinator.active_count() == 15

        # A completely stateless second Redis client must resolve exact routes and complete all tasks
        consumer = peer_pq if peer_pq is not None else pq
        claimed = []
        for _ in range(30):
            batch = consumer.claim("w_peer", lease_seconds=30.0, count=5)
            if not batch:
                break
            claimed.extend(batch)
        assert len(claimed) == 15
        for lease in claimed:
            assert consumer.coordinator.lookup_route(lease.request_id) is not None
            assert consumer.renew(lease.request_id, lease.lease_token, lease_seconds=30.0) is True
            st, _ = consumer.save_task_result(
                lease.request_id, '{"ok":true}', lease_token=lease.lease_token
            )
            assert st == "saved"
            assert consumer.get_request_state(lease.request_id) == QueueState.LEASED
            assert consumer.ack(lease.request_id, lease.lease_token) is True
            assert consumer.get_request_state(lease.request_id) == QueueState.SUCCEEDED
            # Re-enqueueing on either band is suppressed by tombstone
            assert consumer.enqueue(lease.request_id, payload, priority=10) is False
            assert consumer.enqueue(lease.request_id, payload, priority=300) is False

        assert consumer.stats().active == 0
        assert consumer.coordinator.active_count() == 0


# ---------------------------------------------------------------------------
# FI-22: Strict global O(1) capacity + zero-drift release + per_partition mode
# ---------------------------------------------------------------------------


def test_fi22_partitioned_queue_strict_global_vs_per_partition_capacity_and_o1_enqueue(
    local_redis_phase4,
):
    client, _ = local_redis_phase4
    payload = json.dumps({"url": "https://example.com/fi22"})
    gov = QueueGovernanceConfig(max_queue_size=20, dead_letter_ttl_seconds=60.0)

    for mode_label, pq in (
        (
            "memory",
            PartitionedQueueBackend.in_memory(
                num_partitions=4,
                governance=gov,
                enable_priority_fairness=True,
                capacity_mode="strict_global",
            ),
        ),
        (
            "redis",
            PartitionedQueueBackend.redis(
                f"fi22_{uuid.uuid4().hex[:8]}",
                num_partitions=4,
                redis_client=client,
                governance=gov,
                enable_priority_fairness=True,
                capacity_mode="strict_global",
            ),
        ),
    ):
        # Prove enqueue() NEVER performs O(partitions * bands) shard.stats() scans
        stats_calls = 0
        orig_stats_fns = []
        for shard in pq._all_shards:
            orig_fn = shard.stats
            orig_stats_fns.append((shard, orig_fn))

            def _make_spy(fn):
                def _spy():
                    nonlocal stats_calls
                    stats_calls += 1
                    return fn()

                return _spy

            shard.stats = _make_spy(orig_fn)  # type: ignore[method-assign]

        # 16 concurrent producers hammer max_queue_size=20 with 50 unique requests
        barrier = threading.Barrier(16)
        admitted = []
        full_errors = []
        lock = threading.Lock()

        def _produce(idx: int):
            if idx < 16:
                barrier.wait(timeout=5.0)
            rid = f"cap_{mode_label}_{idx}"
            try:
                ok = pq.enqueue(rid, payload, priority=10 if idx % 2 == 0 else 300, max_retries=0)
                if ok:
                    with lock:
                        admitted.append(rid)
            except QueueFullError:
                with lock:
                    full_errors.append(rid)

        with ThreadPoolExecutor(max_workers=16) as pool:
            list(pool.map(_produce, range(50)))

        assert stats_calls == 0, f"{mode_label}: enqueue must be O(1) without calling shard.stats()"
        for shard, orig_fn in orig_stats_fns:
            shard.stats = orig_fn  # type: ignore[method-assign]

        assert len(admitted) == 20
        assert len(full_errors) == 30
        assert pq.stats().active == 20
        assert pq.coordinator.active_count() == 20

        # Claim 10 tasks with long lease + 2 tasks with short lease (0.15s) to exercise reap_expired
        leases = []
        while len(leases) < 10:
            got = pq.claim("w_cap", lease_seconds=30.0, count=min(4, 10 - len(leases)))
            if not got:
                break
            leases.extend(got)
        short_leases = []
        while len(short_leases) < 2:
            got = pq.claim("w_cap_short", lease_seconds=0.15, count=2 - len(short_leases))
            if not got:
                break
            short_leases.extend(got)
        assert len(leases) == 10
        assert len(short_leases) == 2

        # 1) 4 ACK -> active -4
        for l in leases[:4]:
            assert pq.ack(l.request_id, l.lease_token) is True
        assert pq.coordinator.active_count() == 16

        # 2) 3 NACK force_dead -> active -3, dead +3
        dead_l = leases[4:7]
        for l in dead_l:
            assert pq.nack(l.request_id, l.lease_token, force_dead=True, error="boom") == 2
        assert pq.coordinator.active_count() == 13
        assert pq.stats().dead == 3

        # 3) 3 record_uncertainty -> active -3, uncertain +3
        unc_l = leases[7:10]
        for l in unc_l:
            rec = UncertaintyRecord(
                run_id="r",
                request_id=l.request_id,
                pipeline_id="p1",
                progress_key="k1",
                table="t1",
                chunk_digest="d1",
                reason="timeout",
            )
            assert pq.record_uncertainty(l.request_id, l.lease_token, rec) is True
        assert pq.coordinator.active_count() == 10
        assert pq.stats().uncertain == 3

        # 4) 2 lease expiry -> reap_expired moves to dead (max_retries=0) -> active -2
        time.sleep(0.22)
        requeued, dead_reaped = pq.reap_expired(limit=50)
        assert dead_reaped >= 2
        assert pq.coordinator.active_count() == pq.stats().active

        # 5) delete_dead_letter frees route -> same request_id can be re-enqueued cleanly
        del_id = dead_l[0].request_id
        assert pq.delete_dead_letter(del_id) is True
        assert pq.coordinator.lookup_route(del_id) is None
        assert pq.enqueue(del_id, payload, priority=300) is True
        assert pq.coordinator.active_count() == pq.stats().active

        # 6) resolve_uncertainty(mark_completed) and replay
        assert pq.resolve_uncertainty(unc_l[0].request_id, action="mark_completed") is True
        assert pq.is_completed(unc_l[0].request_id) is True
        assert pq.resolve_uncertainty(unc_l[1].request_id, action="replay") is True
        assert pq.replay_dead_letter(dead_l[1].request_id) is True
        assert pq.coordinator.active_count() == pq.stats().active

        # 7) Fill back to exact max_queue_size=20 -> next enqueue / replay MUST raise QueueFullError
        needed = 20 - pq.coordinator.active_count()
        for j in range(needed):
            assert pq.enqueue(f"refill_{mode_label}_{j}", payload, priority=300) is True
        assert pq.stats().active == 20
        assert pq.coordinator.active_count() == 20

        with pytest.raises(QueueFullError):
            pq.enqueue(f"overflow_{mode_label}", payload, priority=300)
        with pytest.raises(QueueFullError):
            pq.replay_dead_letter(dead_l[2].request_id)
        with pytest.raises(QueueFullError):
            pq.resolve_uncertainty(unc_l[2].request_id, action="replay")

    # Also verify capacity_mode="per_partition" enforces independent shard quotas without global blocking
    pq_pp = PartitionedQueueBackend.in_memory(
        num_partitions=4,
        governance=QueueGovernanceConfig(max_queue_size=8),
        enable_priority_fairness=False,
        capacity_mode="per_partition",
    )
    # Each of the 4 partitions gets independent quota 2
    p0_ids = []
    idx = 0
    while len(p0_ids) < 3:
        cand = f"pp_req_{idx}"
        idx += 1
        if pq_pp.partition_for(cand) == 0:
            p0_ids.append(cand)
    assert pq_pp.enqueue(p0_ids[0], payload) is True
    assert pq_pp.enqueue(p0_ids[1], payload) is True
    with pytest.raises(QueueFullError):
        pq_pp.enqueue(p0_ids[2], payload)
    # Partition 1 still accepts tasks even though Partition 0 is full
    p1_id = next(f"pp_other_{k}" for k in range(100) if pq_pp.partition_for(f"pp_other_{k}") == 1)
    assert pq_pp.enqueue(p1_id, payload) is True


# ---------------------------------------------------------------------------
# FI-23: Parent-shard child affinity (atomic) + distributed cluster fairness
# ---------------------------------------------------------------------------


def test_fi23_parent_shard_child_affinity_and_distributed_cluster_fairness(
    local_redis_phase4,
):
    client, _ = local_redis_phase4
    payload = json.dumps({"url": "https://example.com/fi23"})

    # A. Honest capabilities: hash multi-shard -> False; parent_shard -> True
    pq_hash = PartitionedQueueBackend.in_memory(
        num_partitions=4, enable_priority_fairness=True, child_affinity="hash"
    )
    assert pq_hash.capabilities.atomic_child_enqueue is False

    qid_pin = f"fi23_pin_{uuid.uuid4().hex[:8]}"
    pq_pin = PartitionedQueueBackend.redis(
        qid_pin,
        num_partitions=4,
        redis_client=client,
        enable_priority_fairness=True,
        high_priority_threshold=100,
        child_affinity="parent_shard",
    )
    pq_pin_peer = PartitionedQueueBackend.redis(
        qid_pin,
        num_partitions=4,
        redis_client=client,
        enable_priority_fairness=True,
        high_priority_threshold=100,
        child_affinity="parent_shard",
    )
    assert pq_pin.capabilities.atomic_child_enqueue is True

    # RuntimeContext accepts require_atomic_child_enqueue=True when child_affinity="parent_shard"
    ctx_ok = RuntimeContext(
        RuntimeConfig(
            spider_name="fi23_ctx",
            queue_partitions=4,
            queue_child_affinity="parent_shard",
            require_atomic_child_enqueue=True,
        )
    )
    assert ctx_ok.queue.capabilities.atomic_child_enqueue is True
    ctx_ok.close()

    # Enqueue parent in high band, claim it, enqueue children with normal priority hashing elsewhere
    assert pq_pin.enqueue("parent_root", payload, priority=10) is True
    parent_route = pq_pin.coordinator.lookup_route("parent_root")
    assert parent_route is not None
    parent_p, parent_band = parent_route
    assert parent_band == "high"

    parent_lease = pq_pin.claim("w_parent", lease_seconds=30.0, count=1)[0]
    assert parent_lease.request_id == "parent_root"

    # Stale lease token must return 0 with ZERO leaked child in shard or coordinator
    stale_res = pq_pin.enqueue_child_with_progress(
        "parent_root",
        "child_stale",
        payload,
        lease_token="wrong_token",
        priority=300,
    )
    assert stale_res == 0
    assert pq_pin.coordinator.lookup_route("child_stale") is None
    assert pq_pin.coordinator.active_count() == 1

    # Enqueue 8 children whose hash partitions span other partitions & normal priority
    child_ids = []
    for k in range(8):
        cid = f"child_pin_{k}"
        res = pq_pin.enqueue_child_with_progress(
            "parent_root",
            cid,
            payload,
            lease_token=parent_lease.lease_token,
            priority=300,
        )
        assert res == 1
        child_ids.append(cid)
        # Pinned to parent's exact shard!
        assert pq_pin.coordinator.lookup_route(cid) == (parent_p, parent_band)
        assert pq_pin._partitions[parent_p][parent_band].is_active_or_dead(cid) is True

    # Ensure at least one child has a different hash partition than parent_p
    assert any(pq_pin.partition_for(cid) != parent_p for cid in child_ids)

    # Idempotent retry returns 2
    assert (
        pq_pin.enqueue_child_with_progress(
            "parent_root",
            child_ids[0],
            payload,
            lease_token=parent_lease.lease_token,
            priority=300,
        )
        == 2
    )
    assert pq_pin.ack("parent_root", parent_lease.lease_token) is True

    # Separate stateless peer client claims, renews, acks all pinned children cleanly
    acked_children = set()
    for _ in range(20):
        got = pq_pin_peer.claim("w_peer", lease_seconds=30.0, count=2)
        if not got:
            break
        for cl in got:
            assert pq_pin_peer.renew(cl.request_id, cl.lease_token) is True
            assert pq_pin_peer.get_request_state(cl.request_id) == QueueState.LEASED
            assert pq_pin_peer.ack(cl.request_id, cl.lease_token) is True
            assert pq_pin_peer.is_completed(cl.request_id) is True
            assert pq_pin_peer.get_request_state(cl.request_id) == QueueState.SUCCEEDED
            acked_children.add(cl.request_id)
    assert acked_children == set(child_ids)
    assert pq_pin_peer.coordinator.active_count() == 0

    # B. Distributed cluster fairness across TWO independent PartitionedQueueBackend.redis instances
    qid_fair = f"fi23_fair_{uuid.uuid4().hex[:8]}"
    worker_a = PartitionedQueueBackend.redis(
        qid_fair,
        num_partitions=1,
        redis_client=client,
        enable_priority_fairness=True,
        high_priority_threshold=100,
        high_priority_burst_limit=2,
    )
    worker_b = PartitionedQueueBackend.redis(
        qid_fair,
        num_partitions=1,
        redis_client=client,
        enable_priority_fairness=True,
        high_priority_threshold=100,
        high_priority_burst_limit=2,
    )
    for i in range(6):
        assert worker_a.enqueue(f"h_{i}", payload, priority=10) is True
    for i in range(3):
        assert worker_b.enqueue(f"n_{i}", payload, priority=300) is True

    # Alternate claims across two independent instances (simulating two OS worker processes)
    order = []
    for step in range(9):
        inst = worker_a if step % 2 == 0 else worker_b
        got = inst.claim(f"w_{step % 2}", lease_seconds=30.0, count=1)
        assert len(got) == 1
        order.append(got[0].request_id)

    # Burst limit=2 shared in Redis -> strictly [H, H, N, H, H, N, H, H, N]
    kinds = ["H" if rid.startswith("h_") else "N" for rid in order]
    assert kinds == ["H", "H", "N", "H", "H", "N", "H", "H", "N"], (
        f"Distributed cluster fairness violated across two Redis worker instances: {kinds}"
    )


# ---------------------------------------------------------------------------
# FI-24: Control-plane distributed rate limit, XFF defense, AdminRunView,
#        ExecutionBackend, termination_unverified, Sink fencing, D24 encryption
# ---------------------------------------------------------------------------


def test_fi24_control_plane_distributed_rate_limit_xff_views_execution_backends_and_partition_fencing(
    local_redis_phase4,
):
    client, _ = local_redis_phase4
    ns = f"fi24_{uuid.uuid4().hex[:8]}"
    redis_store = RedisRunStore(client, namespace=ns)
    redis_cmd_q = RedisCommandQueue(client, namespace=ns)
    svc = RunService(
        redis_store,
        redis_cmd_q,
        allowed_spiders={"demo"},
    )

    # Seed a RunRecord with infrastructure fields + secret parameter + activation_token
    rec = RunRecord(
        run_id="run_fi24_views",
        spider_name="demo",
        status=RunStatus.RUNNING,
        parameters={"api_token": "super-secret-value", "tag": "v4"},
        pid=43210,
        host_id="worker-host-a",
        supervisor_id="sup-a",
        owner_lease_expires_at=time.time() + 30.0,
        process_started_at=time.time(),
        owner_epoch=3,
        activation_token="internal-activation-secret",
        process_birth_time=1700000123.45,
        worker_heartbeat_at=time.time(),
        execution_backend="kubernetes_job",
        execution_ref="k8s:prod/strider-run-fi24-e3",
        termination_unverified=False,
    )
    redis_store.save(rec)

    # A. Two independent Flask replicas share one RedisSlidingWindowRateLimiter + trusted_proxies
    app_a = create_control_app(
        svc,
        auth_token="user-tok",
        admin_token="admin-tok",
        rate_limit_per_minute=3,
        trusted_proxies=["10.0.0.0/8"],
    )
    app_b = create_control_app(
        svc,
        auth_token="user-tok",
        admin_token="admin-tok",
        rate_limit_per_minute=3,
        trusted_proxies=["10.0.0.0/8"],
    )
    c_a = app_a.test_client()
    c_b = app_b.test_client()

    user_hdrs = {
        "Authorization": "Bearer user-tok",
        "X-Forwarded-For": "203.0.113.42, 10.9.9.9",
    }
    # Requests through trusted proxy 10.1.2.3 share limit=3 across app_a and app_b!
    assert (
        c_a.get(
            "/runs/run_fi24_views",
            headers=user_hdrs,
            environ_base={"REMOTE_ADDR": "10.1.2.3"},
        ).status_code
        == 200
    )
    assert (
        c_b.get(
            "/runs/run_fi24_views",
            headers=user_hdrs,
            environ_base={"REMOTE_ADDR": "10.1.2.3"},
        ).status_code
        == 200
    )
    resp_pub = c_a.get(
        "/runs/run_fi24_views",
        headers=user_hdrs,
        environ_base={"REMOTE_ADDR": "10.1.2.3"},
    )
    assert resp_pub.status_code == 200
    # 4th request on replica B hits shared Redis 429!
    assert (
        c_b.get(
            "/runs/run_fi24_views",
            headers=user_hdrs,
            environ_base={"REMOTE_ADDR": "10.1.2.3"},
        ).status_code
        == 429
    )

    # Spoofed X-Forwarded-For from an untrusted peer IP is IGNORED (cannot bypass rate limit!)
    for attempt in range(3):
        r = c_a.get(
            "/runs/run_fi24_views",
            headers={
                "Authorization": "Bearer user-tok",
                "X-Forwarded-For": f"192.0.2.{attempt + 1}",
            },
            environ_base={"REMOTE_ADDR": "198.51.100.77"},
        )
        assert r.status_code == 200
    r_spoof_blocked = c_b.get(
        "/runs/run_fi24_views",
        headers={
            "Authorization": "Bearer user-tok",
            "X-Forwarded-For": "192.0.2.99",
        },
        environ_base={"REMOTE_ADDR": "198.51.100.77"},
    )
    assert r_spoof_blocked.status_code == 429

    # B. PublicRunView vs AdminRunView & tiered 401/403 auth
    pub_json = resp_pub.get_json()
    assert pub_json["run_id"] == "run_fi24_views"
    assert pub_json["parameters"]["tag"] == "v4"
    assert "super-secret-value" not in json.dumps(pub_json)
    for forbidden_field in (
        "pid",
        "host_id",
        "supervisor_id",
        "owner_lease_expires_at",
        "process_started_at",
        "owner_epoch",
        "process_birth_time",
        "worker_heartbeat_at",
        "execution_backend",
        "execution_ref",
        "termination_unverified",
        "activation_token",
    ):
        assert forbidden_field not in pub_json, f"PublicRunView leaked {forbidden_field}"

    # Unauthenticated /admin/runs -> 401
    assert (
        c_a.get("/admin/runs/run_fi24_views", environ_base={"REMOTE_ADDR": "198.51.100.1"}).status_code
        == 401
    )
    # Normal user token on /admin/runs -> 403 Forbidden
    assert (
        c_a.get(
            "/admin/runs/run_fi24_views",
            headers={"Authorization": "Bearer user-tok"},
            environ_base={"REMOTE_ADDR": "198.51.100.2"},
        ).status_code
        == 403
    )
    # Admin token on /admin/runs -> 200 AdminRunView (includes infra fields, still omits activation_token)
    r_admin = c_a.get(
        "/admin/runs/run_fi24_views",
        headers={"Authorization": "Bearer admin-tok"},
        environ_base={"REMOTE_ADDR": "198.51.100.3"},
    )
    assert r_admin.status_code == 200
    admin_json = r_admin.get_json()
    assert admin_json["pid"] == 43210
    assert admin_json["host_id"] == "worker-host-a"
    assert admin_json["owner_epoch"] == 3
    assert admin_json["execution_backend"] == "kubernetes_job"
    assert admin_json["execution_ref"] == "k8s:prod/strider-run-fi24-e3"
    assert admin_json["termination_unverified"] is False
    assert "activation_token" not in admin_json
    assert "super-secret-value" not in json.dumps(admin_json)
    assert PublicRunView(rec) == pub_json
    assert AdminRunView(rec) == admin_json

    # C. Pluggable ExecutionBackends (Docker, KubernetesJob, HMAC HostAgent) + termination_unverified
    docker_cmds = []

    def _docker_runner(cmd, stdin_b, timeout):
        docker_cmds.append(list(cmd))
        if cmd[1] == "run":
            return subprocess.CompletedProcess(cmd, 0, b"cid_abc123\n", b"")
        if cmd[1] == "inspect":
            return subprocess.CompletedProcess(cmd, 0, b"true|0\n", b"")
        return subprocess.CompletedProcess(cmd, 0, b"cid_abc123\n", b"")

    docker_be = DockerExecutionBackend("strider:test", command_runner=_docker_runner)
    ex_d = docker_be.spawn(
        run_id="r_d",
        target="mod:fn",
        bootstrap_envelope={"parameters": {}},
        owner_epoch=1,
        activation_token="tok",
        activation_timeout_seconds=5.0,
        env={},
    )
    assert ex_d.execution_ref == "docker:cid_abc123"
    rec_d = RunRecord(
        run_id="r_d", spider_name="demo", execution_backend="docker", execution_ref=ex_d.execution_ref
    )
    p_d = docker_be.probe(rec_d)
    assert p_d.alive is True and p_d.verified is True
    t_d = docker_be.terminate(rec_d, grace_period_seconds=2.0)
    assert t_d.terminated is True and t_d.verified is True

    # KubernetesJobExecutionBackend with stub API transport
    k8s_jobs = {}

    def _k8s_transport(method, path, body):
        if method == "POST" and path.endswith("/jobs"):
            name = body["metadata"]["name"]
            k8s_jobs[name] = {"metadata": dict(body["metadata"], uid="worker-id"), "status": {"active": 1}}
            return 201, k8s_jobs[name]
        job_name = path.rsplit("/", 1)[-1]
        if method == "GET":
            if job_name not in k8s_jobs:
                return 404, {}
            return 200, k8s_jobs[job_name]
        if method == "DELETE":
            assert body["propagationPolicy"] == "Foreground"
            assert body["preconditions"] == {"uid": k8s_jobs[job_name]["metadata"]["uid"]}
            k8s_jobs.pop(job_name, None)
            return 200, {"status": "Success"}
        return 400, {}

    k8s_be = KubernetesJobExecutionBackend(
        "strider:test", namespace="crawl", api_transport=_k8s_transport
    )
    ex_k = k8s_be.spawn(
        run_id="Run_Upper_1",
        target="mod:fn",
        bootstrap_envelope={"parameters": {}},
        owner_epoch=2,
        activation_token="tok",
        activation_timeout_seconds=5.0,
        env={},
    )
    assert ex_k.execution_ref.startswith("k8s:crawl/strider-run-")
    rec_k = RunRecord(
        run_id="Run_Upper_1",
        spider_name="demo",
        execution_backend="kubernetes_job",
        execution_ref=ex_k.execution_ref,
    )
    assert k8s_be.probe(rec_k).alive is True
    assert k8s_be.terminate(rec_k).verified is True
    assert k8s_be.probe(rec_k).alive is False

    # HostAgentExecutionBackend HMAC signature + replay protection
    seen_nonces = set()
    agent_secret = "host-agent-hmac-key"
    agent_calls = []

    def _agent_transport(method, url, headers, body, timeout):
        path = "/" + url.split("://", 1)[1].split("/", 1)[1]
        ok, reason = verify_host_agent_signature(
            agent_secret,
            method=method,
            path=path,
            body_bytes=body,
            timestamp=headers["X-Strider-Timestamp"],
            nonce=headers["X-Strider-Nonce"],
            signature=headers["X-Strider-Signature"],
            seen_nonces=seen_nonces,
        )
        assert ok is True, f"Agent signature failed: {reason}"
        agent_calls.append((method, path, dict(headers), body))
        if path.endswith("/terminate"):
            return 200, json.dumps({"terminated": True, "verified": True}).encode("utf-8")
        return 200, json.dumps({"alive": True, "verified": True}).encode("utf-8")

    agent_be = HostAgentExecutionBackend(
        shared_secret=agent_secret,
        endpoint_url="http://remote-node:8787",
        http_transport=_agent_transport,
    )
    rec_a = RunRecord(
        run_id="r_agent",
        spider_name="demo",
        host_id="remote-node",
        execution_backend="host_agent",
        execution_ref="agent_123",
    )
    assert agent_be.terminate(rec_a).verified is True
    # Replaying the exact captured headers MUST be rejected!
    m0, p0, h0, b0 = agent_calls[0]
    ok_replay, reason_replay = verify_host_agent_signature(
        agent_secret,
        method=m0,
        path=p0,
        body_bytes=b0,
        timestamp=h0["X-Strider-Timestamp"],
        nonce=h0["X-Strider-Nonce"],
        signature=h0["X-Strider-Signature"],
        seen_nonces=seen_nonces,
    )
    assert ok_replay is False and reason_replay == "nonce_replayed"

    # Lost remote-host reconciliation:
    # 1) Default LocalProcessExecutionBackend -> honestly marks termination_unverified=True (in RedisRunStore!)
    lost_rec = RunRecord(
        run_id="run_remote_lost_local",
        spider_name="demo",
        status=RunStatus.RUNNING,
        supervisor_id="sup-remote",
        host_id="remote-host-lost",
        pid=99999,
        owner_epoch=2,
        owner_lease_expires_at=time.time() - 10.0,
        worker_heartbeat_at=time.time() - 10.0,
    )
    redis_store.save(lost_rec)
    sup_local = WorkerSupervisor(
        redis_store,
        redis_cmd_q,
        {},
        host_id="local-host",
        remote_dead_grace_seconds=1.0,
    )
    assert sup_local.reconcile_runs() >= 1
    reconciled_local = redis_store.get("run_remote_lost_local")
    assert reconciled_local is not None
    assert reconciled_local.status == RunStatus.FAILED
    assert reconciled_local.termination_unverified is True
    assert AdminRunView(reconciled_local)["termination_unverified"] is True

    # 2) Reachable remote K8s backend -> terminates Job and marks termination_unverified=False
    k8s_jobs["strider-remote-lost"] = {
        "metadata": {"uid": "lost-id", "labels": {
            "strider.io/run-id": "run_remote_lost_k8s", "strider.io/owner-epoch": "1",
        }},
        "status": {"active": 1},
    }
    lost_k8s = RunRecord(
        run_id="run_remote_lost_k8s",
        spider_name="demo",
        status=RunStatus.RUNNING,
        supervisor_id="sup-remote",
        host_id="remote-host-k8s",
        owner_epoch=1,
        owner_lease_expires_at=time.time() - 10.0,
        worker_heartbeat_at=time.time() - 10.0,
        execution_backend="kubernetes_job",
        execution_ref="k8s:crawl/strider-remote-lost",
    )
    redis_store.save(lost_k8s)
    sup_k8s = WorkerSupervisor(
        redis_store,
        redis_cmd_q,
        {},
        host_id="local-host",
        remote_dead_grace_seconds=1.0,
        execution_backend=k8s_be,
    )
    assert sup_k8s.reconcile_runs() >= 1
    reconciled_k8s = redis_store.get("run_remote_lost_k8s")
    assert reconciled_k8s is not None
    assert reconciled_k8s.status == RunStatus.FAILED
    assert reconciled_k8s.termination_unverified is False
    assert "strider-remote-lost" not in k8s_jobs

    # 3) Unreachable HostAgent during network partition -> marks termination_unverified=True
    def _unreachable_transport(*_a, **_kw):
        raise OSError("network partition: host unreachable")

    unreachable_agent = HostAgentExecutionBackend(
        shared_secret=agent_secret,
        endpoint_url="http://partitioned-node:8787",
        http_transport=_unreachable_transport,
    )
    lost_part = RunRecord(
        run_id="run_remote_partitioned",
        spider_name="demo",
        status=RunStatus.RUNNING,
        supervisor_id="sup-remote",
        host_id="partitioned-node",
        owner_epoch=1,
        owner_lease_expires_at=time.time() - 10.0,
        worker_heartbeat_at=time.time() - 10.0,
        execution_backend="host_agent",
        execution_ref="agent_part_1",
    )
    redis_store.save(lost_part)
    sup_part = WorkerSupervisor(
        redis_store,
        redis_cmd_q,
        {},
        host_id="local-host",
        remote_dead_grace_seconds=1.0,
        execution_backend=unreachable_agent,
    )
    assert sup_part.reconcile_runs() >= 1
    reconciled_part = redis_store.get("run_remote_partitioned")
    assert reconciled_part is not None
    assert reconciled_part.status == RunStatus.FAILED
    assert reconciled_part.termination_unverified is True

    # D. Network-partitioned orphan worker cannot write to protected Sink (real IdempotentPipelineAdapter fencing!)
    receipt_store = InMemoryReceiptStore()
    committed_rows = []

    class _ProtectedSink(BasePipeline):
        pipeline_id = "fi24_protected_sink"

        def save_items(self, table, items):
            committed_rows.extend(items)
            return True

    guarded_sink = IdempotentPipelineWrapper(
        _ProtectedSink(), receipt_store, pipeline_name="fi24_protected_sink"
    )
    # New worker after lease expiry advances fence to 2 and writes cleanly
    with sink_execution_context(run_id="run_part", request_id="req_1", fencing_token=2):
        assert guarded_sink.save_items("tbl", [{"worker": "new", "val": 100}]) is True
    # Partitioned orphan worker wakes up with stale fence=1 -> blocked!
    with sink_execution_context(run_id="run_part", request_id="req_1", fencing_token=1):
        with pytest.raises(StaleFencingTokenError):
            guarded_sink.save_items("tbl", [{"worker": "orphan", "val": 999}])
    assert committed_rows == [{"worker": "new", "val": 100}]

    # E. D24: require_queue_encryption production gate & completed_tombstone_evictions telemetry
    rq_plain = RedisLeaseQueue(f"fi24_enc_{uuid.uuid4().hex[:8]}", redis_client=client)
    with pytest.raises(ValueError, match="require_queue_encryption"):
        RuntimeContext(
            RuntimeConfig(spider_name="enc_fail", require_queue_encryption=True),
            queue=rq_plain,
        )
    enc = QueueFieldEncryptor(QueueFieldEncryptor.generate_key())
    ctx_enc = RuntimeContext(
        RuntimeConfig(spider_name="enc_ok", require_queue_encryption=True),
        queue=rq_plain,
        field_encryptor=enc,
    )
    ctx_enc.close()

    # Completed tombstone capacity eviction count on InMemory, Redis, and Partitioned queues
    small_gov = QueueGovernanceConfig(
        completed_tombstone_ttl_seconds=3600.0, max_completed_tombstones=3
    )
    for q_ev in (
        InMemoryLeaseQueue(governance=small_gov),
        RedisLeaseQueue(
            f"fi24_ev_{uuid.uuid4().hex[:8]}", redis_client=client, governance=small_gov
        ),
        PartitionedQueueBackend.redis(
            f"fi24_pev_{uuid.uuid4().hex[:8]}",
            num_partitions=3,
            redis_client=client,
            governance=small_gov,
            enable_priority_fairness=False,
        ),
    ):
        for i in range(5):
            rid = f"tomb_{i}"
            assert q_ev.enqueue(rid, "{}") is True
            l = q_ev.claim("w", lease_seconds=30.0, count=1)[0]
            assert q_ev.ack(l.request_id, l.lease_token) is True
        st = q_ev.stats()
        assert st.completed_tombstone_evictions == 2
        assert q_ev.is_completed("tomb_0") is False
        assert q_ev.is_completed("tomb_4") is True


# ---------------------------------------------------------------------------
# FI-25: Redis Cluster CRC16 hash-slot validation + live 3-node Cluster E2E
# ---------------------------------------------------------------------------


def test_fi25_redis_cluster_hash_slots_and_optional_real_cluster_e2e(local_redis_phase4):
    client, _ = local_redis_phase4
    suffix = uuid.uuid4().hex[:8]

    # 1. Single-slot invariants across ALL Strider Redis Lua stores
    rq = RedisLeaseQueue(f"slot_q_{suffix}", redis_client=client)
    rq_keys = [
        rq.key_ready,
        rq.key_delayed,
        rq.key_processing,
        rq.key_payload,
        rq.key_lease,
        rq.key_meta,
        rq.key_dead,
        rq.key_uncertain,
        rq.key_uncertain_meta,
        rq.key_fence,
        rq.key_staged,
        rq.key_staged_ts,
        rq.key_completed,
        rq.key_tombstone_evictions,
        rq._key_progress_children("req_1"),
        rq._key_progress_sinks("req_1"),
        rq._key_progress_result("req_1"),
    ]
    assert len({_redis_crc16_slot(k) for k in rq_keys}) == 1

    pq = PartitionedQueueBackend.redis(
        f"slot_pq_{suffix}",
        num_partitions=8,
        redis_client=client,
        enable_priority_fairness=True,
    )
    # Coordinator keys share 1 exact slot
    coord_slots = {_redis_crc16_slot(k) for k in pq.coordinator.all_keys()}
    assert len(coord_slots) == 1
    # Physical shards spread across MULTIPLE slots for horizontal Redis Cluster scaling
    shard_slots = {_redis_crc16_slot(s.key_ready) for s in pq._all_shards}
    assert len(shard_slots) > 1

    ev_store = RedisEventOutboxStore(f"slot_ev_{suffix}", redis_client=client)
    ev_keys = [
        ev_store.key_ready,
        ev_store.key_leased,
        ev_store.key_dead,
        ev_store.key_succeeded,
        ev_store.key_idem,
        ev_store.key_data,
        ev_store.key_meta,
        ev_store.key_req,
        ev_store.key_deferred_active,
    ]
    assert len({_redis_crc16_slot(k) for k in ev_keys}) == 1

    ts_src = RedisTaskSource(
        f"slot_ts_{suffix}",
        redis_client=client,
    )
    ts_keys = [
        ts_src._zset_key,
        ts_src._payloads_key,
        ts_src._leased_key,
        ts_src._meta_key,
        ts_src._done_key,
        ts_src._dead_key,
        ts_src._attempt_key,
        ts_src._seed_key,
        ts_src._epoch_key,
        ts_src._sealed_key,
        ts_src.create_default_dispatch_store()._requeue_epoch_key,
    ]
    assert len({_redis_crc16_slot(k) for k in ts_keys}) == 1

    td_store = RedisTaskDispatchStore(f"slot_td_{suffix}", redis_client=client)
    td_keys = [
        td_store._dispatches_key,
        td_store._payloads_key,
        td_store._active_key("r1"),
        td_store._unsettled_key("r1"),
        td_store._req_nodes_key("r1"),
        td_store._stable_idx_key,
        td_store._tree_nodes_key,
        td_store._requeue_epoch_key,
        td_store._task_leased_key,
        td_store._task_meta_key,
    ]
    assert len({_redis_crc16_slot(k) for k in td_keys}) == 1

    run_store = RedisRunStore(client, namespace=f"slot_ctrl_{suffix}")
    run_keys = [run_store._run_key("r1")] + run_store._all_status_key_list()
    assert len({_redis_crc16_slot(k) for k in run_keys}) == 1

    cmd_q = RedisCommandQueue(client, namespace=f"slot_ctrl_{suffix}")
    cmd_keys = [
        cmd_q._key,
        cmd_q._delayed_key,
        cmd_q._inflight_key,
        cmd_q._dead_key,
        cmd_q._payload_key,
        cmd_q._token_key,
        cmd_q._meta_key,
        cmd_q._acked_key,
    ]
    assert len({_redis_crc16_slot(k) for k in cmd_keys}) == 1

    rl = RedisSlidingWindowRateLimiter(client, limit_per_minute=5, namespace=f"slot_rl_{suffix}")
    assert 0 <= _redis_crc16_slot(rl._bucket_key("auth:1.2.3.4")) < 16384

    # 2. Live 3-node Redis Cluster end-to-end integration when STRIDER_REDIS_CLUSTER_URL is set
    cluster_url = os.environ.get("STRIDER_REDIS_CLUSTER_URL")
    if not cluster_url:
        return

    cluster_client = redis.RedisCluster.from_url(cluster_url, decode_responses=True)
    try:
        assert cluster_client.ping() is True
        c_qid = f"cluster_e2e_{uuid.uuid4().hex[:8]}"
        cpq = PartitionedQueueBackend.redis(
            c_qid,
            num_partitions=4,
            redis_client=cluster_client,
            governance=QueueGovernanceConfig(max_queue_size=10),
            enable_priority_fairness=True,
            high_priority_burst_limit=2,
            child_affinity="parent_shard",
        )
        assert cpq.capabilities.atomic_child_enqueue is True
        assert cpq.enqueue("c_parent", '{"url":"https://cluster.test/p"}', priority=10) is True
        assert cpq.enqueue("c_parent", '{"url":"https://cluster.test/p"}', priority=300) is False
        pl = cpq.claim("cw1", lease_seconds=30.0, count=1)[0]
        assert (
            cpq.enqueue_child_with_progress(
                "c_parent",
                "c_child",
                '{"url":"https://cluster.test/c"}',
                lease_token=pl.lease_token,
                priority=300,
            )
            == 1
        )
        assert cpq.ack("c_parent", pl.lease_token) is True
        cl = cpq.claim("cw2", lease_seconds=30.0, count=1)[0]
        assert cl.request_id == "c_child"
        assert cpq.ack("c_child", cl.lease_token) is True
        assert cpq.is_completed("c_child") is True
        assert cpq.coordinator.active_count() == 0

        # Replay activation touches the failed record, staged payload and
        # request progress keys atomically on the selected physical shard.
        assert cpq.enqueue("failed", "{}")
        failed, = cpq.claim("cw3")
        assert cpq.nack("failed", failed.lease_token, force_dead=True) == 2
        assert cpq.replay_dead_letter("failed")
        replayed, = cpq.claim("cw4")
        assert cpq.ack("failed", replayed.lease_token)
        assert not cpq.has_unfinished_publications()

        outbox = RedisEventOutboxStore(c_qid, redis_client=cluster_client)
        ev = RuntimeEvent("deferred_child", "publish", {"child_id": "c"}, event_id="deferred")
        outbox.stage_events([ev])
        assert outbox.has_active_event_type("deferred_child")
        entry, = outbox.claim_events(worker_id="dispatcher")
        assert outbox.ack_event("deferred", entry.lease_token)
        assert not outbox.has_active_event_type("deferred_child")

        # RunStore + RateLimiter on real Redis Cluster
        c_store = RedisRunStore(cluster_client, namespace=f"cls_{uuid.uuid4().hex[:8]}")
        c_rec = RunRecord(run_id="c_run_1", spider_name="demo", status=RunStatus.QUEUED)
        c_store.save(c_rec)
        claimed_c, ok_c = c_store.claim_owner(
            "c_run_1", "sup_c", "host_c", 30.0, activation_token="at_c"
        )
        assert ok_c is True and claimed_c is not None
        crl = RedisSlidingWindowRateLimiter(
            cluster_client, limit_per_minute=2, namespace=f"crl_{uuid.uuid4().hex[:8]}"
        )
        assert crl.allow("auth:10.0.0.1") is True
        assert crl.allow("auth:10.0.0.1") is True
        assert crl.allow("auth:10.0.0.1") is False
    finally:
        try:
            cluster_client.close()
        except Exception:
            pass


# ---------------------------------------------------------------------------
# FI-26: Phase 4 Independent Risk Review Regressions (P0-1..P3-14)
# ---------------------------------------------------------------------------


def test_fi26_phase4_risk_review_regressions(local_redis_phase4):
    client, _ = local_redis_phase4
    from strider.control import (
        InMemoryCommandQueue,
        InMemoryRunStore,
        sign_host_agent_request,
    )
    from strider.control.flask_app import _parse_trusted_proxies, _resolve_client_ip
    from strider.core.base_parser import BaseParser
    from strider.core.serialization import ParserRegistry
    from strider.core.task_runtime import InMemoryTaskSource, TaskBatchRunner
    from strider.queue import QueueConnectionError

    # P0-1: TaskBatchRunner preserves require_queue_encryption, queue_capacity_mode, queue_child_affinity
    rq_enc = RedisLeaseQueue(f"fi26_tbr_{uuid.uuid4().hex[:8]}", redis_client=client)
    with pytest.raises(ValueError, match="require_queue_encryption"):
        TaskBatchRunner(
            RuntimeConfig(spider_name="tbr_enc", require_queue_encryption=True),
            task_source=InMemoryTaskSource([]),
            parser_registry=ParserRegistry([BaseParser()]),
            queue=rq_enc,
        )
    tbr_pin = TaskBatchRunner(
        RuntimeConfig(
            spider_name="tbr_pin",
            queue_partitions=4,
            queue_capacity_mode="per_partition",
            queue_child_affinity="parent_shard",
            require_atomic_child_enqueue=True,
        ),
        task_source=InMemoryTaskSource([]),
        parser_registry=ParserRegistry([BaseParser()]),
    )
    assert isinstance(tbr_pin.context.queue, PartitionedQueueBackend)
    assert tbr_pin.context.queue.capacity_mode == "per_partition"
    assert tbr_pin.context.queue.child_affinity == "parent_shard"
    assert tbr_pin.context.queue.capabilities.atomic_child_enqueue is True
    tbr_pin.context.close()

    # P0-2: Mixed-backend WorkerSupervisor MUST NOT probe/terminate mismatched execution_backend
    k8s_called = []

    def _k8s_spy(method, path, body):
        k8s_called.append((method, path))
        return 404, {}

    k8s_be = KubernetesJobExecutionBackend("strider:test", api_transport=_k8s_spy)
    mix_store = InMemoryRunStore()
    mix_cmd = InMemoryCommandQueue()
    local_remote_rec = RunRecord(
        run_id="run_mixed_local",
        spider_name="demo",
        status=RunStatus.RUNNING,
        supervisor_id="sup-other",
        host_id="remote-local-host",
        pid=54321,
        owner_epoch=1,
        owner_lease_expires_at=time.time() - 10.0,
        worker_heartbeat_at=time.time() - 10.0,
        execution_backend="local_process",
        execution_ref="pid:54321",
    )
    mix_store.save(local_remote_rec)
    sup_k8s_mix = WorkerSupervisor(
        mix_store,
        mix_cmd,
        {},
        host_id="k8s-host",
        remote_dead_grace_seconds=1.0,
        execution_backend=k8s_be,
    )
    assert sup_k8s_mix.reconcile_runs() == 1
    assert k8s_called == [], "Mismatched backend must never be called for local_process record"
    rec_after = mix_store.get("run_mixed_local")
    assert rec_after is not None and rec_after.termination_unverified is True

    # P1-3: HostAgent HMAC rejects delimiter boundary shift, NaN/Inf timestamps, and control chars
    secret = "hmac-p1-3-secret"
    hdrs = sign_host_agent_request(
        secret,
        method="POST",
        path="/v1/runs/r1/terminate",
        body_bytes=b"{}",
        timestamp="1700000000.5",
        nonce="abc",
    )
    seen = set()
    ok1, _ = verify_host_agent_signature(
        secret,
        method="POST",
        path="/v1/runs/r1/terminate",
        body_bytes=b"{}",
        timestamp="1700000000.5",
        nonce="abc",
        signature=hdrs["X-Strider-Signature"],
        now=1700000000.0,
        seen_nonces=seen,
    )
    assert ok1 is True
    # Moving ".5" from timestamp to nonce MUST NOT produce the same signature!
    ok_shift, reason_shift = verify_host_agent_signature(
        secret,
        method="POST",
        path="/v1/runs/r1/terminate",
        body_bytes=b"{}",
        timestamp="1700000000",
        nonce="5.abc",
        signature=hdrs["X-Strider-Signature"],
        now=1700000000.0,
        seen_nonces=seen,
    )
    assert ok_shift is False and reason_shift == "signature_mismatch"
    for bad_ts in ("nan", "NaN", "inf", "-inf", "1700000000\nfoo"):
        ok_bad, reason_bad = verify_host_agent_signature(
            secret,
            method="POST",
            path="/v1/runs/r1/terminate",
            body_bytes=b"{}",
            timestamp=bad_ts,
            nonce="n_bad",
            signature="deadbeef",
            now=1700000000.0,
        )
        assert ok_bad is False and reason_bad in ("invalid_timestamp", "invalid_signature_fields")

    # P1-4: PartitionedQueueBackend does NOT wipe coordinator route/active on uncertain QueueConnectionError
    pq_conn = PartitionedQueueBackend.in_memory(
        num_partitions=4, enable_priority_fairness=True, child_affinity="parent_shard"
    )
    rid_conn = "req_uncertain_conn"
    p_conn = pq_conn.partition_for(rid_conn)
    target_shard = pq_conn._partitions[p_conn]["high"]
    orig_enq = target_shard.enqueue

    def _enq_persists_then_drops(rid, payload_json, **kw):
        orig_enq(rid, payload_json, **kw)
        raise QueueConnectionError("response lost after write")

    target_shard.enqueue = _enq_persists_then_drops  # type: ignore[method-assign]
    with pytest.raises(QueueConnectionError):
        pq_conn.enqueue(rid_conn, "{}", priority=10)
    target_shard.enqueue = orig_enq  # type: ignore[method-assign]
    # Coordinator MUST preserve route & active so cross-band retry cannot duplicate!
    assert pq_conn.coordinator.lookup_route(rid_conn) == (p_conn, "high")
    assert pq_conn.coordinator.active_count() == 1
    assert pq_conn.enqueue(rid_conn, "{}", priority=300) is False

    # P1-5: delete_dead_letter uses active-guarded route cleanup (never clobbers concurrent active re-enqueue)
    pq_del = PartitionedQueueBackend.in_memory(num_partitions=2, enable_priority_fairness=True)
    assert pq_del.enqueue("r_del_race", "{}", priority=300, max_retries=0) is True
    l_del = pq_del.claim("w", lease_seconds=10.0, count=1)[0]
    assert pq_del.nack("r_del_race", l_del.lease_token, force_dead=True) == 2
    p_del = pq_del.partition_for("r_del_race")
    normal_shard = pq_del._partitions[p_del]["normal"]
    orig_del_dl = normal_shard.delete_dead_letter

    def _delete_and_concurrent_reenqueue(rid):
        ok = orig_del_dl(rid)
        assert ok is True
        # Simulate concurrent producer re-enqueueing same request_id on high band BEFORE outer delete finishes
        assert pq_del.enqueue(rid, "{}", priority=10) is True
        return True

    normal_shard.delete_dead_letter = _delete_and_concurrent_reenqueue  # type: ignore[method-assign]
    assert pq_del.delete_dead_letter("r_del_race") is True
    assert pq_del.coordinator.active_count() == 1
    assert pq_del.coordinator.lookup_route("r_del_race") == (p_del, "high")

    # P1-6 & P2-12: Verified exit_code=0 recovers SUCCEEDED; container filters host PATH/HOME;
    # Docker still calls rm -f after stop timeout; K8s terminate verifies deletion via probe()
    k8s_state = {
        "done-job": {"metadata": {"uid": "done-id"}, "status": {
            "succeeded": 1, "conditions": [{"type": "Complete", "status": "True"}],
        }},
        "sticky-job": {"metadata": {"uid": "sticky-id"}, "status": {"active": 1}},
    }

    def _k8s_p16_transport(method, path, body):
        jname = path.rsplit("/", 1)[-1]
        if method == "GET":
            return (200, k8s_state[jname]) if jname in k8s_state else (404, {})
        if method == "DELETE":
            return 202, {}  # async delete: sticky-job remains active!
        return 201, {}

    k8s_p16 = KubernetesJobExecutionBackend(
        "strider:test",
        namespace="prod",
        env_from_secret_name="strider-secrets",
        api_transport=_k8s_p16_transport,
    )
    manifest = k8s_p16._build_job_manifest(
        job_name="j1",
        run_id="r1",
        target="mod:fn",
        owner_epoch=1,
        parameters={},
        env={"PATH": "/host/bin", "HOME": "/Users/host", "APP_ENV": "prod"},
    )
    c_spec = manifest["spec"]["template"]["spec"]["containers"][0]
    env_names = {e["name"] for e in c_spec["env"]}
    assert "APP_ENV" in env_names and "PATH" not in env_names and "HOME" not in env_names
    assert c_spec["envFrom"] == [{"secretRef": {"name": "strider-secrets"}}]

    # Verified exit_code=0 -> RunStatus.SUCCEEDED (not FAILED) in both InMemory & RedisRunStore!
    for st_name, st_impl, cq_impl in (
        ("mem", InMemoryRunStore(), InMemoryCommandQueue()),
        (
            "redis",
            RedisRunStore(client, namespace=f"fi26_rc0_{uuid.uuid4().hex[:8]}"),
            RedisCommandQueue(client, namespace=f"fi26_rc0_{uuid.uuid4().hex[:8]}"),
        ),
    ):
        rec_ok = RunRecord(
            run_id=f"r_k8s_ok_{st_name}",
            spider_name="demo",
            status=RunStatus.RUNNING,
            supervisor_id="sup-rem",
            host_id="remote-k8s",
            owner_epoch=1,
            owner_lease_expires_at=time.time() - 10.0,
            execution_backend="kubernetes_job",
            execution_ref="k8s:prod/done-job#done-id",
        )
        st_impl.save(rec_ok)
        sup_ok = WorkerSupervisor(
            st_impl, cq_impl, {}, host_id="local", execution_backend=k8s_p16
        )
        assert sup_ok.reconcile_runs() == 1
        got_ok = st_impl.get(rec_ok.run_id)
        assert got_ok is not None
        assert got_ok.status == RunStatus.SUCCEEDED
        assert got_ok.exit_code == 0
        assert got_ok.termination_unverified is False

    # K8s async Foreground DELETE when Pod stays active -> MUST return verified=False!
    sticky_rec = RunRecord(
        run_id="r_sticky",
        spider_name="demo",
        execution_backend="kubernetes_job",
        execution_ref="k8s:prod/sticky-job#sticky-id",
    )
    t_sticky = k8s_p16.terminate(sticky_rec, grace_period_seconds=0.15)
    assert t_sticky.terminated is False and t_sticky.verified is False

    # Docker terminate still invokes `docker rm -f` when `docker stop` times out
    docker_ops = []

    def _docker_timeout_stop(cmd, stdin_b, timeout):
        docker_ops.append(cmd[1])
        if cmd[1] == "stop":
            raise subprocess.TimeoutExpired(cmd, timeout)
        return subprocess.CompletedProcess(cmd, 0, b"cid_x\n", b"")

    docker_to = DockerExecutionBackend("strider:test", command_runner=_docker_timeout_stop)
    t_dto = docker_to.terminate(
        RunRecord(run_id="r_d", spider_name="demo", execution_backend="docker", execution_ref="docker:cid_x"),
        grace_period_seconds=1.0,
    )
    assert t_dto.terminated is True and t_dto.verified is True
    assert docker_ops == ["stop", "rm"]

    # P1-7: HostAgentExecutionBackend with host_endpoint_resolver ONLY + URL encoding of ref
    agent_paths = []

    def _agent_resolver_transport(method, url, headers, body, timeout):
        path = "/" + url.split("://", 1)[1].split("/", 1)[1]
        agent_paths.append((method, path))
        if path == "/v1/runs/spawn":
            return 201, json.dumps({"execution_ref": "ns/run?x=1", "pid": 77}).encode("utf-8")
        if path.endswith("/terminate"):
            return 200, json.dumps({"terminated": True, "verified": True}).encode("utf-8")
        return 200, json.dumps({"alive": False, "verified": True, "exit_code": 0}).encode("utf-8")

    ha_resolver = HostAgentExecutionBackend(
        shared_secret=secret,
        host_endpoint_resolver=lambda hid: f"http://{hid}.internal:8787" if hid else None,
        http_transport=_agent_resolver_transport,
    )
    ex_ha = ha_resolver.spawn(
        run_id="r_ha",
        target="mod:fn",
        bootstrap_envelope={},
        owner_epoch=1,
        activation_token="t",
        activation_timeout_seconds=5.0,
        env={},
        host_id="node-42",
    )
    assert ha_resolver.poll_local(ex_ha) == 0
    assert ha_resolver.terminate_execution(ex_ha, run_id="r_ha").verified is True
    assert any("ns%2Frun%3Fx%3D1" in p for _, p in agent_paths)

    # P1-8 & P2-11 & P3-14: Rate limiter exception -> JSON 503; XFF unparseable hop stops;
    # PublicRunView strips owner_epoch inside terminal_receipt; explicit rate_limit_namespace honored
    nets = _parse_trusted_proxies(["10.0.0.0/8"])
    assert _resolve_client_ip("10.0.0.1", "192.0.2.99, 203.0.113.50:54321", nets) == "203.0.113.50"
    assert _resolve_client_ip("10.0.0.1", "192.0.2.99, unknown", nets) == "10.0.0.1"

    class _BrokenLimiter:
        def allow(self, _key: str) -> bool:
            raise redis.ConnectionError("redis down")

    svc_rl = RunService(InMemoryRunStore(), InMemoryCommandQueue(), allowed_spiders={"demo"})
    app_503 = create_control_app(
        svc_rl, auth_token="tok", rate_limiter=_BrokenLimiter()
    )
    r_503 = app_503.test_client().get("/runs", headers={"Authorization": "Bearer tok"})
    assert r_503.status_code == 503
    assert r_503.get_json() == {"error": "control plane backend unavailable"}

    # Explicit rate_limit_namespace overrides RedisRunStore.namespace
    rs_ns = RedisRunStore(client, namespace=f"store_ns_{uuid.uuid4().hex[:6]}")
    svc_ns = RunService(rs_ns, RedisCommandQueue(client, namespace=rs_ns.namespace))
    custom_rl_ns = f"custom_rl_{uuid.uuid4().hex[:6]}"
    app_ns = create_control_app(
        svc_ns,
        auth_token="tok",
        rate_limit_per_minute=5,
        rate_limit_namespace=custom_rl_ns,
    )
    assert app_ns.test_client().get("/runs", headers={"Authorization": "Bearer tok"}).status_code == 200
    assert client.exists(f"sc_rl:{{{custom_rl_ns}:auth:127.0.0.1}}") == 1

    # PublicRunView strips owner_epoch from terminal_receipt while AdminRunView preserves it
    rec_tr = RunRecord(
        run_id="r_tr",
        spider_name="demo",
        status=RunStatus.SUCCEEDED,
        owner_epoch=7,
        terminal_receipt={"status": "succeeded", "exit_code": 0, "owner_epoch": 7},
    )
    pub_tr = PublicRunView(rec_tr)
    adm_tr = AdminRunView(rec_tr)
    assert "owner_epoch" not in pub_tr["terminal_receipt"]
    assert adm_tr["terminal_receipt"]["owner_epoch"] == 7

    # P2-9: claim() preserves already-leased task when coordinator.record_claim_band raises
    pq_fair_err = PartitionedQueueBackend.in_memory(
        num_partitions=1, enable_priority_fairness=True
    )
    assert pq_fair_err.enqueue("r_keep", "{}", priority=10) is True

    def _boom_band(*_a, **_kw):
        raise QueueConnectionError("coord down")

    pq_fair_err.coordinator.record_claim_band = _boom_band  # type: ignore[method-assign]
    got_keep = pq_fair_err.claim("w1", lease_seconds=30.0, count=1)
    assert len(got_keep) == 1 and got_keep[0].request_id == "r_keep"

    # P2-10: replay_dead_letter & resolve_uncertainty recover from phantom key_active member
    pq_ph = PartitionedQueueBackend.in_memory(
        num_partitions=2, governance=QueueGovernanceConfig(max_queue_size=5)
    )
    assert pq_ph.enqueue("r_phantom", "{}", priority=300, max_retries=0) is True
    l_ph = pq_ph.claim("w1", lease_seconds=30.0, count=1)[0]
    assert pq_ph.nack("r_phantom", l_ph.lease_token, force_dead=True) == 2
    # Inject phantom active entry simulating failed coordinator.release_active
    pq_ph.coordinator._active.add("r_phantom")
    assert pq_ph.replay_dead_letter("r_phantom") is True
    assert pq_ph.get_request_state("r_phantom") == QueueState.READY

    # P2-13: PartitionedQueueBackend global completed tombstone eviction is consistent across ALL bands
    pq_tomb = PartitionedQueueBackend.in_memory(
        num_partitions=3,
        governance=QueueGovernanceConfig(
            completed_tombstone_ttl_seconds=3600.0, max_completed_tombstones=3
        ),
        enable_priority_fairness=True,
    )
    for i in range(5):
        rid = f"gtomb_{i}"
        assert pq_tomb.enqueue(rid, "{}", priority=300) is True
        lt = pq_tomb.claim("w", lease_seconds=30.0, count=1)[0]
        assert pq_tomb.ack(lt.request_id, lt.lease_token) is True
    assert pq_tomb.stats().completed_tombstone_evictions == 2
    # Both evicted tombstones (gtomb_0, gtomb_1) are consistently NOT completed and re-enqueueable
    for evicted_id in ("gtomb_0", "gtomb_1"):
        assert pq_tomb.is_completed(evicted_id) is False
        assert pq_tomb.enqueue(evicted_id, "{}", priority=300) is True
    # Newer tombstones remain suppressed and eviction count did not spuriously increase
    assert pq_tomb.is_completed("gtomb_4") is True
    assert pq_tomb.enqueue("gtomb_4", "{}", priority=10) is False
    assert pq_tomb.stats().completed_tombstone_evictions == 2

