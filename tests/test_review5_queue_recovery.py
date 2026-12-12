"""第五轮：真实进程退出不能遗失管理确认，扫描预算不能丢弃 Redis 返回的尾项。"""
import json
from dataclasses import replace
import os
from pathlib import Path
import select
import signal
import subprocess
import sys
import uuid
from unittest.mock import patch

import pytest
import redis

from strider.queue.base import InMemoryLeaseQueue, QueueBackend, QueueConnectionError, QueueFullError, QueueGovernanceConfig, QueueState, UncertaintyRecord
from strider.queue.partition_coordinator import InMemoryPartitionCoordinator, RedisPartitionCoordinator
from strider.queue.partitioned import PartitionedQueueBackend
from strider.queue.redis_lease import RedisLeaseQueue
from test_review3_stage1_queue import queue_redis  # noqa: F401


def make_queue(client, namespace):
    return PartitionedQueueBackend.redis(
        namespace, redis_client=client, num_partitions=1,
        enable_priority_fairness=False,
        governance=QueueGovernanceConfig(max_queue_size=200),
    )


def park_uncertainty(queue):
    assert queue.enqueue("x", "{}")
    lease = queue.claim("producer")[0]
    assert queue.record_uncertainty("x", lease.lease_token, UncertaintyRecord(
        run_id="r", request_id="x", pipeline_id="p", progress_key="p:0",
        table="t", chunk_digest="digest", reason="commit uncertain",
    ))


def _transition_until_coordinator_write(host, port, namespace, request_id, operation):
    client = redis.Redis(host=host, port=port)
    queue = make_queue(client, namespace)
    release = queue.coordinator.release_active

    def pause(*args, **kwargs):
        if kwargs.get("mark_completed") and operation != "ack_after_coordinator":
            shard = queue._partitions[0]["all"]
            print(json.dumps({"ack_epoch": shard.get_acknowledged_epoch(request_id),
                              "active": queue.coordinator.active_count()}), flush=True)
            sys.stdin.read()
        return release(*args, **kwargs)

    queue.coordinator.release_active = pause
    if operation == "ack_after_coordinator":
        def after_coordinator(shard, rid, epoch):
            print(json.dumps({"ack_epoch": shard.get_acknowledged_epoch(rid),
                              "active": queue.coordinator.active_count()}), flush=True)
            sys.stdin.read()
        queue._consume_shard_ack = after_coordinator
    if operation == "mark_completed":
        assert queue.resolve_uncertainty(request_id, action="mark_completed")
    else:
        leases = queue.claim("child", count=200)
        lease = next(lease for lease in leases if lease.request_id == request_id)
        assert queue.ack(request_id, lease.lease_token)


def crash_after_physical_commit(client, namespace, request_id, operation):
    address = client.connection_pool.connection_kwargs
    args = (address["host"], address["port"], namespace, request_id, operation)
    code = ("from test_review5_queue_recovery import _transition_until_coordinator_write; "
            f"_transition_until_coordinator_write(*{args!r})")
    root = Path(__file__).resolve().parents[1]
    env = dict(os.environ, PYTHONPATH=os.pathsep.join((str(root), str(root / "tests"))))
    process = subprocess.Popen([sys.executable, "-c", code], env=env,
                               stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                               stderr=subprocess.PIPE, text=True)
    try:
        assert select.select([process.stdout], [], [], 15)[0], "child did not commit physical transition"
        line = process.stdout.readline()
        assert line, process.stderr.read()
        observed = json.loads(line)
        assert observed["ack_epoch"] > 0
        process.kill()
        process.wait(timeout=10)
        assert process.returncode == -signal.SIGKILL
        return observed
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(timeout=10)
        process.stdin.close()
        process.stdout.close()
        process.stderr.close()


def _replay_until_activation(host, port, namespace, pause_at):
    client = redis.Redis(host=host, port=port)
    queue = make_queue(client, namespace)
    shard = queue._partitions[0]["all"]
    action = shard.activate_staged_publish if pause_at == "activation" else shard.resolve_uncertainty

    def pause(*args, **kwargs):
        print(pause_at, flush=True)
        sys.stdin.read()
        return action(*args, **kwargs)

    if pause_at == "activation":
        shard.activate_staged_publish = pause
    else:
        shard.resolve_uncertainty = pause
    print(json.dumps({"replayed": queue.resolve_uncertainty("x", action="replay")}), flush=True)


@pytest.mark.parametrize("pause_at", ["reservation", "activation"])
def test_accepted_replay_owns_resolution_until_it_really_executes(queue_redis, pause_at):
    namespace = "review5_" + uuid.uuid4().hex
    queue = make_queue(queue_redis, namespace)
    assert queue.enqueue("x", "{}")
    lease = queue.claim("producer")[0]
    assert queue.record_uncertainty("x", lease.lease_token, UncertaintyRecord(
        run_id="r", request_id="x", pipeline_id="p", progress_key="p:0",
        table="t", chunk_digest="digest", reason="commit uncertain",
    ))
    address = queue_redis.connection_pool.connection_kwargs
    args = (address["host"], address["port"], namespace, pause_at)
    code = ("from test_review5_queue_recovery import _replay_until_activation; "
            f"_replay_until_activation(*{args!r})")
    root = Path(__file__).resolve().parents[1]
    env = dict(os.environ, PYTHONPATH=os.pathsep.join((str(root), str(root / "tests"))))
    process = subprocess.Popen([sys.executable, "-c", code], env=env,
                               stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                               stderr=subprocess.PIPE, text=True)
    try:
        assert select.select([process.stdout], [], [], 15)[0]
        assert process.stdout.readline().strip() == pause_at
        assert queue.coordinator.inspect_route("x")[1] == ("P" if pause_at == "activation" else "L")
        assert not queue.resolve_uncertainty("x", action="mark_completed")
        process.stdin.close()
        process.wait(timeout=15)
        assert process.returncode == 0, process.stderr.read()
        result = json.loads(process.stdout.readline())
        assert result == {"replayed": True}
        queue.recover_pending_publishes()
        assert not queue.is_completed("x")
        leases = queue.claim("must-execute-once")
        assert len(leases) == 1 and leases[0].request_id == "x"
        assert queue.ack("x", leases[0].lease_token)
        assert queue.is_completed("x")
        assert queue.claim("no-second-replay") == []
        assert queue.coordinator.active_count() == 0
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(timeout=10)
        process.stdin.close()
        process.stdout.close()
        process.stderr.close()


def _completion_until_physical(host, port, namespace):
    client = redis.Redis(host=host, port=port)
    queue = make_queue(client, namespace)
    shard = queue._partitions[0]["all"]
    complete = shard.resolve_uncertainty

    def pause(*args, **kwargs):
        print("completion-reserved", flush=True)
        sys.stdin.read()
        return complete(*args, **kwargs)

    shard.resolve_uncertainty = pause
    assert queue.resolve_uncertainty("x", action="mark_completed")


def test_durable_resolution_recovers_sigkill_before_physical_commit_and_blocks_replay(queue_redis):
    namespace = "review5_" + uuid.uuid4().hex
    queue = make_queue(queue_redis, namespace)
    assert queue.enqueue("x", "{}")
    lease = queue.claim("producer")[0]
    assert queue.record_uncertainty("x", lease.lease_token, UncertaintyRecord(
        run_id="r", request_id="x", pipeline_id="p", progress_key="p:0",
        table="t", chunk_digest="digest", reason="commit uncertain",
    ))
    address = queue_redis.connection_pool.connection_kwargs
    args = (address["host"], address["port"], namespace)
    code = ("from test_review5_queue_recovery import _completion_until_physical; "
            f"_completion_until_physical(*{args!r})")
    root = Path(__file__).resolve().parents[1]
    env = dict(os.environ, PYTHONPATH=os.pathsep.join((str(root), str(root / "tests"))))
    process = subprocess.Popen([sys.executable, "-c", code], env=env,
                               stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                               stderr=subprocess.PIPE, text=True)
    try:
        assert select.select([process.stdout], [], [], 15)[0]
        assert process.stdout.readline().strip() == "completion-reserved"
        assert queue.coordinator.inspect_route("x")[1:] == ("M", 1, False)
        assert queue.has_unfinished_publications()
        assert not queue.resolve_uncertainty("x", action="replay")
        assert not queue.coordinator.evict_stale_route("x", min_age_seconds=0)
        assert queue.coordinator.release_many(["x"], remove_route=True) == 0
        assert queue.coordinator.release_many(["x"], remove_route=False) == 0
        assert not queue.coordinator.rollback_admission("x", expected_epoch=1)
        assert not queue.coordinator.release_active("x", expected_epoch=1)
        process.kill()
        process.wait(timeout=10)
        assert process.returncode == -signal.SIGKILL
        recovered = make_queue(queue_redis, namespace)
        recovered.recover_pending_publishes()
        assert recovered.is_completed("x")
        assert recovered.get_request_state("x") == QueueState.SUCCEEDED
        assert not recovered.has_unfinished_publications()
        assert recovered.coordinator.active_count() == 0
        assert recovered.claim("no-replay") == []
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(timeout=10)
        process.stdin.close()
        process.stdout.close()
        process.stderr.close()


@pytest.mark.parametrize("resume", ["reconcile", "enqueue"])
def test_uncertainty_completion_survives_sigkill_before_inactive_route_settlement(queue_redis, resume):
    namespace = "review5_" + uuid.uuid4().hex
    queue = make_queue(queue_redis, namespace)
    assert queue.enqueue("x", "{}")
    lease = queue.claim("producer")[0]
    assert queue.record_uncertainty("x", lease.lease_token, UncertaintyRecord(
        run_id="r", request_id="x", pipeline_id="p", progress_key="p:0",
        table="t", chunk_digest="digest", reason="committed but receipt not confirmed",
    ))
    assert queue.coordinator.active_count() == 0
    observed = crash_after_physical_commit(queue_redis, namespace, "x", "mark_completed")
    assert observed["active"] == 0
    recovered = make_queue(queue_redis, namespace)
    if resume == "reconcile":
        recovered.recover_pending_publishes()
    else:
        assert not recovered.enqueue("x", "{}")
    assert recovered.is_completed("x")
    assert recovered.get_request_state("x") == QueueState.SUCCEEDED
    assert recovered._partitions[0]["all"].get_acknowledged_epoch("x") is None
    assert not recovered.enqueue("x", "{}")
    assert recovered.claim("next") == []


def test_sigkill_after_coordinator_commit_does_not_leak_ack_receipt(queue_redis):
    namespace = "review5_" + uuid.uuid4().hex
    queue = make_queue(queue_redis, namespace)
    assert queue.enqueue("x", "{}")
    observed = crash_after_physical_commit(queue_redis, namespace, "x", "ack_after_coordinator")
    assert observed["active"] == 0
    recovered = make_queue(queue_redis, namespace)
    assert recovered.coordinator.inspect_route("x") is None
    recovered.recover_pending_publishes()
    assert recovered.is_completed("x")
    assert recovered._partitions[0]["all"].get_acknowledged_epoch("x") is None
    assert not recovered.enqueue("x", "{}")


def test_sigkill_ack_in_scan_tail_is_settled_without_expiring_live_prefix(queue_redis):
    namespace = "review5_" + uuid.uuid4().hex
    queue = make_queue(queue_redis, namespace)
    expected = {f"r{i}" for i in range(100)}
    for rid in expected:
        assert queue.enqueue(rid, "{}")
    first = {row[0] for row in queue.coordinator.sample_active_routes(limit=1)}
    target = next(iter(expected - first))
    observed = crash_after_physical_commit(queue_redis, namespace, target, "ack")
    assert observed["active"] == 100
    recovered = make_queue(queue_redis, namespace)
    for _ in range(100):
        recovered.reconcile_coordinator_state(limit=1)
        if recovered.is_completed(target):
            break
    assert recovered.is_completed(target)
    assert recovered.coordinator.active_count() == 99
    assert recovered.stats().processing == 99
    assert recovered._partitions[0]["all"].get_acknowledged_epoch(target) is None
    assert not recovered.enqueue(target, "{}")


@pytest.mark.parametrize("kind", ["memory", "redis"])
def test_completion_recovers_a_lost_uncertainty_release_without_a_new_precondition(queue_redis, kind):
    namespace = "review5_" + uuid.uuid4().hex
    queue = make_queue(queue_redis, namespace) if kind == "redis" else PartitionedQueueBackend.in_memory(
        num_partitions=1, enable_priority_fairness=False,
    )
    assert queue.enqueue("x", "{}")
    lease = queue.claim("producer")[0]
    fault = QueueConnectionError("uncertainty coordinator write lost")
    with patch.object(queue.coordinator, "release_active", side_effect=fault):
        with pytest.raises(QueueConnectionError) as caught:
            queue.record_uncertainty("x", lease.lease_token, UncertaintyRecord(
                run_id="r", request_id="x", pipeline_id="p", progress_key="p:0",
                table="t", chunk_digest="digest", reason="commit uncertain",
            ))
    assert caught.value is fault
    assert queue.coordinator.active_count() == 1
    assert queue.get_request_state("x") == QueueState.UNCERTAIN
    assert queue.resolve_uncertainty("x", action="mark_completed")
    assert queue.is_completed("x")
    assert queue.coordinator.active_count() == 0


@pytest.mark.parametrize("kind", ["memory", "redis"])
def test_resolution_intent_is_recoverable_after_original_physical_exception(queue_redis, kind):
    namespace = "review5_" + uuid.uuid4().hex
    queue = make_queue(queue_redis, namespace) if kind == "redis" else PartitionedQueueBackend.in_memory(
        num_partitions=1, enable_priority_fairness=False,
    )
    park_uncertainty(queue)
    shard = queue._partitions[0]["all"]
    fault = ConnectionError("physical resolution unavailable")
    with patch.object(shard, "resolve_uncertainty", side_effect=fault):
        with pytest.raises(ConnectionError) as caught:
            queue.resolve_uncertainty("x", action="mark_completed")
    assert caught.value is fault
    assert queue.coordinator.inspect_route("x")[1] == "M"
    assert queue.has_unfinished_publications()
    assert not queue.resolve_uncertainty("x", action="replay")
    queue.recover_pending_publishes()
    assert queue.is_completed("x")
    assert not queue.has_unfinished_publications()
    assert queue.claim("no-extra-work") == []


def test_resolution_does_not_need_or_charge_an_active_capacity_slot(queue_redis):
    namespace = "review5_" + uuid.uuid4().hex
    queue = make_queue(queue_redis, namespace)
    park_uncertainty(queue)
    for index in range(200):
        assert queue.enqueue(f"other-{index}", "{}")
    assert queue.coordinator.active_count() == 200
    with pytest.raises(QueueFullError):
        queue.enqueue("over-limit", "{}")
    assert queue.resolve_uncertainty("x", action="mark_completed")
    assert queue.is_completed("x")
    assert queue.coordinator.active_count() == queue.stats().active == 200


def legacy_coordinator(kind, client, namespace):
    base = RedisPartitionCoordinator if kind == "redis" else InMemoryPartitionCoordinator

    class LegacyCoordinator(base):
        def release_active(self, request_id, *, mark_completed=False, remove_route=False,
                           completed_ttl=0.0, max_completed_tombstones=0, expected_epoch=0):
            return super().release_active(
                request_id, mark_completed=mark_completed, remove_route=remove_route,
                completed_ttl=completed_ttl, max_completed_tombstones=max_completed_tombstones,
                expected_epoch=expected_epoch,
            )

    return LegacyCoordinator(namespace, redis_client=client) if kind == "redis" else LegacyCoordinator()


@pytest.mark.parametrize("kind", ["memory", "redis"])
def test_legacy_epoch_only_coordinator_recovers_physical_ack_without_state_keyword(queue_redis, kind):
    namespace = "review5_" + uuid.uuid4().hex
    coordinator = legacy_coordinator(kind, queue_redis, namespace)
    if kind == "redis":
        producer = make_queue(queue_redis, namespace)
        assert producer.enqueue("x", "{}")
        crash_after_physical_commit(queue_redis, namespace, "x", "ack")
        queue = PartitionedQueueBackend.redis(
            namespace, redis_client=queue_redis, coordinator=coordinator,
            num_partitions=1, enable_priority_fairness=False,
        )
    else:
        queue = PartitionedQueueBackend.in_memory(
            coordinator=coordinator, num_partitions=1, enable_priority_fairness=False,
        )
        assert queue.enqueue("x", "{}")
        lease = queue.claim("producer")[0]
        with patch.object(coordinator, "release_active", side_effect=QueueConnectionError("lost release")):
            with pytest.raises(QueueConnectionError):
                queue.ack("x", lease.lease_token)
    assert queue.coordinator.active_count() == 1
    assert queue._partitions[0]["all"].get_acknowledged_epoch("x") is not None
    queue.reconcile_coordinator_state()
    assert queue.is_completed("x")
    assert queue.coordinator.active_count() == 0
    assert queue._partitions[0]["all"].get_acknowledged_epoch("x") is None


def test_legacy_coordinator_internal_typeerror_is_not_retried_or_reclassified():
    error = TypeError("coordinator internal serialization error")

    class LegacyCoordinator(InMemoryPartitionCoordinator):
        attempts = 0

        def release_active(self, request_id, *, mark_completed=False, remove_route=False,
                           completed_ttl=0.0, max_completed_tombstones=0, expected_epoch=0):
            self.attempts += 1
            raise error

    coordinator = LegacyCoordinator()
    queue = PartitionedQueueBackend.in_memory(
        coordinator=coordinator, num_partitions=1, enable_priority_fairness=False,
    )
    assert queue.enqueue("x", "{}")
    lease = queue.claim("w")[0]
    with pytest.raises(TypeError) as caught:
        queue.ack("x", lease.lease_token)
    assert caught.value is error
    assert coordinator.attempts == 1
    assert queue.coordinator.active_count() == 1
    assert queue._partitions[0]["all"].get_acknowledged_epoch("x") is not None


@pytest.mark.parametrize("kind", ["memory", "redis"])
def test_legacy_shard_without_ack_support_keeps_normal_management_resolution(queue_redis, kind):
    namespace = "review5_" + uuid.uuid4().hex
    base = RedisLeaseQueue if kind == "redis" else InMemoryLeaseQueue

    class LegacyShard(base):
        get_acknowledged_epoch = QueueBackend.get_acknowledged_epoch
        release_acknowledged_epoch = QueueBackend.release_acknowledged_epoch

    governance = QueueGovernanceConfig()
    shard_governance = replace(governance, completed_tombstone_ttl_seconds=None)
    coordinator = RedisPartitionCoordinator(namespace, redis_client=queue_redis) if kind == "redis" else InMemoryPartitionCoordinator()

    def factory(index, band):
        if kind == "redis":
            return LegacyShard(f"{namespace}:p{index}", redis_client=queue_redis,
                               governance=shard_governance)
        return LegacyShard(governance=shard_governance)

    queue = PartitionedQueueBackend(factory, coordinator=coordinator,
                                    num_partitions=1, enable_priority_fairness=False,
                                    governance=governance)
    park_uncertainty(queue)
    assert queue._partitions[0]["all"].get_acknowledged_epoch("x") is None
    with patch.object(coordinator, "reserve_completion", wraps=coordinator.reserve_completion) as reserve:
        assert queue.resolve_uncertainty("x", action="mark_completed")
        reserve.assert_not_called()
    assert queue.is_completed("x")
    assert queue.get_request_state("x") == QueueState.SUCCEEDED
    assert coordinator.inspect_route("x") is None
    assert coordinator.active_count() == 0
    assert not queue.has_unfinished_publications()
    assert queue.claim("no-replay") == []


@pytest.mark.parametrize("count", [100, 257])
def test_coordinator_scan_preserves_redis_batch_overflow(queue_redis, count):
    namespace = "review5_" + uuid.uuid4().hex
    queue = make_queue(queue_redis, namespace)
    coordinator = queue.coordinator
    expected = {f"r{i}" for i in range(count)}
    for rid in expected:
        result = coordinator.admit_and_register(rid, 0, "all", max_queue_size=None,
                                                strict_global=True, completed_ttl=0)
        assert result.status == "admitted"
        assert coordinator.confirm_published(rid, expected_epoch=result.epoch)
    seen = set()
    for _ in range(count * 2):
        page = coordinator.sample_active_routes(limit=1)
        assert len(page) <= 1
        seen.update(row[0] for row in page)
        if seen == expected:
            break
    assert seen == expected, f"only scanned {len(seen)} / {count} stable active routes"
