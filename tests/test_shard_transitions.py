"""分片管理操作在另一个持有者完成、换代或恢复后才返回。"""
from unittest.mock import patch
import uuid

import pytest

from strider.queue.base import (
    QueueConnectionError, QueueGovernanceConfig, QueueState, UncertaintyRecord,
)
from strider.queue.partitioned import PartitionedQueueBackend
from test_review3_stage1_queue import queue_redis  # noqa: F401


@pytest.fixture(params=["memory", "redis"])
def queue(request, queue_redis):
    options = dict(num_partitions=2, governance=QueueGovernanceConfig(
        completed_tombstone_ttl_seconds=None, staged_publish_ttl_seconds=0, max_queue_size=1,
    ))
    if request.param == "redis":
        q = PartitionedQueueBackend.redis(uuid.uuid4().hex, redis_client=queue_redis, **options)
    else:
        q = PartitionedQueueBackend.in_memory(**options)
    try:
        yield q
    finally:
        q.close()


def park(q, *, uncertain=True, priority=300, payload="first"):
    assert q.enqueue("x", payload, priority=priority)
    lease, = q.claim("producer")
    assert q.save_task_result("x", payload, lease_token=lease.lease_token)[0] == "saved"
    if uncertain:
        assert q.record_uncertainty("x", lease.lease_token, UncertaintyRecord(
            "run", "x", "sink", "progress", "table", "digest", payload,
        ))
    else:
        assert q.nack("x", lease.lease_token, force_dead=True) == 2
    return q._shard_for_route(q.coordinator.lookup_route("x"))


def test_late_completion_cannot_clear_new_uncertainty(queue):
    shard = park(queue)
    complete = shard.resolve_uncertainty

    def resume_after_replacement(*args, **kwargs):
        # 另一恢复者核销同一个 M。无墓碑的队列随后复用了这个请求 ID。
        assert complete(*args, **kwargs)
        queue.recover_pending_publishes()
        assert queue.coordinator.inspect_route("x") is None
        assert park(queue, payload="second") is shard
        return complete(*args, **kwargs)

    with patch.object(shard, "resolve_uncertainty", side_effect=resume_after_replacement):
        assert not queue.resolve_uncertainty("x", action="mark_completed")
    queue.recover_pending_publishes()
    assert queue.get_request_state("x") == QueueState.UNCERTAIN
    assert queue.get_task_result("x") == "second"
    assert queue.get_uncertainties()[0].reason == "second"
    assert queue.resolve_uncertainty("x", action="mark_completed")


def test_stale_replay_cannot_replace_inactive_route_on_other_band(queue):
    park(queue, uncertain=False)
    readmit = queue.coordinator.re_admit_active_with_epoch
    replacement = []

    def swap(*args, **kwargs):
        assert queue.delete_dead_letter("x")
        park(queue, uncertain=False, priority=1, payload="second")
        replacement.append(queue.coordinator.inspect_route("x"))
        return readmit(*args, **kwargs)

    with patch.object(queue.coordinator, "re_admit_active_with_epoch", side_effect=swap):
        assert not queue.replay_dead_letter("x")
    assert queue.coordinator.inspect_route("x") == replacement[0]
    assert queue.replay_dead_letter("x")
    assert queue.claim("next")[0].payload == "second"


def test_completion_after_rejected_replay_survives_lost_coordinator_reply(queue):
    shard = park(queue)
    with patch.object(shard, "resolve_uncertainty", side_effect=ValueError("before stage")), \
            pytest.raises(ValueError, match="before stage"):
        queue.resolve_uncertainty("x")
    assert not queue.has_unfinished_publications()
    assert queue.enqueue("other", "busy")
    with patch.object(queue.coordinator, "release_active", side_effect=QueueConnectionError("lost")), \
            pytest.raises(QueueConnectionError, match="lost"):
        queue.resolve_uncertainty("x", action="mark_completed")
    queue.recover_pending_publishes()
    assert queue.coordinator.inspect_route("x") is None
    assert shard.get_acknowledged_epoch("x") is None
    assert queue.coordinator.active_count() == 1
    assert queue.claim("next")[0].request_id == "other"


@pytest.mark.parametrize("method", ["replay_dead_letter", "resolve_uncertainty"])
def test_error_after_staging_preserves_accepted_replay(queue, method):
    shard = park(queue, uncertain=method == "resolve_uncertainty")
    stage = getattr(shard, method)

    def lose_response(*args, **kwargs):
        assert stage(*args, **kwargs)
        raise TypeError("after stage")

    with patch.object(shard, method, side_effect=lose_response), pytest.raises(TypeError, match="after stage"):
        getattr(queue, method)("x", reset_attempts=False)
    assert queue.coordinator.active_count() == 1
    queue.recover_pending_publishes()
    lease, = queue.claim("next")
    assert lease.attempt == 2 and queue.get_task_result("x") == "first"
    assert queue.ack("x", lease.lease_token)
    assert not queue.has_unfinished_publications()


def test_shard_reap_type_error_never_repeats_mutation():
    clock = [100.0]
    q = PartitionedQueueBackend.in_memory(num_partitions=1, enable_priority_fairness=False,
                                         clock=lambda: clock[0])
    for rid in ("a", "b"):
        assert q.enqueue(rid, "{}", max_retries=0)
    assert len(q.claim("w", count=2, lease_seconds=1)) == 2
    clock[0] += 2
    shard = q._all_shards[0]
    reap = shard._reap_expired_detailed

    def fail_after_reap(**kwargs):
        reap(**kwargs)
        raise TypeError("reaper result")

    with patch.object(shard, "_reap_expired_detailed", side_effect=fail_after_reap), \
            pytest.raises(TypeError, match="reaper result"):
        q.reap_expired(limit=1)
    assert q.stats().dead == 1 and q.stats().processing == 1
    q.reconcile_coordinator_state()
    assert q.coordinator.active_count() == 1


@pytest.mark.parametrize("phase", ["enqueue", "activate_staged_publish"])
def test_response_error_cannot_undo_physical_enqueue(queue, phase):
    shard = queue._partitions[queue.partition_for("x")]["normal"]
    write = getattr(shard, phase)

    def lose_response(*args, **kwargs):
        assert write(*args, **kwargs)
        raise ValueError("lost result")

    with patch.object(shard, phase, side_effect=lose_response), pytest.raises(ValueError, match="lost result"):
        queue.enqueue("x", "first")
    queue.recover_pending_publishes()
    assert queue.coordinator.active_count() == queue.stats().ready == 1
    assert not queue.enqueue("x", "replacement", priority=1)
    assert queue.claim("consumer")[0].payload == "first"


def test_duplicate_does_not_evict_staged_replay_after_dead_body_ttl(queue_redis):
    q = PartitionedQueueBackend.redis(uuid.uuid4().hex, redis_client=queue_redis,
                                      num_partitions=1, enable_priority_fairness=False)
    shard = park(q, uncertain=False)
    with patch.object(q.coordinator, "confirm_published", side_effect=QueueConnectionError("lost")), \
            pytest.raises(QueueConnectionError):
        q.replay_dead_letter("x")
    # Redis 空闲期会让这三份共享数据一起到期。暂存和进度仍然存在。
    queue_redis.delete(shard.key_dead, shard.key_payload, shard.key_meta)
    q._orphan_grace_seconds = 0
    assert not q.enqueue("x", "replacement")
    q.recover_pending_publishes()
    lease, = q.claim("next")
    assert lease.payload == "first" and q.get_task_result("x") == "first"
    assert q.ack("x", lease.lease_token)
    q.close()


def test_expired_token_cannot_renew_while_waiting_for_reaper(queue, queue_redis):
    assert queue.enqueue("x", "item")
    lease, = queue.claim("old")
    shard = queue._shard_for_route(queue.coordinator.lookup_route("x"))
    if hasattr(shard, "key_processing"):
        queue_redis.zadd(shard.key_processing, {"x": 1})
    else:
        shard._clock = lambda: lease.lease_expires_at
    assert not queue.verify_lease("x", lease.lease_token)
    assert not queue.renew("x", lease.lease_token)
    assert queue.reap_expired() == (1, 0)
    next_lease, = queue.claim("new")
    assert next_lease.attempt == 2 and next_lease.generation == lease.generation
    assert not queue.renew("x", lease.lease_token)
    assert queue.ack("x", next_lease.lease_token)


def test_renew_success_received_after_budget_does_not_extend_local_lease():
    from strider.queue.base import InMemoryLeaseQueue, LeaseRenewer

    q = InMemoryLeaseQueue()
    assert q.enqueue("item", "{}")
    lease, = q.claim("w", lease_seconds=5)
    expires = lease.lease_expires_at
    stale = []
    renewer = LeaseRenewer(q, lease, lease_seconds=5, on_stale=stale.append)
    clock = [10.]
    renewer._deadline = clock[0] + 5

    def slow_success(*args, **kwargs):
        clock[0] += 6
        return True

    with patch.object(renewer._stop_event, "wait", return_value=False), \
            patch("strider.queue.base.time.monotonic", side_effect=lambda: clock[0]), \
            patch.object(q, "renew", side_effect=slow_success):
        renewer._run()
    assert stale == [lease] and lease.is_stale
    assert renewer.renew_count == 0 and lease.lease_expires_at == expires


@pytest.fixture(params=["memory", "redis"])
def bands(request, queue_redis):
    options = dict(num_partitions=1, capacity_mode="per_partition", governance=QueueGovernanceConfig(
        max_queue_size=2, staged_publish_ttl_seconds=0,
    ))
    if request.param == "redis":
        q = PartitionedQueueBackend.redis(uuid.uuid4().hex, redis_client=queue_redis, **options)
    else:
        q = PartitionedQueueBackend.in_memory(**options)
    try:
        assert q.enqueue("parent", "{}", priority=1)
        lease, = q.claim("owner")
        yield q, lease, q._partitions[0]["normal"]
    finally:
        q.close()


def test_parent_loss_after_peer_activated_must_not_discard_child_route(bands):
    q, lease, child = bands
    inspect_state = child.inspect_shard_state
    activate = child.activate_staged_publish

    def complete_before_compensation(rid):
        snapshot = inspect_state(rid)
        if snapshot[1] is not None:
            assert activate(rid, publish_epoch=snapshot[1]) == 1
            assert q.ack("parent", lease.lease_token)
        return snapshot

    with patch.object(child, "inspect_shard_state", side_effect=complete_before_compensation), \
            patch.object(child, "activate_staged_publish", side_effect=QueueConnectionError("lost")), \
            pytest.raises(QueueConnectionError, match="lost"):
        q.enqueue_child_with_progress("parent", "child", "{}", lease_token=lease.lease_token)
    assert q.stats().ready == q.coordinator.active_count() == 1
    assert not q.enqueue("child", "other", priority=1)
    only, = q.claim("next", count=2)
    assert only.payload == "{}" and q.ack("child", only.lease_token)


def test_lost_rollback_does_not_leak_quota_when_staged_ttl_disabled(bands):
    q, lease, child = bands
    enqueue = child.enqueue
    rollback = q.coordinator.rollback_admission

    def lose_parent(*args, **kwargs):
        staged = enqueue(*args, **kwargs)
        assert q.ack("parent", lease.lease_token)
        return staged

    def lose_reply(*args, **kwargs):
        assert rollback(*args, **kwargs)
        raise QueueConnectionError("rollback reply lost")

    with patch.object(child, "enqueue", side_effect=lose_parent), \
            patch.object(q.coordinator, "rollback_admission", side_effect=lose_reply), \
            pytest.raises(QueueConnectionError, match="rollback reply lost"):
        q.enqueue_child_with_progress("parent", "child", "{}", lease_token=lease.lease_token)
    assert q.coordinator.active_count() == 0
    q.recover_pending_publishes()
    assert child.get_staged_publish_epoch("child") is None
    assert q.enqueue("other", "{}")
    assert q.claim("next")[0].request_id == "other"


@pytest.mark.parametrize("uncertain", [True, False])
def test_legacy_readmission_without_epoch_preserves_replay(queue, uncertain):
    from strider.queue.partition_coordinator import PartitionCoordinator

    park(queue, uncertain=uncertain)
    coord = queue.coordinator
    admit = coord.re_admit_active_with_epoch
    with patch.object(coord, "inspect_route", PartitionCoordinator.inspect_route.__get__(coord)), \
            patch.object(coord, "re_admit_active", side_effect=lambda *a, **kw: admit(*a, **kw).status), \
            patch.object(coord, "re_admit_active_with_epoch", PartitionCoordinator.re_admit_active_with_epoch.__get__(coord)):
        assert queue.resolve_uncertainty("x") if uncertain else queue.replay_dead_letter("x")
        lease, = queue.claim("next")
        assert queue.get_task_result("x") == "first"
        assert queue.ack("x", lease.lease_token)
        assert not queue.has_unfinished_publications()


@pytest.mark.parametrize("uncertain", [True, False])
def test_versioned_route_requires_atomic_epoch_return_before_replay(queue, uncertain):
    from strider.queue.base import QueueCapabilityError
    from strider.queue.partition_coordinator import PartitionCoordinator

    shard = park(queue, uncertain=uncertain)
    coord = queue.coordinator
    original = coord.inspect_route("x")
    replay = queue.resolve_uncertainty if uncertain else queue.replay_dead_letter
    admit = coord.re_admit_active_with_epoch
    with patch.object(coord, "re_admit_active", side_effect=lambda *a, **kw: admit(*a, **kw).status) as old, \
            patch.object(coord, "re_admit_active_with_epoch", PartitionCoordinator.re_admit_active_with_epoch.__get__(coord)):
        with pytest.raises(QueueCapabilityError, match="re_admit_active_with_epoch"):
            replay("x")
        old.assert_not_called()
    assert coord.inspect_route("x") == original
    assert shard.get_staged_publish_epoch("x") is None
    assert replay("x")
    lease, = queue.claim("next")
    assert queue.get_task_result("x") == "first"
    if uncertain:
        assert queue.record_uncertainty("x", lease.lease_token, UncertaintyRecord(
            "run", "x", "sink", "progress", "table", "digest", "second",
        ))
        assert queue.resolve_uncertainty("x", action="mark_completed")
    else:
        with patch.object(coord, "release_active", side_effect=QueueConnectionError("lost ACK")), \
                pytest.raises(QueueConnectionError, match="lost ACK"):
            queue.ack("x", lease.lease_token)
    queue.recover_pending_publishes()
    assert coord.inspect_route("x") is None
    assert not queue.has_unfinished_publications()


def test_old_worker_cannot_enter_pipeline_while_renewal_reply_is_missing():
    import threading

    from strider.core.runtime import ParserWorker, RuntimeConfig, RuntimeContext
    from strider.network.item import Item
    from strider.pipelines import BasePipeline
    from strider.pipelines.receipt import StaleFencingTokenError

    clock = [1.0]
    q = PartitionedQueueBackend.in_memory(num_partitions=2, clock=lambda: clock[0])
    writes = []

    class Target(BasePipeline):
        def save_items(self, table, items):
            writes.extend(items)
            return True

    assert q.enqueue("x", "payload")
    old, = q.claim("first", lease_seconds=2)
    clock[0] += 3
    assert q.reap_expired() == (1, 0)
    current, = q.claim("second")
    assert not old.is_stale  # 原持有者尚未收到续租线程通知。
    ctx = RuntimeContext(RuntimeConfig(spider_name="lease-check"), run_id="r", queue=q, pipelines=[Target()])
    try:
        worker = ParserWorker("first", ctx, threading.Event())
        item = Item(value=1)
        item.table_name = "items"
        with pytest.raises(StaleFencingTokenError):
            worker._commit_items([item], request_id="x", lease_token=old.lease_token,
                                 committed_pipelines=set(), lease=old)
        assert not writes and q.verify_lease("x", current.lease_token)
    finally:
        ctx.close()


def test_redis_expired_reservation_cleanup_cannot_delete_replacement_index(queue_redis):
    q = PartitionedQueueBackend.redis(uuid.uuid4().hex, redis_client=queue_redis, num_partitions=1,
                                      enable_priority_fairness=False)
    coord = q.coordinator
    queue_redis.zadd(coord.key_reserved, {"x": 1})
    hmget = queue_redis.hmget
    replaced = []

    def replace_missing_route(*args, **kwargs):
        rows = hmget(*args, **kwargs)
        if args[0] == coord.key_route and not replaced:
            replaced.append(coord.admit_and_register("x", 0, "all", max_queue_size=1,
                                                      strict_global=True, completed_ttl=0))
        return rows

    with patch.object(queue_redis, "hmget", side_effect=replace_missing_route):
        assert not coord.list_expired_reservations(min_age_seconds=10)
    if not replaced:
        replaced.append(coord.admit_and_register("x", 0, "all", max_queue_size=1,
                                                  strict_global=True, completed_ttl=0))
    assert replaced[0].status == "admitted"
    rows = coord.list_expired_reservations(min_age_seconds=0)
    assert [(rid, epoch) for rid, _, _, epoch in rows] == [("x", replaced[0].epoch)]
    q.close()


@pytest.mark.parametrize("action", ["ack", "dead", "uncertain"])
def test_missing_route_settlement_releases_only_unrouted_capacity(queue, queue_redis, action):
    assert queue.enqueue("x", "payload")
    lease, = queue.claim("worker")
    coord = queue.coordinator
    shard = queue._shard_for_route(coord.lookup_route("x"))
    if hasattr(coord, "key_route"):
        queue_redis.hdel(coord.key_route, "x")
    else:
        del coord._routes["x"]
    if action == "ack":
        assert queue.ack("x", lease.lease_token)
        assert shard.get_acknowledged_epoch("x") is None
    else:
        if action == "dead":
            assert queue.nack("x", lease.lease_token, force_dead=True) == 2
        else:
            assert queue.record_uncertainty("x", lease.lease_token, UncertaintyRecord(
                "run", "x", "sink", "key", "t", "d", "unknown",
            ))
        assert not shard.get_delivery_receipt("x").coordinator_pending
    assert coord.active_count() == 0
    assert queue.enqueue("y", "new")


def test_late_unrouted_ack_cannot_release_a_new_routed_lease(queue, queue_redis):
    assert queue.enqueue("x", "first")
    lease, = queue.claim("worker")
    coord = queue.coordinator
    shard = queue._shard_for_route(coord.lookup_route("x"))
    if hasattr(coord, "key_route"):
        queue_redis.hdel(coord.key_route, "x")
    else:
        del coord._routes["x"]
    ack = shard.ack

    def replace(*args):
        assert ack(*args)
        assert coord.release_active("x", remove_route=True)
        assert queue.enqueue("x", "second", priority=1)
        return True

    with patch.object(shard, "ack", side_effect=replace):
        assert queue.ack("x", lease.lease_token)
    assert coord.active_count() == 1
    assert coord.lookup_route("x")[1] == "high"
    assert queue.claim("next")[0].payload == "second"


def test_stale_active_sample_without_route_cannot_release_new_publication(queue, queue_redis):
    assert queue.enqueue("x", "first")
    lease, = queue.claim("first")
    coord = queue.coordinator
    if hasattr(coord, "key_route"):
        queue_redis.hdel(coord.key_route, "x")
    else:
        del coord._routes["x"]
    sample = coord.sample_active_routes

    def replace_after_scan(**kwargs):
        stale = sample(**kwargs)
        assert queue.ack("x", lease.lease_token)
        assert queue.enqueue("x", "second", priority=1)
        return stale

    with patch.object(coord, "sample_active_routes", side_effect=replace_after_scan):
        assert queue.reconcile_coordinator_state() == 0
    assert coord.active_count() == 1
    assert coord.lookup_route("x")[1] == "high"
    assert queue.claim("next")[0].payload == "second"
