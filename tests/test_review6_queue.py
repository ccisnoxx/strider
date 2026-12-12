"""第六轮：分片管理操作、恢复入口和回收边界。"""
import os
import time
import uuid
from unittest.mock import patch

import pytest
import redis

from strider.core.base_parser import BaseParser
from strider.core.runtime import RetryConfig, RuntimeConfig, RuntimeContext, RuntimeExecutor
from strider.core.serialization import ParserRegistry
from strider.network.request import Request
from strider.queue.base import (
    InMemoryLeaseQueue, QueueCapabilityError, QueueConnectionError, QueueFullError, QueueGovernanceConfig, QueueState,
)
from strider.queue.redis_lease import RedisLeaseQueue
from strider.queue.partitioned import PartitionedQueueBackend
from test_review3_stage1_queue import queue_redis  # noqa: F401
from test_review5_queue_recovery import park_uncertainty


@pytest.fixture(scope="module")
def backend(request):
    if request.param == "memory":
        yield None
    elif request.param == "redis":
        yield request.getfixturevalue("queue_redis")
    else:
        client = redis.RedisCluster.from_url(os.environ["STRIDER_REDIS_CLUSTER_URL"])
        try:
            yield client
        finally:
            client.close()


BACKENDS = ["memory", "redis"]
if os.environ.get("STRIDER_REDIS_CLUSTER_URL"):
    BACKENDS.append("cluster")
pytestmark = pytest.mark.parametrize("backend", BACKENDS, indirect=True)


def partition(backend, now, *, mode="strict_global", **governance):
    options = dict(num_partitions=1, enable_priority_fairness=False, capacity_mode=mode,
                   governance=QueueGovernanceConfig(**governance))
    if backend is None:
        return PartitionedQueueBackend.in_memory(clock=lambda: now[0], **options)
    return PartitionedQueueBackend.redis("review6_" + uuid.uuid4().hex, redis_client=backend, **options)


@pytest.mark.parametrize("expiry", ["ttl", "eviction"])
def test_q1_delayed_physical_completion_cannot_consume_new_uncertainty(backend, expiry):
    now = [100.0]
    q = partition(backend, now, completed_tombstone_ttl_seconds=0.1 if expiry == "ttl" else 86400,
                  max_completed_tombstones=1)
    park_uncertainty(q)
    shard = q._partitions[0]["all"]
    resolve = shard.resolve_uncertainty
    original = q.coordinator.inspect_route("x")[2]
    paused = False

    def delayed(*args, **kwargs):
        nonlocal paused
        if not paused:
            paused = True
            assert q.coordinator.inspect_route("x")[1] == "M"
            q.recover_pending_publishes()
            assert q.is_completed("x")
            if expiry == "eviction":
                assert q.enqueue("other", "{}")
                assert q.ack("other", q.claim("w")[0].lease_token)
            elif backend is None:
                now[0] += 1
            else:
                time.sleep(0.15)
            park_uncertainty(q)
        return resolve(*args, **kwargs)

    with patch.object(shard, "resolve_uncertainty", side_effect=delayed):
        assert not q.resolve_uncertainty("x", action="mark_completed")
    q.recover_pending_publishes()
    assert q.coordinator.inspect_route("x")[2] != original
    assert shard.get_acknowledged_epoch("x") is None
    assert q.get_request_state("x") == QueueState.UNCERTAIN
    assert len(q.get_uncertainties()) == 1
    assert q.resolve_uncertainty("x", action="replay")


@pytest.mark.parametrize("mode", ["strict_global", "per_partition"])
def test_q2_full_replay_restores_published_source(backend, mode):
    q = partition(backend, [100.0], mode=mode, max_queue_size=1)
    park_uncertainty(q)
    prior = q.coordinator.inspect_route("x")
    assert q.enqueue("filler", "{}")
    with pytest.raises(QueueFullError):
        q.resolve_uncertainty("x")
    assert q.coordinator.inspect_route("x") == prior
    assert q.coordinator.active_count() == 1
    assert q.ack("filler", q.claim("w")[0].lease_token)
    q.recover_pending_publishes()
    assert q.resolve_uncertainty("x", action="mark_completed")
    assert q.is_completed("x") and not q.has_unfinished_publications()


@pytest.mark.parametrize("source", ["dead", "uncertain"])
@pytest.mark.parametrize("fault", ["before", "unknown", "crash", "after"])
def test_q3_recover_replay_from_physical_evidence(backend, source, fault):
    q = partition(backend, [100.0])
    if source == "dead":
        assert q.enqueue("x", "{}")
        assert q.nack("x", q.claim("w")[0].lease_token, force_dead=True) == 2
        name = "replay_dead_letter"
    else:
        park_uncertainty(q)
        name = "resolve_uncertainty"
    shard = q._partitions[0]["all"]
    prior = q.coordinator.inspect_route("x")
    replay = getattr(q, name)
    stage = getattr(shard, name)

    class Crash(BaseException):
        pass

    def fail(*args, **kwargs):
        if fault == "after":
            assert stage(*args, **kwargs)
            raise QueueFullError("response lost after staging")
        if fault == "crash":
            raise Crash()
        raise QueueConnectionError("before stage")

    with patch.object(shard, name, side_effect=fail):
        with pytest.raises({"after": QueueFullError, "crash": Crash}.get(fault, QueueConnectionError)):
            if fault == "unknown":
                with patch.object(shard, "inspect_shard_state", side_effect=QueueConnectionError("probe")):
                    replay("x")
            else:
                replay("x")
    if fault == "before":
        assert q.coordinator.inspect_route("x") == prior
    else:
        assert q.coordinator.inspect_route("x")[1] == "L"
        assert q.has_unfinished_publications()
    q._orphan_grace_seconds = 0
    q.recover_pending_publishes()
    if fault == "after":
        assert q.coordinator.inspect_route("x")[2] != prior[2]
        assert q.ack("x", q.claim("w")[0].lease_token)
    else:
        assert q.coordinator.inspect_route("x") == prior
        assert not q.has_unfinished_publications()
        if source == "dead":
            assert q.replay_dead_letter("x")
        else:
            assert q.resolve_uncertainty("x", action="mark_completed")


@pytest.mark.parametrize("reset", [False, True])
@pytest.mark.parametrize("first", ["recover", "enqueue"])
def test_q4_q5_replay_owns_body_and_progress_after_source_purge(backend, reset, first):
    now = [100.0]
    lazy = first == "recover"
    q = partition(backend, now, dead_letter_ttl_seconds=0.2 if lazy else None, progress_ttl_seconds=0.2)
    shard = q._partitions[0]["all"]
    assert q.enqueue("x", '{"v":"old"}')
    lease = q.claim("w", failure_run_id="owner")[0]
    assert q.record_child_enqueued("x", "child", lease_token=lease.lease_token)
    assert q.record_pipeline_committed("x", "sink:0", lease_token=lease.lease_token)
    q.save_task_result("x", '{"result":"已写入"}', lease_token=lease.lease_token)
    assert q.nack("x", lease.lease_token, force_dead=True) == 2

    owner, method = ((q.coordinator, "confirm_published") if first == "enqueue"
                     else (shard, "activate_staged_publish"))
    with patch.object(owner, method, side_effect=QueueConnectionError("interrupted")):
        with pytest.raises(QueueConnectionError):
            q.replay_dead_letter("x", reset_attempts=reset)
    epoch = q.coordinator.inspect_route("x")[2]
    now[0] += 90
    if backend is not None:
        time.sleep(0.25 if lazy else 0.02)
    if not lazy:
        assert q.purge_expired_dead_letters(max_age_seconds=0.01) == 1
    assert not shard.has_dead_letter("x")
    assert q.get_run_dead_count("owner") == 1
    q._orphan_grace_seconds = 0
    if first == "recover":
        q.recover_pending_publishes()
    assert not q.enqueue("x", '{"v":"new"}')
    q.recover_pending_publishes()
    assert q.coordinator.inspect_route("x")[1:3] == ("P", epoch)
    assert q.get_run_dead_count("owner") == 0
    recovered, = q.claim("w", count=2)
    assert recovered.payload == '{"v":"old"}'
    assert recovered.attempt == (1 if reset else 2)
    assert q.get_task_result("x") == (None if reset else '{"result":"已写入"}')
    assert q.get_task_progress("x") == {
        "children": [] if reset else ["child"],
        "pipelines": [] if reset else ["sink:0"],
    }
    assert q.ack("x", recovered.lease_token)
    assert shard.get_task_result("x") is None
    assert shard.get_staged_publish_epoch("x") is None


def ordinary_queue(backend, now, partitioned):
    if partitioned:
        return partition(backend, now)
    if backend is None:
        return InMemoryLeaseQueue(clock=lambda: now[0])
    return RedisLeaseQueue("review6_" + uuid.uuid4().hex, redis_client=backend)


@pytest.mark.parametrize("partitioned", [False, True])
def test_q6_plain_runtime_settles_by_run_not_by_tree(backend, partitioned):
    now = [100.0]
    q = ordinary_queue(backend, now, partitioned)

    class Reject(BaseParser):
        def parse(self, request, response):
            raise ValueError("bad record")

    def run(run_id):
        context = RuntimeContext(
            RuntimeConfig(spider_name="ordinary", thread_count=1, retry=RetryConfig(max_retries=0)),
            run_id=run_id, queue=q, pipelines=[], parser_registry=ParserRegistry([Reject()]),
        )
        executor = RuntimeExecutor(context)
        executor.run_blocking(seed=False)
        return executor.result.delivery_status, executor.result.dead

    for rid in ("a", "b", "c"):
        assert q.enqueue_request(Request("https://example.invalid", parser_name="Reject", auto_request=False),
                                 request_id=rid, run_id="same", max_retries=0)
    assert run("same") == ("failed", 3)
    assert all(q.get_delivery_receipt(rid) is None for rid in ("a", "b", "c"))
    assert q.replay_dead_letter("a")
    assert q.ack("a", q.claim("recovery")[0].lease_token)
    assert q.get_run_dead_count("same") == 2
    now[0] += 1
    if backend is not None:
        time.sleep(0.02)
    assert q.purge_expired_dead_letters(max_age_seconds=0.01) == 2
    assert q.stats().dead == 0
    assert run("same") == ("failed", 2)
    assert run("different") == ("complete", 0)


def test_q6_lease_expiry_and_lost_coordinator_write_preserve_subscriber_identity(backend):
    now = [100.0]
    q = partition(backend, now)
    assert q.enqueue("x", "{}", max_retries=0)
    old = q.claim("plain", lease_seconds=0.01, failure_run_id="run")[0]
    now[0] += 1
    if backend is not None:
        time.sleep(0.025)
    assert q.reap_expired() == (0, 1)
    assert q.get_delivery_receipt("x") is None
    assert q.get_run_dead_count("run") == 1
    assert q.replay_dead_letter("x")
    assert q.get_run_dead_count("run") == 0
    lease = q.claim("plain", failure_run_id="run")[0]
    assert not q.nack("x", old.lease_token, force_dead=True)
    with patch.object(q.coordinator, "release_active", side_effect=QueueConnectionError("lost")):
        with pytest.raises(QueueConnectionError):
            q.nack("x", lease.lease_token, force_dead=True)
    receipt = q.get_delivery_receipt("x")
    assert receipt.coordinator_pending and not receipt.tree_pending
    q.recover_pending_publishes()
    assert q.get_delivery_receipt("x") is None
    assert q.get_run_dead_count("run") == 1
    assert q.replay_dead_letter("x")
    assert q.nack("x", q.claim("tree")[0].lease_token, force_dead=True) == 2
    assert q.get_run_dead_count("run") == 0
    assert q.get_delivery_receipt("x").tree_pending


def test_legacy_pending_m_needs_epoch_aware_shard_or_matching_ack(backend):
    q = partition(backend, [100.0])
    park_uncertainty(q)
    shard = q._partitions[0]["all"]
    epoch = q.coordinator.inspect_route("x")[2]
    assert q.coordinator.reserve_completion("x", expected_epoch=epoch) == epoch
    current = shard.resolve_uncertainty

    def legacy(self, request_id, *, action):
        raise AssertionError("must not retry an old command without fencing")

    with patch.object(type(shard), "resolve_uncertainty", legacy):
        with pytest.raises(QueueCapabilityError, match="Pending M"):
            q.recover_pending_publishes()
        with pytest.raises(QueueCapabilityError, match="Pending M"):
            q.resolve_uncertainty("x", action="mark_completed")
        assert q.has_unfinished_publications()
        assert current("x", action="mark_completed", expected_publish_epoch=epoch)
        q.recover_pending_publishes()
    assert q.is_completed("x") and not q.has_unfinished_publications()


@pytest.mark.parametrize("partitioned", [False, True])
def test_q6_reaper_does_not_take_ownership_and_peer_replay_clears_failure(backend, partitioned):
    now = [100.0]
    q = ordinary_queue(backend, now, partitioned)
    ctx = RuntimeContext(RuntimeConfig(spider_name="reap"), run_id="B", queue=q, pipelines=[],
                         parser_registry=ParserRegistry([]))
    executor = RuntimeExecutor(ctx)
    try:
        assert q.enqueue("expired", "{}", max_retries=0)
        q.claim("owner", lease_seconds=0.01, failure_run_id="A")
        now[0] += 1
        if backend is not None:
            time.sleep(0.025)
        with patch.object(executor._stop_event, "wait", side_effect=[False, True]):
            executor._reaper_loop()
        assert q.get_run_dead_count("A") == 1
        now[0] += 1
        if backend is not None:
            time.sleep(0.02)
        assert q.purge_expired_dead_letters(max_age_seconds=0.01) == 1
        assert executor._compute_run_result("succeeded")[0].delivery_status == "complete"

        assert q.enqueue("mine", "{}")
        lease = q.claim("worker", failure_run_id="B")[0]
        assert q.nack("mine", lease.lease_token, force_dead=True) == 2
        ctx.notify_task_finished("mine", "dead", lease_token=lease.lease_token,
                                 failure_run_id=lease.failure_run_id)
        assert executor._compute_run_result("succeeded")[0].dead == 1
        with patch.object(q, "get_run_dead_count", side_effect=QueueConnectionError("offline")):
            result = executor._compute_run_result("succeeded")[0]
            assert result.dead == 1 and "queue_stats" in result.missing_evidence
        assert q.replay_dead_letter("mine")
        assert q.ack("mine", q.claim("peer", failure_run_id="B")[0].lease_token)
        assert executor._compute_run_result("succeeded")[0].delivery_status == "complete"
    finally:
        ctx.close()
