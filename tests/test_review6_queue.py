"""第六轮，队列接管与新请求进度隔离。"""
import time
import uuid

import pytest

from test_review3_stage1_queue import queue_redis  # noqa: F401
from strider.core.base_parser import BaseParser
from strider.core.runtime import RetryConfig, RuntimeConfig, RuntimeContext, RuntimeExecutor
from strider.core.serialization import ParserRegistry
from strider.network.item import Item
from strider.network.request import Request
from strider.pipelines import BasePipeline
from strider.queue.base import QueueGovernanceConfig
from strider.queue.redis_lease import RedisLeaseQueue


def wait_expired(client, queue):
    deadline = time.monotonic() + 3
    while client.hexists(queue.key_payload, "x"):
        assert time.monotonic() < deadline
        time.sleep(0.01)
    assert queue.get_task_result("x") is not None


@pytest.mark.parametrize("explicit", [False, True])
def test_reused_id_after_expiry(queue_redis, explicit):
    name = "q6_" + uuid.uuid4().hex
    parsed, written = [], []

    class Product(Item):
        __table_name__ = "products"

    class Parser(BaseParser):
        def parse(self, request, response):
            parsed.append(request.url.split("/")[-1])
            yield Product(value=parsed[-1])

    class Target(BasePipeline):
        pipeline_id = "example"

        def save_items(self, table, items):
            if value == "old":
                return False
            written.extend(row["value"] for row in items)
            return True

    for value in ("old", "new"):
        q = RedisLeaseQueue(name, redis_client=queue_redis, governance=QueueGovernanceConfig(
            dead_letter_ttl_seconds=10 if explicit else 0.2))
        ctx = RuntimeContext(RuntimeConfig(spider_name="q6", thread_count=1,
                             retry=RetryConfig(max_retries=0)), queue=q, run_id="r",
                             parser_registry=ParserRegistry([Parser()]), pipelines=[Target()])
        assert q.enqueue_request_with_status(Request("https://example.invalid/" + value,
            auto_request=False, parser_name="Parser"), run_id="r", request_id="x",
            max_retries=0) == ("x", True)
        executor = RuntimeExecutor(ctx)
        executor.run_blocking(seed=False)
        if value == "old":
            assert parsed == ["old"] and not written
            if explicit:
                assert q.delete_dead_letter("x")
            else:
                wait_expired(queue_redis, q)
        else:
            assert written == ["new"]
            assert parsed == ["old", "new"]
            assert q.is_completed("x")
            # R2: successful new delivery cannot resolve the previous generation.
            assert executor.result.delivery_status == "partial_failure"
            assert (executor.result.succeeded, executor.result.dead) == (1, 1)


@pytest.mark.parametrize("backend", ["memory", "redis", "partitioned"])
@pytest.mark.parametrize("reset", [False, True])
def test_replay_preserves_generation_and_progress(queue_redis, backend, reset):
    from strider.queue.base import InMemoryLeaseQueue, QueueResetConflictError
    from strider.queue.partitioned import PartitionedQueueBackend

    name = "q6_" + uuid.uuid4().hex
    if backend == "memory":
        q = InMemoryLeaseQueue()
    elif backend == "redis":
        q = RedisLeaseQueue(name, redis_client=queue_redis)
    else:
        q = PartitionedQueueBackend.redis(name, num_partitions=2, redis_client=queue_redis)
    assert q.enqueue("x", "{}")
    old = q.claim("w")[0]
    assert old.generation
    assert q.save_task_result("x", "snapshot", lease_token=old.lease_token)[0] == "saved"
    assert q.record_child_enqueued("x", "c", lease_token=old.lease_token)
    assert q.record_pipeline_committed("x", "sink", lease_token=old.lease_token)
    assert q.nack("x", old.lease_token, force_dead=True) == 2
    assert q.replay_dead_letter("x", reset_attempts=reset)
    new = q.claim("next")[0]
    assert new.generation == old.generation
    assert new.attempt == (1 if reset else 2)
    assert not q.reset_task_progress("x", lease_token=old.lease_token)
    with pytest.raises(QueueResetConflictError):
        q.reset_task_progress("x", lease_token=new.lease_token)
    assert q.get_task_result("x") == "snapshot"
    assert q.get_task_progress("x") == {"children": ["c"], "pipelines": ["sink"]}
    assert q.ack("x", new.lease_token)


@pytest.mark.parametrize("mode", ["root", "child", "staged"])
def test_first_admission_only_clears_progress_on_success(queue_redis, mode):
    q = RedisLeaseQueue("q6_" + uuid.uuid4().hex, redis_client=queue_redis,
                        governance=QueueGovernanceConfig(dead_letter_ttl_seconds=0.1))
    assert q.enqueue("x", "{}", max_retries=0)
    old = q.claim("old", lease_seconds=0.05)[0]
    q.save_task_result("x", "old", lease_token=old.lease_token)
    q.record_child_enqueued("x", "old_child", lease_token=old.lease_token)
    q.record_pipeline_committed("x", "old_sink", lease_token=old.lease_token)
    assert not q.enqueue("x", "{}")
    time.sleep(0.08)
    q.reap_expired()
    wait_expired(queue_redis, q)
    if mode == "child":
        assert q.enqueue("p", "{}")
        parent = q.claim("p")[0]
        assert q.enqueue_child_with_progress("p", "x", "{}", lease_token=parent.lease_token) == 1
        assert q.has_child_progress("p", "x")
    elif mode == "staged":
        assert q.enqueue("x", "{}", _staged=True, _publish_epoch=7)
        assert q.activate_staged_publish("x", publish_epoch=6) == 0
        assert q.get_task_result("x") == "old"
        assert q.activate_staged_publish("x", publish_epoch=7) == 1
    else:
        assert q.enqueue("x", "{}")
    new = q.claim("new")[0]
    assert new.generation and new.generation != old.generation
    assert not q.has_task_progress("x") and q.get_task_result("x") is None
    assert q.get_delivery_receipt("x") is None
    assert queue_redis.hlen(q.key_prior_failures) == 1
    assert not q.record_child_enqueued("x", "late", lease_token=old.lease_token)
    assert q.ack("x", new.lease_token)


def test_purge_progress_cannot_clear_concurrent_admission(queue_redis):
    from unittest.mock import patch
    q = RedisLeaseQueue("purge6_" + uuid.uuid4().hex, redis_client=queue_redis)
    assert q.enqueue("x", "{}")
    old = q.claim("old")[0]
    q.save_task_result("x", "old", lease_token=old.lease_token)
    assert q.nack("x", old.lease_token, force_dead=True) == 2
    receipt = q.get_delivery_receipt("x")
    queue_redis.zadd(q.key_dead, {"x": 1})
    cleanup = q._script_purge_dead_progress

    def resubmit(**kwargs):
        # 另一清理者先提交删除，同一份旧候选随后不能删除新代。
        assert cleanup(**kwargs)
        assert q.enqueue("x", "{}")
        new = q.claim("new")[0]
        assert new.generation != old.generation and not q.get_task_result("x")
        assert q.save_task_result("x", "new", lease_token=new.lease_token)[0] == "saved"
        assert q.record_pipeline_committed("x", "new", lease_token=new.lease_token)
        assert q.nack("x", new.lease_token, force_dead=True) == 2
        return cleanup(**kwargs)

    with patch.object(q, "_script_purge_dead_progress", side_effect=resubmit):
        assert q.purge_expired_dead_letters(1) == 0
    assert not q.release_delivery_receipt("x", receipt)
    assert q.get_delivery_receipt("x").lease_token != receipt.lease_token
    assert q.get_task_result("x") == "new"
    assert q.get_task_progress("x")["pipelines"] == ["new"]


def test_new_generation_rebinds_automatic_events_only(queue_redis):
    from strider.core.events import PostCommitEvent, RedisEventOutboxStore
    ns = "event6_" + uuid.uuid4().hex
    seen = []

    class Parser(BaseParser):
        def parse(self, request, response):
            yield PostCommitEvent("track", {"n": 1})
            yield PostCommitEvent("track", {"n": 2}, idempotency_key="fixed")

    for _ in range(2):
        q = RedisLeaseQueue(ns, redis_client=queue_redis, governance=QueueGovernanceConfig(
            completed_tombstone_ttl_seconds=0))
        assert q.enqueue_request_with_status(Request("https://example.invalid/x", auto_request=False,
            parser_name="Parser"), request_id="x", run_id="r") == ("x", True)
        ctx = RuntimeContext(RuntimeConfig(spider_name=ns, thread_count=1), queue=q, run_id="r",
                             event_handlers={"track": seen.append}, pipelines=[],
                             parser_registry=ParserRegistry([Parser()]),
                             event_outbox=RedisEventOutboxStore(ns, redis_client=queue_redis))
        executor = RuntimeExecutor(ctx)
        executor.run_blocking(seed=False)
        assert executor.result.delivery_status == "complete"
    assert sorted(e.payload["n"] for e in seen) == [1, 1, 2]
    assert len({e.event_id for e in seen}) == 3


@pytest.mark.parametrize("filtered", [False, True])
def test_new_parent_generation_and_child_filter_contract(queue_redis, filtered):
    name = "child6_" + uuid.uuid4().hex
    seen = []

    class Parser(BaseParser):
        def parse(self, request, response):
            if request.url.endswith("/child"):
                seen.append(request.request_id)
                return
            yield Request("https://example.invalid/child", filter_repeat=filtered, auto_request=False)

    for step in range(2):
        q = RedisLeaseQueue(name, redis_client=queue_redis)
        if step:
            # Expire only the parent. Its child's completed tombstone still exists.
            queue_redis.zadd(q.key_completed, {"parent": 1})
            assert q.is_completed(seen[0])
        assert q.enqueue_request_with_status(Request("https://example.invalid/parent", auto_request=False,
            parser_name="Parser"), request_id="parent", run_id="r") == ("parent", True)
        cfg = RuntimeConfig(spider_name=name, thread_count=1, enable_request_filter=True)
        ctx = RuntimeContext(cfg, run_id="r", queue=q, pipelines=[], parser_registry=ParserRegistry([Parser()]))
        executor = RuntimeExecutor(ctx)
        executor.run_blocking(seed=False)
        assert executor.result.delivery_status == "complete"
    assert len(seen) == len(set(seen)) == (1 if filtered else 2)


def test_capacity_rejection_and_lease_takeover_do_not_reset_progress(queue_redis):
    from strider.queue.base import QueueFullError
    q = RedisLeaseQueue("capacity6_" + uuid.uuid4().hex, redis_client=queue_redis,
                        governance=QueueGovernanceConfig(max_queue_size=1, dead_letter_ttl_seconds=0.1))
    assert q.enqueue("x", "{}", max_retries=2)
    old = q.claim("old", lease_seconds=0.05)[0]
    assert q.save_task_result("x", "saved", lease_token=old.lease_token)[0] == "saved"
    assert q.record_pipeline_committed("x", "first", lease_token=old.lease_token)
    assert q.record_child_enqueued("x", "child", lease_token=old.lease_token)
    deadline = time.monotonic() + 3
    while q.stats().processing:
        assert time.monotonic() < deadline
        time.sleep(0.01)
        q.reap_expired()
    new = q.claim("next")[0]
    assert new.generation == old.generation and new.attempt == 2
    assert not q.ack("x", old.lease_token)
    assert q.get_task_result("x") == "saved"
    assert q.nack("x", new.lease_token, force_dead=True) == 2
    wait_expired(queue_redis, q)
    assert q.enqueue("full", "{}")
    with pytest.raises(QueueFullError):
        q.enqueue("x", "new")
    assert q.get_task_result("x") == "saved"
    assert q.get_task_progress("x") == {"children": ["child"], "pipelines": ["first"]}


@pytest.mark.parametrize("kind", ["memory", "redis"])
@pytest.mark.parametrize("reset", [False, True])
@pytest.mark.parametrize("window", ["staged", "confirmed", "activated", "inspect", "delete"])
def test_staged_replay_owns_progress_until_activation(queue_redis, kind, reset, window):
    from unittest.mock import patch
    from strider.queue.partitioned import PartitionedQueueBackend

    options = dict(num_partitions=1, enable_priority_fairness=False,
                   governance=QueueGovernanceConfig(dead_letter_ttl_seconds=0.15))
    if kind == "memory":
        q = PartitionedQueueBackend.in_memory(**options)
    else:
        q = PartitionedQueueBackend.redis("replay_" + uuid.uuid4().hex, redis_client=queue_redis, **options)
    shard = q._all_shards[0]
    try:
        assert q.enqueue("x", "{}")
        old = q.claim("first")[0]
        assert q.save_task_result("x", "snapshot", lease_token=old.lease_token)[0] == "saved"
        assert q.record_pipeline_committed("x", "A", lease_token=old.lease_token)
        assert q.record_child_enqueued("x", "child", lease_token=old.lease_token)
        assert q.enqueue("busy", "{}")
        busy = q.claim("busy")[0]
        assert q.nack("x", old.lease_token, force_dead=True) == 2
        obj, method = ((q.coordinator, "confirm_published") if window == "staged"
                       else (shard, "activate_staged_publish"))
        original = getattr(obj, method)
        hit = []

        def cross(rid, **kw):
            hit.append(rid)
            if window == "activated":
                result = original(rid, **kw)
            if window == "delete":
                assert q.delete_dead_letter(rid)
            else:
                if kind == "redis":
                    failed_at = queue_redis.zscore(shard.key_dead, rid)
                    if failed_at is not None:
                        deadline = time.monotonic() + 3
                        while shard._server_time() < failed_at + 0.15:
                            assert time.monotonic() < deadline
                            time.sleep(0.005)
                else:
                    time.sleep(0.16)
                if window == "inspect":
                    assert not shard.has_dead_letter(rid)
                    assert shard.inspect_shard_state(rid)[1] == kw["publish_epoch"]
                else:
                    q.purge_expired_dead_letters()
            return result if window == "activated" else original(rid, **kw)

        with patch.object(obj, method, side_effect=cross):
            assert q.replay_dead_letter("x", reset_attempts=reset) == (window != "delete")
        assert hit == ["x"]
        for _ in range(2):
            q.recover_pending_publishes()
            q.reconcile_coordinator_state()
        if window == "delete":
            assert not q.claim("late") and not q.get_task_result("x")
        else:
            new, = q.claim("next")
            assert new.generation == old.generation and new.attempt == (1 if reset else 2)
            assert q.get_task_result("x") == "snapshot"
            assert q.get_task_progress("x") == {"children": ["child"], "pipelines": ["A"]}
            assert q.ack("x", new.lease_token)
        assert q.ack("busy", busy.lease_token)
        assert q.coordinator.active_count() == 0 and not q.has_unfinished_publications()
    finally:
        q.close()

def test_staged_replay_stops_on_missing_evidence_after_idle_expiry(queue_redis):
    from unittest.mock import patch
    from strider.queue.base import QueueConnectionError
    from strider.queue.partitioned import PartitionedQueueBackend

    q = PartitionedQueueBackend.redis(
        "missing_" + uuid.uuid4().hex, redis_client=queue_redis, num_partitions=1,
        enable_priority_fairness=False, governance=QueueGovernanceConfig(dead_letter_ttl_seconds=0.15))
    shard = q._all_shards[0]
    assert q.enqueue("x", "{}")
    lease = q.claim("first")[0]
    assert q.save_task_result("x", "saved", lease_token=lease.lease_token)[0] == "saved"
    assert q.nack("x", lease.lease_token, force_dead=True) == 2
    activate = shard.activate_staged_publish

    def lose(rid, **kwargs):
        wait_expired(queue_redis, shard)
        queue_redis.delete(shard._key_progress_result(rid))
        return activate(rid, **kwargs)

    with patch.object(shard, "activate_staged_publish", side_effect=lose):
        with pytest.raises(QueueConnectionError, match="Missing staged replay progress"):
            q.replay_dead_letter("x")
    assert not shard.claim("late")
    assert q.delete_dead_letter("x")
    assert not q.has_unfinished_publications() and not q.coordinator.active_count()
    assert q.enqueue("x", "new")
    assert q.claim("new")[0].generation != lease.generation
    q.close()

@pytest.mark.parametrize("kind", ["memory", "redis"])
@pytest.mark.parametrize("after", [False, True])
def test_cancel_replay_lost_reply_and_late_cleanup(queue_redis, kind, after):
    from unittest.mock import patch
    from strider.queue.partitioned import PartitionedQueueBackend

    opts = dict(num_partitions=1, enable_priority_fairness=False, capacity_mode="per_partition",
                governance=QueueGovernanceConfig(staged_publish_ttl_seconds=0, max_queue_size=1))
    q = (PartitionedQueueBackend.in_memory(**opts) if kind == "memory" else PartitionedQueueBackend.redis(
         "cancel_" + uuid.uuid4().hex, redis_client=queue_redis, **opts))
    shard = q._all_shards[0]
    assert q.enqueue("x", "{}")
    first = q.claim("first")[0]
    assert q.nack("x", first.lease_token, force_dead=True) == 2
    old_epoch = q.coordinator.inspect_route("x")[2]

    class Crash(BaseException):
        pass

    def cancel(request_id, **kwargs):
        assert not shard.delete_dead_letter(request_id, _expected_epoch=old_epoch)
        hook = (shard, "abort_staged_publish") if after else (q, "_release_coordinator_active")
        with patch.object(*hook, side_effect=Crash()):
            q.delete_dead_letter(request_id)

    with pytest.raises(Crash), patch.object(shard, "activate_staged_publish", side_effect=cancel):
        q.replay_dead_letter("x")
    for _ in range(2):
        q.recover_pending_publishes()
        q.reconcile_coordinator_state()
    assert not q.has_unfinished_publications() and q.coordinator.active_count() == 0
    assert not q.claim("late") and not q.is_completed("x")
    assert q.enqueue("y", "other") and q.ack("y", q.claim("other")[0].lease_token)
    assert q.enqueue("x", "new") and q.claim("next")[0].generation != first.generation
    q.close()


@pytest.mark.parametrize("lost", ["ttl", "generation", "legacy", "uncertain"])
def test_replay_rejects_loss_before_staging(queue_redis, lost):
    import json
    from strider.queue.base import QueueConnectionError
    from strider.queue.partitioned import PartitionedQueueBackend

    q = PartitionedQueueBackend.redis(
        "lost_" + uuid.uuid4().hex, redis_client=queue_redis, num_partitions=1,
        enable_priority_fairness=False, governance=QueueGovernanceConfig(progress_ttl_seconds=0.1))
    shard = q._all_shards[0]
    assert q.enqueue("x", "{}")
    token = q.claim("first")[0].lease_token
    assert q.save_task_result("x", "result", lease_token=token)[0] == "saved"
    assert q.record_pipeline_committed("x", "A", lease_token=token)
    assert q.record_child_enqueued("x", "c", lease_token=token)
    if lost == "uncertain":
        from strider.queue.base import UncertaintyRecord
        assert q.record_uncertainty("x", token, UncertaintyRecord("r", "x", "B", "key", "table", "sig", "lost"))
        assert q.resolve_uncertainty("x")
        token = q.claim("second")[0].lease_token
    assert q.nack("x", token, force_dead=True) == 2
    if lost in ("ttl", "uncertain"):
        time.sleep(0.12)
        assert not q.get_task_result("x") and not q.has_task_progress("x")
    else:
        meta = json.loads(queue_redis.hget(shard.key_meta, "x"))
        for field in (["generation"] if lost == "generation" else ["child_count", "sink_count", "has_result"]):
            meta.pop(field)
        queue_redis.hset(shard.key_meta, "x", json.dumps(meta))
    with pytest.raises(QueueConnectionError, match="Missing progress or generation"):
        q.replay_dead_letter("x")
    assert not q.claim("late") and q.has_dead_letter("x") and not q.coordinator.active_count()
    assert q.delete_dead_letter("x")
    q.close()

@pytest.mark.parametrize("kind", ["memory", "redis"])
@pytest.mark.parametrize("owner,other", [("root", ""), ("", "root")])
def test_partitioned_reservation_cannot_lend_identity(kind, owner, other, queue_redis):
    from strider.queue.partitioned import PartitionedQueueBackend
    opts = dict(num_partitions=1, enable_priority_fairness=False,
                governance=QueueGovernanceConfig(completed_tombstone_ttl_seconds=0))
    q = (PartitionedQueueBackend.in_memory(**opts) if kind == "memory" else PartitionedQueueBackend.redis(
         "reserved_" + uuid.uuid4().hex, redis_client=queue_redis, **opts))
    assert q._admit_for_enqueue("x", 0, "all", root_identity=owner)[0] == "admitted"
    assert not q.enqueue("x", "wrong", _root_identity=other)
    assert not q.claim("late")
    assert q.enqueue("x", "correct", _root_identity=owner)
    lease, = q.claim("first")
    assert lease.payload == "correct"
    assert q.ack("x", lease.lease_token)
    assert q.inspect_task_root("x")[1] == owner
    q.close()


def test_partitioned_legacy_shard_without_ack_version():
    from strider.queue.base import InMemoryLeaseQueue
    from strider.queue.partitioned import PartitionedQueueBackend

    class LegacyShard(InMemoryLeaseQueue):
        def enqueue(self, request_id, payload_json, *, priority=300, delay_seconds=0, max_retries=3,
                    _staged=False, _publish_epoch=None, _root_identity=""):
            return super().enqueue(request_id, payload_json, priority=priority, delay_seconds=delay_seconds,
                max_retries=max_retries, _staged=_staged, _publish_epoch=_publish_epoch, _root_identity=_root_identity)

    q = PartitionedQueueBackend.in_memory(num_partitions=1, enable_priority_fairness=False)
    q._partitions[0]["all"] = LegacyShard()
    assert q.enqueue("a", "{}", _root_identity="proof", _ack_version=q.root_ack_version("a", 300))
    assert q.claim("worker")[0].request_id == "a"


def test_nonstaged_partition_releases_only_its_own_batch():
    from strider.queue.base import InMemoryLeaseQueue
    from strider.queue.partitioned import PartitionedQueueBackend

    class DirectShard(InMemoryLeaseQueue):
        _supports_staged_publish = False

    cfg = QueueGovernanceConfig(completed_tombstone_ttl_seconds=0)
    shard = DirectShard(governance=cfg)
    q = PartitionedQueueBackend(lambda *_: shard, num_partitions=1, governance=cfg, enable_priority_fairness=False)
    for rid in ("a", "b"):
        assert q.enqueue(rid, "{}", _root_identity="proof:" + rid)
        assert q.ack(rid, q.claim("worker")[0].lease_token)
    q.release_root_acks({"a": "proof:a", "b": "foreign"})
    assert list(shard.iter_pending_root_ack_ids()) == list(q.iter_pending_root_ack_ids()) == ["b"]
    assert q.enqueue("a", "{}")
    assert not q.enqueue("b", "{}")
    q.release_root_acks({"b": "proof:b"})
    assert not list(shard.iter_pending_root_ack_ids()) and not list(q.iter_pending_root_ack_ids())
    assert q.enqueue("b", "{}")
