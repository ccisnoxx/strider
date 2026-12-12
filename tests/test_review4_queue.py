"""第四轮 P0：失败证据不随 payload 过期，只有同代 ACK 能生成成功。"""
import json
import os
import subprocess
import sys
import time
import uuid
from threading import Event, Thread
from unittest.mock import patch

import pytest
import redis

from strider.core.base_parser import BaseParser
from strider.core.runtime import ParserWorker, RetryConfig, RuntimeConfig, RuntimeContext
from strider.core.serialization import ParserRegistry
from strider.core.task_dispatch import InMemoryTaskDispatchStore
from strider.core.task_runtime import InMemoryTaskSource, RedisTaskSource, TaskBatchRunner
from strider.network.request import Request
from strider.queue.base import InMemoryLeaseQueue, QueueBackend, QueueConnectionError, QueueFullError, QueueGovernanceConfig, QueueState
from strider.queue.partitioned import PartitionedQueueBackend
from strider.queue.redis_lease import RedisLeaseQueue
from test_review3_stage1_queue import queue_redis  # noqa: F401


class FailingChild(BaseParser):
    def start_requests(self, task):
        yield Request("https://example.invalid/parent", request_id="parent", auto_request=False)

    def parse(self, request, response):
        if request.request_id == "parent":
            yield Request("https://example.invalid/child", request_id="child", auto_request=False)
        else:
            raise RuntimeError("child business failure")


def make_runner(queue, source, tree=None):
    return TaskBatchRunner(
        RuntimeConfig(spider_name="receipt", thread_count=1, retry=RetryConfig(max_retries=0)),
        run_id="r", queue=queue, task_source=source, dispatch_store=tree,
        parser_registry=ParserRegistry([FailingChild()]), pipelines=[], check_task_interval=0.01,
    )


def partition(kind, client, now, *, namespace=None, ttl=0.04, capacity=None):
    opts = dict(num_partitions=1, enable_priority_fairness=False,
                governance=QueueGovernanceConfig(dead_letter_ttl_seconds=ttl, max_queue_size=capacity))
    if kind == "redis":
        return PartitionedQueueBackend.redis(namespace or "review4_" + uuid.uuid4().hex,
                                              redis_client=client, **opts)
    return PartitionedQueueBackend.in_memory(clock=lambda: now[0], **opts)


def advance(kind, now, seconds=1):
    if kind == "redis":
        time.sleep(seconds)
    else:
        now[0] += seconds


@pytest.mark.parametrize("partitioned", [False, True])
@pytest.mark.parametrize("kind", ["memory", "redis"])
def test_q1_expired_dead_payload_preserves_tree_failure(kind, partitioned, queue_redis):
    now = [100.0]
    gov = QueueGovernanceConfig(dead_letter_ttl_seconds=0.04)
    if partitioned:
        q = partition(kind, queue_redis, now)
    elif kind == "redis":
        q = RedisLeaseQueue("review4_" + uuid.uuid4().hex, redis_client=queue_redis, governance=gov)
    else:
        q = InMemoryLeaseQueue(clock=lambda: now[0], governance=gov)
    src, tree = InMemoryTaskSource([{"id": "t"}]), InMemoryTaskDispatchStore()
    first = make_runner(q, src, tree)
    worker = ParserWorker("w", first.context, Event())
    try:
        first._dispatch_task_record(src.claim_tasks()[0])
        worker.process_lease(q.claim("w")[0])
        with patch.object(tree, "finish_node", side_effect=ConnectionError("tree unavailable")):
            worker.process_lease(q.claim("w")[0])
        assert src.get_state("t") == 2
        receipt = q.get_delivery_receipt("child")
        assert receipt is not None and receipt.state == QueueState.DEAD
        advance(kind, now, 0.08)
        assert q.get_request_state("child") is None
        assert q.get_delivery_receipt("child") == receipt
        recovered = make_runner(q, src, tree)
        recovered.run_blocking()
        assert src.get_state("t") == -1
        assert tree.get_node_owner("r", "child")[2] == "DEAD"
        assert recovered.result.delivery_status == "failed"
        assert recovered.result.dead == 1
        assert q.get_delivery_receipt("child") is None
    finally:
        worker._close_owned_resources()
        first._close_seed_parsers()
        first.context.close()


def _recover_redis_tree(host, port, namespace, task_id):
    client = redis.Redis(host=host, port=port)
    try:
        q = partition("redis", client, None, namespace=namespace)
        src = RedisTaskSource(namespace, redis_client=client)
        runner = make_runner(q, src)
        runner.run_blocking()
        return {"state": src.get_task_lease_state(task_id)[0],
                "delivery": runner.result.delivery_status,
                "dead": runner.result.dead,
                "receipt": q.get_delivery_receipt("child") is not None}
    finally:
        client.close()


def test_q1_real_redis_tree_recovers_in_another_process(queue_redis):
    namespace = "review4_" + uuid.uuid4().hex
    q = partition("redis", queue_redis, None, namespace=namespace)
    src = RedisTaskSource(namespace, redis_client=queue_redis)
    src.add_tasks([{"id": "t"}])
    task = src.claim_tasks()[0]
    runner = make_runner(q, src)
    worker = ParserWorker("w", runner.context, Event())
    try:
        runner._dispatch_task_record(task)
        worker.process_lease(q.claim("w")[0])
        with patch.object(runner.dispatch_store, "finish_node", side_effect=ConnectionError("one lost tree write")):
            worker.process_lease(q.claim("w")[0])
        assert q.get_delivery_receipt("child") is not None
        time.sleep(0.08)
        env = dict(os.environ, PYTHONPATH=os.pathsep.join([os.getcwd(), os.path.join(os.getcwd(), "tests")]))
        address = queue_redis.connection_pool.connection_kwargs
        code = ("import json; from test_review4_queue import _recover_redis_tree; "
                f"print(json.dumps(_recover_redis_tree({address['host']!r}, {address['port']!r}, {namespace!r}, {task.task_id!r})))")
        result = subprocess.run([sys.executable, "-c", code], env=env, capture_output=True, text=True, timeout=20)
        assert result.returncode == 0, result.stderr
        assert json.loads(result.stdout) == {"state": -1, "delivery": "failed", "dead": 1, "receipt": False}
    finally:
        worker._close_owned_resources()
        runner._close_seed_parsers()
        runner.context.close()


@pytest.mark.parametrize("kind", ["memory", "redis"])
def test_q2_accepted_replay_survives_source_ttl_and_restarts(kind, queue_redis):
    now, namespace = [100.0], "review4_" + uuid.uuid4().hex
    q = partition(kind, queue_redis, now, namespace=namespace)
    assert q.enqueue("x", "{}")
    assert q.nack("x", q.claim("w")[0].lease_token, force_dead=True) == 2
    shard = q._partitions[0]["all"]

    class Crash(BaseException):
        pass

    with patch.object(shard, "activate_staged_publish", side_effect=Crash):
        with pytest.raises(Crash):
            q.replay_dead_letter("x")
    assert q.coordinator.inspect_route("x")[1] == "P"
    advance(kind, now, 0.08)
    if kind == "redis":
        q = partition(kind, queue_redis, now, namespace=namespace)
    q.recover_pending_publishes()
    leases = q.claim("new-worker")
    assert len(leases) == 1 and leases[0].request_id == "x"
    assert q.ack("x", leases[0].lease_token)
    assert q.claim("new-worker") == []
    assert q.is_completed("x")
    assert q.coordinator.active_count() == 0
    assert not q.enqueue("x", "{}")
    assert q._partitions[0]["all"].get_acknowledged_epoch("x") is None


@pytest.mark.parametrize("kind", ["memory", "redis"])
@pytest.mark.parametrize("method", ["ack", "nack"])
def test_q2_lost_coordinator_update_distinguishes_ack_from_expired_dead(kind, method, queue_redis):
    now, namespace = [100.0], "review4_" + uuid.uuid4().hex
    q = partition(kind, queue_redis, now, namespace=namespace)
    assert q.enqueue("x", "{}")
    lease = q.claim("w")[0]
    with patch.object(q.coordinator, "release_active", side_effect=QueueConnectionError("coordinator down")):
        with pytest.raises(QueueConnectionError):
            if method == "ack":
                q.ack("x", lease.lease_token)
            else:
                q.nack("x", lease.lease_token, force_dead=True)
    advance(kind, now, 0.08)
    if kind == "redis":
        q = partition(kind, queue_redis, now, namespace=namespace)
    q.reconcile_coordinator_state()
    assert q.coordinator.active_count() == 0
    assert q.is_completed("x") == (method == "ack")
    assert q.enqueue("x", "{}") == (method == "nack")


@pytest.mark.parametrize("kind", ["memory", "redis"])
@pytest.mark.parametrize("count", [64, 65, 100])
def test_q2_reaper_page_tail_can_never_generate_ack(kind, count, queue_redis):
    now = [100.0]
    q = partition(kind, queue_redis, now, ttl=0.06)
    for i in range(count):
        assert q.enqueue(f"r{i}", "{}", max_retries=0)
    assert len(q.claim("w", count=count, lease_seconds=0.01)) == count
    advance(kind, now, 0.025)
    assert q.reap_expired(limit=count) == (0, count)
    assert q.coordinator.active_count() == max(0, count - 64)
    advance(kind, now, 0.09)
    q.reap_expired(limit=count)
    assert q.coordinator.active_count() == 0
    assert not any(q.is_completed(f"r{i}") for i in range(count))
    assert all(q.enqueue(f"r{i}", "{}") for i in range(count))


@pytest.mark.parametrize("kind", ["memory", "redis"])
def test_receipt_acknowledgement_is_fenced_against_replay_and_old_callback(kind, queue_redis):
    now = [100.0]
    q = partition(kind, queue_redis, now, ttl=None)
    assert q.enqueue("x", "{}")
    a = q.claim("a")[0]
    assert q.nack("x", a.lease_token, force_dead=True) == 2
    old = q.get_delivery_receipt("x")
    assert q.replay_dead_letter("x")
    b = q.claim("b")[0]
    assert q.nack("x", b.lease_token, force_dead=True) == 2
    current = q.get_delivery_receipt("x")
    assert old != current
    assert not q.release_delivery_receipt("x", old)
    ctx = RuntimeContext(RuntimeConfig(spider_name="receipt"), run_id="r", queue=q,
                         pipelines=[], parser_registry=ParserRegistry([]), on_task_finished=lambda *a: None)
    try:
        assert ctx.notify_task_finished("x", "dead", lease_token=a.lease_token)
        assert q.get_delivery_receipt("x") == current
        assert ctx.notify_task_finished("x", "dead", lease_token=b.lease_token)
        assert q.get_delivery_receipt("x") is None
    finally:
        ctx.close()


@pytest.mark.parametrize("kind", ["memory", "redis"])
def test_failure_receipt_waits_for_both_tree_and_coordinator(kind, queue_redis):
    now = [100.0]
    q = partition(kind, queue_redis, now)
    assert q.enqueue("x", "{}")
    lease = q.claim("w")[0]
    with patch.object(q.coordinator, "release_active", side_effect=QueueConnectionError("coordinator down")):
        with pytest.raises(QueueConnectionError):
            q.nack("x", lease.lease_token, force_dead=True)
    receipt = q.get_delivery_receipt("x")
    assert receipt.tree_pending and receipt.coordinator_pending
    assert q.release_delivery_receipt("x", receipt)
    receipt = q.get_delivery_receipt("x")
    assert not receipt.tree_pending and receipt.coordinator_pending
    advance(kind, now, 0.08)
    q.reconcile_coordinator_state()
    assert q.get_delivery_receipt("x") is None
    assert not q.is_completed("x")
    assert q.coordinator.active_count() == 0


@pytest.mark.parametrize("kind", ["memory", "redis"])
def test_q2_enqueue_retry_cannot_turn_expired_failure_into_success(kind, queue_redis):
    now = [100.0]
    q = partition(kind, queue_redis, now)
    assert q.enqueue("x", "{}")
    token = q.claim("w")[0].lease_token
    with patch.object(q.coordinator, "release_active", side_effect=QueueConnectionError("coordinator down")):
        with pytest.raises(QueueConnectionError):
            q.nack("x", token, force_dead=True)
    advance(kind, now, 0.08)
    assert q.enqueue("x", "{}")
    assert not q.is_completed("x")
    assert [l.request_id for l in q.claim("w")] == ["x"]


@pytest.mark.parametrize("kind", ["memory", "redis"])
def test_explicit_dead_deletion_cancels_staged_replay_but_retains_tree_failure(kind, queue_redis):
    now = [100.0]
    q = partition(kind, queue_redis, now, ttl=None)
    assert q.enqueue("x", "{}")
    assert q.nack("x", q.claim("w")[0].lease_token, force_dead=True) == 2
    receipt = q.get_delivery_receipt("x")
    shard = q._partitions[0]["all"]

    class Crash(BaseException):
        pass

    with patch.object(shard, "activate_staged_publish", side_effect=Crash):
        with pytest.raises(Crash):
            q.replay_dead_letter("x")
    assert q.delete_dead_letter("x")
    q.recover_pending_publishes()
    assert q.claim("w") == []
    assert not q.is_completed("x")
    assert q.coordinator.active_count() == 0
    assert q.get_delivery_receipt("x") == receipt
    assert q.release_delivery_receipt("x", receipt)
    assert q.get_delivery_receipt("x") is None


def second_partition_client(kind, queue, client, now, namespace):
    if kind == "redis":
        return partition(kind, client, now, namespace=namespace,
                         ttl=queue.governance.dead_letter_ttl_seconds,
                         capacity=queue.governance.max_queue_size)
    return PartitionedQueueBackend(
        lambda index, band: queue._partitions[index][band],
        num_partitions=1, enable_priority_fairness=False,
        coordinator=queue.coordinator, governance=queue.governance,
    )


def age_publications(kind, queue, client, now):
    if kind == "memory":
        now[0] += 310
        return
    server_now = queue.coordinator.now()
    expired_at = server_now - 310
    shard = queue._partitions[0]["all"]
    writes = client.pipeline(transaction=True)
    for raw_id, raw in client.hgetall(shard.key_staged).items():
        data = json.loads(raw)
        data["staged_at"] = expired_at
        writes.hset(shard.key_staged, raw_id, json.dumps(data))
        writes.zadd(shard.key_staged_ts, {raw_id: expired_at})
    for raw_id, raw in client.hgetall(queue.coordinator.key_route).items():
        parts = raw.decode().split(":")
        parts[2] = str(expired_at)
        writes.hset(queue.coordinator.key_route, raw_id, ":".join(parts))
        if parts[3] in ("R", "L"):
            writes.zadd(queue.coordinator.key_reserved, {raw_id: expired_at})
    writes.execute()


@pytest.mark.parametrize("kind", ["memory", "redis"])
@pytest.mark.parametrize("count", [63, 64, 65, 127, 128, 129])
@pytest.mark.parametrize("recover_first", [False, True])
def test_q3_expired_staged_pages_are_recovered_not_deleted(kind, count, recover_first, queue_redis):
    now, namespace = [100.0], "review4_" + uuid.uuid4().hex
    producer = partition(kind, queue_redis, now, namespace=namespace, ttl=None)
    ids = [f"r{i}" for i in range(count)]
    with patch.object(producer.coordinator, "confirm_published", side_effect=QueueConnectionError("confirmation unavailable")):
        for rid in ids:
            with pytest.raises(QueueConnectionError):
                producer.enqueue(rid, "{}")
    age_publications(kind, producer, queue_redis, now)
    consumer = second_partition_client(kind, producer, queue_redis, now, namespace)
    if recover_first:
        consumer.recover_pending_publishes()
    consumer.reap_expired()
    # Each pass is intentionally bounded; retries must retain any tail page.
    for _ in range(3):
        consumer.recover_pending_publishes()
    leases = consumer.claim("consumer", count=count)
    assert {lease.request_id for lease in leases} == set(ids)
    assert consumer.claim("consumer") == []
    assert consumer._partitions[0]["all"].list_expired_staged_publishes(max_age_seconds=1) == []
    for lease in leases:
        assert consumer.ack(lease.request_id, lease.lease_token)
    assert consumer.coordinator.active_count() == 0


@pytest.mark.parametrize("kind", ["memory", "redis"])
def test_q3_cleanup_recovers_complete_replay_reservation(kind, queue_redis):
    now, namespace = [100.0], "review4_" + uuid.uuid4().hex
    producer = partition(kind, queue_redis, now, namespace=namespace, ttl=None)
    assert producer.enqueue("x", "{}")
    assert producer.nack("x", producer.claim("w")[0].lease_token, force_dead=True) == 2
    with patch.object(producer.coordinator, "confirm_published", side_effect=QueueConnectionError("confirmation unavailable")):
        with pytest.raises(QueueConnectionError):
            producer.replay_dead_letter("x")
    assert producer.coordinator.inspect_route("x")[1] == "L"
    age_publications(kind, producer, queue_redis, now)
    consumer = second_partition_client(kind, producer, queue_redis, now, namespace)
    consumer._reconcile_expired_staged_publishes(staged_ttl=300)
    leases = consumer.claim("consumer")
    assert [lease.request_id for lease in leases] == ["x"]
    assert consumer.ack("x", leases[0].lease_token)
    assert consumer.coordinator.active_count() == 0


@pytest.mark.parametrize("kind", ["memory", "redis"])
def test_q4_stale_same_epoch_L_cleanup_cannot_release_P_capacity(kind, queue_redis):
    now, namespace = [100.0], "review4_" + uuid.uuid4().hex
    producer = partition(kind, queue_redis, now, namespace=namespace, ttl=None, capacity=1)
    cleaner = second_partition_client(kind, producer, queue_redis, now, namespace)
    assert producer.enqueue("x", "{}")
    assert producer.nack("x", producer.claim("w")[0].lease_token, force_dead=True) == 2
    shard = producer._partitions[0]["all"]
    original_replay = shard.replay_dead_letter
    original_release = cleaner.coordinator.release_active
    started, finish = Event(), Event()
    errors, observed = [], []

    def held_release(*args, **kwargs):
        assert kwargs["expected_state"] == "L"
        started.set()
        assert finish.wait(5)
        observed.append(cleaner.coordinator.inspect_route("x")[1])
        return original_release(*args, **kwargs)

    def cleanup():
        try:
            cleaner.reconcile_coordinator_state()
        except BaseException as error:
            errors.append(error)

    thread = Thread(target=cleanup)

    def paused_replay(*args, **kwargs):
        if kind == "redis":
            info = producer.coordinator.inspect_route("x")
            ts = producer.coordinator.now() - 61
            queue_redis.hset(producer.coordinator.key_route, "x", f"0:all:{ts}:L:{info[2]}")
            queue_redis.zadd(producer.coordinator.key_reserved, {"x": ts})
        else:
            now[0] += 61
        thread.start()
        assert started.wait(5)
        return original_replay(*args, **kwargs)

    try:
        with patch.object(cleaner.coordinator, "release_active", side_effect=held_release), \
             patch.object(shard, "replay_dead_letter", side_effect=paused_replay):
            assert producer.replay_dead_letter("x")
            finish.set()
            thread.join(timeout=5)
        assert not thread.is_alive() and not errors
        assert observed == ["P"]
        assert producer.stats().active == cleaner.coordinator.active_count() == 1
        with pytest.raises(QueueFullError):
            cleaner.enqueue("y", "{}")
        leases = cleaner.claim("consumer", count=2)
        assert [lease.request_id for lease in leases] == ["x"]
        assert cleaner.ack("x", leases[0].lease_token)
    finally:
        finish.set()
        if thread.is_alive():
            thread.join(timeout=5)


@pytest.mark.parametrize("kind", ["memory", "redis"])
@pytest.mark.parametrize("first_reader", ["tree", "coordinator"])
def test_receipt_readers_can_share_the_same_original_snapshot(kind, first_reader, queue_redis):
    now = [100.0]
    q = partition(kind, queue_redis, now, ttl=None)
    assert q.enqueue("x", "{}")
    with patch.object(q.coordinator, "release_active", side_effect=QueueConnectionError("coordinator unavailable")):
        with pytest.raises(QueueConnectionError):
            q.nack("x", q.claim("w")[0].lease_token, force_dead=True)
    receipt = q.get_delivery_receipt("x")
    assert receipt.tree_pending and receipt.coordinator_pending
    shard = q._partitions[0]["all"]
    calls = {"tree": shard.release_delivery_receipt, "coordinator": shard.release_coordinator_failure}
    assert calls[first_reader]("x", receipt)
    assert q.get_delivery_receipt("x") is not None
    other_reader = "coordinator" if first_reader == "tree" else "tree"
    assert calls[other_reader]("x", receipt)
    assert q.get_delivery_receipt("x") is None


@pytest.mark.parametrize("kind", ["memory", "redis"])
@pytest.mark.parametrize("old_state", ["R", "L"])
def test_release_compares_same_epoch_state_atomically(kind, old_state, queue_redis):
    now, namespace = [100.0], "review4_" + uuid.uuid4().hex
    producer = partition(kind, queue_redis, now, namespace=namespace, ttl=None, capacity=1)
    consumer = second_partition_client(kind, producer, queue_redis, now, namespace)
    shard = producer._partitions[0]["all"]
    if old_state == "R":
        reserved = producer.coordinator.admit_and_register(
            "x", 0, "all", max_queue_size=1, strict_global=True, completed_ttl=86400)
        assert reserved.status == "admitted"
        assert shard.enqueue("x", "{}", _publish_epoch=reserved.epoch, _staged=True)
    else:
        assert producer.enqueue("x", "{}")
        assert producer.nack("x", producer.claim("w")[0].lease_token, force_dead=True) == 2
        reserved = producer.coordinator.re_admit_active_with_epoch(
            "x", partition=0, band="all", max_queue_size=1, strict_global=True)
        assert reserved.status == "admitted"
        assert shard.replay_dead_letter("x", _publish_epoch=reserved.epoch, _staged=True)
    assert producer.coordinator.inspect_route("x")[1] == old_state
    consumer.recover_pending_publishes()
    assert consumer.coordinator.inspect_route("x")[1:3] == ("P", reserved.epoch)
    assert not producer.coordinator.release_active(
        "x", remove_route=True, expected_epoch=reserved.epoch, expected_state=old_state)
    assert producer.stats().active == consumer.coordinator.active_count() == 1
    with pytest.raises(QueueFullError):
        producer.enqueue("y", "{}")
    lease = consumer.claim("w")[0]
    assert lease.request_id == "x" and consumer.ack("x", lease.lease_token)


@pytest.mark.parametrize("duck_type", [False, True])
def test_legacy_custom_queue_keeps_original_nonstaged_calls(duck_type):
    class LegacyShard(object if duck_type else QueueBackend):
        """An existing adapter implements only its original queue contract."""
        def __init__(self):
            self.inner = InMemoryLeaseQueue()

        @property
        def capabilities(self):
            return self.inner.capabilities

        def enqueue(self, *args, **kwargs):
            return self.inner.enqueue(*args, **kwargs)

        def claim(self, *args, **kwargs):
            return self.inner.claim(*args, **kwargs)

        def renew(self, *args, **kwargs):
            return self.inner.renew(*args, **kwargs)

        def ack(self, *args, **kwargs):
            return self.inner.ack(*args, **kwargs)

        def nack(self, *args, **kwargs):
            return self.inner.nack(*args, **kwargs)

        def reap_expired(self, *args, **kwargs):
            return self.inner.reap_expired(*args, **kwargs)

        def stats(self):
            return self.inner.stats()

        def get_dead_letters(self, *args, **kwargs):
            return self.inner.get_dead_letters(*args, **kwargs)

        def get_request_state(self, request_id):
            return self.inner.get_request_state(request_id)

        def inspect_shard_state(self, request_id):
            return self.inner.inspect_shard_state(request_id)

    queue = PartitionedQueueBackend(lambda *args: LegacyShard(), num_partitions=1,
                                     enable_priority_fairness=False)
    assert queue.enqueue("x", "{}")
    assert not queue.enqueue("x", "{}")
    x = queue.claim("w")[0]
    assert queue.renew("x", x.lease_token)
    assert queue.ack("x", x.lease_token)
    assert queue.is_completed("x")
    assert queue.enqueue("y", "{}")
    y = queue.claim("w")[0]
    assert queue.nack("y", y.lease_token, force_dead=True) == 2
    assert queue.get_request_state("y") == QueueState.DEAD
    assert queue.coordinator.active_count() == 0
    assert queue.get_delivery_receipt("y") is None
