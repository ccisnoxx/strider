"""原签名队列在领取边界转换 Lease。结果是否齐全由物理队列核实。"""
from dataclasses import asdict, replace
import json
from unittest.mock import patch
import uuid

import pytest

from strider.queue.base import InMemoryLeaseQueue, Lease
from strider.queue.partitioned import PartitionedQueueBackend
from strider.queue.redis_lease import RedisLeaseQueue
from test_review6_dedup import (
    BeforeAck, enqueue_filtered, expire_history, filtered_context, filtered_history, process_once,
)
from test_review6_results import Resume, worker_result
from test_review7_progress import expire, progress_client, queue_redis  # noqa: F401


def adapt(lease, mode):
    if mode == "direct":
        return lease
    if mode == "replace":
        return replace(lease)
    if mode == "priority":
        return replace(lease, priority=lease.priority + 1)
    data = asdict(lease)
    if mode == "legacy":
        data.pop("result_expected", None)
    return Lease(**data)


@pytest.mark.parametrize("backend", ["memory", "redis", "partitioned"])
@pytest.mark.parametrize("mode", ["direct", "replace", "priority", "dict", "legacy"])
@pytest.mark.parametrize("case", ["expired", "between", "valid", "fresh"])
def test_copy_recovery(progress_client, backend, mode, case):
    client = progress_client
    ns = "copy7_" + uuid.uuid4().hex
    observed, writes, parses = [], [], []
    history = filtered_history(client)

    def physical(queue):
        if backend != "partitioned":
            return queue
        shard, = [s for s in queue._all_shards if client.hexists(s.key_meta, "x")]
        return shard

    def drop_result(queue):
        if backend == "memory":
            # 内存队列没有独立 TTL，模拟结果丢失并保留元数据。
            queue._progress_result.pop("x")
        else:
            expire(client, physical(queue)._key_progress_result("x"))

    class Adapter:
        transform = False

        def claim(self, worker_id, *, lease_seconds=60.0, count=1):
            leases = super().claim(worker_id, lease_seconds=lease_seconds, count=count)
            if not self.transform:
                return leases
            returned = []
            for original in leases:
                if backend != "memory":
                    wire = json.loads(client.hget(physical(self).key_lease, original.request_id))
                    assert "result_expected" not in wire and wire["generation"] == original.generation
                current = adapt(original, mode)
                assert self.renew(current.request_id, current.lease_token, lease_seconds=lease_seconds)
                if case == "between":
                    drop_result(self)
                observed.append((original.result_expected, current.result_expected, current.attempt))
                returned.append(current)
            return returned

    class Memory(Adapter, InMemoryLeaseQueue):
        pass

    class Redis(Adapter, RedisLeaseQueue):
        pass

    class Partitions(Adapter, PartitionedQueueBackend):
        pass

    memory = Memory()

    def reopen():
        if backend == "memory":
            return memory
        if backend == "redis":
            return Redis(ns, redis_client=client)
        return Partitions.redis(ns, redis_client=client, num_partitions=2)

    def context(q):
        return filtered_context(q, history, [1, 1, 1], writes, parses, full=True, queue_id=ns)

    # 复制协议失败时先在主线程报错，不让旧 Worker 循环重试领取。
    adapt(Lease("probe", "worker", "tok", "try", 1, 10, 1, "{}"), mode)
    q = reopen()
    enqueue_filtered(q)
    fresh = case == "fresh"
    missing = case in ("expired", "between")
    if not fresh:
        first, = q.claim("first")
        with patch.object(q, "ack", side_effect=BeforeAck), pytest.raises(BeforeAck):
            process_once(context(q), first)
        assert json.loads(q.get_task_result("x"))["item_dedup_decisions"] == "000"
        assert q.nack("x", first.lease_token, delay_seconds=0) == 1
        if case == "expired":
            drop_result(q)
    expire_history(client, history)
    acked = 0
    with patch.object(history, "get_many", wraps=history.get_many) as query, \
            patch.object(history, "add", wraps=history.add) as add:
        for _ in range(2):
            q = reopen()
            q.transform = True
            with patch.object(q, "ack", wraps=q.ack) as ack:
                code, _, _, result = worker_result(Resume(context(q)))
            acked += ack.call_count
            assert (code, result["dead"], result["succeeded"]) == (int(missing), int(missing), int(not missing))
            assert result["delivery_status"] == ("failed" if missing else "complete")
            assert (query.call_count, add.call_count, writes) == (int(fresh), int(fresh), [{"id": 1}] if fresh else [])
    assert acked == int(not missing) and parses == [(1, 1, 1)]
    if missing:
        assert "TaskResult" in q.get_dead_letters()[0].last_error
    # 内存队列仅依靠锁内元数据。Redis 另有领取提示，旧字典可省略。
    hinted = backend != "memory" and not fresh
    assert observed == [(hinted, hinted and mode != "legacy", 1 if fresh else 2)]


@pytest.mark.parametrize("backend", ["memory", "redis", "partitioned"])
def test_copied_lease_does_not_replace_current_token_or_generation(progress_client, backend):
    from strider.core.exceptions import TaskResultConflictError

    name = "identity7_" + uuid.uuid4().hex
    if backend == "memory":
        q = InMemoryLeaseQueue()
    elif backend == "redis":
        q = RedisLeaseQueue(name, redis_client=progress_client)
    else:
        q = PartitionedQueueBackend.redis(name, num_partitions=2, redis_client=progress_client)
    enqueue_filtered(q)
    first, = q.claim("before")
    assert q.nack("x", first.lease_token, delay_seconds=0) == 1
    current, = q.claim("after")
    assert q.read_task_recovery(replace(first)) is None
    assert not q.renew("x", first.lease_token) and not q.ack("x", first.lease_token)
    with pytest.raises(TaskResultConflictError, match="generation"):
        q.read_task_recovery(replace(current, generation="different"))
    assert q.ack("x", current.lease_token)
    q.close()


@pytest.mark.parametrize("case", ["unsupported", "old_read", "input"])
def test_old_backend_recovery_boundaries(progress_client, case):
    from strider.queue.base import QueueBackend

    class Legacy(InMemoryLeaseQueue):
        # 旧扩展只有分步读取。其声明的持久化能力决定是否允许依赖保存结果。
        read_task_recovery = QueueBackend.read_task_recovery

        def claim(self, worker_id, *, lease_seconds=60.0, count=1):
            result = []
            for lease in super().claim(worker_id, lease_seconds=lease_seconds, count=count):
                if lease.attempt > 1 and case == "input":
                    result.append(replace(lease, payload=lease.payload.replace("/item", "/changed")))
                else:
                    result.append(Lease(**asdict(lease)))
            return result

    q = Legacy()
    if case == "unsupported":
        q._CAPABILITIES = replace(q.capabilities, durable_task_result=False)
    enqueue_filtered(q)
    history, parses, writes = filtered_history(progress_client), [], []

    def context():
        return filtered_context(q, history, [1], writes, parses, full=True,
                                allow_degraded_queue_capabilities=case == "unsupported")

    if case != "unsupported":
        lease, = q.claim("first")
        with patch.object(q, "ack", side_effect=BeforeAck), pytest.raises(BeforeAck):
            process_once(context(), lease)
        assert q.nack("x", lease.lease_token, delay_seconds=0) == 1
        expire_history(progress_client, history)
    with patch.object(q, "ack", wraps=q.ack) as ack:
        code, _, _, result = worker_result(Resume(context()))
    success = case == "old_read"
    assert code == int(not success) and result["succeeded"] == int(success)
    assert not writes and ack.call_count == int(success) and parses == [(1,)]
    if not success:
        error = q.get_dead_letters()[0].last_error
        assert ("durable_task_result" if case == "unsupported" else "input or generation mismatch") in error
