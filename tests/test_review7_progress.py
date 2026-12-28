"""第七轮。回放激活以后的消费必须一次取得完整的同代证据。"""

import os
import threading
import time
import uuid
from unittest.mock import patch

import pytest

from test_review3_stage1_queue import queue_redis  # noqa: F401
from test_review6_results import Resume, worker_result
from strider.core.base_parser import BaseParser
from strider.core.runtime import ParserWorker, RetryConfig, RuntimeConfig, RuntimeContext
from strider.core.serialization import ParserRegistry
from strider.network.item import Item
from strider.network.request import Request
from strider.pipelines import BasePipeline
from strider.queue.base import InMemoryLeaseQueue, QueueGovernanceConfig, QueueState
from strider.queue.partitioned import PartitionedQueueBackend
from strider.queue.redis_lease import RedisLeaseQueue


@pytest.fixture(scope="module")
def progress_client(request):
    url = os.environ.get("STRIDER_REDIS_CLUSTER_URL")
    if url:
        import redis

        with redis.RedisCluster.from_url(url, decode_responses=True) as client:
            yield client
    else:
        yield request.getfixturevalue("queue_redis")


def expire(client, key):
    assert client.pexpire(key, 35)
    assert 0 < client.pttl(key) <= 35
    deadline = time.monotonic() + 2
    while client.exists(key):
        assert time.monotonic() < deadline
        time.sleep(0.005)
    assert client.pttl(key) == -2


@pytest.mark.parametrize("reset", [True, False])
@pytest.mark.parametrize(
    "kind,with_child,loss",
    [
        (kind, child, loss)
        for kind in ("memory", "redis", "partitioned")
        for child in (False, True)
        for loss in (
            "after",
            "none",
            "result",
            "children",
            "sinks",
            "ttl_result",
            "ttl_children",
            "ttl_sinks",
            "legacy",
        )
        if (child or "children" not in loss) and (kind != "memory" or not loss.startswith(("ttl_", "legacy")))
    ],
)
def test_replay_consumes_one_generation(progress_client, kind, reset, with_child, loss):
    client = progress_client
    name = "read7_" + uuid.uuid4().hex
    config = QueueGovernanceConfig(
        progress_ttl_seconds=0.4, dead_letter_ttl_seconds=60, completed_tombstone_ttl_seconds=0
    )
    if kind == "memory":
        q = InMemoryLeaseQueue(governance=config)
    elif kind == "redis":
        q = RedisLeaseQueue(name, redis_client=client, governance=config)
    else:
        q = PartitionedQueueBackend.redis(
            name, redis_client=client, num_partitions=1, enable_priority_fairness=False, governance=config
        )
    physical = q._all_shards[0] if kind == "partitioned" else q
    parsed, writes, crossed = [], [], []

    class Parser(BaseParser):
        def parse(self, request, response):
            parsed.append(request.request_id)
            if request.request_id == "x":
                if with_child:
                    yield Request("https://example.invalid/c", request_id="c", auto_request=False)
                row = Item(value=1)
                row.table_name = "products"
                yield row

    class Target(BasePipeline):
        def __init__(self, label):
            self.pipeline_id = label

        def save_items(self, table, rows):
            writes.append(self.pipeline_id)
            return self.pipeline_id != "B" or len(writes) > 2

    def remove(field, ttl):
        if kind == "memory":
            getattr(physical, "_progress_" + field).pop("x")
            return
        key = getattr(physical, "_key_progress_" + field)("x")
        if ttl:
            expire(client, key)
        else:
            assert client.delete(key) == 1

    def context():
        return RuntimeContext(
            RuntimeConfig(spider_name=name, thread_count=1, retry=RetryConfig(max_retries=0)),
            run_id="r",
            queue=q,
            parser_registry=ParserRegistry([Parser()]),
            pipelines=[Target("A"), Target("B")],
        )

    q.enqueue_request(
        Request("https://example.invalid/x", parser_name="Parser", auto_request=False),
        request_id="x",
        run_id="r",
        max_retries=0,
    )
    ctx = context()
    worker = ParserWorker("worker", ctx, threading.Event())
    try:
        (first,) = q.claim("first")
        worker.process_lease(first)
        if with_child:
            worker.process_lease(q.claim("child")[0])
    finally:
        worker._close_owned_resources()
        ctx.close()
    assert writes == ["A", "B"] and q.get_request_state("x") == QueueState.DEAD
    assert q.replay_dead_letter("x", reset_attempts=reset)
    assert q.get_task_result("x") and len(q.get_task_progress("x")["pipelines"]) == 1
    if loss == "legacy":
        import json

        meta = json.loads(client.hget(physical.key_meta, "x"))
        for field in ("child_count", "sink_count", "has_result"):
            meta.pop(field)
        client.hset(physical.key_meta, "x", json.dumps(meta))
        remove("sinks", False)
    elif loss not in ("after", "none"):
        remove(loss.removeprefix("ttl_"), loss.startswith("ttl_"))

    read = q.read_task_recovery

    def pause(*args, **kwargs):
        data = read(*args, **kwargs)
        if loss == "after" and not crossed:
            remove("sinks", True)
            crossed.append(True)
        return data

    with patch.object(q, "read_task_recovery", side_effect=pause):
        code, _, _, result = worker_result(Resume(context()))
    assert parsed == (["x", "c"] if with_child else ["x"])
    if loss in ("after", "none"):
        assert bool(crossed) == (loss == "after")
        assert writes == ["A", "B", "B"] and code == 0 and result["delivery_status"] == "complete"
        assert not q.stats().active and not q.stats().dead
    else:
        assert writes == ["A", "B"] and code != 0 and result["delivery_status"] != "complete"
        assert q.get_request_state("x") == QueueState.DEAD
        assert "recovery" in q.get_dead_letters()[0].last_error.lower()


@pytest.mark.parametrize("field", ["sink_count", "child_count", "has_result"])
def test_uncertain_replay_keeps_unverified_progress(progress_client, field):
    import json
    from strider.queue.base import QueueConnectionError
    from test_review6_results import enqueue, park_unknown

    q = PartitionedQueueBackend.redis(
        "park7_" + uuid.uuid4().hex,
        redis_client=progress_client,
        num_partitions=1,
        enable_priority_fairness=False,
    )
    (shard,) = q._all_shards
    enqueue(q, "x")
    (lease,) = q.claim("original")
    assert q.save_task_result("x", "snapshot", lease_token=lease.lease_token)[0] == "saved"
    assert q.record_pipeline_committed("x", "A", lease_token=lease.lease_token)
    park_unknown(q, lease)
    meta = json.loads(progress_client.hget(shard.key_meta, "x"))
    del meta[field]
    progress_client.hset(shard.key_meta, "x", json.dumps(meta))
    if field == "sink_count":
        expire(progress_client, shard._key_progress_sinks("x"))
    for _ in range(2):
        with pytest.raises(QueueConnectionError, match="progress"):
            q.resolve_uncertainty("x", action="replay")
        assert q.get_request_state("x") == QueueState.UNCERTAIN
        assert q.get_task_result("x") == "snapshot" and not q.coordinator.active_count()
        assert not q.claim("reader")


@pytest.mark.parametrize("memory", [True, False])
@pytest.mark.parametrize("operation", ["reset", "missing_meta", "append"])
def test_partial_progress_never_becomes_empty(progress_client, memory, operation):
    from strider.core.exceptions import TaskResultConflictError
    from strider.queue.base import QueueResetConflictError

    q = (
        InMemoryLeaseQueue()
        if memory
        else RedisLeaseQueue("lost7_" + uuid.uuid4().hex, redis_client=progress_client)
    )
    assert q.enqueue("x", "{}")
    (lease,) = q.claim("one")
    opts = {"lease_token": lease.lease_token}
    assert q.save_task_result("x", "snapshot", **opts)[0] == "saved"
    assert q.record_pipeline_committed("x", "A", **opts)
    if operation != "append":
        assert q.record_child_enqueued("x", "child", **opts)
    field = "children" if operation != "append" else "sinks"
    if memory:
        getattr(q, "_progress_" + field).pop("x")
    else:
        expire(progress_client, getattr(q, "_key_progress_" + field)("x"))
    if operation == "missing_meta":
        if memory:
            q._meta.pop("x")
        else:
            progress_client.hdel(q.key_meta, "x")
    if operation != "append":
        with pytest.raises(QueueResetConflictError):
            q.reset_task_progress("x", **opts)
        assert q.get_task_result("x") == "snapshot" and q.get_task_progress("x")["pipelines"] == ["A"]
    else:
        assert q.record_pipeline_committed("x", "B", **opts)
    if operation == "missing_meta":
        return
    assert q.nack("x", lease.lease_token, delay_seconds=0) == 1
    (takeover,) = q.claim("two")
    assert q.read_task_recovery(lease) is None
    with pytest.raises(TaskResultConflictError, match="recovery"):
        q.read_task_recovery(takeover)


@pytest.mark.parametrize("reset", [True, False])
def test_direct_replay_cannot_disguise_legacy_retry(progress_client, reset):
    import json
    from strider.queue.base import QueueConnectionError

    q = RedisLeaseQueue("legacy7_" + uuid.uuid4().hex, redis_client=progress_client)
    assert q.enqueue("x", "{}")
    token = q.claim("first")[0].lease_token
    assert q.record_pipeline_committed("x", "A", lease_token=token)
    assert q.nack("x", token, force_dead=True) == 2
    meta = json.loads(progress_client.hget(q.key_meta, "x"))
    for field in ("generation", "child_count", "sink_count", "has_result"):
        meta.pop(field)
    progress_client.hset(q.key_meta, "x", json.dumps(meta))
    expire(progress_client, q._key_progress_sinks("x"))
    with pytest.raises(QueueConnectionError, match="progress"):
        q.replay_dead_letter("x", reset_attempts=reset)
    assert q.has_dead_letter("x") and not q.claim("retry")


def test_claim_with_no_metadata_blocks_parser(progress_client):
    from test_review6_results import enqueue, resume

    q = RedisLeaseQueue("meta7_" + uuid.uuid4().hex, redis_client=progress_client)
    enqueue(q, "x")
    assert progress_client.hdel(q.key_meta, "x") == 1
    with patch("test_review6_results.Parser.parse", return_value=[]) as parse:
        code, _, _, result = worker_result(resume(q))
    assert not parse.called and code != 0 and result["delivery_status"] == "failed"
    assert q.has_dead_letter("x") and "recovery" in q.get_dead_letters()[0].last_error.lower()


def test_legacy_missing_attempts_is_not_a_first_claim(progress_client):
    import json
    from test_review6_results import enqueue, resume

    q = RedisLeaseQueue("legacy7_" + uuid.uuid4().hex, redis_client=progress_client)
    enqueue(q, "x")
    meta = json.loads(progress_client.hget(q.key_meta, "x"))
    for field in ("generation", "child_count", "sink_count", "has_result", "attempts"):
        meta.pop(field)
    progress_client.hset(q.key_meta, "x", json.dumps(meta))
    with patch("test_review6_results.Parser.parse", return_value=[]) as parse:
        code, _, _, result = worker_result(resume(q))
    assert not parse.called and code != 0 and result["delivery_status"] == "failed"
    assert "recovery" in q.get_dead_letters()[0].last_error.lower()
