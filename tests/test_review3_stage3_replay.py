"""R3: 大结果重放保持首次去重选择，并保留真实内容冲突检测。"""
import threading
import uuid
from unittest.mock import patch

import pytest

from test_review2_stage2_fixes import local_redis_stage2  # noqa: F401
from strider.core.base_parser import BaseParser
from strider.core.runtime import (
    ParserWorker, PipelineConfig, RetryConfig, RuntimeConfig, RuntimeContext,
    _InMemoryItemDedup,
)
from strider.core.serialization import ParserRegistry, safe_loads
from strider.dedup.redis_item_dedup import RedisItemDedup
from strider.network.item import Item
from strider.network.request import Request
from strider.pipelines import BasePipeline
from strider.pipelines.sink_router import normalize_items_into_buckets
from strider.queue.base import InMemoryLeaseQueue, QueueConnectionError, TaskResult
from strider.queue.redis_lease import RedisLeaseQueue


@pytest.fixture(params=["memory", "redis"])
def replay_backend(request):
    if request.param == "memory":
        return InMemoryLeaseQueue(), _InMemoryItemDedup()
    client = request.getfixturevalue("local_redis_stage2")
    namespace = "r3_replay_" + uuid.uuid4().hex
    return (RedisLeaseQueue(namespace, redis_client=client),
            RedisItemDedup(namespace=namespace, redis_client=client))


class Product(Item):
    __table_name__ = "products"
    __unique_key__ = ["id"]


@pytest.mark.parametrize("change", [None, "accepted", "rejected", "count"])
def test_large_result_reclaim_reuses_selection_and_detects_content_change(replay_backend, change):
    queue, dedup = replay_backend
    rows, parsed, hooks = [], [], []

    class RecordedProduct(Product):
        __table_name__ = "products"
        __unique_key__ = ["id"]

        def pre_to_db(self):
            hooks.append(self.id)

    class Parser(BaseParser):
        def parse(self, request, response):
            parsed.append(1)
            retry = len(parsed) > 1
            yield RecordedProduct(id=1, title="a" * 540000 + ("changed" if retry and change == "accepted" else ""))
            if not (retry and change == "count"):
                yield RecordedProduct(id=2, title="changed" if retry and change == "rejected" else "old")
            yield RecordedProduct(id=1, title="a" * 540000 + ("changed" if retry and change == "accepted" else ""))

    class Sink(BasePipeline):
        pipeline_id = "sink"

        def save_items(self, table, items):
            rows.extend(row["id"] for row in items)
            return True

    # Item 2 was delivered by another task before this parse.
    buckets, _, _ = normalize_items_into_buckets([Product(id=2, title="old")], item_dedup=dedup)
    dedup.add(buckets[0]["fingerprints"], skip_check=True)
    cfg = RuntimeConfig(spider_name="r3", thread_count=1,
                        pipeline=PipelineConfig(enable_item_dedup=True),
                        retry=RetryConfig(max_retries=2, retry_delay_seconds=0))
    registry = ParserRegistry([Parser()])
    contexts = []
    workers = []
    try:
        first = RuntimeContext(cfg, queue=queue, run_id="run", parser_registry=registry,
                               pipelines=[Sink()], item_dedup=dedup)
        contexts.append(first)
        queue.enqueue_request(Request("https://example.invalid/x", parser_name="Parser", auto_request=False),
                              request_id="x", run_id="run")
        worker = ParserWorker("first", first, threading.Event())
        workers.append(worker)
        with patch.object(queue, "ack", side_effect=QueueConnectionError("before ACK")):
            worker.process_lease(queue.claim("first")[0])
        raw = queue.get_task_result("x")
        saved = TaskResult.from_dict(safe_loads(raw, allow_legacy_literal=False))
        assert not saved.replayable and saved.item_events == ()
        assert saved.item_dedup_decisions == "100"
        assert len(saved.raw_item_digest) == 64
        assert len(raw.encode("utf-8")) < 2000
        assert rows == [1]

        # A new RuntimeContext must consume persisted choices, not producer-local state.
        second = RuntimeContext(cfg, queue=queue, run_id="run", parser_registry=registry,
                                pipelines=[Sink()], item_dedup=dedup)
        contexts.append(second)
        worker2 = ParserWorker("second", second, threading.Event())
        workers.append(worker2)
        worker2.process_lease(queue.claim("second")[0])
        assert rows == [1]
        assert len(parsed) == 2
        assert len(hooks) == (3 if change == "count" else 6)
        if change is None:
            assert queue.is_completed("x")
            assert queue.stats().dead == 0
        else:
            dead = queue.get_dead_letters()
            assert len(dead) == 1
            assert "TaskResultConflictError" in dead[0].last_error
    finally:
        for worker in workers:
            worker._close_owned_resources()
        for ctx in contexts:
            ctx.close()


def test_legacy_task_result_has_no_selection_metadata():
    legacy = TaskResult.from_dict({"result_id": "r", "request_id": "x", "payload_digest": "d"})
    assert legacy.raw_item_digest == legacy.item_dedup_decisions == ""
    assert TaskResult.from_dict(legacy.to_dict()) == legacy


@pytest.mark.parametrize("size,enable_dedup,expected_parses", [(3, True, 1), (540000, False, 2), (540000, True, 2)])
def test_ack_retry_writes_exactly_once_for_small_large_and_unfiltered_outputs(
    replay_backend, size, enable_dedup, expected_parses,
):
    queue, dedup = replay_backend
    rows, parsed = [], []

    class Parser(BaseParser):
        def parse(self, request, response):
            parsed.append(1)
            yield Product(id=1, title="x" * size)

    class Sink(BasePipeline):
        pipeline_id = "sink"

        def save_items(self, table, items):
            rows.extend(row["id"] for row in items)
            return True

    cfg = RuntimeConfig(spider_name="ack_retry", thread_count=1,
                        retry=RetryConfig(max_retries=2, retry_delay_seconds=0),
                        pipeline=PipelineConfig(enable_item_dedup=enable_dedup))
    ctx = RuntimeContext(cfg, queue=queue, run_id="run", pipelines=[Sink()],
                         parser_registry=ParserRegistry([Parser()]),
                         item_dedup=dedup if enable_dedup else None)
    worker = ParserWorker("w", ctx, threading.Event())
    try:
        queue.enqueue_request(Request("https://example.invalid/x", parser_name="Parser", auto_request=False),
                              request_id="x", run_id="run")
        with patch.object(queue, "ack", side_effect=QueueConnectionError("before ACK")):
            worker.process_lease(queue.claim("w")[0])
        worker.process_lease(queue.claim("w")[0])
        assert rows == [1]
        assert len(parsed) == expected_parses
        assert queue.is_completed("x")
        assert queue.stats().dead == 0
    finally:
        worker._close_owned_resources()
        ctx.close()


def test_partial_chunks_resume_without_rewriting_committed_chunk():
    queue = InMemoryLeaseQueue()
    rows, parsed, second_attempts = [], [], []

    class Parser(BaseParser):
        def parse(self, request, response):
            parsed.append(1)
            yield Product(id=1, title="x" * 540000)
            yield Product(id=2, title="second")

    class Sink(BasePipeline):
        pipeline_id = "sink"

        def save_items(self, table, items):
            if items[0]["id"] == 2:
                second_attempts.append(1)
                if len(second_attempts) == 1:
                    raise RuntimeError("second chunk rejected before write")
            rows.extend(row["id"] for row in items)
            return True

    cfg = RuntimeConfig(spider_name="chunk_retry", thread_count=1,
                        retry=RetryConfig(max_retries=2, retry_delay_seconds=0),
                        pipeline=PipelineConfig(enable_item_dedup=True, batch_max_size=1))
    ctx = RuntimeContext(cfg, queue=queue, run_id="run", pipelines=[Sink()],
                         parser_registry=ParserRegistry([Parser()]))
    worker = ParserWorker("w", ctx, threading.Event())
    try:
        queue.enqueue_request(Request("https://example.invalid/x", parser_name="Parser", auto_request=False),
                              request_id="x", run_id="run")
        worker.process_lease(queue.claim("w")[0])
        assert rows == [1]
        assert len(queue.get_task_progress("x")["pipelines"]) == 1
        worker.process_lease(queue.claim("w")[0])
        assert rows == [1, 2]
        assert len(parsed) == len(second_attempts) == 2
        assert queue.is_completed("x")
    finally:
        worker._close_owned_resources()
        ctx.close()
