"""S3: recovery reuses first-persisted sink and seed chunk layouts."""

from concurrent.futures import ThreadPoolExecutor
import threading
import uuid
from unittest.mock import patch

import pytest

from test_mysql8_integration import mysql_test_cfg, _make_db  # noqa: F401
from test_review2_stage2_fixes import local_redis_stage2  # noqa: F401
from test_review4_sink import mysql_sink_tables  # noqa: F401
from strider.core.base_parser import BaseParser
from strider.core.runtime import (
    ParserWorker, PipelineConfig, RetryConfig, RuntimeConfig, RuntimeContext,
    RuntimeExecutor,
)
from strider.core.serialization import ParserRegistry, safe_dumps, safe_loads
from strider.network.item import Item
from strider.network.request import Request
from strider.pipelines import BasePipeline
from strider.pipelines.mysql_pipeline import MysqlPipeline
from strider.pipelines.receipt import InMemoryReceiptStore, MysqlReceiptStore, SinkReceiptStore
from strider.queue.base import InMemoryLeaseQueue, QueueConnectionError, TaskResult
from strider.queue.redis_lease import RedisLeaseQueue


@pytest.fixture(params=["memory", "redis"])
def layout_queue(request):
    if request.param == "memory":
        queue = InMemoryLeaseQueue()
        return queue, lambda: queue
    client = request.getfixturevalue("local_redis_stage2")
    name = "review4_layout_" + uuid.uuid4().hex
    return (RedisLeaseQueue(name, redis_client=client),
            lambda: RedisLeaseQueue(name, redis_client=client))


def _config(size):
    return RuntimeConfig(spider_name="layout", thread_count=1,
                         pipeline=PipelineConfig(batch_max_size=size),
                         retry=RetryConfig(max_retries=3, retry_delay_seconds=0))


@pytest.mark.parametrize("fault", ["second_chunk", "ack"])
@pytest.mark.parametrize("large", [False, True])
def test_request_reopen_and_resize_keeps_exact_original_chunks(layout_queue, fault, large):
    queue, reopen = layout_queue
    writes, calls = [], []
    class Product(Item):
        __table_name__ = "products"
    class Parser(BaseParser):
        def parse(self, request, response):
            for n in range(4):
                yield Product(row=n, content="x" * (540000 if large else 1))
    class Sink(BasePipeline):
        pipeline_id = "fixed"
        def save_items(self, table, items):
            calls.append([row["row"] for row in items])
            if fault == "second_chunk" and len(calls) == 2:
                return False
            writes.extend(row["row"] for row in items)
            return True
    assert queue.enqueue_request(Request("https://example.invalid/layout", parser_name="Parser", auto_request=False),
                                 request_id="x", run_id="r")
    for step, size in enumerate([2, 3]):
        if step:
            queue = reopen()
        ctx = RuntimeContext(_config(size), queue=queue, run_id="r",
                             parser_registry=ParserRegistry([Parser()]), pipelines=[Sink()])
        worker = ParserWorker("worker", ctx, threading.Event())
        try:
            lease = queue.claim("worker")[0]
            if not step and fault == "ack":
                with patch.object(queue, "ack", side_effect=QueueConnectionError("lost ACK")):
                    worker.process_lease(lease)
            else:
                worker.process_lease(lease)
            if not step:
                snapshot = TaskResult.from_dict(safe_loads(queue.get_task_result("x"), restore_bytes=True))
                assert snapshot.sink_batch_size == 2
                assert snapshot.replayable is not large
                assert writes == ([0, 1] if fault == "second_chunk" else [0, 1, 2, 3])
            else:
                assert writes == [0, 1, 2, 3]
                assert queue.is_completed("x") and queue.stats().dead == 0
                assert calls[-1] == [2, 3]
        finally:
            worker._close_owned_resources()
            ctx.close()


@pytest.mark.parametrize("partial", [False, True])
def test_legacy_snapshot_original_size_recovery_records_layout_before_later_resize(layout_queue, partial):
    queue, reopen = layout_queue
    writes, calls = [], []
    class Product(Item):
        __table_name__ = "products"
    class Parser(BaseParser):
        def parse(self, request, response):
            yield from (Product(row=n) for n in range(4))
    class Sink(BasePipeline):
        pipeline_id = "fixed"
        def save_items(self, table, items):
            calls.append(1)
            if partial and len(calls) == 2:
                return False
            writes.extend(row["row"] for row in items)
            return True
    assert queue.enqueue_request(Request("https://example.invalid/layout", parser_name="Parser", auto_request=False),
                                 request_id="x", run_id="r")
    for step, size in enumerate([2, 2, 3]):
        if step:
            queue = reopen()
        ctx = RuntimeContext(_config(size), queue=queue, run_id="r",
                             parser_registry=ParserRegistry([Parser()]), pipelines=[Sink()])
        worker = ParserWorker("worker", ctx, threading.Event())
        try:
            lease = queue.claim("worker")[0]
            if step == 1:
                old = safe_loads(queue.get_task_result("x"), restore_bytes=True)
                old.pop("sink_batch_size")
                old["digest_version"] = 2
                assert queue.save_task_result("x", safe_dumps(old, allow_bytes_envelope=True),
                                              lease_token=lease.lease_token, overwrite=True)[0] == "saved"
            if step < 2:
                with patch.object(queue, "ack", side_effect=QueueConnectionError("lost ACK")):
                    worker.process_lease(lease)
            else:
                worker.process_lease(lease)
            if step == 1:
                saved = safe_loads(queue.get_task_result("x"), restore_bytes=True)
                assert saved["sink_batch_size"] == 2
        finally:
            worker._close_owned_resources()
            ctx.close()
    assert writes == [0, 1, 2, 3] and queue.is_completed("x")


@pytest.mark.parametrize("interrupt", [False, True])
def test_seed_resize_shared_receipts_keep_original_flush_layout(interrupt):
    receipts = InMemoryReceiptStore()
    writes = []
    class Product(Item):
        __table_name__ = "products"
    class Parser(BaseParser):
        fail = interrupt
        def start_requests(self):
            for n in range(4):
                if n == 2 and self.fail:
                    raise RuntimeError("interrupted seed")
                yield Product(row=n)
    class Sink(BasePipeline):
        pipeline_id = "fixed"
        def save_items(self, table, items):
            writes.extend(row["row"] for row in items)
            return True
    for step, size in enumerate([2, 3]):
        parser = Parser()
        parser.fail = interrupt and not step
        ctx = RuntimeContext(_config(size), queue=InMemoryLeaseQueue(), run_id="same",
                             receipt_store=receipts, parser_registry=ParserRegistry([parser]), pipelines=[Sink()])
        executor = RuntimeExecutor(ctx)
        if parser.fail:
            try:
                with pytest.raises(RuntimeError, match="interrupted seed"):
                    executor.seed_start_requests()
            finally:
                ctx.close()
        else:
            executor.run_blocking()
            assert executor.result.delivery_status == "complete"
    assert writes == [0, 1, 2, 3]
    assert receipts.get_or_create_seed_batch_size("same", "same:seed:Parser", 9) == 2


def test_memory_seed_layout_first_writer_wins_and_custom_store_keeps_its_protocol():
    store = InMemoryReceiptStore()
    with ThreadPoolExecutor(2) as pool:
        chosen = list(pool.map(lambda size: store.get_or_create_seed_batch_size("r", "seed", size), [2, 3]))
    assert len(set(chosen)) == 1
    class Custom(SinkReceiptStore):
        def check_fence(self, *args):
            return True
        def is_committed(self, *args):
            return False
        def record_receipt(self, *args, **kwargs):
            return "recorded"
    assert Custom().get_or_create_seed_batch_size("r", "seed", 7) == 7


def test_seed_without_items_never_requests_layout():
    class Empty(BaseParser):
        def start_requests(self):
            return []
    store = InMemoryReceiptStore()
    with patch.object(store, "get_or_create_seed_batch_size", side_effect=AssertionError("no item")):
        ctx = RuntimeContext(_config(2), queue=InMemoryLeaseQueue(), run_id="empty", receipt_store=store,
                             parser_registry=ParserRegistry([Empty()]), pipelines=[])
        executor = RuntimeExecutor(ctx)
        executor.run_blocking()
        assert executor.result.delivery_status == "complete"


@pytest.mark.parametrize("interrupt", [False, True])
@pytest.mark.parametrize("legacy", [False, True])
def test_mysql8_seed_new_store_instance_preserves_layout_and_receipts(mysql_sink_tables, interrupt, legacy):
    db, table, store = mysql_sink_tables
    db.execute(f"ALTER TABLE `{table}` MODIFY id INT AUTO_INCREMENT")
    class Product(Item):
        __table_name__ = table
    class Parser(BaseParser):
        fail = interrupt
        def start_requests(self):
            for n in range(4):
                if n == 2 and self.fail:
                    raise RuntimeError("interrupted seed")
                yield Product(price=n)
    for step, size in enumerate([2, 2, 3] if legacy else [2, 3]):
        if step:
            if legacy and step == 1:
                old_receipts = db.find(f"SELECT request_id,item_key,fencing_token FROM `{store._receipt_table}` ORDER BY id")
                db.execute(f"ALTER TABLE `{store._fence_table}` DROP COLUMN seed_batch_size")
            store = MysqlReceiptStore(db, receipt_table=store._receipt_table, fence_table=store._fence_table)
            store.ensure_schema()
            if legacy and step == 1:
                assert db.find(f"SELECT request_id,item_key,fencing_token FROM `{store._receipt_table}` ORDER BY id") == old_receipts
        parser = Parser()
        parser.fail = interrupt and not step
        ctx = RuntimeContext(_config(size), queue=InMemoryLeaseQueue(), run_id="same", receipt_store=store,
                             parser_registry=ParserRegistry([parser]), pipelines=[MysqlPipeline(db=db, pipeline_id="fixed")])
        executor = RuntimeExecutor(ctx)
        if parser.fail:
            try:
                with pytest.raises(RuntimeError, match="interrupted seed"):
                    executor.seed_start_requests()
            finally:
                ctx.close()
        else:
            executor.run_blocking()
            assert executor.result.delivery_status == "complete"
    assert db.find(f"SELECT price FROM `{table}` ORDER BY id") == [(0,), (1,), (2,), (3,)]
    assert db.find(f"SELECT COUNT(*) FROM `{store._receipt_table}`")[0][0] == 4
    assert store.get_or_create_seed_batch_size("same", "same:seed:Parser", 9) == 2


def test_mysql8_seed_layout_old_table_migration_and_concurrent_first_writer(mysql_sink_tables):
    import pymysql

    db, _, store = mysql_sink_tables
    db.execute(f"ALTER TABLE `{store._fence_table}` DROP COLUMN seed_batch_size")
    db.execute(f"INSERT INTO `{store._fence_table}` (run_id,request_id,fencing_token,updated_at) VALUES ('old','seed',7,100)")
    first = MysqlReceiptStore(db, receipt_table=store._receipt_table, fence_table=store._fence_table)
    second = MysqlReceiptStore(db, receipt_table=store._receipt_table, fence_table=store._fence_table)

    # Observe real driver errors before DBUtils can retry and hide a failed probe.
    errors = []
    execute = pymysql.cursors.SSCursor.execute

    def observe(cursor, query, args=None):
        try:
            return execute(cursor, query, args)
        except pymysql.MySQLError as exc:
            errors.append(exc.args[0])
            raise

    with ThreadPoolExecutor(2) as pool:
        with patch.object(pymysql.cursors.SSCursor, "execute", observe):
            list(pool.map(lambda item: item.ensure_schema(), [first, second]))
        assert set(errors) <= {1060}  # Only a competing ADD COLUMN may lose.
        values = list(pool.map(lambda pair: pair[0].get_or_create_seed_batch_size("old", "seed", pair[1]),
                               [(first, 2), (second, 3)]))
    assert len(set(values)) == 1
    assert db.find(f"SELECT fencing_token,seed_batch_size FROM `{store._fence_table}`") == [(7, values[0])]
    first.ensure_schema()
    assert first.get_or_create_seed_batch_size("old", "seed", 99) == values[0]
