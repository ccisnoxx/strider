"""S1/S2: typed row identity, sparse MySQL semantics and receipt atomicity."""

import hashlib
import json
import threading
import uuid
from unittest.mock import patch

import pytest

from test_mysql8_integration import mysql_test_cfg, _make_db  # noqa: F401
from strider.core.base_parser import BaseParser
from strider.core.runtime import (
    ParserWorker, PipelineConfig, RetryConfig, RuntimeConfig, RuntimeContext,
)
from strider.core.serialization import ParserRegistry, safe_dumps, safe_loads
from strider.network.item import Item
from strider.network.request import Request
from strider.pipelines import BasePipeline, InsertPolicy
from strider.pipelines.mysql_pipeline import MysqlPipeline
from strider.pipelines.receipt import (
    IdempotentPipelineWrapper, InMemoryReceiptStore, MysqlReceiptStore,
    default_item_key, sink_execution_context,
)
from strider.pipelines.sink_router import (
    ItemDedupPlan, compute_chunk_digest, compute_result_digest,
    normalize_items_into_buckets,
)
from strider.queue.base import InMemoryLeaseQueue, QueueConnectionError


class Product(Item):
    __table_name__ = "products"


def test_typed_receipts_preserve_plain_json_keys_and_escape_envelope_lookalikes():
    plain = {"id": 1, "amount": 1.0, "ok": False, "empty": None, "text": "中文"}
    old_raw = json.dumps({"table": "products", "row": plain}, ensure_ascii=False,
                         sort_keys=True, separators=(",", ":"), default=str)
    old_key = hashlib.sha256(old_raw.encode()).hexdigest()[:32]
    assert default_item_key("products", plain) == old_key
    values = [b"X", "b'X'", {"__strider_b64__": "WA=="},
              {"__strider_escaped__": {"__strider_b64__": "WA=="}},
              [b"X"], ["b'X'"], 1, 1.0, True, None]
    assert len({default_item_key("products", {"v": v}) for v in values}) == len(values)
    for value in values:
        restored = safe_loads(safe_dumps({"v": value}, allow_bytes_envelope=True),
                              restore_bytes=True)
        assert default_item_key("products", restored) == default_item_key("products", {"v": value})


def test_typed_identity_is_shared_by_chunk_result_and_raw_dedup_digests():
    def identities(value):
        plan = ItemDedupPlan()
        _, events, _ = normalize_items_into_buckets([Product(v=value)], dedup_plan=plan)
        return (default_item_key("products", {"v": value}),
                compute_chunk_digest("save", "products", (), "1", [{"v": value}]),
                compute_result_digest([], events), plan.raw_digest)
    variants = [identities(v) for v in [b"X", "b'X'", {"__strider_b64__": "WA=="}]]
    assert all(len(set(column)) == 3 for column in zip(*variants))
    assert identities(b"X") == identities(safe_loads(safe_dumps(b"X", allow_bytes_envelope=True), restore_bytes=True))


def test_item_digests_do_not_inherit_taskresult_snapshot_node_budget():
    rows = [{"a": 1, "b": 2, "c": 3}] * 26000
    payload = {"op": "save", "table": "products", "update_keys": [],
               "schema_version": "1", "rows": rows}
    raw = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    assert compute_chunk_digest("save", "products", (), "1", rows) == hashlib.sha256(raw.encode()).hexdigest()[:24]
    plan = ItemDedupPlan()
    _, events, _ = normalize_items_into_buckets([Product(v=list(range(100001)))], dedup_plan=plan)
    assert plan.decisions == "1" and len(plan.raw_digest) == 64
    assert len(compute_result_digest([], events)) == 32


@pytest.mark.parametrize("mode", ["plain", "receipt", "native", "native_receipt"])
def test_runtime_typed_rows_and_replay_do_not_hide_unwritten_fingerprints(mode):
    writes, keys, parses = [], set(), []
    class Parser(BaseParser):
        def parse(self, request, response):
            parses.append(request.request_id)
            yield Product(v=b"X")
            yield Product(v="b'X'")
    class Sink(BasePipeline):
        pipeline_id = "typed"
        def save_items(self, table, items):
            writes.extend(row["v"] for row in items)
            return True
    class Native(Sink):
        def write_with_idempotency_keys(self, table, items, **kwargs):
            for key, row in zip(kwargs["idempotency_keys"], items):
                if key not in keys:
                    keys.add(key)
                    writes.append(row["v"])
            return True
    q = InMemoryLeaseQueue()
    ctx = RuntimeContext(
        RuntimeConfig(spider_name="typed", pipeline=PipelineConfig(enable_item_dedup=True),
                      retry=RetryConfig(max_retries=2, retry_delay_seconds=0)),
        run_id="typed", queue=q, parser_registry=ParserRegistry([Parser()]),
        pipelines=[Native() if "native" in mode else Sink()],
        receipt_store=InMemoryReceiptStore() if "receipt" in mode else None,
    )
    worker = ParserWorker("worker", ctx, threading.Event())
    try:
        assert q.enqueue_request(Request("https://example.invalid/typed", parser_name="Parser", auto_request=False),
                                 request_id="first", run_id="typed")
        with patch.object(q, "ack", side_effect=QueueConnectionError("lost ACK")):
            worker.process_lease(q.claim("worker")[0])
        assert writes == [b"X", "b'X'"]
        worker.process_lease(q.claim("worker")[0])
        assert q.is_completed("first") and writes == [b"X", "b'X'"]
        assert q.enqueue_request(Request("https://example.invalid/again", parser_name="Parser", auto_request=False),
                                 request_id="again", run_id="typed")
        worker.process_lease(q.claim("worker")[0])
        assert q.is_completed("again") and writes == [b"X", "b'X'"]
        assert q.stats().dead == 0
        if "native" in mode:
            assert len(keys) == 2
    finally:
        worker._close_owned_resources()
        ctx.close()


@pytest.mark.parametrize("operation", ["save", "update"])
@pytest.mark.parametrize("update_keys", [(), ("price", "stock")])
def test_mysql_sparse_sql_groups_adjacent_layouts_without_reordering(operation, update_keys):
    calls = []
    class Capture:
        def add_batch(self, sql, values):
            calls.append((sql, values))
            return len(values)
    pipe = MysqlPipeline(db=Capture(), insert_policy=InsertPolicy.UPSERT)
    rows = [{"id": 1, "price": 10}, {"id": 1, "price": 20, "stock": 5},
            {"id": 1, "price": 30}, {"id": 2, "stock": None}]
    if operation == "save":
        assert pipe.save_items("products", rows)
    else:
        assert pipe.update_items("products", rows, update_keys=update_keys)
    assert [v for _, values in calls for v in values] == [[1, 10], [1, 20, 5], [1, 30], [2, None]]
    assert len(calls) == 4
    assert "`stock`" not in calls[0][0] and "`price`" not in calls[-1][0]


def test_mysql_explicit_update_keys_absent_from_row_do_not_clear_existing_values():
    calls = []
    class Capture:
        def add_batch(self, sql, values):
            calls.append((sql, values))
            return len(values)
    pipe = MysqlPipeline(db=Capture())
    assert pipe.update_items("products", [{"id": 1}], update_keys=("price",))
    assert calls == [("insert into `products` (`id`) values (%s) on duplicate key update `id`=`id`", [[1]])]


@pytest.fixture
def mysql_sink_tables(mysql_test_cfg):
    db = _make_db(mysql_test_cfg)
    suffix = uuid.uuid4().hex[:10]
    business, receipts, fences = (f"r4_{prefix}_{suffix}" for prefix in ("biz", "receipts", "fences"))
    store = MysqlReceiptStore(mysqldb=db, receipt_table=receipts, fence_table=fences)
    store.ensure_schema()
    try:
        db.execute(f"CREATE TABLE `{business}` (id INT PRIMARY KEY, price INT NULL DEFAULT 7, "
                   "stock INT NULL DEFAULT 9, v VARBINARY(100) NULL) ENGINE=InnoDB")
        yield db, business, store
    finally:
        for table in (business, receipts, fences):
            db.execute(f"DROP TABLE IF EXISTS `{table}`")
        db.close()


@pytest.mark.parametrize("operation", ["save", "update"])
@pytest.mark.parametrize("transactional", [False, True])
@pytest.mark.parametrize("chunk_size", [1, 2, 4])
def test_mysql8_sparse_final_rows_are_independent_of_chunk_size(
    mysql_sink_tables, operation, transactional, chunk_size,
):
    db, table, store = mysql_sink_tables
    db.execute(f"INSERT INTO `{table}` (id, price, stock) VALUES (1,20,100),(2,30,80)")
    pipe = MysqlPipeline(db=db, insert_policy=InsertPolicy.UPSERT)
    target = IdempotentPipelineWrapper(pipe, store, pipeline_name="mysql") if transactional else pipe
    rows = [{"id": 1, "price": 10}, {"id": 1, "price": 20, "stock": 5},
            {"id": 1, "price": 30}, {"id": 2, "stock": None}]
    for token in (1, 2):
        with sink_execution_context(run_id="sparse", request_id="request", fencing_token=token):
            for start in range(0, len(rows), chunk_size):
                chunk = rows[start:start + chunk_size]
                if operation == "save":
                    assert target.save_items(table, chunk)
                else:
                    assert target.update_items(table, chunk, update_keys=("price", "stock"))
        assert db.find(f"SELECT id,price,stock FROM `{table}` ORDER BY id") == [(1, 30, 5), (2, 30, None)]
    if transactional:
        assert db.find(f"SELECT COUNT(*) FROM `{store._receipt_table}`")[0][0] == 4


def test_mysql8_typed_receipts_write_two_distinct_rows_once(mysql_sink_tables):
    db, table, store = mysql_sink_tables
    db.execute(f"ALTER TABLE `{table}` MODIFY id INT AUTO_INCREMENT")
    target = IdempotentPipelineWrapper(MysqlPipeline(db=db), store, pipeline_name="mysql")
    rows = [{"v": b"X"}, {"v": "b'X'"}]
    for token in (1, 2):
        with sink_execution_context(run_id="typed", request_id="request", fencing_token=token):
            assert target.save_items(table, rows)
    assert db.find(f"SELECT v FROM `{table}` ORDER BY id") == [(b"X",), (b"b'X'",)]
    assert db.find(f"SELECT COUNT(*) FROM `{store._receipt_table}`")[0][0] == 2


@pytest.mark.parametrize("transactional", [False, True])
def test_mysql8_explicit_update_keys_only_change_fields_present_in_each_row(mysql_sink_tables, transactional):
    db, table, store = mysql_sink_tables
    db.execute(f"INSERT INTO `{table}` (id, price, stock) VALUES (1,20,100)")
    pipe = MysqlPipeline(db=db)
    target = IdempotentPipelineWrapper(pipe, store, pipeline_name="mysql") if transactional else pipe
    with sink_execution_context(run_id="explicit", request_id="request", fencing_token=1):
        assert target.update_items(table, [{"id": 1, "price": 10}, {"id": 1, "price": 30, "stock": None}], update_keys=("stock",))
    assert db.find(f"SELECT price,stock FROM `{table}`") == [(20, None)]


def test_mysql8_later_sparse_group_failure_rolls_back_all_business_and_receipts(mysql_sink_tables):
    db, table, store = mysql_sink_tables
    db.execute(f"INSERT INTO `{table}` (id, price, stock) VALUES (1,20,100)")
    target = IdempotentPipelineWrapper(MysqlPipeline(db=db), store, pipeline_name="mysql")
    with sink_execution_context(run_id="rollback", request_id="request", fencing_token=1):
        assert not target.update_items(table, [{"id": 1, "price": 10}, {"id": 1, "unknown_column": 3}])
    assert db.find(f"SELECT price,stock FROM `{table}`") == [(20, 100)]
    assert db.find(f"SELECT COUNT(*) FROM `{store._receipt_table}`")[0][0] == 0
    with sink_execution_context(run_id="rollback", request_id="request", fencing_token=2):
        assert target.update_items(table, [{"id": 1, "price": 10}, {"id": 1, "stock": None}])
    assert db.find(f"SELECT price,stock FROM `{table}`") == [(10, None)]
    assert db.find(f"SELECT COUNT(*) FROM `{store._receipt_table}`")[0][0] == 2
