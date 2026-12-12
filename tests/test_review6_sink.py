"""S1–S5: check actual ordered writes and replay, not just successful delivery."""

from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import threading
from unittest.mock import patch
import uuid

import pytest

from test_mysql8_integration import mysql_test_cfg  # noqa: F401
from test_review2_stage2_fixes import local_redis_stage2  # noqa: F401
from test_review4_layout import layout_queue  # noqa: F401
from test_review4_intents import _dispatch, _drop_mysql, _mysql_store
from test_review4_sink import mysql_sink_tables  # noqa: F401
from strider.core.base_parser import BaseParser
from strider.core.events import PostCommitEvent
from strider.core.exceptions import MigrationError
from strider.core.runtime import (
    ParserWorker, PipelineConfig, RetryConfig, RuntimeConfig, RuntimeContext, RuntimeExecutor,
)
from strider.core.serialization import (
    DeserializationError, ParserRegistry, SerializationError, safe_dumps, safe_loads,
)
from strider.core.spiders.air_spider import AirSpider
from strider.core.task_dispatch import InMemoryTaskDispatchStore, RedisTaskDispatchStore
from strider.core.task_runtime import InMemoryTaskSource, TaskBatchRunner
from strider.network.item import Item, UpdateItem
from strider.network.request import Request
from strider.pipelines import BasePipeline, InsertPolicy
from strider.pipelines.mysql_pipeline import MysqlPipeline
from strider.pipelines.receipt import IdempotentPipelineWrapper, InMemoryReceiptStore, default_item_key
from strider.pipelines.sink_router import (
    ItemDedupPlan, buckets_from_item_events, compute_chunk_digest, compute_result_digest,
    execute_pipelines_for_items, normalize_items_into_buckets,
)
from strider.queue.base import InMemoryLeaseQueue, QueueConnectionError
from strider.utils.item_serialization import dumps_item_payload


class Change(UpdateItem):
    __table_name__ = "products"
    __update_key__ = ("price",)


class Product(Item):
    __table_name__ = "products"


def changes(last=10, *, split=True):
    middle = Change(id=1, price=20)
    if split:
        middle.stock = 5
        middle.update_key = ("price", "stock")
    return [Change(id=1, price=10), middle, Change(id=1, price=last)]


def config(size, *, dedup=False):
    return RuntimeConfig(
        spider_name="ordered", thread_count=1,
        retry=RetryConfig(max_retries=2, retry_delay_seconds=0),
        pipeline=PipelineConfig(batch_max_size=size, enable_item_dedup=dedup),
    )


class Capture(BasePipeline):
    def __init__(self, name, writes):
        self.pipeline_id = name
        self.writes = writes

    def save_items(self, table, items):
        self.writes.extend((self.pipeline_id, row["price"]) for row in items)
        return True

    def update_items(self, table, items, update_keys=()):
        return self.save_items(table, items)


class Native(Capture):
    def __init__(self, name, writes, keys):
        super().__init__(name, writes)
        self.keys = keys

    def write_with_idempotency_keys(self, table, items, *, idempotency_keys, **kwargs):
        assert len(idempotency_keys) == len(items)
        for key, row in zip(idempotency_keys, items):
            if key not in self.keys:
                self.keys.add(key)
                self.writes.append((self.pipeline_id, row["price"]))
        return True


def test_plan_preserves_order_and_original_positions_across_filtered_rows():
    a, b, c = changes(last=30)
    _, first, _ = normalize_items_into_buckets([a, b, c])
    _, second, _ = normalize_items_into_buckets([a, c, b])
    assert compute_result_digest([], first) != compute_result_digest([], second)
    assert [len(event["rows"]) for event in second] == [2, 1]
    _, events, _ = normalize_items_into_buckets(
        [a, Product(price=0), b, c], replay_decisions="1011",
    )
    restored = buckets_from_item_events(events)
    assert [bucket["item_start"] for bucket in restored] == [0, 2, 3]
    assert compute_result_digest([], restored) == compute_result_digest([], events)


@pytest.mark.parametrize("split", [True, False])
@pytest.mark.parametrize("mode", ["receipt", "native", "wrapped_native"])
@pytest.mark.parametrize("sizes", [(1, 100), (100, 1)])
def test_ordered_operations_replay_with_new_chunk_size(split, mode, sizes):
    writes, keys = [], set()
    store = None if mode == "native" else InMemoryReceiptStore()
    for size in sizes:
        pipe = Capture("p", writes) if mode == "receipt" else Native("p", writes, keys)
        ctx = RuntimeContext(config(size), queue=InMemoryLeaseQueue(), run_id="r",
                             pipelines=[pipe], receipt_store=store)
        try:
            assert ctx.commit_items(changes(split=split), request_id="x",
                                    lease_token="", committed_pipelines=set())
            assert writes == [("p", 10), ("p", 20), ("p", 10)]
        finally:
            ctx.close()


def test_direct_and_worker_use_the_same_native_plan_even_with_receipts():
    writes, keys = [], set()
    pipe = Native("p", writes, keys)
    progress = set()
    assert execute_pipelines_for_items([pipe], changes(), request_id="x", lease_token="",
                                      committed_pipelines=progress, queue=InMemoryLeaseQueue(),
                                      run_id="r", batch_max_size=1)
    assert len(progress) == 3 and len(keys) == 3
    ctx = RuntimeContext(config(100), queue=InMemoryLeaseQueue(), run_id="r",
                         pipelines=[pipe], receipt_store=InMemoryReceiptStore())
    try:
        assert ctx.commit_items(changes(), request_id="x", lease_token="", committed_pipelines=set())
        assert writes == [("p", 10), ("p", 20), ("p", 10)]
    finally:
        ctx.close()


def test_partial_receipt_replay_applies_only_the_last_update():
    writes = []
    store = InMemoryReceiptStore()

    class FirstAttempt(Capture):
        def update_items(self, table, items, update_keys=()):
            if len(writes) == 2:
                return False
            return super().update_items(table, items, update_keys)

    for pipe, size, expected in [(FirstAttempt, 2, False), (Capture, 3, True)]:
        ok = execute_pipelines_for_items(
            [pipe("p", writes)], changes(split=False), request_id="x", lease_token="",
            committed_pipelines=set(), queue=InMemoryLeaseQueue(), batch_max_size=size,
            run_id="r", receipt_store=store,
        )
        assert ok is expected
        assert [v for _, v in writes] == ([10, 20, 10] if expected else [10, 20])


@pytest.mark.parametrize("split", [True, False])
def test_unprovable_old_order_or_repeated_receipts_require_reconciliation(split):
    a, b, c = changes(last=30 if split else 10, split=split)
    _, legacy, _ = normalize_items_into_buckets([a, c, b] if split else [a, b, c])
    for event in legacy:
        del event["item_start"]
    writes = []
    ctx = RuntimeContext(config(1), queue=InMemoryLeaseQueue(), run_id="r",
                         pipelines=[Capture("p", writes)], receipt_store=InMemoryReceiptStore())
    try:
        with pytest.raises(MigrationError, match="Ambiguous legacy"):
            ctx.commit_items([], buckets=buckets_from_item_events(legacy), request_id="x",
                             lease_token="", committed_pipelines=set())
        assert writes == []
    finally:
        ctx.close()


@pytest.mark.parametrize("large", [False, True])
@pytest.mark.parametrize("lost_ack", [False, True])
def test_reopen_partial_or_complete_plan_with_new_batch_size(layout_queue, large, lost_ack):
    queue, reopen = layout_queue
    writes, parses = [], []

    class Parser(BaseParser):
        def parse(self, request, response):
            parses.append(1)
            for row in changes():
                if large:
                    row.body = "x" * 200000
                yield row

    class Interrupt(Capture):
        def update_items(self, table, items, update_keys=()):
            if not lost_ack and attempt == 0 and len(writes) == 2:
                return False
            return super().update_items(table, items, update_keys)

    assert queue.enqueue_request(Request("https://example.invalid/", parser_name="Parser", auto_request=False),
                                 request_id="x", run_id="r")
    for attempt, size in enumerate([2, 3]):
        if attempt:
            queue = reopen()
        ctx = RuntimeContext(config(size), queue=queue, run_id="r", pipelines=[Interrupt("p", writes)],
                             parser_registry=ParserRegistry([Parser()]))
        worker = ParserWorker("worker", ctx, threading.Event())
        try:
            lease = queue.claim("worker")[0]
            if lost_ack and not attempt:
                with patch.object(queue, "ack", side_effect=QueueConnectionError("lost ACK")):
                    worker.process_lease(lease)
            else:
                worker.process_lease(lease)
            if not attempt:
                snapshot = safe_loads(queue.get_task_result("x"), restore_bytes=True)
                assert snapshot["replayable"] is not large
                assert snapshot["sink_batch_size"] == 2
                assert len(queue.get_task_progress("x")["pipelines"]) == (3 if lost_ack else 2)
                assert [v for _, v in writes] == ([10, 20, 10] if lost_ack else [10, 20])
            else:
                assert queue.is_completed("x") and queue.stats().dead == 0
                assert [v for _, v in writes] == [10, 20, 10]
                assert len(parses) == (2 if large else 1)
        finally:
            worker._close_owned_resources()
            ctx.close()


@pytest.mark.parametrize("wrapped", [False, True])
def test_routes_and_targets_are_independent_with_shared_native_keys(wrapped):
    writes, keys = [], set()
    store = InMemoryReceiptStore()

    def target(name):
        pipe = Native(name, writes, keys)
        return IdempotentPipelineWrapper(pipe, store, pipeline_name="shared") if wrapped else pipe

    items = []
    digests, raw = set(), set()
    for routes in [("a+b",), ("a", "b"), ("a:b",)]:
        item = Product(id=1, price=10)
        item.pipeline_routes = routes
        items.append(item)
        plan = ItemDedupPlan()
        _, events, _ = normalize_items_into_buckets([item], dedup_plan=plan)
        digests.add(compute_result_digest([], events))
        raw.add(plan.raw_digest)
    assert len(digests) == len(raw) == 3
    for _ in range(2):
        ctx = RuntimeContext(config(2, dedup=True), queue=InMemoryLeaseQueue(), run_id="r", pipelines=[],
                             pipeline_routes={"a+b": target("ab"), "a": target("b:c"),
                                              "b": target("b"), "a:b": target("c")})
        try:
            assert ctx.commit_items(items, request_id="x", lease_token="", committed_pipelines=set())
            assert writes == [("ab", 10), ("b:c", 10), ("b", 10), ("c", 10)]
        finally:
            ctx.close()


def test_route_registration_rejects_normalized_duplicates():
    with pytest.raises(ValueError, match="Duplicate normalized pipeline route"):
        RuntimeContext(config(1), queue=InMemoryLeaseQueue(), pipelines=[],
                       pipeline_routes={"a": Capture("one", []), " a ": Capture("two", [])})


def test_native_seed_positions_across_flush_boundaries_and_task_seed_replay():
    writes, keys = [], set()

    class Seeds(BaseParser):
        def start_requests(self):
            yield from changes(split=False)

    for size in (2, 3):
        ctx = RuntimeContext(config(size), run_id="seed", queue=InMemoryLeaseQueue(),
                             pipelines=[Native("p", writes, keys)], parser_registry=ParserRegistry([Seeds()]))
        ex = RuntimeExecutor(ctx)
        ex.run_blocking()
        assert ex.result.delivery_status == "complete"
        assert [v for _, v in writes] == [10, 20, 10]

    class Tasks(BaseParser):
        def start_requests(self, task):
            yield from changes()

    for size in (1, 3):
        runner = TaskBatchRunner(config(size), run_id="task", task_source=InMemoryTaskSource([{"id": "1"}]),
                                 pipelines=[Native("p", writes, keys)], queue=InMemoryLeaseQueue(),
                                 parser_registry=ParserRegistry([Tasks()]), check_task_interval=0.01)
        runner.run_blocking()
        assert runner.result.source_succeeded == 1
        assert [v for _, v in writes] == [10, 20, 10] * 2


@pytest.mark.parametrize("mode", ["plain", "transaction", "upsert"])
@pytest.mark.parametrize("last", [10, 30])
def test_mysql8_final_price_stock_and_replay(mysql_sink_tables, mode, last):
    db, table, store = mysql_sink_tables
    for size in ([1] if mode == "plain" else [2, 3]):
        rows = changes(last)
        if mode == "upsert":
            rows = [Product(**row.to_dict) for row in rows]
        for row in rows:
            row.table_name = table
        pipe = MysqlPipeline(db=db, pipeline_id="p", insert_policy=InsertPolicy.UPSERT)
        ctx = RuntimeContext(config(size), queue=InMemoryLeaseQueue(), run_id="r", pipelines=[pipe],
                             receipt_store=store if mode != "plain" else None)
        try:
            assert ctx.commit_items(rows, request_id="x", lease_token="", committed_pipelines=set())
            assert db.find(f"SELECT price, stock FROM `{table}` WHERE id=1") == [(last, 5)]
            if mode != "plain":
                assert db.find(f"SELECT COUNT(*) FROM `{store._receipt_table}`") == [(3,)]
        finally:
            ctx.close()


DAY = date(2026, 12, 12)
STAMP = datetime(2026, 12, 12, 1, 2, 3, 456789)
LOCAL = STAMP.replace(tzinfo=timezone(timedelta(hours=8)), fold=1)
AMOUNT = Decimal("12345678901234567890.1960")


def test_typed_item_identities_and_legacy_escape_compatibility():
    def identities(value):
        product = Product(v=value)
        plan = ItemDedupPlan()
        _, events, _ = normalize_items_into_buckets([product], dedup_plan=plan)
        return (product.fingerprint, default_item_key("products", product.to_dict),
                compute_chunk_digest("save", "products", (), "1", [product.to_dict]),
                compute_result_digest([], events), plan.raw_digest)

    literal = {"__strider_escaped__": "Decimal:19.60"}
    old = safe_dumps([literal, b"X"], allow_bytes_envelope=True)
    assert safe_loads(old, restore_item_types=True) == [literal, b"X"]
    assert dumps_item_payload([literal, b"X"]) == old
    values = [DAY, str(DAY), STAMP, str(STAMP), LOCAL, str(LOCAL), LOCAL.replace(fold=0),
              Decimal("19.60"), Decimal("19.6"), 19.6, "19.60", literal, AMOUNT, str(AMOUNT)]
    restored = safe_loads(dumps_item_payload(values), restore_item_types=True)
    before = list(map(identities, values))
    assert before == list(map(identities, restored))
    assert all(len(set(column)) == len(values) for column in zip(*before))
    assert restored[4].fold == 1 and restored[4].utcoffset() == timedelta(hours=8)
    assert restored[-2].as_tuple() == AMOUNT.as_tuple()


def test_item_scalars_are_opt_in_and_unknown_types_still_fail_before_writes():
    with pytest.raises(SerializationError):
        safe_dumps({"body": STAMP}, allow_bytes_envelope=True)
    with pytest.raises(DeserializationError):
        safe_loads(dumps_item_payload(DAY), restore_bytes=True)
    with pytest.raises(DeserializationError):
        safe_loads('{"__strider_escaped__":"date:2026-13-01"}', restore_item_types=True)
    with pytest.raises(SerializationError, match="Non-finite Decimal"):
        dumps_item_payload(Decimal("NaN"))
    writes = []
    ctx = RuntimeContext(config(1), queue=InMemoryLeaseQueue(), pipelines=[Capture("p", writes)])
    try:
        with pytest.raises(SerializationError, match=r"rows\[1\].price"):
            ctx.commit_items([Product(price=AMOUNT), Product(price=object())], request_id="x",
                             lease_token="", committed_pipelines=set())
        assert writes == []
    finally:
        ctx.close()


@pytest.mark.parametrize("large", [False, True])
def test_typed_rows_resume_after_partial_commit(layout_queue, large):
    queue, reopen = layout_queue
    writes, parses = [], []
    values = {"at": LOCAL, "day": DAY, "amount": AMOUNT, "binary": b"X", "naive": STAMP}

    class Parser(BaseParser):
        def parse(self, request, response):
            parses.append(request.request_id)
            yield Product(price="first")
            yield Product(price=values, pad="x" * (540000 if large else 1))

    class Interrupt(Capture):
        def save_items(self, table, items):
            if attempt == 0 and writes:
                return False
            return super().save_items(table, items)

    assert queue.enqueue_request(Request("https://example.invalid/", parser_name="Parser", auto_request=False),
                                 request_id="x", run_id="r")
    for attempt, size in enumerate([1, 10]):
        if attempt:
            queue = reopen()
        ctx = RuntimeContext(config(size), queue=queue, run_id="r", pipelines=[Interrupt("p", writes)],
                             parser_registry=ParserRegistry([Parser()]))
        worker = ParserWorker("worker", ctx, threading.Event())
        try:
            worker.process_lease(queue.claim("worker")[0])
            if not attempt:
                assert writes == [("p", "first")]
                assert safe_loads(queue.get_task_result("x"))["replayable"] is not large
            else:
                assert queue.is_completed("x") and queue.stats().dead == 0
                assert writes == [("p", "first"), ("p", values)]
                restored = writes[-1][1]
                assert restored["at"].fold == 1 and restored["naive"].tzinfo is None
                assert restored["amount"].as_tuple() == AMOUNT.as_tuple()
                assert len(parses) == (2 if large else 1)
        finally:
            worker._close_owned_resources()
            ctx.close()


def _roundtrip_seed(store, reopen, product):
    _, events, _ = normalize_items_into_buckets([product])
    dispatch = replace(_dispatch(), item_events=tuple(events))
    assert store.stage_dispatch(dispatch)[0] == "staged"
    restored = reopen().get_dispatch(dispatch.dispatch_id)
    assert restored.item_events == dispatch.item_events
    assert compute_result_digest([], restored.item_events) == compute_result_digest([], events)
    return buckets_from_item_events(restored.item_events)


def test_redis_typed_seed_reopen(local_redis_stage2):
    namespace = "typed_" + uuid.uuid4().hex

    def reopen():
        return RedisTaskDispatchStore(namespace, redis_client=local_redis_stage2)

    _roundtrip_seed(reopen(), reopen, Product(day=DAY, ts=LOCAL, amount=AMOUNT, blob=b"X"))


def test_mysql_typed_seed_reopen_real_columns_and_receipts(mysql_sink_tables):
    db, table, receipts = mysql_sink_tables
    db.execute(f"ALTER TABLE `{table}` ADD day_value DATE, ADD ts DATETIME(6), ADD amount DECIMAL(24,4)")
    item = Product(id=1, day_value=DAY, ts=STAMP, amount=AMOUNT)
    item.table_name = table
    store = _mysql_store(db, table)
    try:
        buckets = _roundtrip_seed(store, lambda: _mysql_store(db, table), item)
        pipe = MysqlPipeline(db=db, pipeline_id="typed")
        ctx = RuntimeContext(config(1), queue=InMemoryLeaseQueue(), run_id="r",
                             pipelines=[pipe], receipt_store=receipts)
        try:
            for plan in (buckets, None):
                assert ctx.commit_items([item], buckets=plan, request_id="x",
                                        lease_token="", committed_pipelines=set())
            assert db.find(f"SELECT day_value, ts, amount FROM `{table}`") == [(DAY, STAMP, AMOUNT)]
            assert db.find(f"SELECT COUNT(*) FROM `{receipts._receipt_table}`") == [(1,)]
        finally:
            ctx.close()
    finally:
        _drop_mysql(db, [table + "_n", table + "_d", table + "_r", store._intent_receipts_table])


@pytest.mark.parametrize("required,named", [(False, False), (True, False), (True, True)])
def test_named_only_idempotent_sinks_and_target_requirement_are_independent(required, named):
    writes = []

    class Parser(BaseParser):
        def start_requests(self):
            yield Request("https://example.invalid/", auto_request=False)

        def parse(self, request, response):
            item = Product(price=20)
            if named:
                item.pipeline_routes = ("a",)
            yield item

    cfg = RuntimeConfig(spider_name="targets", require_idempotent_sinks=True,
                        pipeline=PipelineConfig(require_item_targets=required, enable_item_dedup=True))
    queue = InMemoryLeaseQueue()
    ctx = RuntimeContext(cfg, queue=queue, pipelines=[], pipeline_routes={"a": Native("p", writes, set())},
                         parser_registry=ParserRegistry([Parser()]))
    ex = RuntimeExecutor(ctx)
    with patch.object(ctx.item_dedup, "add", wraps=ctx.item_dedup.add) as add:
        ex.run_blocking()
        if required and not named:
            assert ex.result.delivery_status == "failed" and ex.result.dead == 1
            assert "default" in queue.get_dead_letters()[0].last_error
            assert ex.stats().unrouted_items == 1
            add.assert_not_called()
        else:
            assert ex.result.is_complete and ex.stats().unrouted_items == 0
    assert writes == ([("p", 20)] if named else [])


@pytest.mark.parametrize("restored", [False, True])
def test_missing_route_preflight_rejects_entire_plan_before_first_sink(restored):
    cfg = RuntimeConfig(spider_name="targets",
                        pipeline=PipelineConfig(require_item_targets=True, enable_item_dedup=True))
    writes = []
    ctx = RuntimeContext(cfg, queue=InMemoryLeaseQueue(), pipelines=[Capture("p", writes)],
                         pipeline_routes={"empty": [], "also_empty": lambda: []})
    try:
        good, bad = Product(price=1), Product(price=2)
        bad.pipeline_routes = ("default", "empty", "also_empty")
        rows = [good, bad, bad]
        _, events, _ = normalize_items_into_buckets(rows)
        buckets = buckets_from_item_events(events) if restored else None
        progress = set()
        with patch.object(ctx.item_dedup, "add", wraps=ctx.item_dedup.add) as add:
            with pytest.raises(MigrationError, match="require_item_targets.*empty"):
                ctx.commit_items([] if restored else rows, buckets=buckets, request_id="x",
                                 lease_token="", committed_pipelines=progress)
            assert ctx.unrouted_items == 2 and not progress and not writes
            add.assert_not_called()
        for items in ([], [good], [good]):
            assert ctx.commit_items(items, request_id="ok", lease_token="", committed_pipelines=set())
        assert writes == [("p", 1)]
    finally:
        ctx.close()


def test_required_targets_reject_unrouted_seed_items_and_task_dispatch():
    class Seeds(BaseParser):
        def start_requests(self, task=None):
            yield Product(price=AMOUNT)

    cfg = RuntimeConfig(spider_name="seeds", pipeline=PipelineConfig(require_item_targets=True))
    ctx = RuntimeContext(cfg, queue=InMemoryLeaseQueue(), pipelines=[], parser_registry=ParserRegistry([Seeds()]))
    try:
        with pytest.raises(MigrationError, match="require_item_targets.*default"):
            RuntimeExecutor(ctx).seed_start_requests()
        assert ctx.unrouted_items == 1
    finally:
        ctx.close()

    runner = TaskBatchRunner(cfg, queue=InMemoryLeaseQueue(), pipelines=[], check_task_interval=0.01,
                             parser_registry=ParserRegistry([Seeds()]), task_source=InMemoryTaskSource([{"id": "1"}]))
    runner.run_blocking()
    assert runner.result.source_failed == 1 and runner.result.delivery_status == "failed"
    assert runner.context.unrouted_items == 1


class AlreadySeen:
    def get(self, key):
        return 1

    def add(self, *args, **kwargs):
        pytest.fail("Unrouted Items must not be recorded")


def test_spider_target_requirement_cannot_be_bypassed_by_existing_dedup():
    class Catalog(AirSpider):
        def start_requests(self):
            yield Request("https://example.invalid/", auto_request=False)

        def parse(self, request, response):
            yield Product(price=Decimal("19.60"))

    spider = Catalog(thread_count=1, pipelines=[], require_item_targets=True, item_dedup=AlreadySeen())
    spider.run_blocking(timeout=10)
    assert spider.result.delivery_status == "failed"
    assert spider.executor.stats().unrouted_items == 1


@pytest.mark.parametrize("legacy", [False, True])
def test_enable_required_targets_after_lost_ack_on_fully_filtered_result(legacy):
    queue, parsed = InMemoryLeaseQueue(), []

    class Parser(BaseParser):
        def parse(self, request, response):
            parsed.append(request.request_id)
            yield Product(price=10)
            yield PostCommitEvent("notify")

    assert queue.enqueue_request(Request("https://example.invalid/", parser_name="Parser", auto_request=False),
                                 request_id="x", run_id="r")
    for strict in (False, True):
        cfg = replace(config(1), pipeline=PipelineConfig(require_item_targets=strict))
        ctx = RuntimeContext(cfg, queue=queue, run_id="r", pipelines=[], item_dedup=AlreadySeen(),
                             event_handlers={"notify": lambda event: None}, parser_registry=ParserRegistry([Parser()]))
        worker = ParserWorker("worker", ctx, threading.Event())
        try:
            lease = queue.claim("worker")[0]
            if not strict:
                with patch.object(queue, "ack", side_effect=QueueConnectionError("lost ACK")):
                    worker.process_lease(lease)
                saved = safe_loads(queue.get_task_result("x"))
                assert saved["replayable"] and saved["item_dedup_decisions"] == "0"
                assert not buckets_from_item_events(saved["item_events"])
            else:
                if legacy:
                    saved["item_events"] = []
                    assert queue.save_task_result("x", safe_dumps(saved), overwrite=True,
                                                  lease_token=lease.lease_token)[0] == "saved"
                worker.process_lease(lease)
                assert len(parsed) == 1 and queue.stats().dead == 1
                reason = "lacks route evidence" if legacy else "default"
                assert reason in queue.get_dead_letters()[0].last_error
        finally:
            worker._close_owned_resources()
            ctx.close()


@pytest.mark.parametrize("filtered", [False, True])
def test_required_targets_recheck_dispatch_before_root_publication(filtered):
    source = InMemoryTaskSource([{"id": "1"}])
    queue, store = InMemoryLeaseQueue(), InMemoryTaskDispatchStore()

    class Parser(BaseParser):
        def start_requests(self, task):
            yield Product(price=10)
            yield Request("https://example.invalid/", request_id="root", auto_request=False)

    for strict in (False, True):
        cfg = replace(config(1), pipeline=PipelineConfig(require_item_targets=strict))
        runner = TaskBatchRunner(cfg, run_id="r", task_source=source, dispatch_store=store,
                                 queue=queue, pipelines=[], item_dedup=AlreadySeen() if filtered else None,
                                 parser_registry=ParserRegistry([Parser()]))
        try:
            if not strict:
                task = source.claim_tasks(lease_seconds=60)[0]
                with patch.object(queue, "enqueue", side_effect=SystemExit), pytest.raises(SystemExit):
                    runner._dispatch_task_record(task)
                assert store.list_active_dispatches("r")[0].seed_items_committed is not filtered
            else:
                assert runner.recover_unfinished_dispatches() == 1
                assert source.get_state("1") == -1 and queue.stats().ready == 0
                assert runner.context.unrouted_items == 1
        finally:
            runner.context.close()
