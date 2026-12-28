"""第六轮，完整 Runtime 的更新顺序、目标和收据。"""
import pytest

from test_mysql8_integration import mysql_test_cfg  # noqa: F401
from test_review4_sink import mysql_sink_tables  # noqa: F401
from strider.core.base_parser import BaseParser
from strider.core.runtime import PipelineConfig, RetryConfig, RuntimeConfig, RuntimeContext, RuntimeExecutor
from strider.core.serialization import ParserRegistry
from strider.network.item import UpdateItem
from strider.network.request import Request
from strider.pipelines.mysql_pipeline import MysqlPipeline
from strider.pipelines.receipt import InMemoryReceiptStore
from strider.queue.base import InMemoryLeaseQueue


def updates(table, last, *, uniform=False):
    class Product(UpdateItem):
        __table_name__ = table
    for row in [{"price": 10}, {"price": 20, "stock": 5}, {"price": last}]:
        product = Product(id=1, **row)
        product.update_key = ("price", "stock") if uniform else tuple(row)
        yield product


def deliver(items, pipes, store, size, *, queue=None, routes=None, seed=False, retries=0):
    class Parser(BaseParser):
        def parse(self, request, response):
            yield from items

        def start_requests(self):
            yield from items

    q = queue if queue is not None else InMemoryLeaseQueue()
    cfg = RuntimeConfig(spider_name="s6", thread_count=1,
                        retry=RetryConfig(max_retries=retries, retry_delay_seconds=0),
                        pipeline=PipelineConfig(batch_max_size=size))
    ctx = RuntimeContext(cfg, run_id="r", queue=q, parser_registry=ParserRegistry([Parser()]),
                         pipelines=pipes, pipeline_routes=routes, receipt_store=store)
    if not seed and queue is None:
        q.enqueue_request(Request("https://example.invalid/x", auto_request=False,
                                  parser_name="Parser"), request_id="x", run_id="r")
    executor = RuntimeExecutor(ctx)
    executor.run_blocking(seed=seed)
    return executor.result


@pytest.mark.parametrize("size", [1, 100])
@pytest.mark.parametrize("last, uniform", [(30, False), (10, False), (10, True)])
def test_runtime_mysql_input_order(size, last, uniform):
    class Capture:
        def add_batch(self, sql, values):
            prices.extend(row[1] for row in values)
            return len(values)

    prices = []
    result = deliver(updates("products", last, uniform=uniform), [MysqlPipeline(db=Capture())],
                     InMemoryReceiptStore(), size)
    assert prices == [10, 20, last]
    assert result.delivery_status == "complete"


@pytest.mark.parametrize("size", [1, 100])
@pytest.mark.parametrize("last, seed", [(30, False), (10, False), (10, True), (None, False)])
def test_mysql8_runtime_update_order(mysql_sink_tables, size, last, seed):
    db, table, store = mysql_sink_tables
    result = deliver(updates(table, last), [MysqlPipeline(db=db)], store, size, seed=seed)
    assert db.find(f"SELECT id,price,stock FROM `{table}`") == [(1, last, 5)]
    assert db.find(f"SELECT count(*) FROM `{store._receipt_table}`") == [(3,)]
    assert result.delivery_status == "complete"


@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("receipts", [False, True])
def test_routes_with_colons_are_distinct(reverse, receipts):
    from strider.network.item import Item
    from strider.pipelines import BasePipeline

    class Target(BasePipeline):
        def __init__(self, name):
            self.pipeline_id = name
            self.rows = []

        def save_items(self, table, items):
            self.rows.extend(items)
            return True

    a, b = Target("daily:csv"), Target("csv")
    routes = {"reports": a, "reports:daily": b}
    if reverse:
        routes = dict(reversed(list(routes.items())))
    item = Item(id=1)
    item.table_name = "data"
    item.pipeline_routes = list(routes)
    result = deliver([item], [], InMemoryReceiptStore() if receipts else None, 10, routes=routes)
    assert a.rows == b.rows == [{"id": 1}]
    assert result.delivery_status == "complete"


def test_target_ids_and_factory_slots():
    from strider.pipelines import BasePipeline
    from strider.pipelines.sink_router import _SinkRouter as SinkRouter, resolve_pipeline_id

    class Target(BasePipeline):
        def __init__(self, name="csv"):
            self.pipeline_id = name

        def save_items(self, table, items):
            raise AssertionError("validation must not write")

    assert resolve_pipeline_id(Target(), "reports") == "reports:csv"
    assert resolve_pipeline_id(Target("x" * 248), "report") == "report:" + "x" * 248
    assert resolve_pipeline_id(Target("x" * 249), "report").startswith("pid2_")
    assert resolve_pipeline_id(Target("x|y"), "report").startswith("pid2_")
    cfg = PipelineConfig(sink_concurrency=2)
    router = SinkRouter(spider_name="slots", pipeline_config=cfg,
                        pipeline_routes={"reports": lambda: [Target()]})
    router.close()
    names = iter(("a", "b"))
    with pytest.raises(ValueError, match="Inconsistent"):
        SinkRouter(spider_name="slots", pipeline_config=cfg,
                   pipeline_routes={"reports": lambda: [Target(next(names))]})
    with pytest.raises(ValueError, match="Duplicate"):
        SinkRouter(spider_name="slots", pipelines=[Target(), Target()])


@pytest.mark.parametrize("wrap", [False, True])
@pytest.mark.parametrize("default", [False, True])
def test_ordinary_routes_do_not_share_native_keys(wrap, default):
    from strider.network.item import Item
    from strider.pipelines import BasePipeline

    writes = {}

    class Native(BasePipeline):
        pipeline_id = "csv"

        def save_items(self, table, rows):
            raise AssertionError("native hook required")

        def write_with_idempotency_keys(self, table, rows, *, idempotency_keys, **kwargs):
            writes.setdefault(idempotency_keys[0], self)
            return True

    item = Item(id=1)
    item.table_name = "data"
    item.pipeline_routes = ["daily", "reports"]
    routes = {name: Native() for name in item.pipeline_routes}
    if default:
        item.pipeline_routes = []
        for name, pipe in routes.items():
            pipe.pipeline_id = name
    result = deliver([item], list(routes.values()) if default else [],
                     InMemoryReceiptStore() if wrap else None, 1, routes=None if default else routes)
    assert result.delivery_status == "complete"
    assert set(writes.values()) == set(routes.values())


@pytest.mark.parametrize("collide", [False, True])
def test_custom_receipt_names_are_checked_before_first_write(collide):
    from strider.network.item import Item
    from strider.pipelines import BasePipeline
    from strider.pipelines.receipt import IdempotentPipelineWrapper

    writes = []

    class Target(BasePipeline):
        def __init__(self, pid):
            self.pipeline_id = pid

        def save_items(self, table, rows):
            writes.append(self.pipeline_id)
            return True

    store = InMemoryReceiptStore()
    items = []
    for name in ("a", "b"):
        item = Item(id=1)
        item.table_name = "data"
        item.pipelines = [IdempotentPipelineWrapper(Target(name), store,
                          pipeline_name="shared" if collide else name)]
        items.append(item)
    cfg = RuntimeConfig(spider_name="custom", pipeline=PipelineConfig(allow_legacy_item_pipelines=True))
    ctx = RuntimeContext(cfg, queue=InMemoryLeaseQueue(), pipelines=[], receipt_store=store)
    try:
        if collide:
            with pytest.raises(ValueError, match="Conflicting custom receipt"):
                ctx.commit_items(items, request_id="x", lease_token="", committed_pipelines=set())
            assert not writes and not store._receipts
        else:
            assert ctx.commit_items(items, request_id="x", lease_token="", committed_pipelines=set())
            assert writes == ["a", "b"] and len(store._receipts) == 2
    finally:
        ctx.close()


@pytest.mark.parametrize("failure", ["rollback", "reply_lost"])
def test_mysql8_transaction_interruption_and_reopen(mysql_sink_tables, failure):
    import threading
    from unittest.mock import patch
    from strider.core.runtime import ParserWorker
    from strider.network.item import Item
    from strider.pipelines import InsertPolicy

    db, table, store = mysql_sink_tables
    q = InMemoryLeaseQueue()
    applied = []
    parses = []

    class Parser(BaseParser):
        def parse(self, request, response):
            parses.append(request.url)
            item = Item(id=1, price=4)
            item.table_name = table
            yield item
            yield from updates(table, 10)

    original = store.execute_batch_in_transaction
    triggered = []
    attempts = []

    def commit(**kw):
        ordinal = len(attempts)
        attempts.append(kw["item_keys"])
        business = kw["business_fn"]

        def execute(conn, cursor, reserved):
            business(conn, cursor, reserved)
            if ordinal == 2 and failure == "rollback":
                triggered.append(failure)
                raise RuntimeError("rollback after DML")
            if reserved:
                applied.append(ordinal)

        kw["business_fn"] = execute
        result = original(**kw)
        if ordinal == 2 and failure == "reply_lost":
            triggered.append(failure)
            raise RuntimeError("reply lost after COMMIT")
        return result

    assert q.enqueue_request(Request("https://example.invalid/x", auto_request=False,
                                     parser_name="Parser"), run_id="r", request_id="x")
    with patch.object(store, "execute_batch_in_transaction", side_effect=commit):
        for step, size in enumerate([100, 1]):
            cfg = RuntimeConfig(spider_name="s6", thread_count=1,
                                pipeline=PipelineConfig(batch_max_size=size),
                                retry=RetryConfig(max_retries=3, retry_delay_seconds=0))
            target = MysqlPipeline(db=db, insert_policy=InsertPolicy.UPSERT)
            ctx = RuntimeContext(cfg, run_id="r", queue=q, pipelines=[target], receipt_store=store,
                                 parser_registry=ParserRegistry([Parser()]))
            worker = ParserWorker("worker", ctx, threading.Event())
            try:
                worker.process_lease(q.claim("worker")[0])
                rows = db.find(f"SELECT price,stock FROM `{table}`")
                receipts = db.find(f"SELECT COUNT(*) FROM `{store._receipt_table}`")[0][0]
                assert triggered == [failure]
                if not step:
                    assert rows == ([(10, 9)] if failure == "rollback" else [(20, 5)])
                    assert receipts == (2 if failure == "rollback" else 3)
                    assert len(q.get_task_progress("x")["pipelines"]) == 2
                    assert not q.is_completed("x")
                else:
                    assert rows == [(10, 5)] and receipts == 4 and len(applied) == 4
                    assert q.is_completed("x") and len(parses) == 1
            finally:
                worker._close_owned_resources()
                ctx.close()


def test_late_custom_conflict_precedes_static_write():
    from strider.network.item import Item
    from strider.pipelines import BasePipeline
    from strider.pipelines.receipt import IdempotentPipelineWrapper

    writes = []

    class Target(BasePipeline):
        def __init__(self, name):
            self.pipeline_id = name

        def save_items(self, table, items):
            writes.append(self.pipeline_id)
            return True

    store = InMemoryReceiptStore()
    first, last = Item(id=1), Item(id=2)
    first.table_name = last.table_name = "data"
    last.pipelines = [IdempotentPipelineWrapper(Target("b"), store, pipeline_name="default:a")]
    cfg = RuntimeConfig(spider_name="mixed", pipeline=PipelineConfig(allow_legacy_item_pipelines=True))
    ctx = RuntimeContext(cfg, queue=InMemoryLeaseQueue(), pipelines=[Target("a")], receipt_store=store)
    try:
        with pytest.raises(ValueError, match="conflicts with a static"):
            ctx.commit_items([first, last], request_id="x", lease_token="", committed_pipelines=set())
        assert not writes and not store._receipts
    finally:
        ctx.close()


@pytest.mark.parametrize("size", [1, 100])
def test_overlapping_routes_preserve_each_targets_subsequence(size):
    from strider.pipelines import BasePipeline
    writes = {"a": [], "b": []}

    class Capture(BasePipeline):
        pipeline_id = "csv"

        def __init__(self, name):
            self.name = name

        def save_items(self, table, rows):
            raise AssertionError("expected update")

        def update_items(self, table, items, update_keys=()):
            writes[self.name].extend(item["price"] for item in items)
            return True

    items = list(updates("products", 10))
    items[0].pipeline_routes = ["a", "b"]
    items[1].pipeline_routes = ["a"]
    items[2].pipeline_routes = ["b", "a"]
    result = deliver(items, [], InMemoryReceiptStore(), size, routes={k: Capture(k) for k in writes})
    assert result.delivery_status == "complete"
    assert writes == {"a": [10, 20, 10], "b": [10, 10]}


def test_legacy_single_target_receipt_resumes_without_new_generation():
    from strider.network.item import Item
    from strider.pipelines import BasePipeline
    from strider.pipelines.receipt import default_item_key
    store = InMemoryReceiptStore()
    writes = []

    class Sink(BasePipeline):
        pipeline_id = "csv"

        def save_items(self, table, items):
            writes.extend(items)
            return True

    ctx = RuntimeContext(RuntimeConfig(spider_name="single"), run_id="r", queue=InMemoryLeaseQueue(),
                         pipelines=[Sink()], receipt_store=store)
    try:
        store.record_receipt("r", "x", "save:" + default_item_key("data", {"id": 1}), "default:csv")
        items = [Item(id=1), Item(id=2)]
        for item in items:
            item.table_name = "data"
        assert ctx.commit_items(items, request_id="x", lease_token="", committed_pipelines=set())
        assert writes == [{"id": 2}] and len(store._receipts) == 2
    finally:
        ctx.close()


@pytest.mark.parametrize("wrapped_first", [False, True])
@pytest.mark.parametrize("width", [23, 24, 25, 40, 0])
def test_native_retry_across_wrapper_switch(wrapped_first, width):
    from strider.core.runtime import ParserWorker
    from strider.network.item import Item
    from strider.pipelines import BasePipeline
    from threading import Event

    calls, applied, versions = [], set(), []
    store = InMemoryReceiptStore()
    queue = InMemoryLeaseQueue()

    class Parser(BaseParser):
        def parse(self, request, response):
            field = "v" * width or "blob"
            item = (UpdateItem if width else Item)(id=1, **{field: b"\x00\xff"})
            item.table_name = "products"
            if width:
                item.update_key = (field,)
            yield item

    class Native(BasePipeline):
        pipeline_id = "native"
        def save_items(self, *args):
            raise AssertionError("expected native hook")
        def write_with_idempotency_keys(self, table, rows, *, idempotency_keys, **options):
            calls.extend(idempotency_keys)
            applied.update(idempotency_keys)
            if len(calls) == 1:
                raise ConnectionError("accepted, reply lost")
            return True

    queue.enqueue_request(Request("https://example.invalid/x", auto_request=False,
                                  parser_name="Parser"), request_id="x", run_id="r")
    for wrapped in (wrapped_first, not wrapped_first):
        ctx = RuntimeContext(RuntimeConfig(spider_name="native", require_idempotent_sinks=True,
                             retry=RetryConfig(retry_delay_seconds=0)), queue=queue, run_id="r",
                             parser_registry=ParserRegistry([Parser()]), pipelines=[Native()],
                             receipt_store=store if wrapped else None)
        versions.append(ctx.pipeline_config_version)
        worker = ParserWorker("worker", ctx, Event())
        try:
            worker.process_lease(queue.claim("worker")[0])
        finally:
            worker._close_owned_resources()
            ctx.close()
    assert versions[0] == versions[1] and queue.is_completed("x")
    assert len(calls) == 2 and len(applied) == 1
    assert len(store._receipts) == int(not wrapped_first)
    assert all(len(k[2]) <= 64 for k in store._receipts)


@pytest.mark.parametrize("wrapped", [False, True])
def test_legacy_unconfirmed_long_operation_requires_external_reconciliation(wrapped):
    from strider.core.exceptions import MigrationError
    from strider.pipelines import BasePipeline
    from strider.pipelines.receipt import IdempotentPipelineWrapper
    from strider.pipelines.sink_router import buckets_from_item_events, execute_buckets_for_pipelines

    class Native(BasePipeline):
        pipeline_id = "native"
        def save_items(self, *args):
            raise AssertionError
        def write_with_idempotency_keys(self, *args, **kwargs):
            pytest.fail("unconfirmed legacy operation must not be sent")

    pipe = Native()
    if wrapped:
        pipe = IdempotentPipelineWrapper(pipe, InMemoryReceiptStore())
    old = {"operation": "update", "table": "data", "rows": [{"x": 1}], "update_keys": ["x" * 25]}
    with pytest.raises(MigrationError, match="legacy native key"):
        execute_buckets_for_pipelines([pipe], buckets_from_item_events([old]), request_id="x",
                                     lease_token="", committed_pipelines=set(), queue=InMemoryLeaseQueue(),
                                     batch_max_size=1, result_digest="same")


@pytest.mark.parametrize("task_seed", [False, True])
def test_native_seed_keys_with_long_update_survive_wrapper_switch(task_seed):
    from strider.core.task_runtime import TaskBatchRunner, InMemoryTaskSource
    from strider.pipelines import BasePipeline
    keys = []

    class Parser(BaseParser):
        def start_requests(self, *args):
            field = "value" * 8
            row = UpdateItem(id=1, **{field: 2})
            row.table_name, row.update_key = "products", (field,)
            yield row

    class Native(BasePipeline):
        pipeline_id = "native"
        def save_items(self, *args):
            raise AssertionError
        def write_with_idempotency_keys(self, table, rows, *, idempotency_keys, **kw):
            keys.extend(idempotency_keys)
            return True

    for store in (InMemoryReceiptStore(), None):
        options = dict(run_id="run", queue=InMemoryLeaseQueue(), pipelines=[Native()],
                       receipt_store=store, parser_registry=ParserRegistry([Parser()]))
        cfg = RuntimeConfig(spider_name="seed", require_idempotent_sinks=True, thread_count=1)
        if task_seed:
            executor = TaskBatchRunner(cfg, task_source=InMemoryTaskSource([{"id": "t"}]), **options)
        else:
            executor = RuntimeExecutor(RuntimeContext(cfg, **options))
        executor.run_blocking()
        assert executor.result.delivery_status == "complete"
    assert len(keys) == 2 and keys[0] == keys[1]


def test_compressed_save_cannot_alias_custom_48_character_key():
    import hashlib
    from strider.pipelines import BasePipeline
    from strider.pipelines.receipt import IdempotentPipelineWrapper, sink_execution_context

    class Native(BasePipeline):
        def save_items(self, *args):
            raise AssertionError
        def write_with_idempotency_keys(self, table, rows, *, idempotency_keys, **kw):
            writes.extend(idempotency_keys)
            return True

    store, writes = InMemoryReceiptStore(), []
    long_key = "v" * 100
    short_key = hashlib.sha256(("save:" + long_key).encode()).hexdigest()[:48]
    target = IdempotentPipelineWrapper(Native(), store, item_key_fn=lambda t, row, i: row["key"])
    for _ in range(2):
        with sink_execution_context(run_id="r", request_id="seed"):
            assert target.save_items("items", [{"key": long_key}, {"key": short_key}])
    assert len(set(writes)) == len(writes) == len(store._receipts) == 2
    from strider.core.exceptions import MigrationError
    store.record_receipt("r", "legacy", "save:" + short_key, target._pipeline_name)
    with sink_execution_context(run_id="r", request_id="legacy"):
        with pytest.raises(MigrationError, match="legacy save receipt"):
            target.save_items("items", [{"key": long_key}])
    assert len(writes) == 2

@pytest.mark.parametrize("explicit_key", [False, True])
def test_mysql8_dynamic_seed_committed_before_checkpoint(mysql_sink_tables, explicit_key):
    from unittest.mock import patch
    from strider.core.task_runtime import InMemoryTaskSource, TaskBatchRunner
    from strider.network.item import Item

    db, table, receipts = mysql_sink_tables
    source = InMemoryTaskSource([{"id": "one"}])
    store = source.create_default_dispatch_store()
    generated, hooks, applied, keys = [], [], [], []

    def target():
        from strider.pipelines.receipt import IdempotentPipelineWrapper
        sink = MysqlPipeline(db=db, pipeline_id="mysql")
        if not explicit_key:
            return sink

        def business_key(table, row, index):
            keys.append(row["id"])
            return "product-" + str(row["id"])

        return IdempotentPipelineWrapper(sink, receipts, pipeline_name="inventory", item_key_fn=business_key)

    class Seed(Item):
        def pre_to_db(self):
            self.price += 1
            hooks.append(self.price)

    class Parser(BaseParser):
        def start_requests(self, task):
            generated.append(task.id)
            sink = target()
            for key in (1, 2):
                row = Seed(id=key, price=10)
                row.table_name = table
                row.pipelines = [sink]
                yield row

    class Crash(BaseException):
        pass

    def start(size):
        cfg = RuntimeConfig(spider_name="seed", thread_count=1, pipeline=PipelineConfig(
            allow_legacy_item_pipelines=True, batch_max_size=size))
        return TaskBatchRunner(cfg, run_id="r", queue=InMemoryLeaseQueue(), pipelines=[],
            receipt_store=receipts, parser_registry=ParserRegistry([Parser()]),
            seed_pipeline_targets={"mysql": target()},
            task_source=source, dispatch_store=store)

    execute = receipts.execute_batch_in_transaction

    def record(**kwargs):
        write = kwargs["business_fn"]

        def business(conn, cursor, reserved):
            if reserved:
                applied.append(len(reserved))
            write(conn, cursor, reserved)

        return execute(**dict(kwargs, business_fn=business))

    with patch.object(receipts, "execute_batch_in_transaction", side_effect=record):
        task, = source.claim_tasks(lease_seconds=30)
        first = start(1)
        try:
            with patch.object(store, "record_seed_chunk", side_effect=Crash()), pytest.raises(Crash):
                first._dispatch_task_record(task)
            assert db.find(f"SELECT id,price FROM `{table}`") == [(1, 11)]
        finally:
            first._close_seed_parsers()
            first.context.close()
        second = start(100)
        try:
            second.recover_unfinished_dispatches()
            assert source.get_task_lease_state(task.task_id)[0] == 1
            assert db.find(f"SELECT id,price FROM `{table}` ORDER BY id") == [(1, 11), (2, 11)]
            assert db.find(f"SELECT COUNT(*) FROM `{receipts._receipt_table}`") == [(2,)]
            assert hooks == [11, 11] and len(generated) == 1 and applied == [1, 1]
            # 首次和接管各在首笔写入前核对两行，提交复用这次计算的键。
            assert keys == ([1, 2, 1, 2] if explicit_key else [])
        finally:
            second._close_seed_parsers()
            second.context.close()


@pytest.mark.parametrize("filtered", [False, True])
def test_dynamic_seed_mixed_order_and_filter_once(filtered):
    from strider.core.task_runtime import InMemoryTaskSource, TaskBatchRunner
    from strider.network.item import Item
    from strider.pipelines import BasePipeline

    writes, lookups, recorded = [], [], []

    class Target(BasePipeline):
        def __init__(self, name):
            self.pipeline_id = name

        def save_items(self, table, items):
            writes.append((self.pipeline_id, [row["value"] for row in items]))
            return True

    class Dedup:
        def get(self, key):
            lookups.append(key)
            return filtered

        def add(self, keys, skip_check=False):
            assert skip_check
            recorded.extend(keys)

    class Parser(BaseParser):
        def start_requests(self, task):
            a, b = Target("A"), Target("B")
            for value, targets in enumerate(([a], [a], [], [a, b]), 1):
                row = Item(value=value)
                row.table_name = "products"
                row.pipelines = targets
                yield row

    config = RuntimeConfig(spider_name="mixed", thread_count=1,
                           pipeline=PipelineConfig(allow_legacy_item_pipelines=True))
    runner = TaskBatchRunner(config, run_id="r", task_source=InMemoryTaskSource([{"id": 1}]),
        queue=InMemoryLeaseQueue(), parser_registry=ParserRegistry([Parser()]),
        pipelines=[Target("default")], item_dedup=Dedup())
    runner.run_blocking()
    assert runner.result.source_succeeded == 1 and runner.result.delivery_status == "complete"
    assert writes == ([] if filtered else [("A", [1, 2]), ("default", [3]), ("A", [4]), ("B", [4])])
    assert len(lookups) == 4 and len(recorded) == (0 if filtered else 4)


def test_mixed_seed_recovery_checks_actual_factory_slot_before_skipping_chunks():
    from unittest.mock import patch
    from strider.core.task_runtime import InMemoryTaskSource, TaskBatchRunner
    from strider.network.item import Item
    from strider.pipelines import BasePipeline

    writes = []

    class Target(BasePipeline):
        def __init__(self, name):
            self.pipeline_id = name

        def save_items(self, table, items):
            writes.append(self.pipeline_id)
            return True

    class Parser(BaseParser):
        def start_requests(self, task):
            for custom in (False, True):
                item = Item(value=1)
                item.table_name = "products"
                if custom:
                    item.pipelines = [Target("C")]
                yield item

    class Crash(BaseException):
        pass

    source = InMemoryTaskSource([{"id": "1"}])
    store = source.create_default_dispatch_store()
    queue = InMemoryLeaseQueue()

    def start(*orders):
        slots = iter(orders)
        config = RuntimeConfig(spider_name="factory", thread_count=1, pipeline=PipelineConfig(
            allow_legacy_item_pipelines=True, sink_concurrency=len(orders)))
        return TaskBatchRunner(config, run_id="r", task_source=source, dispatch_store=store,
            queue=queue, parser_registry=ParserRegistry([Parser()]),
            pipeline_factory=lambda: [Target(pid) for pid in next(slots)],
            seed_pipeline_targets={"C": Target("C")})

    runner = start("AB", "BA")
    checkpoint = store.record_seed_chunk

    def interrupt(*args, **kwargs):
        assert checkpoint(*args, **kwargs)
        raise Crash

    try:
        task, = source.claim_tasks(lease_seconds=30)
        with patch.object(runner.context._sink_router, "_select_slot", side_effect=lambda slots, req: slots[-1]), \
             patch.object(store, "record_seed_chunk", side_effect=interrupt), pytest.raises(Crash):
            runner._dispatch_task_record(task)
        assert writes == ["B"]
    finally:
        runner._close_seed_parsers()
        runner.context.close()
    for order in ("AB", "BA"):
        runner = start(order)
        try:
            runner.recover_unfinished_dispatches()
            if order == "AB":
                assert runner.context.missing_source_settlement and writes == ["B"]
                assert source.get_task_lease_state(task.task_id)[0] == 2
            else:
                assert writes == ["B", "A", "C"]
                assert source.get_task_lease_state(task.task_id)[0] == 1
        finally:
            runner._close_seed_parsers()
            runner.context.close()


def test_unresolved_dynamic_bucket_cannot_be_used_as_an_empty_output():
    from strider.core.exceptions import MigrationError
    from strider.pipelines.delivery_plan import buckets_from_item_events

    with pytest.raises(MigrationError, match="original pipeline"):
        buckets_from_item_events([dict(operation="save", table="products", route_label="custom_r0",
                                      rows=[{"value": 1}])])


@pytest.mark.parametrize("mode", ["plain", "auto", "wrapped", "conflict", "mysql"])
@pytest.mark.parametrize("reverse", [False, True])
@pytest.mark.parametrize("limit", [1, 2])
def test_shared_custom_instance_keeps_route_receipts(request, mode, reverse, limit):
    import threading
    from strider.network.item import Item
    from strider.pipelines import BasePipeline
    from strider.pipelines.identity import _route_label, resolve_pipeline_id
    from strider.pipelines.receipt import IdempotentPipelineWrapper

    if mode == "mysql":
        db, _, store = request.getfixturevalue("mysql_sink_tables")
    else:
        store = None if mode == "plain" else InMemoryReceiptStore()
    writes = []

    class Target(BasePipeline):
        def __init__(self, name):
            self.pipeline_id = name
            self.calls = set()
            self.closed = 0

        def save_items(self, table, rows):
            assert not self.closed
            self.calls.add(threading.get_ident())
            writes.extend((self.pipeline_id, row["id"]) for row in rows)
            return True

        def close(self):
            self.closed += 1

    cfg = RuntimeConfig(spider_name="custom", pipeline=PipelineConfig(
        allow_legacy_item_pipelines=True, max_legacy_custom_workers=limit))
    expected = set()
    for attempt in range(1 if mode in ("plain", "conflict") else 2):
        a, b = Target("a"), Target("b")
        groups = [[a], [a, b]]
        items = []
        for pipes in reversed(groups) if reverse else groups:
            item = Item(id=1)
            item.table_name = "data"
            route = _route_label("custom", [p.pipeline_id for p in pipes])
            names = [resolve_pipeline_id(p, route) for p in pipes]
            expected.update(names)
            if (mode in ("wrapped", "conflict")) != bool(attempt):
                pipes = [IdempotentPipelineWrapper(p, store, pipeline_name=(
                    p.pipeline_id if mode == "conflict" else name)) for p, name in zip(pipes, names)]
            item.pipelines = pipes
            items.append(item)
        ctx = RuntimeContext(cfg, run_id="r", queue=InMemoryLeaseQueue(), pipelines=[], receipt_store=store)
        progress = set()
        try:
            if mode == "conflict":
                with pytest.raises(ValueError, match="Conflicting custom receipt"):
                    ctx.commit_items(items, request_id="x", lease_token="", committed_pipelines=progress)
                assert not writes and not progress and not store._receipts
                return
            assert ctx.commit_items(items, request_id="x", lease_token="", committed_pipelines=progress)
        finally:
            ctx.close()
        assert writes == [(name, 1) for name in ("aba" if reverse else "aab")]
        assert len(progress) == 3 and len(a.calls) <= 1
        assert a.closed == b.closed == 1
        if mode == "mysql":
            names = [row[0] for row in db.find(f"SELECT pipeline_name FROM `{store._receipt_table}`")]
        elif store:
            names = [key[3] for key in store._receipts]
        else:
            continue
        assert len(names) == 3 and set(names) == expected



@pytest.mark.parametrize("failure", ["last", "first", "store", "static_conflict"])
def test_invalid_route_stops_entire_runtime_output(failure):
    from strider.core.events import InMemoryEventOutboxStore, PostCommitEvent
    from strider.network.item import Item
    from strider.pipelines import BasePipeline
    from strider.pipelines.receipt import IdempotentPipelineWrapper
    from strider.queue.base import QueueState

    writes, events, recorded, factories = [], [], [], []
    receipts, outbox, queue = InMemoryReceiptStore(), InMemoryEventOutboxStore(), InMemoryLeaseQueue()

    class Target(BasePipeline):
        pipeline_id = "sink"

        def save_items(self, table, rows):
            writes.extend(rows)
            return True

    def create():
        factories.append(1)
        return [Target()]

    class Dedup:
        def get(self, key):
            return False

        def add(self, keys, skip_check=False):
            recorded.extend(keys)

    class Parser(BaseParser):
        def parse(self, request, response):
            if request.request_id == "child":
                return
            yield Request("https://example.invalid/child", request_id="child", auto_request=False)
            yield PostCommitEvent("observe", {"value": 1})
            for i in range(2):
                item = Item(id=i)
                item.table_name = "data"
                if i != int(failure != "first"):
                    item.pipeline_routes = ["ok"]
                elif failure in ("last", "first"):
                    item.pipeline_routes = ["missing"]
                else:
                    store = receipts if failure == "static_conflict" else InMemoryReceiptStore()
                    name = "ok:sink" if failure == "static_conflict" else "late"
                    item.pipelines = [IdempotentPipelineWrapper(Target(), store, pipeline_name=name)]
                yield item

    cfg = RuntimeConfig(spider_name="invalid", thread_count=1, retry=RetryConfig(max_retries=0),
                        pipeline=PipelineConfig(allow_legacy_item_pipelines=True, sink_concurrency=2))
    ctx = RuntimeContext(cfg, run_id="r", queue=queue, parser_registry=ParserRegistry([Parser()]),
                         pipelines=[], pipeline_routes={"ok": create}, receipt_store=receipts,
                         event_outbox=outbox, event_handlers={"observe": events.append}, item_dedup=Dedup())
    queue.enqueue_request(Request("https://example.invalid/x", auto_request=False,
                                  parser_name="Parser"), request_id="x", run_id="r", max_retries=0)
    runtime = RuntimeExecutor(ctx)
    runtime.run_blocking(seed=False)
    assert queue.get_request_state("x") == QueueState.DEAD and runtime.result.dead == 1
    assert not writes and not recorded and not events and not receipts._receipts
    assert not any(outbox.stats().values()) and len(factories) == 2
    assert queue.get_request_state("child") is None
    assert queue.get_task_progress("x") == {"children": [], "pipelines": []}
    error = queue.get_dead_letters()[0].last_error
    assert "request_id='x'" in error and f"segment={1 if failure == 'first' else 2}" in error
    assert ("missing" if failure in ("last", "first") else "custom") in error


@pytest.mark.parametrize("entry", ["direct", "restored", "task_seed"])
def test_invalid_route_rejected_before_first_write(entry):
    from strider.core.task_runtime import InMemoryTaskSource, TaskBatchRunner
    from strider.network.item import Item
    from strider.pipelines import BasePipeline
    from strider.pipelines.delivery import execute_pipelines_for_items
    from strider.pipelines.delivery_plan import buckets_from_item_events, normalize_items_into_buckets

    writes, progress, queue = [], set(), InMemoryLeaseQueue()

    class Target(BasePipeline):
        pipeline_id = "sink"

        def save_items(self, table, rows):
            writes.extend(rows)
            return True

    items = [Item(id=1), Item(id=2)]
    for item in items:
        item.table_name = "data"
    items[-1].pipeline_routes = ["missing"]
    cfg = RuntimeConfig(spider_name="invalid", thread_count=1)
    receipts = InMemoryReceiptStore()
    if entry == "task_seed":
        class Parser(BaseParser):
            def start_requests(self, task):
                yield from items
                yield Request("https://example.invalid/root", request_id="root", auto_request=False)

        src = InMemoryTaskSource([{"id": "1"}], max_retries=0)
        runner = TaskBatchRunner(cfg, run_id="r", task_source=src, queue=queue, receipt_store=receipts,
                                 parser_registry=ParserRegistry([Parser()]), pipelines=[Target()])
        runner.run_blocking()
        assert runner.result.source_succeeded == 0 and queue.get_request_state("root") is None
    elif entry == "direct":
        with pytest.raises(KeyError, match="missing"):
            execute_pipelines_for_items([Target()], items, queue=queue, request_id="x", lease_token="",
                                        batch_max_size=1, committed_pipelines=progress)
    else:
        _, events, _ = normalize_items_into_buckets(items, invoke_pre_to_db=True)
        ctx = RuntimeContext(cfg, queue=queue, receipt_store=receipts, pipelines=[Target()])
        try:
            with pytest.raises(KeyError, match="missing"):
                ctx.commit_items([], buckets=buckets_from_item_events(events), request_id="x",
                                 lease_token="", committed_pipelines=progress)
        finally:
            ctx.close()
    assert not writes and not receipts._receipts and not progress



@pytest.mark.parametrize("fail_first", [False, True])
def test_custom_overflow_retry_reuses_live_instance(fail_first):
    from strider.network.item import Item
    from strider.pipelines import BasePipeline
    from strider.core.exceptions import MigrationError

    writes, closed = [], []

    class Target(BasePipeline):
        def __init__(self, name):
            self.pipeline_id = name
            self.fail = fail_first and name == "a"

        def save_items(self, table, rows):
            assert self.pipeline_id not in closed
            if self.fail:
                self.fail = False
                raise RuntimeError("first refused")
            writes.append(self.pipeline_id)
            return True

        def close(self):
            closed.append(self.pipeline_id)

    a, b = Target("a"), Target("b")
    cfg = RuntimeConfig(spider_name="reuse", pipeline=PipelineConfig(
        allow_legacy_item_pipelines=True, max_legacy_custom_workers=1))
    ctx = RuntimeContext(cfg, queue=InMemoryLeaseQueue(), pipelines=[], receipt_store=InMemoryReceiptStore())

    def commit(name, group):
        item = Item(id=1)
        item.table_name, item.pipelines = "data", group
        return ctx.commit_items([item], request_id=name, lease_token="", committed_pipelines=set())

    try:
        if fail_first:
            with pytest.raises(RuntimeError, match="first refused"):
                commit("x", [a, b])
        assert commit("x", [a, b]) and commit("y", [a, b])
        assert writes == list("abab")
        assert commit("z", [Target("c"), Target("d")])
        with pytest.raises(MigrationError, match="retired"):
            commit("again", [a, b])
    finally:
        ctx.close()
    assert sorted(closed) == list("abcd")


@pytest.mark.parametrize("invalid", [False, True])
def test_direct_default_alias_and_missing_custom_target(invalid):
    from strider.core.exceptions import MigrationError
    from strider.network.item import Item
    from strider.pipelines import BasePipeline
    from strider.pipelines.delivery import execute_buckets_for_pipelines
    from strider.pipelines.delivery_plan import normalize_items_into_buckets
    from strider.pipelines.receipt import IdempotentPipelineWrapper

    rows, progress, store = [], set(), InMemoryReceiptStore()

    class Target(BasePipeline):
        pipeline_id = "a"

        def save_items(self, table, items):
            rows.extend(items)
            return True

    items = [Item(id=1), Item(id=1)]
    for item in items:
        item.table_name = "data"
    items[1].pipeline_routes = ["default"]
    buckets, _, _ = normalize_items_into_buckets(items)
    if invalid:
        buckets[-1].update(route_label="custom:a", is_custom=True, route_names=(), custom_pipelines=[])
    pipe = IdempotentPipelineWrapper(Target(), store, pipeline_name="default:a")

    def run():
        return execute_buckets_for_pipelines(
            [pipe], buckets, queue=InMemoryLeaseQueue(), request_id="x", lease_token="",
            committed_pipelines=progress, result_digest="r", batch_max_size=1)

    if invalid:
        with pytest.raises(MigrationError, match="custom"):
            run()
        assert not rows and not progress and not store._receipts
    else:
        assert run()
        assert rows == [{"id": 1}, {"id": 1}] and len(store._receipts) == len(progress) == 2
        assert all("|default:a|" in key for key in progress)



@pytest.mark.parametrize("reverse", [True, False])
@pytest.mark.parametrize("valid", [True, False])
def test_equivalent_custom_wrapper_in_same_output(reverse, valid):
    from strider.network.item import Item
    from strider.pipelines import BasePipeline
    from strider.pipelines.identity import resolve_pipeline_id
    from strider.pipelines.receipt import IdempotentPipelineWrapper

    rows, store = [], InMemoryReceiptStore()

    class Target(BasePipeline):
        pipeline_id = "a"

        def save_items(self, table, items):
            rows.extend(items)
            return True

    a = Target()
    wrapped = IdempotentPipelineWrapper(a, store if valid else InMemoryReceiptStore(),
                                        pipeline_name=resolve_pipeline_id(a, "custom:a"))
    items = []
    for pipe in ([wrapped, a] if reverse else [a, wrapped]):
        item = Item(id=1)
        item.table_name, item.pipelines = "data", [pipe]
        items.append(item)
    cfg = RuntimeConfig(spider_name="mixed", pipeline=PipelineConfig(allow_legacy_item_pipelines=True))
    ctx = RuntimeContext(cfg, queue=InMemoryLeaseQueue(), pipelines=[], receipt_store=store)
    try:
        if valid:
            assert ctx.commit_items(items, request_id="x", lease_token="", committed_pipelines=set())
            assert len(rows) == len(store._receipts) == 2
        else:
            with pytest.raises(ValueError, match="receipt"):
                ctx.commit_items(items, request_id="x", lease_token="", committed_pipelines=set())
            assert not rows and not store._receipts
    finally:
        ctx.close()



def test_overflow_inflight_timeout_keeps_affinity_until_worker_exits():
    import threading
    from strider.network.item import Item
    from strider.pipelines import BasePipeline
    from strider.pipelines.delivery import SinkInFlightTimeoutError

    release, exited = threading.Event(), threading.Event()
    calls, closed = [], []

    class Target(BasePipeline):
        def __init__(self, pid):
            self.pipeline_id = pid

        def save_items(self, table, rows):
            assert self.pipeline_id not in closed
            if self.pipeline_id == "b":
                calls.append(threading.get_ident())
                if len(calls) == 1:
                    assert release.wait(3)
                    exited.set()
                else:
                    assert exited.is_set()
            return True

        def close(self):
            closed.append(self.pipeline_id)

    cfg = RuntimeConfig(spider_name="timeout", pipeline=PipelineConfig(
        allow_legacy_item_pipelines=True, max_legacy_custom_workers=1, sink_timeout_seconds=0.1))
    ctx = RuntimeContext(cfg, queue=InMemoryLeaseQueue(), pipelines=[])
    item = Item(id=1)
    item.table_name, item.pipelines = "data", [Target("a"), Target("b")]
    try:
        with pytest.raises(SinkInFlightTimeoutError):
            ctx.commit_items([item], request_id="x", lease_token="", committed_pipelines=set())
        assert not closed and len(calls) == 1
        release.set()
        assert ctx.commit_items([item], request_id="y", lease_token="", committed_pipelines=set())
    finally:
        release.set()
        ctx.close()
    assert len(calls) == 2 and calls[0] == calls[1]
    assert sorted(closed) == ["a", "b"]



@pytest.mark.parametrize("scenario", ["retired", "competing", "stale"])
def test_custom_pin_spans_child_publication(scenario):
    from unittest.mock import patch
    from strider.core.delivery import LoadedLeaseTask, PreparedLeaseOutput
    from strider.core.delivery_commit import CommitCoordinator, ChildRequestPublisher
    from strider.core.exceptions import MigrationError
    from strider.network.item import Item
    from strider.pipelines import BasePipeline
    from strider.pipelines.delivery_plan import normalize_items_into_buckets

    writes, queue = [], InMemoryLeaseQueue()

    class Target(BasePipeline):
        def __init__(self, name):
            self.pipeline_id = name

        def save_items(self, table, items):
            writes.append(self.pipeline_id)
            return True

    def make(pipe):
        item = Item(id=1)
        item.table_name, item.pipelines = "data", [pipe]
        return item

    cfg = RuntimeConfig(spider_name="pin", pipeline=PipelineConfig(
        allow_legacy_item_pipelines=True, max_legacy_custom_workers=1))
    ctx = RuntimeContext(cfg, queue=queue, pipelines=[])
    try:
        a = make(Target("a"))
        assert ctx.commit_items([a], request_id="warm", lease_token="", committed_pipelines=set())
        queue.enqueue("p", "{}")
        task = LoadedLeaseTask(queue.claim("w")[0], Request("https://example.invalid/p"), "P")
        output = PreparedLeaseOutput("ready", buckets=normalize_items_into_buckets([a])[0],
                                     child_entries=[{"child_id": "c", "payload_json": "{}"}])
        publisher = ChildRequestPublisher(ctx)
        commit = CommitCoordinator(ctx, publisher, ctx.commit_items)
        publish = publisher.publish_child

        def compete():
            assert ctx.commit_items([make(Target("b"))], request_id="q", lease_token="", committed_pipelines=set())

        def during(*args, **kwargs):
            compete()
            result = publish(*args, **kwargs)
            if scenario == "stale":
                task.lease.is_stale = True
            return result

        if scenario == "retired":
            compete()
            with pytest.raises(MigrationError, match="retired"):
                commit.commit(task, output)
            assert queue.get_request_state("c") is None and not queue.has_task_progress("p")
        else:
            with patch.object(publisher, "publish_child", side_effect=during):
                result = commit.commit(task, output)
            assert result.status == ("stale" if scenario == "stale" else "acked")
        assert writes == list("aba" if scenario == "competing" else "ab")
        assert not ctx._sink_router._custom_pins
    finally:
        ctx.close()


def test_overflow_shutdown_fences_last_submission():
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    from unittest.mock import patch
    from strider.network.item import Item
    from strider.pipelines import BasePipeline
    from strider.pipelines.sink_router import _PerSinkWorker

    submitting, stopping, written = Event(), Event(), Event()
    history = []

    class Target(BasePipeline):
        def __init__(self, pid):
            self.pipeline_id = pid

        def save_items(self, table, items):
            history.append("write-" + self.pipeline_id)
            if self.pipeline_id == "b":
                written.set()
            return True

        def close(self):
            history.append("close-" + self.pipeline_id)

    cfg = RuntimeConfig(spider_name="race", pipeline=PipelineConfig(
        allow_legacy_item_pipelines=True, max_legacy_custom_workers=1))
    ctx = RuntimeContext(cfg, queue=InMemoryLeaseQueue(), pipelines=[])
    item = Item(id=1)
    item.table_name, item.pipelines = "data", [Target("a"), Target("b")]
    submit, stop = _PerSinkWorker.execute_chunk_result, _PerSinkWorker.begin_close

    def at_submit(self, **kw):
        if kw["pipeline_override"].pipeline_id == "b":
            submitting.set()
            assert stopping.wait(3)
        return submit(self, **kw)

    def at_close(self, **kw):
        stopping.set()
        assert written.wait(3)
        return stop(self, **kw)

    try:
        with patch.object(_PerSinkWorker, "execute_chunk_result", at_submit), patch.object(
            _PerSinkWorker, "begin_close", at_close
        ), ThreadPoolExecutor(2) as pool:
            commit = pool.submit(ctx.commit_items, [item], request_id="x", lease_token="", committed_pipelines=set())
            assert submitting.wait(3)
            closed = pool.submit(ctx._sink_router.close)
            assert commit.result(4) and closed.result(4)
        assert history == ["write-a", "write-b", "close-b", "close-a"]
    finally:
        ctx.close()



def test_custom_overflow_worker_abnormal_exit():
    from asyncio import CancelledError
    from strider.network.item import Item
    from strider.pipelines import BasePipeline

    closed = []

    class Target(BasePipeline):
        def __init__(self, pid):
            self.pipeline_id = pid

        def save_items(self, table, rows):
            if self.pipeline_id == "b":
                raise CancelledError()
            return True

        def close(self):
            closed.append(self.pipeline_id)

    cfg = RuntimeConfig(spider_name="exit", pipeline=PipelineConfig(
        allow_legacy_item_pipelines=True, max_legacy_custom_workers=1))
    ctx = RuntimeContext(cfg, queue=InMemoryLeaseQueue(), pipelines=[])
    item = Item(id=1)
    item.table_name, item.pipelines = "data", [Target("a"), Target("b")]
    try:
        with pytest.raises(CancelledError):
            ctx.commit_items([item], request_id="x", lease_token="", committed_pipelines=set())
        worker, = ctx._sink_router._custom_workers.values()
        worker._thread.join(2)
        assert not worker._thread.is_alive()
    finally:
        ctx.close()
    assert sorted(closed) == ["a", "b"] and not worker._pending



@pytest.mark.parametrize("direct", [False, True])
@pytest.mark.parametrize("ordered", [1, "false"])
def test_legacy_order_marker_must_be_boolean(direct, ordered):
    from strider.core.exceptions import MigrationError
    from strider.pipelines import BasePipeline
    from strider.pipelines.delivery import execute_buckets_for_pipelines
    from strider.pipelines.delivery_plan import buckets_from_item_events

    written = []

    class Target(BasePipeline):
        pipeline_id = "sink"

        def save_items(self, table, items):
            written.extend(items)
            return True

    q = InMemoryLeaseQueue()
    assert q.enqueue("p", "{}")
    lease, = q.claim("worker")
    event = {"table": "t", "operation": "save", "rows": [{"id": 1}], "ordered": ordered}
    buckets = buckets_from_item_events([event, event])
    key = "d|default:sink|save|t||v1|0:9db90985616412f5b77dbe96"
    assert q.record_pipeline_committed("p", key, lease_token=lease.lease_token)
    kwargs = dict(request_id="p", lease_token=lease.lease_token, lease=lease,
                  result_digest="d", committed_pipelines={key})
    ctx = RuntimeContext(RuntimeConfig(spider_name="marker"), queue=q, pipelines=[Target()])
    try:
        with pytest.raises(MigrationError, match="legacy native key"):
            if direct:
                execute_buckets_for_pipelines(ctx.pipelines, buckets, queue=q, batch_max_size=1, **kwargs)
            else:
                ctx.commit_items([], buckets=buckets, **kwargs)
        assert not written and q.get_task_progress("p")["pipelines"] == [key]
    finally:
        ctx.close()

