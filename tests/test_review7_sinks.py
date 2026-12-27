"""第七轮第二阶段。以实际业务写入、旧收据和持久化派发验证接管。"""
from copy import deepcopy
from unittest.mock import patch

import pytest

from review6_cutover import native_samples, prior6  # noqa: F401
from test_mysql8_integration import mysql_test_cfg  # noqa: F401
from test_review4_sink import mysql_sink_tables  # noqa: F401
from test_review6_leases import single_source, queue_redis  # noqa: F401
from strider.network.item import Item
from strider.queue.base import QueueGovernanceConfig
from strider.core.base_parser import BaseParser
from strider.core.exceptions import MigrationError
from strider.core.runtime import PipelineConfig, RuntimeConfig, RuntimeContext
from strider.core.serialization import ParserRegistry
from strider.core.task_dispatch import TaskDispatchRecord, TaskDispatchStatus
from strider.core.task_runtime import InMemoryTaskSource, TaskBatchRunner
from strider.pipelines import BasePipeline
from strider.pipelines.delivery import execute_buckets_for_pipelines
from strider.pipelines.delivery_plan import buckets_from_item_events
from strider.pipelines.receipt import IdempotentPipelineWrapper, InMemoryReceiptStore
from strider.queue.base import InMemoryLeaseQueue


@pytest.fixture(params=["memory", "mysql"])
def receipts(request):
    if request.param == "memory":
        yield InMemoryReceiptStore()
    else:
        yield request.getfixturevalue("mysql_sink_tables")[2]


def inventory(store):
    if isinstance(store, InMemoryReceiptStore):
        return sorted(store._receipts)
    return sorted(store._db.find(
        f"SELECT run_id,request_id,item_key,pipeline_name FROM `{store._receipt_table}`"
    ))


@pytest.mark.parametrize("case", [
    "original", "renamed", "named", "unknown", "progress", "single", "prebucket", "seed", "safe_seed",
    "long25", "long40", "shared", "store", "direct", "old_absent", "new_name", "separate_clients",
])
def test_previous_receipt_cutover(native_samples, receipts, case):
    from strider.pipelines.progress import _DeliveryOrder

    rid, samples = native_samples
    layout = case if case in ("single", "named") else "pair"
    width = int(case[4:]) if case.startswith("long") else 24
    events, raw, keys = samples[f"{layout}/{width}/history"]
    names, rows = samples[f"{layout}/{width}/receipts"]
    old, = rows
    assert old[0:2] == ["r", rid] and old[3] == "old" and len(old[2]) <= 64
    if case == "direct":
        events, raw, keys = samples[f"{layout}/{width}/direct"]
        original = []
    else:
        receipts.record_receipts_batch("r", rid, [old[2]], "old")
        original = [tuple(old)]
    assert inventory(receipts) == original
    stale = InMemoryReceiptStore()
    stale._receipt_scope = receipts.receipt_scope
    target_ids = ["left:a", "right:b"] if layout == "named" else ["default:" + n for n in keys]
    calls, accepted = [], {("a", keys["a"])}
    safe = case in ("original", "single", "safe_seed", "new_name", "direct")

    class Native(BasePipeline):
        def __init__(self, name, pid):
            self.pipeline_id = name
            proof = dict(namespace="same" if case == "shared" else name, mode="wrapped", targets=target_ids,
                         status="accepted" if (name, keys[name]) in accepted else "absent")
            if case == "old_absent":
                proof["status"] = "absent"
            if case == "direct":
                proof["mode"] = "direct"
            elif case != "unknown":
                proof.update(receipt_name=names[name], receipt_store=object() if case == "store" else receipts)
            if case == "separate_clients" and name == "b":
                proof.update(receipt_name="other", receipt_store=stale)
            if case in ("direct", "new_name"):
                proof.update(current_receipt_name="now_" + name, current_receipt_store=receipts)
            self.legacy_native_key_evidence = {(pid, keys[name]): proof}

        def save_items(self, *args):
            raise AssertionError

        def write_with_idempotency_keys(self, table, items, *, idempotency_keys, **kwargs):
            key, = idempotency_keys
            calls.append((self.pipeline_id, key))
            accepted.add(calls[-1])
            return True

    src = InMemoryTaskSource([{"id": "1"}], max_retries=5)
    store = src.create_default_dispatch_store()
    queue = InMemoryLeaseQueue()
    if case.endswith("seed"):
        task, = src.claim_tasks()
        prior = TaskDispatchRecord("old", "r", "", "1", task.stable_key, task.lease_token,
                                   TaskDispatchStatus.STAGED, item_events=tuple(events))
        assert store.stage_dispatch(prior)[0] == "staged"

    if case == "separate_clients":
        receipts.record_receipts_batch("r", rid, [old[2]], "other")
        original = inventory(receipts)

    def attempt():
        pipes = []
        for name, pid in zip(keys, target_ids):
            pipe = Native(name, pid)
            if safe or case in ("unknown", "store", "progress", "separate_clients") or (name == "b" and case != "old_absent"):
                receipt = names[name] if safe or case in ("unknown", "store", "progress", "separate_clients") else "old"
                if case in ("direct", "new_name"):
                    receipt = "now_" + name
                pipe = IdempotentPipelineWrapper(pipe, receipts, pipeline_name=receipt)
            pipes.append(pipe)
        if case == "prebucket":
            return execute_buckets_for_pipelines(
                pipes, raw, request_id=rid, run_id="r", queue=queue, batch_max_size=1,
                result_digest="old", lease_token="", committed_pipelines=set())
        cfg = RuntimeConfig(spider_name="cutover")
        if case.endswith("seed"):
            runner = TaskBatchRunner(cfg, task_source=src, dispatch_store=store, run_id="r", queue=queue,
                                     pipelines=pipes, parser_registry=ParserRegistry([BaseParser()]))
            try:
                runner.recover_unfinished_dispatches()
                assert src.get_task_lease_state("1")[0] == (1 if safe else 2)
                if not safe:
                    current = store.prior_seed(prior)
                    assert not current.source_settled and current.item_events == tuple(events)
                    assert runner.context.missing_source_settlement and not current.seed_items_committed
                return True
            finally:
                runner._close_seed_parsers()
                runner.context.close()
        routes = dict(zip(("left", "right"), pipes)) if layout == "named" else None
        ctx = RuntimeContext(cfg, run_id="r", queue=queue, pipelines=[] if routes else pipes,
                             pipeline_routes=routes)
        try:
            buckets = buckets_from_item_events(events)
            committed = set()
            if case == "progress":
                committed.update(key for _, key, _, _ in _DeliveryOrder(None).chunks(
                    buckets[0], target_ids[-1], "old", 1))
            return ctx.commit_items([], request_id=rid, lease_token="", committed_pipelines=committed,
                                    buckets=buckets, result_digest="old")
        finally:
            ctx.close()

    for _ in range(2):
        if safe or case.endswith("seed"):
            assert attempt()
        else:
            with pytest.raises(MigrationError, match="legacy native key") as error:
                attempt()
            assert rid in str(error.value) and "target" in str(error.value)
        if not safe:
            assert not calls and inventory(receipts) == original
            assert accepted == {("a", keys["a"])}
    if safe:
        assert accepted == set(keys.items()) and len(inventory(receipts)) == len(keys) + int(case == "new_name")
        if case in ("direct", "new_name"):
            assert calls == list(keys.items())
        else:
            assert calls == ([] if layout == "single" else [("b", keys["b"])])


class Crash(BaseException):
    pass


def close_runner(runner):
    runner._close_seed_parsers()
    runner.context.close()


def seed_config(size=1):
    return RuntimeConfig(spider_name="seed7", thread_count=1, pipeline=PipelineConfig(
        allow_legacy_item_pipelines=True, batch_max_size=size,
        sink_retry_attempts=1, sink_retry_backoff_seconds=0))


def sample():
    return dict(price=11, meta={"details": [1, {"n": None}]}, raw=b"data", text="data")


class Mutator(BasePipeline):
    def __init__(self, name, seen, fail=False):
        self.pipeline_id, self.seen, self.fail = name, seen, fail

    def save_items(self, table, rows):
        self.seen.append((self.pipeline_id, deepcopy(rows)))
        if self.pipeline_id == "a":
            for row in rows:
                row["price"] = 99
                row["meta"]["details"][1]["n"] = 42
            if self.fail:
                self.fail = False
                return False
        return True


@pytest.mark.parametrize("when", ["before", "after"])
def test_seed_isolated_across_targets_retry_and_reclaim(single_source, when):
    src, store, factory = single_source
    store = store or src.create_default_dispatch_store()
    queue = factory(governance=QueueGovernanceConfig())
    generated, hooks, seen = [], [], []
    receipts = InMemoryReceiptStore()

    class Seed(Item):
        __table_name__ = "products"

        def pre_to_db(self):
            self.price += 1
            hooks.append(self.price)

    class Parser(BaseParser):
        def start_requests(self, task):
            generated.append(task.id)
            item = Seed(**dict(sample(), price=10))
            item.pipelines = [Mutator("a", seen, True), Mutator("b", seen)]
            yield item
            yield Seed(**dict(sample(), price=10))

    def start(size):
        return TaskBatchRunner(seed_config(size), run_id="r", task_source=src, dispatch_store=store,
                               queue=queue, pipelines=[Mutator("c", seen)], receipt_store=receipts,
                               parser_registry=ParserRegistry([Parser()]),
                               seed_pipeline_targets={n: Mutator(n, seen) for n in "ab"})

    confirm = store.record_seed_chunk

    def interrupt(*args):
        if when == "after":
            assert confirm(*args)
        raise Crash()

    runner = start(1)
    task, = src.claim_tasks(lease_seconds=60)
    try:
        with patch.object(store, "record_seed_chunk", side_effect=interrupt), pytest.raises(Crash):
            runner._dispatch_task_record(task)
        record, = store.list_active_dispatches("r")
        assert record.seed_cursor == int(when == "after")
        assert record.item_events[0]["rows"] == [sample()]
        record.item_events[0]["rows"][0]["meta"]["details"].clear()
        assert store.get_dispatch(record.dispatch_id).item_events[0]["rows"] == [sample()]
    finally:
        close_runner(runner)
    again = start(100)
    try:
        again.recover_unfinished_dispatches()
        assert src.get_task_lease_state(task.task_id)[0] == 1
        assert store.get_dispatch(record.dispatch_id).seed_cursor == 3
        assert hooks == [11, 11] and len(generated) == 1
        assert seen == [(name, [sample()]) for name in "aabc"]
        assert len(inventory(receipts)) == 3
    finally:
        close_runner(again)


@pytest.mark.parametrize("direct", [False, True])
def test_two_targets_cannot_modify_plan(direct):
    from strider.pipelines.delivery_plan import normalize_items_into_buckets

    row = Item(**sample())
    row.table_name = "products"
    buckets, events, _ = normalize_items_into_buckets([row])
    seen = []
    pipes = [Mutator(n, seen) for n in "ab"]
    queue = InMemoryLeaseQueue()
    if direct:
        assert execute_buckets_for_pipelines(
            pipes, buckets, request_id="x", run_id="r", queue=queue, batch_max_size=1,
            result_digest="d", lease_token="", committed_pipelines=set())
    else:
        ctx = RuntimeContext(seed_config(), queue=queue, pipelines=pipes)
        try:
            assert ctx.commit_items([], request_id="x", buckets=buckets, lease_token="", committed_pipelines=set())
        finally:
            ctx.close()
    assert seen == [(n, [sample()]) for n in "ab"]
    assert buckets[0]["rows"] == events[0]["rows"] == [sample()] and row.to_dict == sample()


@pytest.mark.parametrize("mode", ["same", "prefix", "default", "store", "missing", "late", "static", "factory", "old_static", "unwrapped", "reclaim"])
def test_recover_seed_keys_before_writing(receipts, mode, request):
    from strider.pipelines.mysql_pipeline import MysqlPipeline
    from strider.pipelines.receipt import MysqlReceiptStore

    src = InMemoryTaskSource([{"id": "1"}])
    store = src.create_default_dispatch_store()
    db, table = None, "products"
    if isinstance(receipts, MysqlReceiptStore):
        db, table, _ = request.getfixturevalue("mysql_sink_tables")
    generated, called, functions = [], [], []
    active = ["old"]

    class Target(BasePipeline):
        pipeline_id = "inventory"

        def save_items(self, table, rows):
            called.extend(r["id"] for r in rows)
            return True

    def make():
        def key(t, row, idx):
            functions.append((active[0], row["id"], idx))
            return active[0] + str(row["id"])

        sink = MysqlPipeline(db=db, pipeline_id="inventory") if db else Target()
        options = {} if active[0] == "default" else {"item_key_fn": key}
        return IdempotentPipelineWrapper(sink, other if active[0] == "store" else receipts,
                                         pipeline_name="inventory", **options)

    other = InMemoryReceiptStore()

    class Parser(BaseParser):
        def start_requests(self, task):
            generated.append(task.id)
            pipe = make()
            for n in (1, 2):
                item = Item(id=n, price=11)
                item.table_name = table
                if mode not in ("static", "factory", "old_static", "unwrapped", "reclaim"):
                    item.pipelines = [pipe]
                yield item

    def start(size):
        static = mode in ("static", "factory", "old_static", "unwrapped", "reclaim")
        options = {"pipeline_factory": lambda: [make()]} if mode == "factory" else {
            "pipelines": [Target() if active[0] in ("unwrapped", "reclaim") else make()] if static else []}
        return TaskBatchRunner(seed_config(size), run_id="r", task_source=src, dispatch_store=store,
                               queue=InMemoryLeaseQueue(), parser_registry=ParserRegistry([Parser()]),
                               seed_pipeline_targets={} if static else {"inventory": make()}, **options)

    def rows():
        return [r[0] for r in db.find(f"SELECT id FROM `{table}` ORDER BY id")] if db else called

    checkpoint = store.record_seed_chunk

    def interrupt(*args):
        if mode == "late":
            assert checkpoint(*args)
        raise Crash()

    runner = start(1)
    task, = src.claim_tasks(lease_seconds=60)
    try:
        with patch.object(store, "record_seed_chunk", side_effect=interrupt), pytest.raises(Crash):
            runner._dispatch_task_record(task)
        record, = store.list_active_dispatches("r")
        assert rows() == [1] and [r[2] for r in inventory(receipts)] == ["save:old1"]
    finally:
        close_runner(runner)
    if mode in ("old_static", "unwrapped", "reclaim"):
        original = store._dispatches[record.dispatch_id]["item_events"][0]
        saved_event = deepcopy(original)
        for key in list(original):
            if key.startswith("seed_"):
                del original[key]
    if mode == "missing":
        targets = store._dispatches[record.dispatch_id]["item_events"][0]["seed_targets"]
        saved = deepcopy(targets)
        for target in targets:
            target.pop("key_evidence", None)
    for policy in ([mode] if mode == "same" else [mode, mode] if mode in ("unwrapped", "reclaim") else [mode, mode, "same"]):
        active[0] = {"same": "old", "missing": "old", "default": "default", "store": "store"}.get(policy, "new")
        if policy in ("unwrapped", "reclaim"):
            active[0] = policy
        runner = start(100)
        try:
            if mode == "old_static" and policy == "same":
                original.update(saved_event)
            if mode == "missing" and policy == "same":
                targets[:] = saved
            if mode == "reclaim":
                assert src.nack_task(task.task_id, lease_token=task.lease_token)
                task, = src.claim_tasks(lease_seconds=60)
                runner._dispatch_task_record(task)
            else:
                runner.recover_unfinished_dispatches()
            current = store.prior_seed(record)
            assert len(generated) == 1
            if policy != "same":
                assert runner.context.missing_source_settlement and not current.source_settled
                assert current.seed_cursor == int(mode == "late")
                assert rows() == [1] and [r[2] for r in inventory(receipts)] == ["save:old1"]
                if db:
                    assert not called
                assert not inventory(other) and src.get_task_lease_state("1")[0] == 2
            else:
                assert current.source_settled and current.seed_cursor == 2 and rows() == [1, 2]
                assert src.get_task_lease_state("1")[0] == 1
                assert sorted(r[2] for r in inventory(receipts)) == ["save:old1", "save:old2"]
                assert len(generated) == 1
                if mode == "same":
                    assert functions == [("old", 1, 0), ("old", 2, 0)] * 2
        finally:
            close_runner(runner)


@pytest.mark.parametrize("shape", ["mixed", "named", "factory", "independent"])
@pytest.mark.parametrize("mode", ["plain", "auto", "wrapped"])
def test_same_pipeline_has_one_owner(shape, mode):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event, Lock, get_ident
    import hashlib
    from strider.pipelines.sink_router import _PerSinkWorker

    first, second, submitted, release = Event(), Event(), Event(), Event()
    seen, closes = [], []
    lock = Lock()
    active = peak = 0
    store = None if mode == "plain" else InMemoryReceiptStore()

    class Target(BasePipeline):
        pipeline_id = "p"

        def save_items(self, table, rows):
            nonlocal active, peak
            index = rows[0]["id"]
            with lock:
                assert not closes
                seen.append((index, get_ident()))
                active += 1
                peak = max(active, peak)
            try:
                if index == 1:
                    first.set()
                    assert release.wait(4)
                else:
                    second.set()
                return True
            finally:
                with lock:
                    active -= 1

        def close(self):
            closes.append((id(self), get_ident(), active))

    a = Target()
    b = Target() if shape == "independent" else a

    def wrap(pipe, label):
        if mode == "wrapped":
            return IdempotentPipelineWrapper(pipe, store, pipeline_name=label,
                                             item_key_fn=lambda t, r, i: label + str(r["id"]))
        return pipe

    opts = {}
    if shape == "mixed":
        opts["pipelines"] = [wrap(a, "left")]
    elif shape == "factory":
        opts["pipeline_factory"] = lambda: [wrap(a, "default")]
    else:
        opts.update(pipelines=[], pipeline_routes={"left": wrap(a, "left"), "right": wrap(b, "right")})
    cfg = RuntimeConfig(spider_name="physical", pipeline=PipelineConfig(
        allow_legacy_item_pipelines=True, sink_concurrency=2, max_legacy_custom_workers=1))
    ctx = RuntimeContext(cfg, run_id="r", queue=InMemoryLeaseQueue(), receipt_store=store, **opts)
    submit = _PerSinkWorker.execute_chunk_result
    ids = {}
    for n in range(20):
        slot = int.from_bytes(hashlib.blake2b(str(n).encode(), digest_size=4).digest(), "big") % 2
        ids[slot] = str(n)

    def record(worker, **kw):
        if kw["request_id"] == ids[1]:
            submitted.set()
        return submit(worker, **kw)

    def commit(i):
        row = Item(id=i)
        row.table_name = "products"
        if shape == "mixed" and i == 2:
            row.pipelines = [wrap(b, "right")]
        elif shape in ("named", "independent"):
            row.pipeline_routes = ["left" if i == 1 else "right"]
        progress = set()
        assert ctx.commit_items([row], request_id=ids[i-1], committed_pipelines=progress, lease_token="")
        assert len(progress) == 1

    try:
        with patch.object(_PerSinkWorker, "execute_chunk_result", record), ThreadPoolExecutor(2) as pool:
            one = pool.submit(commit, 1)
            try:
                assert first.wait(3)
                two = pool.submit(commit, 2)
                assert submitted.wait(3)
                crossed = second.wait(2 if shape == "independent" else 0.08)
            finally:
                release.set()
            one.result(4)
            two.result(4)
    finally:
        ctx.close()
        ctx.close()
    assert crossed == (shape == "independent")
    assert [i for i, _ in seen] == [1, 2]
    assert peak == len({thread for _, thread in seen}) == len(closes) == len({id(a), id(b)})
    assert {c[1] for c in closes} == {s[1] for s in seen} and all(c[2] == 0 for c in closes)
    assert not any(w["thread_alive"] for w in ctx.sink_health())
    if store:
        entries = inventory(store)
        assert len(entries) == 2
        if mode == "wrapped":
            assert {k[2] for k in entries} == ({"save:default1", "save:default2"} if shape == "factory"
                                                 else {"save:left1", "save:right2"})
        if shape != "factory":
            assert len({k[3] for k in entries}) == 2


def test_close_during_shared_reservation():
    from strider.pipelines.delivery_plan import normalize_items_into_buckets

    calls = []

    class Shared(BasePipeline):
        pipeline_id = "owner"

        def save_items(self, table, rows):
            calls.append(rows[0]["id"])
            return True

        def close(self):
            calls.append("close")

    owner = Shared()
    cfg = RuntimeConfig(spider_name="close7", pipeline=PipelineConfig(
        max_sink_workers=1, max_legacy_custom_workers=1, allow_legacy_item_pipelines=True))
    ctx = RuntimeContext(cfg, run_id="r", queue=InMemoryLeaseQueue(), pipelines=[owner])
    router = ctx._sink_router
    first, second = Item(id=1), Item(id=2)
    first.table_name = second.table_name = "data"
    second.pipelines = [owner]
    buckets = normalize_items_into_buckets([first, second], allow_legacy_item_pipelines=True)[0]
    try:
        with router.reserve_output(buckets, "x", "r", "d", 1, set()) as reserved:
            assert not router.close(timeout=0.05)
            assert not calls
            with pytest.raises(RuntimeError, match="closed"):
                ctx.commit_items([first], request_id="new", lease_token="", committed_pipelines=set())
            assert ctx.commit_items([], request_id="x", buckets=reserved, lease_token="", committed_pipelines=set())
        assert router.close(timeout=2)
    finally:
        ctx.close()
    assert calls == [1, 2, "close"]


@pytest.mark.parametrize("bad", ["missing", "class", "update", "wrong_signature", "named", "factory"])
@pytest.mark.parametrize("wrapped", [False, True])
@pytest.mark.parametrize("position", [1, 2])
def test_preflight_before_child_or_first_write(bad, wrapped, position):
    from strider.core.events import InMemoryEventOutboxStore, PostCommitEvent
    from strider.core.runtime import RuntimeExecutor, RetryConfig
    from strider.network.item import UpdateItem
    from strider.network.request import Request
    from strider.queue.base import QueueState

    class Target(BasePipeline):
        pipeline_id = "ok"

        def save_items(self, table, items):
            calls.extend(items)
            return True

    class NoUpdate(Target):
        pipeline_id = "bad"

    class Missing:
        pipeline_id = "bad"

    class Wrong(Target):
        pipeline_id = "bad"

        def save_items(self, table):
            raise AssertionError("wrong signature")

    class Dedup:
        def get(self, key):
            return False

        def add(self, keys, skip_check=False):
            recorded.extend(keys)

    class Parser(BaseParser):
        def parse(self, request, response):
            parsed.append(request.request_id)
            if request.request_id == "child":
                return
            yield Request("https://example.invalid/c", request_id="child", auto_request=False)
            yield PostCommitEvent("after", {})
            for n in (1, 2):
                if n == position:
                    row = UpdateItem(id=n, price=11) if operation == "update" else Item(id=n)
                    if operation == "update":
                        row.update_key = ("price",)
                    if bad in ("named", "factory"):
                        row.pipeline_routes = ["bad"]
                    else:
                        row.pipelines = [dict(missing=Missing(), update=NoUpdate(), wrong_signature=Wrong(),
                                              **{"class": NoUpdate})[bad]]
                else:
                    row = Item(id=n)
                row.table_name = "products"
                yield row

    def factory():
        factories.append(1)
        return [NoUpdate()]

    operation = "update" if bad in ("update", "named", "factory") else "save"
    calls, parsed, recorded, events, factories = [], [], [], [], []
    receipts, outbox, q = InMemoryReceiptStore(), InMemoryEventOutboxStore(), InMemoryLeaseQueue()
    cfg = RuntimeConfig(spider_name="validate7", thread_count=1, retry=RetryConfig(max_retries=0),
                        pipeline=PipelineConfig(allow_legacy_item_pipelines=True))
    routes = {"bad": factory if bad == "factory" else NoUpdate()} if bad in ("named", "factory") else {}
    ctx = RuntimeContext(cfg, run_id="r", queue=q, parser_registry=ParserRegistry([Parser()]),
                         pipelines=[Target()], pipeline_routes=routes,
                         receipt_store=receipts if wrapped else None, event_outbox=outbox,
                         event_handlers={"after": events.append}, item_dedup=Dedup())
    q.enqueue_request(Request("https://example.invalid/x", auto_request=False,
                              parser_name="Parser"), request_id="x", run_id="r", max_retries=0)
    runtime = RuntimeExecutor(ctx)
    runtime.run_blocking(seed=False)
    assert q.get_request_state("x") == QueueState.DEAD and runtime.result.dead == 1
    assert parsed == ["x"] and not q.get_request_state("child")
    assert not calls and not recorded and not events and not receipts._receipts
    assert not any(outbox.stats().values()) and len(factories) == int(bad == "factory")
    assert q.get_task_progress("x") == {"children": [], "pipelines": []}
    error = q.get_dead_letters()[0].last_error
    assert all(t in error for t in ("request_id='x'", f"segment={position}", "route=", "target=", operation))


@pytest.mark.parametrize("entry", ["direct", "restored", "task_seed"])
def test_preflight_update_does_not_accept_base_method(entry):
    from strider.pipelines.delivery import execute_pipelines_for_items
    from strider.pipelines.delivery_plan import normalize_items_into_buckets
    from strider.network.item import UpdateItem
    from strider.network.request import Request

    rows, progress, q = [], set(), InMemoryLeaseQueue()

    class OnlySave(BasePipeline):
        pipeline_id = "save"

        def save_items(self, table, items):
            rows.extend(items)
            return True

    items = [Item(id=1), UpdateItem(id=2, price=11)]
    for item in items:
        item.table_name = "products"
    items[-1].update_key = ("price",)
    store = InMemoryReceiptStore()
    wrapped = IdempotentPipelineWrapper(OnlySave(), store, pipeline_name="inventory")
    kwargs = dict(request_id="x", lease_token="", committed_pipelines=progress)
    if entry == "direct":
        with pytest.raises(MigrationError, match="update"):
            execute_pipelines_for_items([wrapped], items, batch_max_size=1, queue=q, **kwargs)
    elif entry == "restored":
        _, events, _ = normalize_items_into_buckets(items)
        ctx = RuntimeContext(seed_config(), queue=q, pipelines=[wrapped])
        try:
            with pytest.raises(MigrationError, match="update"):
                ctx.commit_items([], buckets=buckets_from_item_events(events), **kwargs)
        finally:
            ctx.close()
    else:
        class Parser(BaseParser):
            def start_requests(self, task):
                yield from items
                yield Request("https://example.invalid/root", request_id="root", auto_request=False)

        src = InMemoryTaskSource([{"id": "1"}], max_retries=0)
        runner = TaskBatchRunner(seed_config(), run_id="r", task_source=src, queue=q,
                                 parser_registry=ParserRegistry([Parser()]), pipelines=[wrapped])
        runner.run_blocking()
        assert not runner.result.source_succeeded and not q.get_request_state("root")
    assert not rows and not inventory(store) and not progress


@pytest.mark.parametrize("case", ["nested", "eviction", "overflow", "abnormal"])
def test_shared_instance_edge_ownership(case):
    from asyncio import CancelledError
    from threading import Event
    from strider.pipelines.delivery_plan import normalize_items_into_buckets

    closed, writes, done = [], [], Event()

    class Target(BasePipeline):
        def __init__(self, name):
            self.pipeline_id = name
            self._inner = {}

        def save_items(self, table, rows):
            if case == "abnormal" and self.pipeline_id == "b":
                raise CancelledError()
            writes.append(self.pipeline_id)
            return True

        def close(self):
            closed.append(self.pipeline_id)
            done.set()

    cfg = RuntimeConfig(spider_name="edge", pipeline=PipelineConfig(
        allow_legacy_item_pipelines=True, max_sink_workers=1 if case == "abnormal" else 3,
        max_legacy_custom_workers=1))
    a, b, c = (Target(name) for name in "abc")
    if case == "nested":
        store = InMemoryReceiptStore()

        def make(n, pipe):
            return IdempotentPipelineWrapper(pipe, store, pipeline_name=n)

        with pytest.raises(MigrationError, match="nested"):
            ctx = RuntimeContext(cfg, pipelines=[], queue=InMemoryLeaseQueue(), pipeline_routes={
                "x": lambda: make("one", a), "y": lambda: make("two", make("three", a))})
            ctx.close()
        assert closed == ["a"] and not writes
        return

    def item(*pipes):
        row = Item(id=1)
        row.table_name = "products"
        if pipes:
            row.pipelines = list(pipes)
        return row

    def send(*pipes):
        return ctx.commit_items([item(*pipes)], request_id="y", lease_token="", committed_pipelines=set())

    ctx = RuntimeContext(cfg, pipelines=[a] if case == "abnormal" else [], queue=InMemoryLeaseQueue())
    router = ctx._sink_router
    workers = []
    try:
        if case == "abnormal":
            buckets = normalize_items_into_buckets([item()])[0]
            with router.reserve_output(buckets, "x", "r", "d", 1, set()) as bound:
                with pytest.raises(CancelledError):
                    send(b)
                assert not done.wait(0.1)
                with pytest.raises(RuntimeError, match="closed"):
                    ctx.commit_items([], request_id="x", buckets=bound, lease_token="", committed_pipelines=set())
            assert done.wait(2) and not writes
        else:
            assert send(a)
            workers.extend(router._custom_workers.values())
            if case == "eviction":
                assert send(b)
                with pytest.raises(MigrationError, match="retired"):
                    send(a)
            else:
                assert send(a, b, c)
                with pytest.raises(MigrationError, match="retired"):
                    send(b)
    finally:
        ctx.close()
        for worker in workers:
            thread = worker.begin_close()
            if thread:
                thread.join(2)
    assert sorted(closed) == list("abc" if case == "overflow" else "ab")


@pytest.mark.parametrize("mode", ["static", "dynamic", "shared", "direct"])
def test_bound_transaction_capability(mode):
    from strider.network.item import UpdateItem
    from strider.pipelines.delivery import execute_pipelines_for_items
    from strider.pipelines.receipt import CommitResult, TransactionalPipeline

    probes, calls = [], []
    store = InMemoryReceiptStore()

    class Target(TransactionalPipeline):
        pipeline_id = "tx"

        def save_items(self, *args):
            raise AssertionError

        def supports_receipt_store(self, receipt_store):
            probes.append(receipt_store)
            return len(probes) <= 2

        def commit_with_receipts(self, table, rows, **opts):
            calls.append((opts["operation"], rows[0]["price"]))
            return CommitResult(ok=True)

    pipe = Target()
    wrapped = IdempotentPipelineWrapper(pipe, store, pipeline_name="outer")
    queue = InMemoryLeaseQueue()
    ctx = RuntimeContext(seed_config(), pipelines=[] if mode in ("dynamic", "direct") else [wrapped],
                         receipt_store=store, queue=queue)
    try:
        for price in (11, 12):
            item = UpdateItem(id=1, price=price)
            item.table_name, item.update_key = "products", ("price",)
            if mode == "dynamic" or (mode == "shared" and price == 12):
                item.pipelines = [pipe]
            kwargs = dict(request_id=str(price), lease_token="", committed_pipelines=set())
            if mode == "direct":
                assert execute_pipelines_for_items([wrapped], [item], batch_max_size=1, queue=queue, **kwargs)
            else:
                assert ctx.commit_items([item], **kwargs)
        assert calls == [("update", 11), ("update", 12)] and probes == [store]
        assert not inventory(store)  # 只有事务实现有权写收据，框架不能补记普通更新。
    finally:
        ctx.close()


@pytest.mark.parametrize("mode", ["coroutine", "generator", "native", "hidden", "future", "valid_native"])
@pytest.mark.parametrize("wrapped", [False, True])
def test_callable_operation(mode, wrapped):
    from strider.network.item import UpdateItem
    from strider.pipelines.delivery import execute_pipelines_for_items

    writes, progress = [], set()

    class AsyncWrite:
        async def __call__(self, table, items, **kwargs):
            return True

    class GeneratorWrite:
        def __call__(self, table, items, **kwargs):
            yield True

    class Target(BasePipeline):
        pipeline_id = "target"

        def save_items(self, table, items):
            writes.append("save")
            return True

    target = Target()
    if mode == "native":
        target.write_with_idempotency_keys = AsyncWrite()
    elif mode == "valid_native":
        def native(table, items, **kwargs):
            writes.append((kwargs["operation"], items[0]["price"]))
            return True
        target.write_with_idempotency_keys = native
    elif mode == "future":
        from concurrent.futures import Future
        failed = Future()
        failed.set_exception(RuntimeError("not committed"))
        target.update_items = lambda *args, **kw: failed
    elif mode == "hidden":
        target.update_items = lambda *args, **kw: AsyncWrite()(*args, **kw)
    else:
        target.update_items = GeneratorWrite() if mode == "generator" else AsyncWrite()
    row = UpdateItem(id=2, price=11)
    row.table_name, row.update_key = "products", ("price",)
    items = [row]
    if mode in ("coroutine", "generator"):
        first = Item(id=1)
        first.table_name = "products"
        items.insert(0, first)
    store = InMemoryReceiptStore()
    pipe = IdempotentPipelineWrapper(target, store) if wrapped else target

    def deliver():
        return execute_pipelines_for_items([pipe], items, batch_max_size=1, queue=InMemoryLeaseQueue(),
                                           request_id="x", lease_token="", committed_pipelines=progress)

    if mode == "valid_native":
        assert deliver() and writes == [("update", 11)]
        assert len(inventory(store)) == int(wrapped)
    else:
        with pytest.raises(MigrationError, match="synchronous"):
            deliver()
        assert not writes and not inventory(store) and not progress


@pytest.mark.parametrize("other", [False, True])
def test_shared_transaction_probe_during_write(other):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    from strider.pipelines.receipt import CommitResult, TransactionalPipeline
    from strider.pipelines.sink_router import _PerSinkWorker

    started, release, queued = Event(), Event(), Event()
    probes, writes = [], []

    class Tx(TransactionalPipeline):
        pipeline_id = "shared"

        def save_items(self, *args):
            raise AssertionError

        def supports_receipt_store(self, store):
            probes.append(started.is_set())
            return True

        def commit_with_receipts(self, table, rows, **opts):
            writes.append(rows[0]["id"])
            if rows[0]["id"] == 1:
                started.set()
                assert release.wait(5)
            return CommitResult(ok=True)

    pipe = Tx()
    store = InMemoryReceiptStore()
    left = IdempotentPipelineWrapper(pipe, store, pipeline_name="left")
    right = IdempotentPipelineWrapper(pipe, InMemoryReceiptStore() if other else store, pipeline_name="right")
    ctx = RuntimeContext(seed_config(), pipelines=[left], queue=InMemoryLeaseQueue())
    submit = _PerSinkWorker.execute_chunk_result

    def call(i):
        row = Item(id=i)
        row.table_name = "products"
        if i == 2:
            row.pipelines = [right]
        return ctx.commit_items([row], request_id=str(i), lease_token="", committed_pipelines=set())

    def track(worker, **kwargs):
        if kwargs["request_id"] == "2":
            queued.set()
        return submit(worker, **kwargs)

    try:
        with patch.object(_PerSinkWorker, "execute_chunk_result", track), ThreadPoolExecutor(2) as pool:
            first = pool.submit(call, 1)
            try:
                assert started.wait(3)
                second = pool.submit(call, 2)
                if other:
                    with pytest.raises(MigrationError, match="receipt_store"):
                        second.result(2)
                    assert not queued.is_set()
                else:
                    assert queued.wait(3)
                assert probes == [False] and writes == [1]
            finally:
                release.set()
            assert first.result(3)
            assert call(2) if other else second.result(3)
            assert writes == [1, 2] and probes == ([False, True] if other else [False])
    finally:
        ctx.close()


@pytest.mark.parametrize("when", ["before", "after", "conflict"])
def test_stage2_joint(native_samples, receipts, when):
    from strider.network.item import UpdateItem
    from strider.network.request import Request

    rid, samples = native_samples
    _, (old,) = samples["pair/24/receipts"]
    receipts.record_receipts_batch("r", rid, [old[2]], "old")
    src = InMemoryTaskSource([{"id": "1"}], max_retries=0)
    store, queue = src.create_default_dispatch_store(), InMemoryLeaseQueue()
    seen, hooks, generated, closed = [], [], [], []

    class Target(Mutator):
        def close(self):
            closed.append(self)

    class Seed(Item):
        __table_name__ = "products"

        def pre_to_db(self):
            self.price += 1
            hooks.append(self.price)

    def start(size):
        shared = Target("a", seen)

        def wrap(name):
            return IdempotentPipelineWrapper(shared, receipts, pipeline_name=name,
                                             item_key_fn=lambda t, row, idx: name + str(row["id"]))

        dynamic = wrap("right")

        class Parser(BaseParser):
            def start_requests(self, task):
                generated.append(task.id)
                for custom in (False, True):
                    for i in (1, 2):
                        row = Seed(**dict(sample(), id=i, price=10))
                        if custom:
                            row.pipelines = [dynamic]
                        yield row
                if when == "conflict":
                    yield Request("https://example.invalid/root", request_id="root", auto_request=False)
                    last = UpdateItem(id=3, price=10)
                    last.table_name, last.update_key = "products", ("price",)
                    yield last

        return TaskBatchRunner(seed_config(size), run_id="r", task_source=src, dispatch_store=store,
                               queue=queue, pipelines=[wrap("left")], parser_registry=ParserRegistry([Parser()]),
                               seed_pipeline_targets={"a": dynamic})

    runner = start(1)
    if when == "conflict":
        with patch.object(store, "record_seed_chunk", wraps=store.record_seed_chunk) as checkpoint:
            runner.run_blocking()
        assert not runner.result.source_succeeded and not queue.get_request_state("root")
        assert not checkpoint.called and not seen and inventory(receipts) == [tuple(old)]
        assert len(closed) == 1 and len(generated) == 1 and hooks == [11] * 4
        return

    confirm = store.record_seed_chunk

    def interrupt(*args):
        if when == "after":
            assert confirm(*args)
        raise Crash()

    task, = src.claim_tasks(lease_seconds=60)
    try:
        with patch.object(store, "record_seed_chunk", side_effect=interrupt), pytest.raises(Crash):
            runner._dispatch_task_record(task)
        record, = store.list_active_dispatches("r")
        assert record.seed_cursor == int(when == "after")
        assert inventory(receipts) == sorted([tuple(old), ("r", rid, "save:left1", "left")])
        assert len(seen) == 1
    finally:
        close_runner(runner)
    again = start(100)
    try:
        again.recover_unfinished_dispatches()
        again.recover_unfinished_dispatches()
        saved = store.get_dispatch(record.dispatch_id)
        assert saved.seed_cursor == 4 and saved.seed_items_committed
        assert src.get_task_lease_state("1")[0] == 1
        assert seen == [("a", [dict(sample(), id=i)]) for i in (1, 2, 1, 2)]
        assert hooks == [11] * 4 and len(generated) == 1
        expected = [("r", rid, "save:" + n + str(i), n) for n in ("left", "right") for i in (1, 2)]
        assert inventory(receipts) == sorted([tuple(old), *expected])
    finally:
        close_runner(again)
    assert len(closed) == 2 and closed[0] is not closed[1]


@pytest.mark.parametrize("window", ["retired", "probing"])
def test_dynamic_probe_and_retirement(window):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    from strider.pipelines.receipt import CommitResult, TransactionalPipeline

    probes, writes, closes = [], [], []
    entered, release, retired = Event(), Event(), Event()
    a, b = InMemoryReceiptStore(), InMemoryReceiptStore()

    class Tx(TransactionalPipeline):
        pipeline_id = "tx"

        def save_items(self, table, items):
            raise AssertionError

        def supports_receipt_store(self, store):
            probes.append(store)
            if window == "probing" and store is b:
                entered.set()
                assert release.wait(5)
            return True

        def commit_with_receipts(self, table, rows, **kwargs):
            writes.append(kwargs["receipt_store"])
            return CommitResult(ok=True)

        def close(self):
            closes.append(1)
            retired.set()

    class Next(BasePipeline):
        pipeline_id = "next"

        def save_items(self, table, rows):
            return True

    cfg = RuntimeConfig(spider_name="retire", pipeline=PipelineConfig(
        allow_legacy_item_pipelines=True, max_legacy_custom_workers=1))
    ctx = RuntimeContext(cfg, pipelines=[], queue=InMemoryLeaseQueue())
    tx = Tx()

    def send(pipe):
        row = Item(id=1)
        row.table_name, row.pipelines = "products", [pipe]
        return ctx.commit_items([row], request_id="x", lease_token="", committed_pipelines=set())

    left = IdempotentPipelineWrapper(tx, a, pipeline_name="a")
    right = IdempotentPipelineWrapper(tx, b, pipeline_name="b")
    try:
        assert send(left)
        if window == "retired":
            assert send(Next()) and retired.wait(2)
            with pytest.raises(MigrationError, match="retired"):
                send(right)
            assert probes == [a] and writes == [a]
        else:
            with ThreadPoolExecutor(2) as pool:
                pending = pool.submit(send, right)
                try:
                    assert entered.wait(2)
                    assert not ctx._sink_router.close(timeout=0.1)
                    assert not retired.is_set()
                finally:
                    release.set()
                with pytest.raises(RuntimeError, match="closed"):
                    pending.result(3)
                assert retired.wait(2) and probes == [a, b] and writes == [a]
    finally:
        ctx.close()
    assert closes == [1]


@pytest.mark.parametrize("case", ["hybrid", "save_only", "v2", "business"])
def test_seed_entry_change_keeps_evidence(native_samples, receipts, case):
    from strider.network.item import UpdateItem
    from strider.pipelines.receipt import CommitResult, TransactionalPipeline

    rid, samples = native_samples
    events, _, keys = samples["single/24/direct"]
    src = InMemoryTaskSource([{"id": "1"}], max_retries=0)
    store = src.create_default_dispatch_store()
    task, = src.claim_tasks(lease_seconds=60)
    writes = []

    class Plain(BasePipeline):
        pipeline_id = "a"

        def save_items(self, *args):
            raise AssertionError

    class Actual(Plain):
        def update_items(self, table, rows, update_keys):
            writes.extend(row["id"] for row in rows)
            if case == "business" and writes[-1] == 2:
                raise MigrationError("business failed")
            return True

    class Native(Plain):
        legacy_native_key_evidence = {("default:a", keys["a"]): dict(
            targets=["default:a"], namespace="a", mode="direct", status="accepted")}

        def write_with_idempotency_keys(self, table, rows, *, idempotency_keys, **kwargs):
            writes.extend(idempotency_keys)
            return True

    class Hybrid(Native, TransactionalPipeline):
        def supports_receipt_store(self, store):
            return True

        def commit_with_receipts(self, table, rows, **kwargs):
            writes.append("transaction")
            return CommitResult(ok=True)

    class Parser(BaseParser):
        def start_requests(self, task):
            for i in (1, 2):
                item = UpdateItem(id=i, price=11)
                item.table_name, item.update_key = "products", ("price",)
                yield item

    def start(pipe):
        return TaskBatchRunner(seed_config(), run_id="r", task_source=src, dispatch_store=store,
                               queue=InMemoryLeaseQueue(), parser_registry=ParserRegistry([Parser()]),
                               pipelines=[IdempotentPipelineWrapper(pipe, receipts, pipeline_name="a")])

    legacy = case in ("hybrid", "save_only")
    if legacy:
        record = TaskDispatchRecord("old", "r", "", "1", task.stable_key, task.lease_token,
                                    TaskDispatchStatus.STAGED, item_events=tuple(events))
        assert store.stage_dispatch(record)[0] == "staged"
    else:
        runner = start(Actual())
        try:
            with patch.object(store, "record_seed_chunk", side_effect=Crash), pytest.raises(Crash):
                runner._dispatch_task_record(task)
            record, = store.list_active_dispatches("r")
            assert writes == [1] and len(inventory(receipts)) == 1
        finally:
            close_runner(runner)
    original = inventory(receipts)
    for _ in range(2 if case != "business" else 0):
        runner = start(Hybrid() if case == "hybrid" else Plain())
        try:
            runner.recover_unfinished_dispatches()
            current = store.get_dispatch(record.dispatch_id)
            assert runner.context.missing_source_settlement
            assert src.get_task_lease_state("1")[0] == 2 and not current.source_settled
            assert current.seed_cursor == 0 and current.item_events == record.item_events
            assert writes == ([] if legacy else [1]) and inventory(receipts) == original
        finally:
            close_runner(runner)
    runner = start(Native() if legacy else Actual())
    try:
        runner.recover_unfinished_dispatches()
        if case == "business":
            assert src.get_task_lease_state("1")[0] == -1 and inventory(receipts) == original
            assert writes[0] == 1 and writes[1:] and set(writes[1:]) == {2}
        else:
            assert src.get_task_lease_state("1")[0] == 1
            assert writes == ([keys["a"]] if legacy else [1, 2])
            assert all(row[1] == rid for row in inventory(receipts))
    finally:
        close_runner(runner)
