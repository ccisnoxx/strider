"""D1 的提交窗口和目标端保证。F1 复用相同的真实指纹查询。"""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
import json
import threading
import time
from unittest.mock import patch
import uuid

import pytest

from test_mysql8_integration import mysql_test_cfg  # noqa: F401
from test_review3_stage1_queue import queue_redis  # noqa: F401
from test_review4_sink import mysql_sink_tables  # noqa: F401
from strider.core.base_parser import BaseParser
from strider.core.runtime import ParserWorker, RetryConfig, RuntimeConfig, RuntimeContext
from strider.core.serialization import ParserRegistry
from strider.dedup.redis_item_dedup import RedisItemDedup
from strider.network.item import Item
from strider.network.request import Request
from strider.pipelines import BasePipeline, InsertPolicy
from strider.pipelines.mysql_pipeline import MysqlPipeline
from strider.pipelines.receipt import InMemoryReceiptStore
from strider.queue.base import InMemoryLeaseQueue, QueueGovernanceConfig
from strider.queue.partitioned import PartitionedQueueBackend
from strider.queue.redis_lease import RedisLeaseQueue


class Product(Item):
    __table_name__ = "products"


class History(RedisItemDedup):
    def __init__(self, client, concurrent=False):
        super().__init__(namespace=uuid.uuid4().hex, redis_client=client)
        self.barrier = threading.Barrier(2, timeout=5) if concurrent else None
        self.lookups = []

    def get(self, datas):
        result = super().get(datas)
        self.lookups.extend(result if isinstance(result, list) else [result])
        if self.barrier:
            self.barrier.wait()
        return result


def deliver(history, pipelines, rows, *, store=None, table="products", queue=None, request_id="x",
            unique_key=None):
    class Parser(BaseParser):
        def parse(self, request, response):
            for row in rows:
                item = Product(**row)
                item.table_name = table
                if unique_key:
                    item.unique_key = unique_key
                yield item

    if queue is None:
        queue = InMemoryLeaseQueue()
        queue.enqueue_request(Request("https://example.invalid/item", parser_name="Parser", auto_request=False),
                              request_id=request_id, run_id="run", max_retries=1)
    ctx = RuntimeContext(RuntimeConfig(spider_name="d1", retry=RetryConfig(retry_delay_seconds=0)),
                         run_id="run", queue=queue, item_dedup=history, receipt_store=store,
                         parser_registry=ParserRegistry([Parser()]), pipelines=pipelines)
    worker = ParserWorker(request_id, ctx, threading.Event())
    try:
        worker.process_lease(queue.claim(request_id)[0])
    finally:
        worker._close_owned_resources()
        ctx.close()
    return queue


def pair(send, concurrent):
    if concurrent:
        with ThreadPoolExecutor(2) as pool:
            queues = list(pool.map(send, ("a", "b")))
    else:
        queues = list(map(send, ("a", "b")))
    assert all(q.is_completed(rid) for q, rid in zip(queues, ("a", "b")))


@pytest.mark.parametrize("receipts", [False, True])
@pytest.mark.parametrize("concurrent", [False, True])
def test_history_is_not_a_cross_request_reservation(queue_redis, receipts, concurrent):
    history = History(queue_redis, concurrent)
    store = InMemoryReceiptStore() if receipts else None
    writes = []

    class Sink(BasePipeline):
        def save_items(self, table, items):
            writes.extend(items)
            return True

    rows = [{"id": 1}, {"id": 1}]
    pair(lambda rid: deliver(history, [Sink()], rows, store=store, request_id=rid), concurrent)
    assert history.lookups[:2] == ([0, 0] if concurrent else [0, 1])
    assert writes == [{"id": 1}] * (2 if concurrent else 1)
    assert history.cardinality() == 1
    if store:
        assert len(store._receipts) == len(writes)


@pytest.mark.parametrize("policy", [InsertPolicy.IGNORE_DUPLICATE, InsertPolicy.UPSERT])
def test_mysql8_unique_business_key(queue_redis, mysql_sink_tables, policy):
    db, table, store = mysql_sink_tables
    history = History(queue_redis, concurrent=True)
    calls = {}

    class Target(MysqlPipeline):
        def commit_with_receipts(self, table, items, **kwargs):
            result = super().commit_with_receipts(table, items, **kwargs)
            calls[items[0]["price"]] = result.affected_rows
            return result

    def send(rid):
        price = 10 if rid == "a" else 20
        return deliver(history, [Target(db=db, insert_policy=policy)], [{"id": 1, "price": price}],
                       store=store, table=table, request_id=rid, unique_key=("id",))

    pair(send, True)
    assert history.lookups == [0, 0] and history.cardinality() == 1
    assert sorted(calls.values()) == ([0, 1] if policy == InsertPolicy.IGNORE_DUPLICATE else [1, 2])
    expected = next(price for price, count in calls.items()
                    if count == (1 if policy == InsertPolicy.IGNORE_DUPLICATE else 2))
    history.barrier = None
    assert deliver(history, [Target(db=db, insert_policy=policy)], [{"id": 2, "price": 30}],
                   store=store, table=table, request_id="c", unique_key=("id",)).is_completed("c")
    assert history.cardinality() == 2
    assert db.find(f"SELECT id,price FROM `{table}` ORDER BY id") == [(1, expected), (2, 30)]
    assert db.find(f"SELECT COUNT(*) FROM `{store._receipt_table}`") == [(3,)]


def test_external_adapter_supplies_business_identity(queue_redis):
    history = History(queue_redis, concurrent=True)
    seen, keys, effects = [], [], set()

    class Target(BasePipeline):
        def save_items(self, *args):
            raise AssertionError

        def write_with_idempotency_keys(self, table, rows, *, idempotency_keys, **kwargs):
            keys.extend(idempotency_keys)
            for row in rows:
                action = (row["id"], row["action"], row["version"])
                seen.append(action)
                effects.add(action)
            return True

    row = {"id": 1, "action": "publish", "version": 1}
    pair(lambda rid: deliver(history, [Target()], [row], request_id=rid), True)
    assert len(set(keys)) == 2 and seen == [(1, "publish", 1)] * 2 and len(effects) == 1
    history.barrier = None
    assert deliver(history, [Target()], [dict(row, id=2), dict(row, version=2),
                                        dict(row, action="cancel")]).is_completed("x")
    assert len(seen) == 5 and len(effects) == 4


@pytest.mark.parametrize("fault", ["first", "partial", "reply", "register"])
def test_retry_uses_confirmed_target_progress(queue_redis, fault):
    history = History(queue_redis)
    calls, effects, registrations = [], [], []

    class Target(BasePipeline):
        def __init__(self, name):
            self.pipeline_id = name

        def save_items(self, table, items):
            calls.append(self.pipeline_id)
            if (fault == "first" and len(calls) == 1) or (fault == "partial" and len(calls) == 2):
                return False
            effects.append(self.pipeline_id)
            if fault == "reply" and len(calls) == 2:
                raise ConnectionError("reply lost after applying")
            return True

    add = history.add

    def register(fps, **kwargs):
        registrations.append(tuple(fps))
        if fault == "register" and len(registrations) == 1:
            raise ConnectionError("before ZADD")
        return add(fps, **kwargs)

    history.add = register
    pipes = [Target("a"), Target("b")]
    q = deliver(history, pipes, [{"id": 1}])
    assert not q.is_completed("x") and history.cardinality() == 0
    assert len(registrations) == int(fault == "register")
    q = deliver(history, pipes, [{"id": 1}], queue=q)
    assert q.is_completed("x") and history.cardinality() == 1
    assert history.lookups == [0]
    assert calls == {"first": ["a", "a", "b"], "partial": ["a", "b", "b"],
                     "reply": ["a", "b", "b"], "register": ["a", "b"]}[fault]
    assert effects == (["a", "b", "b"] if fault == "reply" else ["a", "b"])


@pytest.mark.parametrize("size", [0, 1, 499, 500, 501, 1000])
def test_batch_boundaries_and_history(queue_redis, size):
    from strider.pipelines.sink_router import ItemDedupPlan, normalize_items_into_buckets

    history = History(queue_redis)
    script = history._script_get
    pages = []

    def trace(*, keys, args):
        pages.append(len(args) - 2)
        return script(keys=keys, args=args)

    history._script_get = trace
    items = [Product(id=i) for i in range(size)]
    plan = ItemDedupPlan()
    buckets, events, _ = normalize_items_into_buckets(items, item_dedup=history, dedup_plan=plan)
    expected = [min(500, size - start) for start in range(0, size, 500)]
    assert pages == expected and plan.decisions == "1" * size
    assert [r["id"] for e in events for r in e["rows"]] == list(range(size))
    assert history.cardinality() == 0
    if size:
        history.add(buckets[0]["fingerprints"])
    pages.clear()
    assert not normalize_items_into_buckets(items * 2, item_dedup=history, dedup_plan=plan)[0]
    assert pages == expected and plan.decisions == "0" * (2 * size)


def test_mixed_batch_matches_scalar_and_replay(queue_redis):
    from strider.network.item import UpdateItem
    from strider.pipelines.sink_router import ItemDedupPlan, normalize_items_into_buckets

    history = History(queue_redis)
    calls = []

    class Row(Product):
        def pre_to_db(self):
            calls.append(self.id)

    class Scalar:
        def get(self, key):
            assert isinstance(key, str)
            return history.get(key)

    def run(reader, replay=None):
        items = [Row(id=i) for i in (0, 1, 1, 1, 1, 1, None)]
        items[3].pipeline_routes = ["a", "b"]
        items[4].__schema_version__ = 2
        items[5].table_name = "other"
        items.insert(2, UpdateItem(id=1, price=5))
        for item in items:
            item.unique_key = ("id",)
        plan = ItemDedupPlan()
        result = normalize_items_into_buckets(items, item_dedup=reader,
                                             dedup_plan=plan, replay_decisions=replay)
        return plan, result

    history.add(run(Scalar())[1][0][0]["fingerprints"][0])
    calls.clear()
    scalar = run(Scalar())
    history.lookups.clear()
    plan, result = run(history)
    assert (plan, result) == scalar and plan.decisions == "01101111"
    assert history.lookups == [1, 0, 0, 0, 0]
    assert [e["operation"] for e in result[1]] == ["save", "update"] + ["save"] * 4
    history.add([fp for b in result[0] for fp in b["fingerprints"]])
    history.lookups.clear()
    assert run(history, plan.decisions) == scalar and not history.lookups
    assert calls == [0, 1, 1, 1, 1, 1, None] * 3


@pytest.mark.parametrize("response", [None, [], [0, 1], [2], ConnectionError("lost")])
def test_invalid_batch_never_reaches_target(queue_redis, response):
    history = History(queue_redis)
    writes = []

    def broken(**kwargs):
        if isinstance(response, Exception):
            raise response
        return response

    history._script_get = broken

    class Target(BasePipeline):
        def save_items(self, table, items):
            writes.extend(items)
            return True

    q = deliver(history, [Target()], [{"id": 1}])
    assert not q.is_completed("x") and not writes and history.cardinality() == 0

class BeforeAck(BaseException):
    pass


def filtered_history(client, namespace=None):
    from strider.pipelines.sink_router import normalize_items_into_buckets

    history = RedisItemDedup(namespace=namespace or uuid.uuid4().hex, redis_client=client, ttl_seconds=60)
    buckets, _, _ = normalize_items_into_buckets([Product(id=1)], item_dedup=history)
    history.add(buckets[0]["fingerprints"])
    return history


def filtered_context(queue, history, rows, writes, parses, *, full, child=False, **config):
    class Parser(BaseParser):
        def parse(self, request, response):
            parses.append(tuple(rows))
            if child:
                yield Request("https://example.invalid/child", request_id="c", auto_request=False)
            for i in rows:
                yield Product(id=i)

    class Sink(BasePipeline):
        def save_items(self, table, items):
            writes.extend(items)
            return True

    return RuntimeContext(
        RuntimeConfig(spider_name="p201", thread_count=1, persist_task_result=full,
                      retry=RetryConfig(retry_delay_seconds=0), **config),
        run_id="r", queue=queue, item_dedup=history, parser_registry=ParserRegistry([Parser()]),
        pipelines=[Sink()],
    )


def enqueue_filtered(q, rid="x"):
    assert q.enqueue_request_with_status(
        Request("https://example.invalid/item", parser_name="Parser", auto_request=False),
        request_id=rid, run_id="r", max_retries=2,
    ) == (rid, True)


def process_once(ctx, lease):
    worker = ParserWorker("old", ctx, threading.Event())
    try:
        worker.process_lease(lease)
    finally:
        worker._close_owned_resources()
        ctx.close()


def expire_history(client, history):
    assert client.pexpire(history.redis_key, 1)
    deadline = time.monotonic() + 2
    while client.pttl(history.redis_key) != -2:
        assert time.monotonic() < deadline
        time.sleep(0.005)
    assert history.cardinality() == 0


def check_filtered_recovery(client, kind, full, rows, next_id):
    from test_review6_results import Resume
    from test_review6_shutdown import worker_result

    name = uuid.uuid4().hex
    governance = QueueGovernanceConfig(completed_tombstone_ttl_seconds=0)
    memory = InMemoryLeaseQueue(governance=governance)

    def reopen():
        if kind == "memory":
            return memory
        if kind == "redis":
            return RedisLeaseQueue(name, redis_client=client, governance=governance)
        return PartitionedQueueBackend.redis(name, num_partitions=2, redis_client=client,
                                             governance=governance)

    q = reopen()
    enqueue_filtered(q)
    history = filtered_history(client)
    writes, parses, observed = [], [], []
    score = client.zrange(history.redis_key, 0, -1, withscores=True)

    def interrupt(rid, token):
        observed.append(q.get_task_result(rid))
        raise BeforeAck

    def context(queue):
        return filtered_context(queue, history, rows, writes, parses, full=full)

    with patch.object(history, "get_many", wraps=history.get_many) as get, \
            patch.object(history, "add", wraps=history.add) as add:
        ctx = context(q)
        lease = q.claim("old", lease_seconds=0.1)[0]
        with patch.object(q, "ack", side_effect=interrupt), pytest.raises(BeforeAck):
            process_once(ctx, lease)
        assert not writes and not add.called and get.call_count == 1
        assert score == client.zrange(history.redis_key, 0, -1, withscores=True)
        expire_history(client, history)
        q = reopen()
        deadline = time.monotonic() + 3
        while not q.reap_expired()[0]:
            assert time.monotonic() < deadline
            time.sleep(0.01)
        assert not q.ack("x", lease.lease_token)
        for _ in range(2):
            code, _, _, result = worker_result(Resume(context(reopen())))
            assert code == 0 and result["succeeded"] == 1 and result["dead"] == 0
        assert (get.call_count, writes, add.call_count) == (1, [], 0), observed
        assert parses == [tuple(rows)] * (1 if full else 2)
        assert len(observed) == 1 and observed[0]
        snapshot = json.loads(observed[0])
        assert snapshot["item_dedup_decisions"] == "0" * len(rows)
        assert snapshot["replayable"] is full and snapshot["sink_batch_size"] > 0
        assert snapshot["input_digest"] and snapshot["raw_item_digest"]
        assert not any(snapshot[k] for k in ("item_events", "children", "post_commit_events"))
        q = reopen()
        assert q.get_task_result("x") is None and history.cardinality() == 0
        enqueue_filtered(q, next_id)
        code, _, _, result = worker_result(Resume(context(reopen())))
        assert code == 0 and result["succeeded"] == 2
        assert (get.call_count, writes, add.call_count) == (2, [{"id": 1}], 1)


@pytest.mark.parametrize("kind", ["memory", "redis", "partitioned"])
@pytest.mark.parametrize("full,rows,next_id", [(True, [1], "x"), (False, [1], "other"),
                                               (False, [1, 1, 1], "x")])
def test_filtered_recovery_after_history_expiry(queue_redis, kind, full, rows, next_id):
    check_filtered_recovery(queue_redis, kind, full, rows, next_id)


@pytest.mark.parametrize("full", [True, False])
def test_filtered_snapshot_limit_and_empty_batch(queue_redis, full):
    history = filtered_history(queue_redis)
    writes = []

    def attempt(limit, rows):
        q = InMemoryLeaseQueue(governance=QueueGovernanceConfig(max_progress_bytes=limit))
        enqueue_filtered(q)
        ctx = filtered_context(q, history, rows, writes, [], full=full)
        with patch.object(q, "save_task_result", wraps=q.save_task_result) as save:
            process_once(ctx, q.claim("owner")[0])
        assert not writes
        return q, save

    empty, save = attempt(1, [])
    assert empty.is_completed("x") and not save.called
    control, save = attempt(0, [1])
    assert control.is_completed("x") and save.call_count == 1
    limit = len(save.call_args.args[1].encode())
    assert attempt(limit, [1])[0].is_completed("x")
    too_small, save = attempt(limit - 1, [1])
    assert not too_small.is_completed("x") and too_small.get_task_result("x") is None
    assert too_small.stats().dead == 1 and "max_progress_bytes" in too_small.get_dead_letters()[0].last_error


@pytest.mark.parametrize("mode", ["capability", "degraded", "unconfirmed", "stale"])
def test_filtered_save_requires_ownership_and_confirmation(queue_redis, mode):
    q = InMemoryLeaseQueue()
    if mode in ("capability", "degraded"):
        q._CAPABILITIES = replace(q.capabilities, durable_task_result=False)
    enqueue_filtered(q)
    writes = []
    ctx = filtered_context(q, filtered_history(queue_redis), [1], writes, [],
                           full=mode != "capability", allow_degraded_queue_capabilities=mode == "degraded")
    persist = q.save_task_result

    def save(rid, payload, *, lease_token, overwrite):
        if mode == "stale":
            assert q.nack(rid, lease_token, delay_seconds=0) == 1
            newer, = q.claim("new")
            assert newer.lease_token != lease_token
            return persist(rid, payload, lease_token=lease_token, overwrite=overwrite)
        return "exists", None

    with patch.object(q, "save_task_result", side_effect=save), patch.object(q, "ack", wraps=q.ack) as ack:
        process_once(ctx, q.claim("old")[0])
    assert not ack.called and not writes and q.get_task_result("x") is None
    if mode == "stale":
        assert q.stats().processing == 1 and q.stats().dead == 0
    else:
        dead, = q.get_dead_letters()
        assert ("unconfirmed" if mode == "unconfirmed" else "durable_task_result") in dead.last_error


@pytest.mark.parametrize("case", ["count", "digest", "reset", "missing", "unbound", "wrong_input", "lost_bits",
                                 "lost_both", "flipped"])
def test_filtered_digest_reparse_conflicts(queue_redis, case):
    q = InMemoryLeaseQueue()
    enqueue_filtered(q)
    history = filtered_history(queue_redis)
    writes, parses = [], []
    lease, = q.claim("old")
    with patch.object(q, "ack", side_effect=BeforeAck), pytest.raises(BeforeAck):
        process_once(filtered_context(q, history, [1], writes, parses, full=False), lease)
    snapshot = json.loads(q.get_task_result("x"))
    damage = {
        "missing": {"raw_item_digest": ""}, "unbound": {"input_digest": ""},
        "lost_bits": {"item_dedup_decisions": ""}, "wrong_input": {"input_digest": "wrong"},
        "lost_both": {"raw_item_digest": "", "item_dedup_decisions": ""},
        "flipped": {"item_dedup_decisions": "1"},
    }
    if case in damage:
        snapshot.update(damage[case])
        assert q.save_task_result("x", json.dumps(snapshot), lease_token=lease.lease_token,
                                  overwrite=True)[0] == "saved"
    assert q.nack("x", lease.lease_token, delay_seconds=0) == 1
    expire_history(queue_redis, history)
    rows = {"count": [1, 1], "digest": [2], "reset": [2]}.get(case, [1])
    with patch.object(history, "get_many", wraps=history.get_many) as get:
        ctx = filtered_context(q, history, rows, writes, parses, full=False,
                               result_conflict_policy="reset_progress" if case == "reset" else "dead_letter")
        process_once(ctx, q.claim("new")[0])
        if case == "reset":
            assert q.is_completed("x") and writes == [{"id": 2}] and get.call_count == 1
        else:
            assert not writes and not get.called
            assert "TaskResultConflictError" in q.get_dead_letters()[0].last_error


@pytest.mark.parametrize("kind", ["redis", "partitioned"])
def test_filtered_snapshot_expired_before_retry(queue_redis, kind):
    from test_review6_results import Resume
    from test_review6_shutdown import worker_result

    ns = uuid.uuid4().hex
    cfg = QueueGovernanceConfig(progress_ttl_seconds=0.1)

    def reopen():
        if kind == "redis":
            return RedisLeaseQueue(ns, redis_client=queue_redis, governance=cfg)
        return PartitionedQueueBackend.redis(ns, redis_client=queue_redis, governance=cfg, num_partitions=2)

    q = reopen()
    enqueue_filtered(q)
    history, writes = filtered_history(queue_redis), []
    lease, = q.claim("old")
    with patch.object(q, "ack", side_effect=BeforeAck), pytest.raises(BeforeAck):
        process_once(filtered_context(q, history, [1], writes, [], full=True), lease)
    assert q.get_task_result("x")
    assert q.nack("x", lease.lease_token, delay_seconds=0) == 1
    expire_history(queue_redis, history)
    deadline = time.monotonic() + 2
    while q.get_task_result("x"):
        assert time.monotonic() < deadline
        time.sleep(0.005)
    with patch.object(history, "get_many", wraps=history.get_many) as get:
        for _ in range(2):
            code, _, _, result = worker_result(Resume(filtered_context(reopen(), history, [1], writes, [], full=True)))
            assert not writes and not get.called
            assert code and result["dead"] == 1 and result["succeeded"] == 0
    assert "TaskResult" in q.get_dead_letters()[0].last_error


@pytest.mark.parametrize("child", [False, True])
@pytest.mark.parametrize("missing_version", [False, True])
def test_filtered_route_version_respects_irreversible_child_progress(queue_redis, child, missing_version):
    q = InMemoryLeaseQueue()
    enqueue_filtered(q)
    history, writes, parses = filtered_history(queue_redis), [], []
    old = filtered_context(q, history, [1], writes, parses, full=False, child=child)
    lease, = q.claim("old")
    with patch.object(q, "ack", side_effect=BeforeAck), pytest.raises(BeforeAck):
        process_once(old, lease)
    snapshot = json.loads(q.get_task_result("x"))
    assert not snapshot["children"]
    if missing_version:
        snapshot.pop("digest_version")
        assert q.save_task_result("x", json.dumps(snapshot), lease_token=lease.lease_token,
                                  overwrite=True)[0] == "saved"
    if child:
        assert q.get_task_progress("x")["children"] == ["c"]
        assert q.ack("c", q.claim("parent-check")[0].lease_token)
    assert q.nack("x", lease.lease_token, delay_seconds=0) == 1
    expire_history(queue_redis, history)
    new = filtered_context(q, history, [1], writes, parses, full=False, child=child)
    new.pipeline_config_version = "changed"
    with patch.object(history, "get_many", wraps=history.get_many) as get:
        process_once(new, q.claim("new")[0])
        assert not get.called and not writes
    if child:
        assert "irreversible" in q.get_dead_letters()[0].last_error
    else:
        assert q.is_completed("x")


@pytest.mark.parametrize("full", [True, False])
@pytest.mark.parametrize("retry_row", [1, 2])
def test_filtered_concurrent_result_wins_before_commit(queue_redis, full, retry_row):
    """在查询和原子保存之间已有同代结果，队列返回 exists 及原始快照。"""
    q = InMemoryLeaseQueue()
    enqueue_filtered(q)
    history, writes = filtered_history(queue_redis), []
    lease, = q.claim("first")
    with patch.object(q, "ack", side_effect=BeforeAck), pytest.raises(BeforeAck):
        process_once(filtered_context(q, history, [1], writes, [], full=full), lease)
    raw = q.get_task_result("x")
    assert q.nack("x", lease.lease_token, delay_seconds=0) == 1
    expire_history(queue_redis, history)
    ctx = filtered_context(q, history, [retry_row], writes, [], full=full)
    ctx.pipeline_config_version = "new"
    from strider.queue.base import TaskRecovery
    read = q.read_task_recovery
    snapshots = iter([TaskRecovery(None, {"children": [], "pipelines": []})])

    def racing_read(lease, **kwargs):
        return next(snapshots, None) or read(lease, **kwargs)

    with patch.object(q, "read_task_recovery", side_effect=racing_read), \
            patch.object(q, "save_task_result", wraps=q.save_task_result) as save:
        process_once(ctx, q.claim("new")[0])
    assert save.call_count == 1 and not writes
    if full or retry_row == 1:
        assert q.is_completed("x")
    else:
        assert q.get_task_result("x") == raw and q.stats().dead == 1
