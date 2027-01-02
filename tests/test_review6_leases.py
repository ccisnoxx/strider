"""第六轮 T3/T2，任务从领取至结算的租约与背压。"""
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch

import pytest

from test_mysql8_integration import mysql_test_cfg, _make_db  # noqa: F401
from test_review3_stage1_queue import queue_redis  # noqa: F401
from test_review4_intents import _drop_mysql, _mysql_store
from strider.core.base_parser import BaseParser
from strider.core.runtime import RuntimeConfig
from strider.core.serialization import ParserRegistry
from strider.core.task_runtime import InMemoryTaskSource, MysqlTaskSource, RedisTaskSource, TaskBatchRunner
from strider.network.item import Item
from strider.network.request import Request
from strider.pipelines import BasePipeline
from strider.queue.base import InMemoryLeaseQueue, QueueGovernanceConfig
from strider.queue.redis_lease import RedisLeaseQueue


class Product(Item):
    __table_name__ = "products"


def runner_for(parser, source, writes, *, store=None, queue=None, target=None, task_lease_seconds=0.15, **kwargs):
    class Target(BasePipeline):
        def save_items(self, table, items):
            writes.extend(i["value"] for i in items)
            return True

    return TaskBatchRunner(
        RuntimeConfig(spider_name="leased", thread_count=1), run_id="r",
        task_source=source, dispatch_store=store, queue=queue or InMemoryLeaseQueue(),
        parser_registry=ParserRegistry([parser]), pipelines=[target or Target()],
        task_lease_seconds=task_lease_seconds, task_renew_interval_seconds=0.03,
        task_reap_interval_seconds=0.05, check_task_interval=0.01, **kwargs,
    )


@pytest.fixture(params=["memory", "redis", "mysql"])
def batch_source(request, queue_redis):
    name = "leases_" + uuid.uuid4().hex[:10]
    rows = [{"id": i} for i in (1, 2)]
    if request.param == "memory":
        yield InMemoryTaskSource(rows, max_retries=0), None
    elif request.param == "redis":
        src = RedisTaskSource(name, redis_client=queue_redis, max_attempts=1)
        src.add_tasks(rows)
        yield src, None
    else:
        yield from mysql_source(request, name, count=2, max_attempts=1)


def mysql_source(request, name, *, count, max_attempts):
    db = _make_db(request.getfixturevalue("mysql_test_cfg"))
    store = _mysql_store(db, name)
    try:
        db.execute(f"CREATE TABLE `{name}` (id INT PRIMARY KEY, state INT NOT NULL DEFAULT 0) ENGINE=InnoDB")
        db.execute(f"INSERT INTO `{name}` (id) VALUES (1)")
        if count == 2:
            db.execute(f"INSERT INTO `{name}` (id) VALUES (2)")
        src = MysqlTaskSource(name, ["id"], mysqldb=db, max_attempts=max_attempts)
        src.ensure_schema()
        yield src, store
    finally:
        _drop_mysql(db, [name, name + "_n", name + "_d", name + "_r", store._intent_receipts_table],
                    source_table=name)
        db.close()


def test_entire_batch_renews_during_first_generator(batch_source):
    src, store = batch_source
    entered, release = threading.Event(), threading.Event()
    started, renewed, writes, claims = [], [], [], []
    claim, renew = src.claim_tasks, src.renew_task

    class Slow(BaseParser):
        def start_requests(self, task):
            started.append(task.id)
            if len(started) == 1:
                entered.set()
                assert release.wait(5)
            yield Product(value=task.id)

    def claiming(*a, **kw):
        batch = claim(*a, **kw)
        claims.extend(batch)
        return batch

    def renewing(tid, **kwargs):
        ok = renew(tid, **kwargs)
        if ok:
            renewed.append((tid, kwargs["lease_token"], time.monotonic()))
        return ok

    r = runner_for(Slow(), src, writes, store=store)
    with patch.object(src, "claim_tasks", side_effect=claiming), patch.object(src, "renew_task", side_effect=renewing):
        with ThreadPoolExecutor(1) as pool:
            done = pool.submit(r.run_blocking)
            try:
                assert entered.wait(3)
                begin = time.monotonic()
                assert not release.wait(0.32)
                assert len(started) == 1 and len(claims) == 2
                for task in claims:
                    assert any((tid, token) == (task.task_id, task.lease_token) and t > begin + 0.15
                               for tid, token, t in renewed)
                    assert src.get_task_lease_state(task.task_id)[:2] == (2, task.lease_token)
            finally:
                release.set()
            done.result(timeout=5)
    assert len(claims) == r.tasks_claimed == 2
    assert sorted(map(int, writes)) == [1, 2]
    assert [src.get_task_lease_state(c.task_id)[0] for c in claims] == [1, 1]
    assert r.result.source_succeeded == 2 and r.result.delivery_status == "complete"
    assert not r._preparing and not r._task_renewer_thread.is_alive()


@pytest.fixture(params=["memory", "redis", "mysql"])
def takeover_source(request, queue_redis):
    name = "take_" + uuid.uuid4().hex[:12]
    if request.param == "mysql":
        yield from mysql_source(request, name, count=1, max_attempts=3)
    else:
        source = InMemoryTaskSource() if request.param == "memory" else RedisTaskSource(
            name, redis_client=queue_redis)
        source.add_tasks([{"id": "1"}])
        yield source, None


@pytest.mark.parametrize("when", ["prepare", "staged"])
def test_old_claim_loses_authority_before_seed_and_root(takeover_source, when):
    source, store = takeover_source
    writes, parsed = [], []
    paused, release, rejected = threading.Event(), threading.Event(), threading.Event()

    def pause():
        paused.set()
        assert release.wait(4)

    class Parser(BaseParser):
        def start_requests(self, task):
            if when == "prepare":
                pause()
            yield Product(value=1)
            yield Request("https://example.invalid/1", request_id="root", auto_request=False)

        def parse(self, request, response):
            parsed.append(request.request_id)

    r = runner_for(Parser(), source, writes, store=store)
    stage, renew = r.dispatch_store.stage_dispatch, source.renew_task

    def slow_stage(record):
        result = stage(record)
        if when == "staged":
            pause()
        return result

    def lose(tid, **kw):
        if paused.is_set() and not release.is_set():
            rejected.set()
            return False
        return renew(tid, **kw)

    with patch.object(source, "renew_task", side_effect=lose), patch.object(
        r.dispatch_store, "stage_dispatch", side_effect=slow_stage
    ), ThreadPoolExecutor(1) as pool:
        future = pool.submit(r.run_blocking)
        try:
            assert paused.wait(3) and rejected.wait(1)
            deadline = time.monotonic() + 2
            while source.get_task_lease_state("1")[0] == 2:
                assert time.monotonic() < deadline
                time.sleep(0.01)
            successor = source.claim_tasks(lease_seconds=5)[0]
        finally:
            release.set()
        until = time.monotonic() + 1
        while r._preparing:
            assert time.monotonic() < until
            time.sleep(0.01)
        assert not writes and not parsed and not r.context.queue.stats().active
        assert source.get_task_lease_state("1")[:2] == (2, successor.lease_token)
        r._dispatch_task_record(successor)
        future.result(timeout=5)
    assert writes == [1] and parsed == ["root"]
    assert source.get_task_lease_state("1")[0] == 1


@pytest.mark.parametrize("kind", ["memory", "redis"])
@pytest.mark.parametrize("capacity", [1, 2])
def test_wait_for_capacity_does_not_charge_task_retry(kind, capacity, queue_redis):
    from strider.queue.base import QueueFullError

    name = "cap_" + uuid.uuid4().hex
    config = QueueGovernanceConfig(max_queue_size=capacity)
    source = InMemoryTaskSource() if kind == "memory" else RedisTaskSource(name, redis_client=queue_redis)
    queue = InMemoryLeaseQueue(governance=config) if kind == "memory" else RedisLeaseQueue(
        name, redis_client=queue_redis, governance=config)
    source.add_tasks([{"id": "1"}, {"id": "2"}])
    blocked, release, full = threading.Event(), threading.Event(), threading.Event()
    writes, attempts = [], []
    enqueue = queue.enqueue

    def measured(*a, **kw):
        try:
            return enqueue(*a, **kw)
        except QueueFullError:
            attempts.append(time.monotonic())
            full.set()
            raise

    class Target(BasePipeline):
        def save_items(self, table, items):
            if not writes:
                blocked.set()
                assert release.wait(4)
            writes.extend(i["value"] for i in items)
            return True

    class Parser(BaseParser):
        def start_requests(self, task):
            yield Request("https://example.invalid/" + task.id, request_id=task.id, auto_request=False)

        def parse(self, request, response):
            yield Product(value=request.request_id)

    runner = runner_for(Parser(), source, writes, queue=queue, target=Target())
    with patch.object(queue, "enqueue", side_effect=measured), patch.object(
        source, "nack_task", wraps=source.nack_task
    ) as nack, ThreadPoolExecutor(1) as pool:
        done = pool.submit(runner.run_blocking)
        try:
            assert blocked.wait(3)
            if capacity == 1:
                assert full.wait(1)
            assert not release.wait(0.32)
            assert runner.tasks_claimed == 2 and not nack.called and not runner._dispatch_failures
            assert all(source.get_task_lease_state(tid)[0] == 2 for tid in ("1", "2"))
            assert (0 < len(attempts) < 50) if capacity == 1 else not attempts
        finally:
            release.set()
        done.result(timeout=5)
    assert writes == ["1", "2"] and runner.tasks_claimed == 2
    assert runner.result.source_succeeded == 2 and runner.result.source_failed == 0
    assert runner.result.delivery_status == "complete"


@pytest.mark.parametrize("kind", ["memory", "redis"])
@pytest.mark.parametrize("stop_after_insert", [False, True])
def test_partial_roots_stop_resume_claim_and_deliver_seed_once(kind, queue_redis, stop_after_insert):
    from strider.core.events import InMemoryEventOutboxStore, PostCommitEvent
    from strider.core.task_dispatch import InMemoryTaskDispatchStore
    from strider.queue.base import QueueFullError

    writes, parsed, events = [], [], []
    name = "stop_" + uuid.uuid4().hex
    config = QueueGovernanceConfig(max_queue_size=1)
    src = InMemoryTaskSource() if kind == "memory" else RedisTaskSource(name, redis_client=queue_redis)
    src.add_tasks([{"id": "1"}])
    store = src.create_default_dispatch_store() or InMemoryTaskDispatchStore()
    queue = InMemoryLeaseQueue(governance=config) if kind == "memory" else RedisLeaseQueue(
        name, redis_client=queue_redis, governance=config)
    outbox = InMemoryEventOutboxStore()
    full, release, entered = threading.Event(), threading.Event(), threading.Event()

    class Parser(BaseParser):
        def start_requests(self, task):
            time.sleep(0.32)
            yield Product(value=1)
            for root in ("a", "b"):
                yield Request("https://example.invalid/" + root, request_id=root, auto_request=False)
            yield PostCommitEvent("saved", payload={"value": 1})

        def parse(self, request, response):
            parsed.append(request.request_id)
            if request.request_id == "a":
                entered.set()
                assert release.wait(5)
            return []

    def start():
        return runner_for(Parser(), src, writes, store=store, queue=queue,
                          event_outbox=outbox, event_handlers={"saved": lambda ev: events.append(ev.event_id)})

    publish = queue.enqueue

    def measured(*args, **kwargs):
        try:
            inserted = publish(*args, **kwargs)
            if stop_after_insert and inserted and args[0] == "b":
                first.stop()  # 已接受最后一个根，尚未登记 PUBLISHED。
            return inserted
        except QueueFullError:
            full.set()
            raise

    leases, claim = [], queue.claim

    def capture(*args, **kwargs):
        batch = claim(*args, **kwargs)
        leases.extend(batch)
        return batch

    first = start()
    with patch.object(queue, "claim", side_effect=capture), patch.object(
        queue, "enqueue", side_effect=measured
    ), ThreadPoolExecutor(1) as pool:
        done = pool.submit(first.run_blocking)
        try:
            assert entered.wait(3) and full.wait(1)
            assert not release.wait(0.17)
            assert src.get_task_lease_state("1")[0] == 2
            assert not events and writes == [1]
            if not stop_after_insert:
                first.stop()
        finally:
            release.set()
        done.result(timeout=5)
    assert first.tasks_claimed == 1 and first.result.delivery_status != "complete"
    assert not first._preparing and not first._task_renewer_thread.is_alive()
    assert src.get_task_lease_state("1")[0] == 0
    assert store.list_active_dispatches("r")[0].seed_items_committed
    assert leases[0].request_id == "a"
    if not stop_after_insert:
        assert len(leases) == 1
    from strider.core.lease_processor import _nack_request
    for attempt in range(2):
        second = start()
        if attempt == 0:
            assert not _nack_request(second.context, leases[0], "late", force_dead=True)
            assert second.context.stale_count == 1 and queue.stats().dead == 0
            assert store.get_node_owner("r", "a")[2] == "SUCCEEDED"
        second.run_blocking()
        assert second.result.delivery_status == "complete"
        assert second.tasks_claimed == int(attempt == 0) and second.result.source_succeeded == 1
    assert writes == [1] and parsed == ["a", "b"] and len(events) == 1
    assert src.get_task_lease_state("1")[0] == 1
    assert not store.list_pending_nodes("r") and not store.list_unsettled_dispatches("r")


def test_seed_loses_ownership_inside_receipt_lookup():
    from strider.pipelines.receipt import InMemoryReceiptStore
    source = InMemoryTaskSource([{"id": "1"}])
    writes, renewed = [], []

    class Parser(BaseParser):
        def start_requests(self, task):
            yield Product(value=1)
            yield Request("https://example.invalid/1", request_id="root", auto_request=False)

    class Store(InMemoryReceiptStore):
        def filter_uncommitted_batch(self, *args, **kwargs):
            if not renewed:
                assert source.nack_task("1", lease_token=task.lease_token)
                renewed.extend(source.claim_tasks())
            return super().filter_uncommitted_batch(*args, **kwargs)

    runner = runner_for(Parser(), source, writes, receipt_store=Store())
    try:
        task = source.claim_tasks()[0]
        assert not runner._dispatch_task_record(task)
        assert renewed and not writes and not runner.context.queue.stats().active
        assert source.get_task_lease_state("1")[:2] == (2, renewed[0].lease_token)
        assert runner._dispatch_task_record(renewed[0]) == 1
        assert writes == [1]
    finally:
        runner._close_seed_parsers()
        runner.context.close()


def test_stop_returns_waiting_and_unstarted_claims_without_budget(batch_source):
    from strider.queue.base import QueueFullError
    source, store = batch_source
    if isinstance(source, MysqlTaskSource):
        source.db.execute(f"INSERT INTO `{source.task_table}` (id) VALUES (3)")
    else:
        source.add_tasks([{"id": 3}])
    queue = InMemoryLeaseQueue(governance=QueueGovernanceConfig(max_queue_size=1))
    blocked, full, release = threading.Event(), threading.Event(), threading.Event()
    calls, attempts, prepared = [], [], []
    publish, claim = queue.enqueue, source.claim_tasks

    def measured(*args, **kwargs):
        try:
            return publish(*args, **kwargs)
        except QueueFullError:
            full.set()
            raise

    def claiming(*args, **kwargs):
        tasks = claim(*args, **kwargs)
        attempts.extend(task.attempt for task in tasks)
        return tasks

    class Parser(BaseParser):
        # 首条 parse 等待 STOP 时，派发线程仍须能为第二条任务投种并触发队列背压。
        thread_safe = True

        def start_requests(self, task):
            prepared.append(task.id)
            yield Request("https://example.invalid/" + str(task.id), request_id=str(task.id), auto_request=False)
        def parse(self, request, response):
            if not calls:
                blocked.set()
                assert release.wait(5)
            calls.append(request.request_id)
            return []

    first = runner_for(Parser(), source, [], queue=queue, store=store)
    with patch.object(queue, "enqueue", side_effect=measured), patch.object(
        source, "claim_tasks", side_effect=claiming
    ), ThreadPoolExecutor(1) as pool:
        done = pool.submit(first.run_blocking)
        try:
            assert blocked.wait(3) and full.wait(2)
            assert first.tasks_claimed == 3 and len(prepared) == 2
            first.stop()
        finally:
            release.set()
        done.result(timeout=4)
        time.sleep(0.2)
        assert source.reap_expired_tasks() == (0, 0)
        assert source.task_counts()["todo"] == 2
        second = runner_for(Parser(), source, [], queue=queue, store=store or first.dispatch_store)
        second.run_blocking()
        assert second.result.delivery_status == "complete"
        assert second.result.source_succeeded == 3 and not second.result.source_failed
        assert sorted(calls) == ["1", "2", "3"] and attempts == [1] * 5


def test_unknown_renew_pauses_and_real_dispatch_error_still_exhausts_budget(batch_source):
    source, store = batch_source
    entered, release = threading.Event(), threading.Event()
    starts, writes = [], []
    renew = source.renew_task

    def transient(tid, **kwargs):
        if not release.is_set():
            entered.set()
            raise ConnectionError("renew reply unavailable")
        return renew(tid, **kwargs)

    class Parser(BaseParser):
        def start_requests(self, task):
            starts.append(int(task.id))
            if int(task.id) == 1:
                raise ValueError("permanent preparation error")
            yield Product(value=2)

    runner = runner_for(Parser(), source, writes, store=store)
    with patch.object(source, "renew_task", side_effect=transient), ThreadPoolExecutor(1) as pool:
        done = pool.submit(runner.run_blocking)
        try:
            assert entered.wait(2)
            assert not starts and not writes
        finally:
            release.set()
        done.result(timeout=5)
    assert sorted(starts) == [1, 2] and writes == [2]
    assert runner.tasks_claimed == 2 and runner.result.delivery_status == "partial_failure"
    assert runner.result.source_failed == runner.result.source_succeeded == 1
    assert not runner._preparing and not runner._task_renewer_thread.is_alive()

@pytest.fixture(params=["memory", "redis", "partitioned", "mysql"])
def single_source(request, queue_redis):
    from strider.queue.partitioned import PartitionedQueueBackend
    name = "race_" + uuid.uuid4().hex[:12]
    if request.param == "mysql":
        for src, store in mysql_source(request, name, count=1, max_attempts=1):
            yield src, store, InMemoryLeaseQueue
    elif request.param == "memory":
        yield InMemoryTaskSource([{"id": "1"}], max_retries=0), None, InMemoryLeaseQueue
    else:
        src = RedisTaskSource(name, redis_client=queue_redis, max_attempts=1)
        src.add_tasks([{"id": "1"}])

        def factory(governance):
            if request.param == "redis":
                return RedisLeaseQueue(name, redis_client=queue_redis, governance=governance)
            return PartitionedQueueBackend.redis(name, num_partitions=2, redis_client=queue_redis,
                                                  governance=governance)

        yield src, None, factory


@pytest.mark.parametrize("when", ["before", "after", "inside"])
@pytest.mark.parametrize("ttl", [0, 60, 0.03])
def test_root_ack_crosses_duplicate_admission(single_source, when, ttl):
    from strider.core.runtime import ParserWorker
    src, store, factory = single_source
    queue = factory(governance=QueueGovernanceConfig(max_queue_size=1, completed_tombstone_ttl_seconds=ttl))
    parsed, writes, crossed = [], [], []

    class Parser(BaseParser):
        def start_requests(self, task):
            yield Product(value=1)
            for root in ("a", "b"):
                yield Request("https://example.invalid/" + root, request_id=root, auto_request=False)

        def parse(self, request, response):
            parsed.append(request.request_id)
            return []

    runner = runner_for(Parser(), src, writes, store=store, queue=queue)
    worker = ParserWorker("worker", runner.context, threading.Event())
    try:
        task, = src.claim_tasks(lease_seconds=30)
        runner._dispatch_task_record(task)
        lease, = queue.claim("first")
        original = queue.enqueue

        def finish():
            worker.process_lease(lease)
            runner._reconcile_root_acks()
            if ttl == 0.03:
                time.sleep(0.05)

        def publish(rid, *args, **kwargs):
            if rid != "a" or crossed:
                return original(rid, *args, **kwargs)
            crossed.append((args, kwargs))
            if when == "before":
                finish()
            result = original(rid, *args, **kwargs)
            if when == "after":
                finish()
            return result

        if when == "inside" and hasattr(queue, "coordinator"):
            admit = queue.coordinator.admit_and_register

            def cross(*args, **kwargs):
                result = admit(*args, **kwargs)
                if args[0] == "a" and result.status == "duplicate":
                    finish()
                return result

            with patch.object(queue.coordinator, "admit_and_register", side_effect=cross), patch.object(
                queue, "enqueue", side_effect=publish
            ):
                runner.recover_unfinished_dispatches()
        else:
            if when == "inside":
                when = "after"
            with patch.object(queue, "enqueue", side_effect=publish):
                runner.recover_unfinished_dispatches()
        assert crossed and src.get_task_lease_state(task.task_id)[0] == 2
        second, = queue.claim("second")
        assert second.request_id == "b"
        worker.process_lease(second)
        for _ in range(2):
            runner.recover_unfinished_dispatches()
        assert src.get_task_lease_state(task.task_id)[0] == 1
        assert writes == [1] and parsed == ["a", "b"]
        from strider.queue.root_ack import RootAckChanged
        args, kwargs = crossed[0]
        with pytest.raises(RootAckChanged):
            original("a", *args, **kwargs)
        assert not queue.claim("late") and not list(queue.iter_pending_root_ack_ids())
    finally:
        worker._close_owned_resources()
        runner._close_seed_parsers()
        runner.context.close()

@pytest.mark.parametrize("outcome", ["succeeded", "dead", "uncertain", "abort"])
def test_unrelated_parent_reuse_does_not_adopt_child(single_source, outcome):
    from strider.core.runtime import ParserWorker
    from strider.queue.base import UncertaintyRecord

    src, store, factory = single_source
    queue = factory(governance=QueueGovernanceConfig(completed_tombstone_ttl_seconds=0))
    seen = []

    class Parser(BaseParser):
        def start_requests(self, task):
            for rid in ("a", "b"):
                yield Request("https://example.invalid/" + rid, request_id=rid, auto_request=False)

        def parse(self, request, response):
            seen.append(request.request_id)
            if request.url.endswith("other"):
                yield Request("https://example.invalid/z", request_id="z", auto_request=False)

    runner = runner_for(Parser(), src, [], store=store, queue=queue)
    worker = ParserWorker("worker", runner.context, threading.Event())
    try:
        task, = src.claim_tasks(lease_seconds=30)
        runner._dispatch_task_record(task)
        roots = {lease.request_id: lease for lease in queue.claim("first", count=2)}
        worker.process_lease(roots["a"])
        assert queue.enqueue_request_with_status(Request("https://example.invalid/other",
            parser_name="Parser", auto_request=False), request_id="a", run_id="r") == ("a", True)
        foreign, = queue.claim("foreign")
        assert runner.context.resolve_task_context("a") is None
        worker.process_lease(foreign)
        tree = runner.dispatch_store
        assert tree.get_node_owner("r", "z") is None
        assert not tree.register_child_enqueuing("r", "a", "late")
        assert not tree.register_child_enqueued("r", "a", "late")
        runner.context.notify_child_enqueued("a", "z")
        runner.context.notify_child_enqueue_aborted("a", "z")
        z, = queue.claim("worker")
        assert z.request_id == "z"
        if outcome == "uncertain":
            assert queue.record_uncertainty("z", z.lease_token,
                UncertaintyRecord("r", "z", "sink", "key", "table", "sig", "lost"))
        elif outcome == "dead":
            assert queue.nack("z", z.lease_token, force_dead=True) == 2
        else:
            assert queue.ack("z", z.lease_token)
        for _ in range(2):
            runner.context.notify_task_finished("z", "succeeded" if outcome == "abort" else outcome)
        assert "z" not in runner._req_to_task and runner._task_pending_reqs[task.task_id] == {"b"}
        assert {rid for rid, _ in tree.list_pending_nodes("r")} == {"b"}
        with patch.object(src, "ack_task", wraps=src.ack_task) as ack:
            worker.process_lease(roots["b"])
            runner.recover_unfinished_dispatches()
            assert ack.call_count == 1
        assert seen == ["a", "a", "b"] and src.get_task_lease_state(task.task_id)[0] == 1
    finally:
        worker._close_owned_resources()
        runner._close_seed_parsers()
        runner.context.close()

@pytest.mark.parametrize("batch", [True, False])
@pytest.mark.parametrize("foreign", ["success", "dead", "uncertain", "expired", "same_run", "prior", "event_dead", "real_dead", "during_failure", "archived"])
def test_deferred_child_restarts_after_foreign_terminal(single_source, queue_redis, batch, foreign):
    from strider.core.events import EventBackpressureRetryError, EventStatus, InMemoryEventOutboxStore
    from strider.core.runtime import ParserWorker
    from strider.queue.base import UncertaintyRecord

    src, store, factory = single_source
    store = store or src.create_default_dispatch_store()
    outbox = InMemoryEventOutboxStore()
    # 墓碑须跨过两次重启。验证拒绝后再推进过期边界，不依赖运行器的执行速度。
    ttl = 60 if foreign != "expired" else 0
    governance = QueueGovernanceConfig(max_queue_size=1, completed_tombstone_ttl_seconds=ttl)
    now = time.time()
    if factory is InMemoryLeaseQueue:
        queue = factory(clock=lambda: now, governance=governance)
    else:
        queue = factory(governance=governance)
    parsed, writes = [], []

    class Parser(BaseParser):
        def start_requests(self, task):
            yield Product(value=1)
            for rid in ("a", "b"):
                yield Request("https://example.invalid/" + rid, request_id=rid, auto_request=False)

        def parse(self, request, response):
            parsed.append(request.request_id)
            if request.request_id == "a":
                yield Request("https://example.invalid/real", request_id="z", auto_request=False)

    def restart():
        runner = runner_for(Parser(), src, writes, store=store, queue=queue, event_outbox=outbox)
        runner.context._on_events_staged = lambda: None
        return runner

    def consume(runner, rid):
        worker = ParserWorker("worker", runner.context, threading.Event())
        try:
            lease, = queue.claim("worker")
            assert lease.request_id == rid
            worker.process_lease(lease)
        finally:
            worker._close_owned_resources()

    r = restart()
    try:
        task, = src.claim_tasks(lease_seconds=30)
        if foreign == "prior":
            from strider.core.event_identity import deferred_child_identity
            from strider.core.events import RuntimeEvent, DEFERRED_CHILD_PUBLISH_HANDLER
            key, eid = deferred_child_identity("r", "z")
            old = RuntimeEvent(event_id=eid, idempotency_key=key, event_type="deferred_child",
                               handler_name=DEFERRED_CHILD_PUBLISH_HANDLER, payload={"child_id": "z"}, run_id="r")
            assert outbox.stage_events([old])[0] == 1
            prior, = outbox.claim_events(worker_id="old")
            assert outbox.ack_event(eid, prior.lease_token)
            assert queue.enqueue("z", "{}") and queue.ack("z", queue.claim("old")[0].lease_token)
        r._dispatch_task_record(task)
        consume(r, "a")
        assert r.context.is_deferred_child_pending("z")
        r.recover_unfinished_dispatches()
        consume(r, "b")
        event, = outbox.claim_events(worker_id="first")
        assert event.event.payload["child_id"] == "z"
        if foreign == "event_dead":
            assert queue.enqueue("z", "{}")
            assert queue.nack("z", queue.claim("other")[0].lease_token, force_dead=True) == 2
            foreign_failure = queue.get_delivery_receipt("z")
            assert foreign_failure and queue.delete_dead_letter("z")
            assert outbox.nack_event(event.event.event_id, event.lease_token, force_dead=True)
            if batch:
                assert r.context.notify_task_finished("z", "dead")
            else:
                r._close_seed_parsers()
                r.context.close()
                r = restart()
                assert r._reconcile_orphaned_tracked_requests() == 1
            assert src.get_task_lease_state(task.task_id)[0] == -1
            assert queue.get_delivery_receipt("z") == foreign_failure
            return
        if foreign == "during_failure":
            r.context._handle_deferred_child_publish(event.event)
            child, = queue.claim("z")
            method = "task_child_binding" if batch else "get_queue_delivery_receipt"
            read = getattr(r.context, method)
            crossed = []

            def interrupt(*args):
                result = read(*args)
                if not crossed:
                    crossed.append(True)
                    assert queue.nack("z", child.lease_token, force_dead=True) == 2
                    if batch:
                        assert r.context.notify_task_finished("z", "dead", lease_token=child.lease_token)
                        assert queue.get_delivery_receipt("z") is None
                    assert queue.delete_dead_letter("z")
                return result

            with patch.object(r.context, method, side_effect=interrupt), pytest.raises(EventBackpressureRetryError):
                r.context._handle_deferred_child_publish(event.event)
            assert crossed and not queue.claim("repeat")
            r.context._handle_deferred_child_publish(event.event)
            assert outbox.ack_event(event.event.event_id, event.lease_token)
            assert src.get_task_lease_state(task.task_id)[0] == -1
            assert not queue.claim("repeat") and queue.enqueue("free", "{}")
            return
        if foreign == "archived":
            r.context._handle_deferred_child_publish(event.event)
            child, = queue.claim("z")
            assert queue.nack("z", child.lease_token, force_dead=True) == 2
            assert queue.delete_dead_letter("z") and queue.enqueue("z", "{}")
            other, = queue.claim("other")
            if batch:
                assert queue.ack("z", other.lease_token)
            else:
                assert queue.nack("z", other.lease_token, force_dead=True) == 2
            other_receipt = queue.get_delivery_receipt("z")
            r.context._handle_deferred_child_publish(event.event)
            assert outbox.ack_event(event.event.event_id, event.lease_token)
            assert src.get_task_lease_state(task.task_id)[0] == -1
            assert not queue.claim("repeat") and queue.get_delivery_receipt("z") == other_receipt
            assert not queue.get_archived_failure("z", event.event.payload["child_identity"])
            return
        if foreign == "real_dead":
            r.context._handle_deferred_child_publish(event.event)
            child, = queue.claim("z")
            assert queue.nack("z", child.lease_token, force_dead=True) == 2
            if batch:
                assert queue.delete_dead_letter("z")
                r.context._handle_deferred_child_publish(event.event)
                assert not queue.claim("repeat")
            else:
                assert r._reconcile_orphaned_tracked_requests() == 1
            assert outbox.ack_event(event.event.event_id, event.lease_token)
            assert src.get_task_lease_state(task.task_id)[0] == -1
            return
        if foreign == "prior":
            assert event.event.event_id != eid
        else:
            assert queue.enqueue_request_with_status(Request("https://example.invalid/foreign",
                parser_name="Parser", auto_request=False), request_id="z",
                run_id="r" if foreign == "same_run" else "other") == ("z", True)
            lease, = queue.claim("foreign")
            if foreign == "dead":
                assert queue.nack("z", lease.lease_token, force_dead=True) == 2
            elif foreign == "uncertain":
                assert queue.record_uncertainty("z", lease.lease_token,
                    UncertaintyRecord("other", "z", "sink", "key", "table", "sig", "lost"))
            else:
                assert queue.ack("z", lease.lease_token)
        inspect_page = getattr(queue, "inspect_recovery_page", None)
        for _ in range(2):
            r._close_seed_parsers()
            r.context.close()
            r = restart()
            with patch.object(queue, "inspect_recovery_page", inspect_page if batch else None, create=True):
                assert r._reconcile_orphaned_tracked_requests() == 0
            assert store.get_node_owner("r", "z")[2] == "PENDING"
            assert src.get_task_lease_state(task.task_id)[0] == 2
            assert r.context.get_deferred_child_event_status("z") == EventStatus.LEASED
        if foreign != "expired":
            with pytest.raises(EventBackpressureRetryError):
                r.context._handle_deferred_child_publish(event.event)
        if foreign == "dead":
            assert queue.delete_dead_letter("z")
        elif foreign == "uncertain":
            assert queue.resolve_uncertainty("z", action="mark_completed")
        if foreign not in ("expired", "dead"):
            assert queue.is_completed("z")
            if factory is InMemoryLeaseQueue:
                now += ttl + 1
            else:
                # 分片队列由协调器持有墓碑。只回拨 z 的完成时间，保留真实 Lua 过期判断。
                key = getattr(queue, "coordinator", queue).key_completed
                completed_at = queue_redis.zscore(key, "z")
                assert completed_at is not None
                assert queue_redis.zadd(key, {"z": completed_at - ttl}, xx=True, ch=True) == 1
        publish = queue.enqueue

        def lost(*args, **kwargs):
            assert publish(*args, **kwargs)
            raise ConnectionError("lost after acceptance")

        with patch.object(queue, "enqueue", side_effect=lost), pytest.raises(ConnectionError):
            r.context._handle_deferred_child_publish(event.event)
        r.context._handle_deferred_child_publish(event.event)
        assert outbox.ack_event(event.event.event_id, event.lease_token)
        assert src.get_task_lease_state(task.task_id)[0] == 2
        consume(r, "z")
        r.recover_unfinished_dispatches()
        assert src.get_task_lease_state(task.task_id)[0] == 1
        assert parsed == ["a", "b", "z"] and writes == [1]
        assert not queue.claim("late") and not list(queue.iter_pending_root_ack_ids())
    finally:
        r._close_seed_parsers()
        r.context.close()

def test_child_cancellation_cannot_remove_new_attempt(single_source):
    from dataclasses import replace
    src, store, factory = single_source
    queue = factory(governance=QueueGovernanceConfig())

    class Parser(BaseParser):
        def start_requests(self, task):
            yield Request("https://example.invalid/a", request_id="a", auto_request=False)

    runner = runner_for(Parser(), src, [], store=store, queue=queue)
    store = runner.dispatch_store
    try:
        task, = src.claim_tasks(lease_seconds=30)
        runner._dispatch_task_record(task)
        first = queue.claim("A", lease_seconds=0.02)[0]
        owner = store.get_request_context("r", "a")
        old = replace(owner, request_fence=first.fencing_token)
        assert store.register_child_enqueuing("r", "a", "z", expected=old, child_identity="child1:proof")
        time.sleep(0.04)
        queue.reap_expired()
        second = queue.claim("B")[0]
        current = replace(owner, request_fence=second.fencing_token)
        assert current.request_fence > old.request_fence
        assert not store.register_child_enqueuing("r", "a", "z", expected=current, child_identity="child1:proof")
        assert queue.enqueue_child_with_progress("a", "z", "{}", lease_token=second.lease_token,
            max_retries=0, priority=300, _root_identity="child1:proof") == 1
        assert store.register_child_enqueue_aborted("r", "a", "z", expected=old).action == "none"
        assert store.child_binding("r", "z") == (owner.dispatch_id, "PENDING", "child1:proof")
    finally:
        runner._close_seed_parsers()
        runner.context.close()

@pytest.mark.parametrize("mode", [
    "direct", "staged", "partial", "unresolved", "default", "mismatch", "reclaim", "disabled", "old", "clock", "stop", "unstable",
])
def test_dynamic_seed_plan_is_durable(single_source, mode):
    from strider.core.runtime import PipelineConfig
    src, store, factory = single_source
    store = store or src.create_default_dispatch_store()
    queue = factory(governance=QueueGovernanceConfig())
    generated, touched, writes = [], [], []

    class ProductSeed(Item):
        __table_name__ = "prices"

        def pre_to_db(self):
            self.price += 1
            touched.append(self.price)

    class Target(BasePipeline):
        def __init__(self, name):
            self.pipeline_id = name

        def save_items(self, table, rows):
            writes.append((self.pipeline_id, [row["price"] for row in rows]))
            return True

    class Parser(BaseParser):
        def start_requests(self, task):
            generated.append(task.id)
            targets = [Target("" if mode == "unstable" else "A"), Target("B")]
            for price in (10, 20):
                item = ProductSeed(price=price)
                item.pipelines = targets
                yield item
            if mode == "stop":
                yield Request("https://example.invalid/root", request_id="root", auto_request=False)

        def parse(self, request, response):
            return []

    def start(size, *, allow=True, **kwargs):
        cfg = RuntimeConfig(spider_name="s", thread_count=1, pipeline=PipelineConfig(
            allow_legacy_item_pipelines=allow, batch_max_size=size))
        return TaskBatchRunner(cfg, run_id="r", task_source=src, dispatch_store=store, queue=queue,
            parser_registry=ParserRegistry([Parser()]), pipelines=[Target("default")] if mode == "default" else [],
            **kwargs)

    class Crash(BaseException):
        pass

    runner = start(1)
    try:
        task, = src.claim_tasks(lease_seconds=30)
        if mode == "stop":
            from strider.core.runtime import ParserWorker
            from strider.queue.base import QueueFullError

            def stop_when_full(*args, **kwargs):
                runner._stop_event.set()
                raise QueueFullError("full")

            with patch.object(queue, "enqueue", side_effect=stop_when_full):
                runner._dispatch_task_record(task)
            runner._return_unpublished(task.task_id, task.lease_token, task.batch_epoch)
            assert len(writes) == 4
            runner._close_seed_parsers()
            runner.context.close()
            task, = src.claim_tasks(lease_seconds=30)
            assert task.attempt == 1
            runner = start(100, allow=False)
            runner._dispatch_task_record(task)
            worker = ParserWorker("worker", runner.context, threading.Event())
            try:
                worker.process_lease(queue.claim("worker")[0])
            finally:
                worker._close_owned_resources()
        elif mode == "direct":
            runner._dispatch_task_record(task)
        elif mode in ("partial", "clock"):
            if mode == "clock":
                # 第一份空进度来自时钟超前的主机，第二份已写完 A。
                with patch.object(runner, "_clock", return_value=time.time() + 600), patch.object(
                    runner, "_publish_dispatch", return_value=0
                ):
                    runner._dispatch_task_record(task)
                runner._return_unpublished(task.task_id, task.lease_token, task.batch_epoch)
                task, = src.claim_tasks(lease_seconds=30)
                runner._close_seed_parsers()
                runner.context.close()
                runner = start(1, seed_pipeline_targets={"A": Target("A"), "B": Target("B")})
            checkpoint = store.record_seed_chunk

            def stop_after_a(*args, **kwargs):
                ok = checkpoint(*args, **kwargs)
                if len(writes) == 2:
                    raise Crash
                return ok

            with pytest.raises(Crash), patch.object(store, "record_seed_chunk", side_effect=stop_after_a):
                runner._dispatch_task_record(task)
            assert writes == [("A", [11]), ("A", [21])]
        else:
            with patch.object(runner, "_publish_dispatch", return_value=0):
                runner._dispatch_task_record(task)
        assert touched == [11, 21]
        if mode not in ("direct", "stop"):
            prior, = store.list_active_dispatches("r")
            assert [row["price"] for row in prior.item_events[0]["rows"]] == [11, 21]
            assert not prior.seed_items_committed
            runner._close_seed_parsers()
            runner.context.close()
            targets = {} if mode in ("unresolved", "default") else {
                "A": Target("wrong" if mode == "mismatch" else "A"), "B": Target("B")}
            runner = start(100, allow=mode != "disabled", seed_pipeline_targets=targets)
            if mode == "old":
                from dataclasses import replace
                legacy = [{k: v for k, v in event.items() if not k.startswith("seed_")} for event in prior.item_events]
                runner._publish_dispatch(replace(prior, item_events=tuple(legacy)), resumed=True)
            elif mode in ("reclaim", "disabled", "clock"):
                runner._return_unpublished(task.task_id, task.lease_token, task.batch_epoch)
                again, = src.claim_tasks(lease_seconds=30)
                runner._dispatch_task_record(again)
            else:
                runner.recover_unfinished_dispatches()
            if mode in ("unresolved", "default", "mismatch", "disabled", "old", "unstable"):
                assert touched == [11, 21] and len(generated) == 1
                assert not writes and runner.context.missing_source_settlement
                assert not store.get_dispatch(prior.dispatch_id).seed_items_committed
                assert src.get_task_lease_state(task.task_id)[0] != 1
                return
        assert touched == [11, 21] and len(generated) == 1
        assert writes == [("A", [11]), ("A", [21]), ("B", [11]), ("B", [21])]
        assert src.get_task_lease_state(task.task_id)[0] == 1
    finally:
        runner._close_seed_parsers()
        runner.context.close()

def test_real_child_retry_with_previously_recorded_foreign_progress(single_source):
    from strider.core.runtime import ParserWorker, RetryConfig
    src, store, factory = single_source
    queue = factory(governance=QueueGovernanceConfig(max_queue_size=1, completed_tombstone_ttl_seconds=0.1))
    assert queue.enqueue("z", "{}")
    assert queue.ack("z", queue.claim("foreign")[0].lease_token)
    writes, parsed = [], []

    class Parser(BaseParser):
        def start_requests(self, task):
            yield Request("https://example.invalid/a", request_id="a", auto_request=False)

        def parse(self, request, response):
            parsed.append(request.request_id)
            if request.request_id == "a":
                yield Request("https://example.invalid/real", request_id="z", auto_request=False)
                yield Product(value=1)

    class Target(BasePipeline):
        def save_items(self, table, rows):
            writes.append(rows)
            if len(writes) == 1:
                assert queue.has_child_progress("a", "z")
                time.sleep(0.12)
                return False
            return True

    r = TaskBatchRunner(RuntimeConfig(spider_name="retry", thread_count=1,
        retry=RetryConfig(max_retries=2, retry_delay_seconds=0)),
        task_source=src, dispatch_store=store, queue=queue, run_id="r",
        parser_registry=ParserRegistry([Parser()]), pipelines=[Target()])
    r.context._on_events_staged = lambda: None
    worker = ParserWorker("worker", r.context, threading.Event())
    try:
        task, = src.claim_tasks(lease_seconds=30)
        r._dispatch_task_record(task)
        worker.process_lease(queue.claim("worker")[0])
        assert queue.has_child_progress("a", "z")
        worker.process_lease(queue.claim("worker")[0])
        ev, = r.context.event_outbox.claim_events(worker_id="events")
        assert ev.event.payload["child_identity"].startswith("child1:")
        r.context._handle_deferred_child_publish(ev.event)
        assert r.context.event_outbox.ack_event(ev.event.event_id, ev.lease_token)
        worker.process_lease(queue.claim("worker")[0])
        assert src.get_task_lease_state(task.task_id)[0] == 1
        assert parsed == ["a", "z"] and len(writes) == 2
    finally:
        worker._close_owned_resources()
        r._close_seed_parsers()
        r.context.close()


def test_capacity_one_two_roots_and_deferred_child_full_runner(single_source, queue_redis):
    from strider.core.events import PostCommitEvent, RedisEventOutboxStore
    src, store, factory = single_source
    queue = factory(governance=QueueGovernanceConfig(max_queue_size=1, completed_tombstone_ttl_seconds=0))
    writes, parsed, saved = [], [], []

    class Parser(BaseParser):
        def start_requests(self, task):
            yield Product(value="seed")
            for root in ("a", "b"):
                yield Request("https://example.invalid/" + root, request_id=root, auto_request=False)
            yield PostCommitEvent("saved", payload={"value": 1})

        def parse(self, request, response):
            parsed.append(request.request_id)
            if request.request_id == "a":
                yield Request("https://example.invalid/z", request_id="z", auto_request=False)

    runner = runner_for(Parser(), src, writes, store=store, queue=queue,
                        event_outbox=RedisEventOutboxStore("joined_" + uuid.uuid4().hex, redis_client=queue_redis),
                        event_handlers={"saved": lambda ev: saved.append(ev.event_id)})
    runner.run_blocking()
    assert runner.result.delivery_status == "complete"
    assert runner.result.source_succeeded == 1 and runner.result.source_failed == 0
    assert sorted(parsed) == ["a", "b", "z"] and writes == ["seed"] and len(saved) == 1
    assert not runner.dispatch_store.list_pending_nodes("r")
    assert not list(queue.iter_pending_root_ack_ids())


@pytest.mark.parametrize("schema", ["a1", "supplement"])
def test_mysql_dispatch_offline_publication_upgrade(request, schema):
    from strider.core.exceptions import MigrationError
    from strider.core.task_dispatch import TaskDispatchRecord, TaskDispatchStatus

    name = "upgrade_" + uuid.uuid4().hex[:12]
    for src, store in mysql_source(request, name, count=1, max_attempts=1):
        task, = src.claim_tasks(lease_seconds=30)
        record = TaskDispatchRecord("d", "r", "", task.task_id, task.task_id, task.lease_token,
            TaskDispatchStatus.STAGED, request_events=({"request_id": "a", "payload_json": "{}"},))
        store.stage_dispatch(record)
        db = store._db
        if schema == "a1":
            db.execute(f"ALTER TABLE `{name}_d` DROP COLUMN seed_cursor")
            db.execute(f"ALTER TABLE `{name}_n` DROP COLUMN child_identity, DROP COLUMN child_fence")
        else:
            assert store.register_child_enqueuing("r", "a", "z", child_identity="child1:old")
        db.execute(f"ALTER TABLE `{name}_n` DROP COLUMN child_reserved")
        with pytest.raises(MigrationError, match="ensure_schema"):
            _mysql_store(db, name).get_dispatch("d")
        assert not db.find(f"SHOW COLUMNS FROM `{name}_n` LIKE 'child_reserved'")
        if schema == "a1":
            from pymysql.cursors import Cursor

            execute = Cursor.execute

            def interrupt(cursor, sql, *args, **kwargs):
                if f"ALTER TABLE `{name}_n` ADD COLUMN `child_reserved`" in sql:
                    raise RuntimeError("offline upgrade interrupted")
                return execute(cursor, sql, *args, **kwargs)

            with patch.object(Cursor, "execute", interrupt), pytest.raises(RuntimeError, match="interrupted"):
                _mysql_store(db, name).ensure_schema()
            assert db.find(f"SHOW COLUMNS FROM `{name}_n` LIKE 'child_fence'")
            assert not db.find(f"SHOW COLUMNS FROM `{name}_n` LIKE 'child_reserved'")
            with pytest.raises(MigrationError, match="child_reserved"):
                _mysql_store(db, name).get_dispatch("d")
        for _ in range(2):
            updated = _mysql_store(db, name)
            updated.ensure_schema()
            prior = updated.get_dispatch("d")
            assert prior.seed_cursor == 0 and prior.request_events == record.request_events
            assert updated.get_node_owner("r", "a")[2] == "PENDING"
            rows = db.find(f"SELECT child_identity, child_fence, child_reserved FROM `{name}_n` ORDER BY request_id")
            assert rows == ([("", 0, 0)] if schema == "a1" else [("", 0, 0), ("child1:old", 0, 0)])


@pytest.mark.parametrize("replace_failed", ["no", "before_release", "before_notify"])
def test_partial_publication_after_failure_receipt(single_source, replace_failed):
    from strider.core.runtime import ParserWorker
    from strider.queue.root_ack import RootAckChanged

    src, store, factory = single_source
    q = factory(governance=QueueGovernanceConfig(max_queue_size=1, completed_tombstone_ttl_seconds=0))

    class Parser(BaseParser):
        def start_requests(self, task):
            for root in ("a", "b"):
                yield Request("https://example.invalid/" + root, request_id=root, auto_request=False)

        def parse(self, request, response):
            return []

    r = runner_for(Parser(), src, [], store=store, queue=q)
    worker = ParserWorker("worker", r.context, threading.Event())
    try:
        task, = src.claim_tasks(lease_seconds=30)
        r._dispatch_task_record(task)
        old, = q.claim("old")
        assert old.request_id == "a"
        version = q.root_ack_version("a", 300)
        assert q.nack("a", old.lease_token, force_dead=True) == 2
        proof = q.get_delivery_receipt("a")
        assert proof and proof.root_identity
        assert q.delete_dead_letter("a")
        if replace_failed == "before_notify":
            assert q.enqueue("a", "{}") and q.ack("a", q.claim("other")[0].lease_token)
            worker._close_owned_resources()
            r._close_seed_parsers()
            r.context.close()
            r = runner_for(Parser(), src, [], store=r.dispatch_store, queue=q)
            worker = ParserWorker("worker", r.context, threading.Event())
        elif replace_failed == "before_release":
            def replace_before_release(rid, receipt):
                assert q.enqueue(rid, "{}")
                assert q.ack(rid, q.claim("other")[0].lease_token)
                return False

            with patch.object(q, "release_delivery_receipt", side_effect=replace_before_release) as consume:
                assert r.context.notify_task_finished("a", "dead", lease_token=old.lease_token)
                assert consume.called
            with pytest.raises(RootAckChanged):
                q.enqueue("a", "{}", _root_identity=proof.root_identity, _ack_version=version)
        r.recover_unfinished_dispatches()
        second, = q.claim("next")
        assert second.request_id == "b"
        worker.process_lease(second)
        r.recover_unfinished_dispatches()
        assert src.get_task_lease_state(task.task_id)[0] == -1
        assert not q.claim("repeat") and not q.get_delivery_receipt("a")
        assert not r.context.get_queue_delivery_receipt("a", proof.root_identity)
    finally:
        worker._close_owned_resources()
        r._close_seed_parsers()
        r.context.close()


@pytest.mark.parametrize("legacy", ["store", "queue", "nested", "nonstaged"])
@pytest.mark.parametrize("scenario", ["fresh", "duplicate", "deferred", "replaced"])
def test_child_with_original_extension_signature(legacy, scenario):
    from strider.core.runtime import ParserWorker
    from strider.core.task_dispatch import InMemoryTaskDispatchStore

    class Store(InMemoryTaskDispatchStore):
        def register_child_enqueuing(self, run_id, parent_request_id, child_request_id):
            return super().register_child_enqueuing(run_id, parent_request_id, child_request_id)

    from strider.queue.partitioned import PartitionedQueueBackend

    class LegacyChild:
        def enqueue_child_with_progress(self, parent_request_id, child_request_id, child_payload_json, *,
                                        lease_token=None, priority=300, delay_seconds=0, max_retries=3,
                                        _publish_epoch=None, _staged=False):
            staged = dict(_publish_epoch=_publish_epoch, _staged=True) if _staged else {}
            return super().enqueue_child_with_progress(
                parent_request_id, child_request_id, child_payload_json, lease_token=lease_token,
                priority=priority, delay_seconds=delay_seconds, max_retries=max_retries, **staged,
            )

    class Queue(LegacyChild, InMemoryLeaseQueue):
        _supports_staged_publish = legacy != "nonstaged"

    class Partitioned(LegacyChild, PartitionedQueueBackend):
        pass

    class Parser(BaseParser):
        def start_requests(self, task):
            yield Request("https://example.invalid/root", request_id="root", auto_request=False)

        def parse(self, request, response):
            if request.request_id == "root":
                yield Request("https://example.invalid/child", request_id="child", auto_request=False)

    src = InMemoryTaskSource([{"id": "one"}])
    cfg = QueueGovernanceConfig(max_queue_size=1 if scenario == "deferred" else 0,
                                completed_tombstone_ttl_seconds=60 if scenario == "duplicate" else 0)
    if legacy in ("nested", "nonstaged"):
        q = Partitioned(lambda *_: Queue(governance=QueueGovernanceConfig(completed_tombstone_ttl_seconds=0)),
                        governance=cfg, num_partitions=1, enable_priority_fairness=False)
    else:
        q = Queue(governance=cfg) if legacy == "queue" else InMemoryLeaseQueue(governance=cfg)
    store = Store() if legacy == "store" else InMemoryTaskDispatchStore()
    r = runner_for(Parser(), src, [], store=store, queue=q)
    worker = ParserWorker("worker", r.context, threading.Event())
    try:
        task, = src.claim_tasks(lease_seconds=30)
        r.context._on_events_staged = lambda: None
        if scenario == "duplicate":
            assert q.enqueue("child", "{}")
            assert q.ack("child", q.claim("other")[0].lease_token)
        r._dispatch_task_record(task)
        root, = q.claim("worker")
        assert root.request_id == "root"
        worker.process_lease(root)
        if scenario == "duplicate":
            assert r._reconcile_orphaned_tracked_requests() == 0
            assert src.get_task_lease_state(task.task_id)[0] == 2
            assert store.get_node_owner("r", "child")[2] == "PENDING"
            return
        if scenario == "deferred":
            outbox = r.context.event_outbox
            ev, = outbox.claim_events(worker_id="publish")
            r.context._handle_deferred_child_publish(ev.event)
            assert outbox.ack_event(ev.event.event_id, ev.lease_token)
        child, = q.claim("worker")
        assert child.request_id == "child"
        identity = store.child_binding("r", "child")[2]
        assert identity.startswith("child1:") and q.inspect_task_root("child")[1] == identity
        if scenario == "replaced":
            assert q.nack("child", child.lease_token, force_dead=True) == 2
            assert q.delete_dead_letter("child") and q.enqueue("child", "{}")
            assert q.ack("child", q.claim("other")[0].lease_token)
            r._reconcile_orphaned_tracked_requests()
            assert src.get_task_lease_state(task.task_id)[0] != 1
            return
        worker.process_lease(child)
        assert src.get_task_lease_state(task.task_id)[0] == 1
        assert not store.list_pending_nodes("r")
        assert not list(q.iter_pending_root_ack_ids())
        if legacy in ("nested", "nonstaged"):
            assert not list(q._all_shards[0].iter_pending_root_ack_ids())
        for rid in ("root", "child"):
            assert q.enqueue(rid, "{}")
            assert q.ack(rid, q.claim("new")[0].lease_token)
    finally:
        worker._close_owned_resources()
        r._close_seed_parsers()
        r.context.close()


@pytest.mark.parametrize("explicit", [False, True])
@pytest.mark.parametrize("interleave", ["takeover", "reset", "expiry", "round", "stage_first", "after_stage"])
def test_memory_stage_checks_lease_at_mutation(explicit, interleave):
    from strider.core.runtime import ParserWorker
    from strider.core.task_dispatch import InMemoryTaskDispatchStore, TaskDispatchStatus

    clock = [10.]
    src = InMemoryTaskSource([{"id": "one"}], clock=lambda: clock[0])
    store = InMemoryTaskDispatchStore() if explicit else None
    q, rows, seen = InMemoryLeaseQueue(), [], []
    entered, resume = threading.Event(), threading.Event()

    class Parser(BaseParser):
        def start_requests(self, task):
            yield Product(value=1)
            yield Request("https://example.invalid/root", request_id="root", auto_request=False)

        def parse(self, request, response):
            seen.append(request.request_id)

    a, b = [runner_for(Parser(), src, rows, store=store, queue=q) for _ in range(2)]
    tree = a.dispatch_store
    worker = ParserWorker("worker", b.context, threading.Event())
    first, = src.claim_tasks(lease_seconds=1)
    stage, attempts = tree.stage_dispatch, []

    def pause(record):
        if record.claim_token != first.lease_token:
            return stage(record)
        result = stage(record) if interleave in ("stage_first", "after_stage") else None
        entered.set()
        assert resume.wait(5)
        result = result or stage(record)
        attempts.append(result[0])
        return result

    try:
        with patch.object(tree, "stage_dispatch", side_effect=pause), ThreadPoolExecutor(1) as pool:
            pending = pool.submit(a._dispatch_task_record, first)
            try:
                assert entered.wait(3)
                if interleave == "round":
                    tree.bump_requeue_epoch("r", "", first.stable_key)
                elif interleave == "reset":
                    assert src.reset_for_new_batch(batch_epoch=1) == 1
                else:
                    clock[0] += 2
                    if interleave not in ("expiry", "after_stage"):
                        assert src.reap_expired_tasks() == (1, 0)
                if interleave not in ("expiry", "round", "after_stage"):
                    current, = src.claim_tasks(lease_seconds=30)
                    b._dispatch_task_record(current)
                    owner = b.dispatch_store.get_node_owner("r", "root")[0]
            finally:
                resume.set()
            assert pending.result(timeout=3) == 0
        assert attempts == (["staged"] if interleave in ("stage_first", "after_stage") else ["stale"])
        if interleave == "after_stage":
            assert not rows and not q.stats().active and not a._task_tokens
            assert src.get_entry("one")["lease_expires_at"] == 11.
            assert not src.renew_task("one", lease_token=first.lease_token)
            assert tree.list_active_dispatches("r")[0].status == TaskDispatchStatus.STAGED
            return
        if interleave in ("expiry", "round"):
            assert not rows and not tree.list_active_dispatches("r") and not q.stats().active
            return
        assert b.dispatch_store is tree and src.get_task_lease_state("one")[:2] == (2, current.lease_token)
        disp = tree.get_dispatch(owner)
        assert disp.status == TaskDispatchStatus.PUBLISHED and not disp.source_settled
        assert tree.get_node_owner("r", "root") == (owner, "one", "PENDING")
        assert b._task_tokens["one"] == current.lease_token and not a._task_tokens
        with patch.object(src, "ack_task", wraps=src.ack_task) as ack:
            worker.process_lease(q.claim("worker")[0])
            b.recover_unfinished_dispatches()
            assert ack.call_count == 1
        assert rows == [1] and seen == ["root"] and src.get_state("one") == 1
    finally:
        worker._close_owned_resources()
        for runner in (a, b):
            runner._close_seed_parsers()
            runner.context.close()


def test_colocated_store_rejects_stale_claim_after_reassignment(takeover_source):
    from strider.core.task_dispatch import MysqlTaskDispatchStore, TaskDispatchRecord, TaskDispatchStatus

    source, store = takeover_source
    if isinstance(source, MysqlTaskSource):
        name = source._task_table
        store = MysqlTaskDispatchStore(
            source._db, task_table=name, fenced_with_task_table=True,
            dispatch_table=name + "_d", tree_table=name + "_n", requeue_epoch_table=name + "_r",
        )
    else:
        store = source.create_default_dispatch_store()
    first = source.claim_tasks()[0]
    assert source.nack_task("1", lease_token=first.lease_token)
    current = source.claim_tasks()[0]

    def record(did, claim):
        return TaskDispatchRecord(
            did, "r", "", "1", "1", claim.lease_token, TaskDispatchStatus.STAGED,
            request_events=({"request_id": "root", "payload": "{}"},),
        )

    assert store.stage_dispatch(record("current", current))[0] == "staged"
    assert store.mark_published("current", claim_token=current.lease_token)
    assert store.stage_dispatch(record("old", first))[0] == "stale"
    assert store.get_dispatch("old") is None
    assert store.get_dispatch("current").status == TaskDispatchStatus.PUBLISHED
    assert source.get_task_lease_state("1")[:2] == (2, current.lease_token)



@pytest.mark.parametrize("interrupt", ["after_confirmation", "before_checkpoint"])
def test_overlapping_seed_takeover(single_source, interrupt):
    from strider.core.runtime import PipelineConfig
    from strider.pipelines.receipt import InMemoryReceiptStore

    src, store, factory = single_source
    clock = [10.0]
    expire = isinstance(src, InMemoryTaskSource) and interrupt == "after_confirmation"
    if expire:
        src = InMemoryTaskSource([{"id": "1"}], clock=lambda: clock[0], max_retries=1)
    store = store or src.create_default_dispatch_store()
    queue = factory(governance=QueueGovernanceConfig())
    receipts = InMemoryReceiptStore()
    writes, calls, touched = [], [], []

    class Seed(Item):
        __table_name__ = 'products'

        def pre_to_db(self):
            self.value += 1
            touched.append(self.value)

    class Target(BasePipeline):
        def __init__(self, pid):
            self.pipeline_id = pid

        def save_items(self, table, rows):
            writes.append((self.pipeline_id, table, [row["value"] for row in rows]))
            return True

    class Parser(BaseParser):
        def start_requests(self, task):
            calls.append(task.id)
            a, b = Target("a"), Target("b")
            for pipes in [[a], [a, b]]:
                item = Seed(value=10)
                item.pipelines = pipes
                yield item

    def start(slots, size):
        cfg = RuntimeConfig(spider_name="overlap", thread_count=1, pipeline=PipelineConfig(
            batch_max_size=size, sink_concurrency=slots, max_legacy_custom_workers=slots,
            allow_legacy_item_pipelines=True))
        return TaskBatchRunner(
            cfg, run_id="r", task_source=src, dispatch_store=store, queue=queue,
            parser_registry=ParserRegistry([Parser()]), pipelines=[], receipt_store=receipts,
            seed_pipeline_targets={name: Target(name) for name in ("a", "b")},
        )

    class Crash(BaseException):
        pass

    checkpoint = store.record_seed_chunk

    paused, release = threading.Event(), threading.Event()

    def stop_at_first(*args):
        if interrupt == "after_confirmation":
            assert checkpoint(*args)
        if expire and args[2] == 1:
            paused.set()
            assert release.wait(6)
            return True
        if expire:
            return True
        raise Crash

    first = start(1, 1)
    task, = src.claim_tasks(lease_seconds=30)
    pool = ThreadPoolExecutor(1)
    second = start(2, 100)
    try:
        with patch.object(store, "record_seed_chunk", side_effect=stop_at_first):
            future = pool.submit(first._dispatch_task_record, task)
            if expire:
                assert paused.wait(3)
            else:
                with pytest.raises(Crash):
                    future.result(timeout=3)
        prior, = store.list_active_dispatches("r")
        assert prior.seed_cursor == int(interrupt == "after_confirmation")
        assert not prior.seed_items_committed and len(receipts._receipts) == len(writes) == 1
        assert [[t["name"] for t in ev["seed_targets"]] for ev in prior.item_events] == [["a"], ["a", "b"]]
        if expire:
            clock[0] += 31
            assert src.reap_expired_tasks() == (1, 0)
        else:
            first._return_unpublished(task.task_id, task.lease_token, task.batch_epoch)

        stage = store.stage_dispatch
        staged = []

        def verify_owner(record):
            assert record.claim_token != task.lease_token
            assert src.get_task_lease_state("1")[:2] == (2, record.claim_token)
            staged.append(record.dispatch_id)
            return stage(record)

        with patch.object(store, "stage_dispatch", side_effect=verify_owner), patch.object(
            src, "ack_task", wraps=src.ack_task
        ) as ack:
            second.run_blocking()
            if expire:
                release.set()
                assert future.result(timeout=2) == 0
        assert ack.call_count == len(staged) == 1
        current = store.get_dispatch(staged[0])
        assert current.seed_cursor == 3 and current.seed_items_committed and current.source_settled
        assert current.item_events == prior.item_events
        assert touched == [11, 11] and len(calls) == 1
        assert writes == [(name, "products", [11]) for name in "aab"]
        assert len({key[3] for key in receipts._receipts}) == len(receipts._receipts) == 3
        assert src.get_task_lease_state("1")[0] == 1
        assert second.result.source_succeeded == 1 and second.result.is_complete
    finally:
        release.set()
        pool.shutdown()
        first._close_seed_parsers()
        first.context.close()
        second._close_seed_parsers()
        second.context.close()


def test_renewal_scan_time_counts_toward_interval():
    # 两条续租各耗时 65 ms，整轮 130 ms 能赶上 150 ms 租期，再等 30 ms 就会失租。
    now = 0.0
    src = InMemoryTaskSource([{"id": 1}, {"id": 2}], clock=lambda: now, max_retries=0)
    runner = runner_for(BaseParser(), src, [])
    claims = src.claim_tasks(lease_seconds=0.15)
    assert len(claims) == 2
    runner._preparing.update((c.task_id, c.lease_token, None) for c in claims)
    renew = src.renew_task
    results = []

    def slow_renew(task_id, **kwargs):
        nonlocal now
        ok = renew(task_id, **kwargs)
        results.append((task_id, ok))
        now += 0.065
        return ok

    rounds = iter([False, False, True])

    def wait(delay):
        nonlocal now
        now += delay
        return next(rounds)

    try:
        with patch("strider.core.task_leases.monotonic", lambda: now), \
                patch.object(src, "renew_task", side_effect=slow_renew), \
                patch.object(runner._bg_stop_event, "wait", side_effect=wait):
            runner._task_lease_renewer_loop()
        assert sorted(results) == [("1", True), ("1", True), ("2", True), ("2", True)]
        assert src.reap_expired_tasks() == (0, 0)
    finally:
        runner.context.close()


@pytest.mark.parametrize("batch_source", ["mysql"], indirect=True)
def test_mysql_locked_claim_does_not_block_sibling_renewal(batch_source):
    from strider.core.task_dispatch import TaskDispatchRecord, TaskDispatchStatus

    src, store = batch_source
    runner = runner_for(BaseParser(), src, [], store=store)
    claims = src.claim_tasks(lease_seconds=0.05)
    assert len(claims) == 2
    runner._preparing.update((c.task_id, c.lease_token, None) for c in claims)
    first = next(c for c in claims if c.task_id == "1")
    # 登记交接期，同一令牌可能同时出现在准备集合与持久派发记录中。
    record = TaskDispatchRecord("d", "r", "", "1", "1", first.lease_token, TaskDispatchStatus.STAGED)
    assert store.stage_dispatch(record)[0] == "staged"

    def deadlines():
        return dict(src.db.find(f"SELECT id, claim_expires_at FROM `{src.task_table}`"))

    before = deadlines()
    try:
        with patch.object(runner._bg_stop_event, "wait", side_effect=[False, True]), ThreadPoolExecutor(1) as pool:
            conn, cursor = src.db.get_connection()
            try:
                conn.begin()
                cursor.execute(f"SELECT id FROM `{src.task_table}` WHERE id=1 FOR UPDATE")
                assert cursor.fetchall() == [(1,)]
                with patch.object(src, "renew_task", wraps=src.renew_task) as renew:
                    pool.submit(runner._task_lease_renewer_loop).result(timeout=2)
                assert sorted(call.args[0] for call in renew.call_args_list) == ["1", "2"]
                during = deadlines()
                assert during[1] == before[1] and during[2] > before[2]
                assert store.get_dispatch("d").status == TaskDispatchStatus.STAGED
            finally:
                conn.rollback()
                src.db.close_connection(conn, cursor)
        with patch.object(runner._bg_stop_event, "wait", side_effect=[False, True]):
            runner._task_lease_renewer_loop()
        assert deadlines()[1] > before[1]
        for task in claims:
            assert src.get_task_lease_state(task.task_id)[:2] == (2, task.lease_token)
    finally:
        runner.context.close()
