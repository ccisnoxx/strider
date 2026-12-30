"""第七轮。使用共享派发和真实消费验证子请求只结算一次。"""

from concurrent.futures import ThreadPoolExecutor
import threading
import time
import uuid
from unittest.mock import patch

import pytest

from test_review6_leases import Product, runner_for, single_source, mysql_test_cfg, queue_redis  # noqa: F401
from strider.core.base_parser import BaseParser
from strider.core.events import InMemoryEventOutboxStore
from strider.core.runtime import ParserWorker
from strider.core.task_dispatch import RedisTaskDispatchStore
from strider.network.request import Request
from strider.queue.base import QueueConnectionError, QueueGovernanceConfig, QueueState


class Parent(BaseParser):
    def start_requests(self, task):
        yield Request("https://example.invalid/a", request_id="a", auto_request=False)

    def parse(self, request, response):
        if request.request_id == "a":
            yield Request("https://example.invalid/z", request_id="z", auto_request=False)


def consume(runner, lease):
    worker = ParserWorker("manual", runner.context, threading.Event())
    try:
        worker.process_lease(lease)
    finally:
        worker._close_owned_resources()


@pytest.mark.parametrize("publication", ["ready", "pending", "leased", "lost_ack"])
def test_scan_crosses_parent_ack(single_source, publication):
    src, store, factory = single_source
    store = store or src.create_default_dispatch_store()
    queue = factory(
        governance=QueueGovernanceConfig(
            max_queue_size=2 if publication in ("ready", "lost_ack") else 1, completed_tombstone_ttl_seconds=0
        )
    )
    box = InMemoryEventOutboxStore()
    publisher, scanner = (
        runner_for(Parent(), src, [], store=store, queue=queue, event_outbox=box) for _ in range(2)
    )
    publisher.context._on_events_staged = lambda: None
    (task,) = src.claim_tasks(lease_seconds=60)
    idle, registered, empty, published, scanned, done = [threading.Event() for _ in range(6)]
    name = "iter_pending_node_pages" if isinstance(store, RedisTaskDispatchStore) else "list_pending_nodes"
    collect, register = getattr(store, name), publisher.context.notify_child_enqueuing
    read = scanner.context.get_deferred_child_event_status
    scan = scanner._reconcile_orphaned_tracked_requests
    claim, claim_events = queue.claim, box.claim_events

    def after_idle(*args, **kwargs):
        idle.set()
        assert registered.wait(5)
        return collect(*args, **kwargs)

    def reserve(*args, **kwargs):
        result = register(*args, **kwargs)
        registered.set()
        assert empty.wait(5)
        return result

    def pause_after_read(cid):
        status = read(cid)
        if cid == "z" and not empty.is_set():
            assert status is None
            empty.set()
            assert published.wait(5)
        return status

    def reconcile():
        result = scan()
        scanned.set()
        assert done.wait(5)
        return result

    # 扫描方经过正常空闲检查。暂缓它的消费线程，测试方按指定次序领取。
    try:
        with (
            patch.object(queue, "claim", return_value=[]),
            patch.object(box, "claim_events", return_value=[]),
            patch.object(store, name, side_effect=after_idle),
            patch.object(publisher.context, "notify_child_enqueuing", side_effect=reserve),
            patch.object(scanner.context, "get_deferred_child_event_status", side_effect=pause_after_read),
            patch.object(scanner, "_reconcile_orphaned_tracked_requests", side_effect=reconcile),
            ThreadPoolExecutor(1) as pool,
        ):
            running = pool.submit(scanner.run_blocking)
            try:
                assert idle.wait(5)
                publisher._dispatch_task_record(task)
                if publication == "lost_ack":
                    insert = queue.enqueue_child_with_progress

                    def lose_reply(*args, **kwargs):
                        assert insert(*args, **kwargs) == 1
                        raise QueueConnectionError("lost child admission reply")

                    with patch.object(queue, "enqueue_child_with_progress", side_effect=lose_reply):
                        consume(publisher, claim("manual")[0])
                    (child,) = claim("child")
                    assert child.request_id == "z"
                    time.sleep(0.55)
                    consume(publisher, claim("retry")[0])
                    assert queue.ack("z", child.lease_token)
                    assert queue.get_request_state("z") is None
                    assert queue.inspect_task_root("z")[0] == QueueState.SUCCEEDED
                else:
                    consume(publisher, claim("manual")[0])
                assert empty.is_set() and store.get_node_owner("r", "a")[2] == "SUCCEEDED"
                if publication == "leased":
                    (ev,) = claim_events(worker_id="events")
                if publication == "ready":
                    assert queue.get_request_state("z") == QueueState.READY
                elif publication != "lost_ack":
                    assert box.stats()[publication] == 1
                published.set()
                assert scanned.wait(5)
                owner = store.get_node_owner("r", "z")
                state = src.get_task_lease_state(task.task_id)[0]
                if publication == "lost_ack":
                    assert owner and owner[2] == "PENDING" and state == 2
                    assert publisher.context.notify_task_finished(
                        "z", "succeeded", lease_token=child.lease_token
                    )
                    assert not list(queue.iter_pending_root_ack_ids())
                    assert src.get_task_lease_state(task.task_id)[0] == 1
                    assert scan() == 0
                    return
                if publication != "ready":
                    if publication == "pending":
                        (ev,) = claim_events(worker_id="events")
                    if owner is None:
                        box.ack_event(ev.event.event_id, ev.lease_token)
                        pytest.fail("Recovery removed a staged child")
                    publisher.context._handle_deferred_child_publish(ev.event)
                    assert box.ack_event(ev.event.event_id, ev.lease_token)
                (child,) = claim("manual")
                assert child.request_id == "z"
                if publication == "pending":
                    consume(publisher, child)
                else:
                    assert queue.nack("z", child.lease_token, force_dead=True) == 2
                    assert publisher.context.notify_task_finished("z", "dead", lease_token=child.lease_token)
                assert owner and owner[2] == "PENDING" and state == 2
                assert src.get_task_lease_state(task.task_id)[0] == (1 if publication == "pending" else -1)
                assert scan() == 0
            finally:
                scanner._stop_event.set()
                for event in (registered, empty, published, done):
                    event.set()
                running.result(timeout=20)
    finally:
        publisher._close_seed_parsers()
        publisher.context.close()


@pytest.mark.parametrize("confirmed", [False, True])
def test_prune_requires_revocable_registration(single_source, confirmed):
    """即使队列和事件已不可查，已确认的登记也不能作为残留预登记被删除。"""
    src, store, factory = single_source
    q = factory(governance=QueueGovernanceConfig())
    runner = runner_for(Parent(), src, [], store=store, queue=q)
    store = runner.dispatch_store
    try:
        (task,) = src.claim_tasks(lease_seconds=60)
        runner._dispatch_task_record(task)
        parent = store.get_request_context("r", "a")
        assert store.register_child_enqueuing("r", "a", "z", expected=parent, child_identity="child1:proof")
        if confirmed:
            assert store.register_child_enqueued("r", "a", "z", expected=parent)
        assert q.ack("a", q.claim("first")[0].lease_token)
        assert runner.context.notify_task_finished("a", "succeeded")
        if confirmed:
            # 旧入口由基类统一实现，不能强制删掉已确认的依赖。
            assert store.force_abort_pending_child("r", child_request_id="z").action == "none"
            assert store.get_node_owner("r", "z")[2] == "PENDING"
        assert (
            store.prune_recovered_child(
                "r", "a", "z", parent.dispatch_id, identity="child1:foreign", local_only=False
            )
            is None
        )
        assert runner._reconcile_orphaned_tracked_requests() == int(not confirmed)
        assert runner._reconcile_orphaned_tracked_requests() == 0
        assert bool(store.get_node_owner("r", "z")) == confirmed
        assert runner.context.missing_source_settlement == confirmed
        assert src.get_task_lease_state(task.task_id)[0] == (2 if confirmed else 1)
    finally:
        runner._close_seed_parsers()
        runner.context.close()


@pytest.mark.parametrize("fault", ["none", "before", "after"])
@pytest.mark.parametrize("ttl", [0, 0.03, 60])
def test_parent_retry_after_deferred_ack(single_source, fault, ttl):
    src, store, factory = single_source
    q = factory(governance=QueueGovernanceConfig(max_queue_size=2, completed_tombstone_ttl_seconds=ttl))
    parsed, writes, attempts, admissions = [], [], [], []
    box = InMemoryEventOutboxStore()

    class TwoRoots(BaseParser):
        def start_requests(self, task):
            for rid in ("a", "b"):
                yield Request("https://example.invalid/" + rid, request_id=rid, auto_request=False)

        def parse(self, request, response):
            parsed.append(request.request_id)
            if len(parsed) == 1:
                yield Request("https://example.invalid/z", request_id="z", auto_request=False, priority=1)
            elif request.request_id == "z":
                yield Product(value=1)

    # 这里注入父请求 ACK 故障，任务源在故障前后必须保持有效租约。
    runner = runner_for(TwoRoots(), src, writes, store=store, queue=q, event_outbox=box, task_lease_seconds=5)
    claim, ack, enqueue, direct = q.claim, q.ack, q.enqueue, q.enqueue_child_with_progress
    started = threading.Event()

    def both_ready(*args, **kwargs):
        if not started.is_set():
            if q.stats().ready < 2:
                return []
            started.set()
        return claim(*args, **kwargs)

    def interrupt(rid, token):
        if rid == parsed[0]:
            attempts.append((box.stats(), list(parsed)))
            if len(attempts) == 1 and fault != "none":
                if fault == "after":
                    assert ack(rid, token)
                raise QueueConnectionError(fault)
        return ack(rid, token)

    def record(method, index):
        def measured(*args, **kwargs):
            result = method(*args, **kwargs)
            if args[index] == "z" and result == 1:
                admissions.append(args[index])
            return result

        return measured

    with (
        patch.object(q, "claim", side_effect=both_ready),
        patch.object(q, "ack", side_effect=interrupt),
        patch.object(q, "enqueue", side_effect=record(enqueue, 0)),
        patch.object(q, "enqueue_child_with_progress", side_effect=record(direct, 1)),
    ):
        runner.run_blocking()
    assert attempts and attempts[0][0]["pending"] + attempts[0][0]["leased"] == 1
    if fault == "before":
        assert len(attempts) == 2 and attempts[1][1][-1] == "z"
    assert sorted(parsed) == ["a", "b", "z"] and writes == [1] and admissions == ["z"]
    assert runner.result.source_succeeded == 1 and runner.result.delivery_status == "complete"
    assert not runner.dispatch_store.list_pending_nodes("r") and not list(q.iter_pending_root_ack_ids())
    assert not q.stats().active and not box.stats()["pending"] and not box.stats()["leased"]


@pytest.mark.parametrize("failure", [True, False])
def test_deferred_reclaim_after_child_settlement(single_source, failure):
    src, store, factory = single_source
    q = factory(governance=QueueGovernanceConfig(max_queue_size=2, completed_tombstone_ttl_seconds=0))
    box = InMemoryEventOutboxStore()
    parsed = []

    class Crash(BaseException):
        pass

    class Parser(BaseParser):
        def start_requests(self, task):
            for rid in ("a", "b"):
                yield Request("https://example.invalid/" + rid, request_id=rid, auto_request=False)

        def parse(self, request, response):
            parsed.append(request.request_id)
            if len(parsed) == 1:
                yield Request("https://example.invalid/z", request_id="z", auto_request=False)

    first = runner_for(Parser(), src, [], store=store, queue=q, event_outbox=box)
    first.context._on_events_staged = lambda: None
    store = first.dispatch_store
    try:
        (task,) = src.claim_tasks(lease_seconds=60)
        first._dispatch_task_record(task)
        (parent,) = q.claim("old", lease_seconds=0.1)
        with patch.object(q, "ack", side_effect=Crash()), pytest.raises(Crash):
            consume(first, parent)
        consume(first, q.claim("other")[0])
        (event,) = box.claim_events(worker_id="dispatcher")
        first.context._handle_deferred_child_publish(event.event)
        assert box.ack_event(event.event.event_id, event.lease_token)
        assert src.get_task_lease_state(task.task_id)[0] == 2
        (child,) = q.claim("child")
        assert child.request_id == "z"
        if failure:
            assert q.nack("z", child.lease_token, force_dead=True) == 2
            assert first.context.notify_task_finished("z", "dead", lease_token=child.lease_token)
        else:
            consume(first, child)
    finally:
        first._close_seed_parsers()
        first.context.close()
    time.sleep(0.11)
    assert q.reap_expired() == (1, 0)
    resumed = runner_for(Parser(), src, [], store=store, queue=q, event_outbox=box)
    resumed.run_blocking()
    assert src.get_task_lease_state(task.task_id)[0] == (-1 if failure else 1)
    assert parsed.count("z") == int(not failure)
    for _ in range(2):
        assert resumed._reconcile_orphaned_tracked_requests() == 0
    assert (
        not q.stats().active and not store.list_pending_nodes("r") and not list(q.iter_pending_root_ack_ids())
    )
    assert not box.stats()["pending"] and not box.stats()["leased"]


@pytest.mark.parametrize(
    "case", ["serial", "reversed", "concurrent", "full", "failed", "explicit", "disabled"]
)
def test_filtered_parents(single_source, case):
    from strider.core.runtime import RuntimeConfig, RetryConfig
    from strider.core.serialization import ParserRegistry
    from strider.core.task_runtime import TaskBatchRunner

    src, store, factory = single_source
    q = factory(
        governance=QueueGovernanceConfig(
            max_queue_size=2 if case == "full" else 0, completed_tombstone_ttl_seconds=0
        )
    )
    parsed, registered = [], []
    confirmed = threading.Barrier(2)

    class Parser(BaseParser):
        def start_requests(self, task):
            for rid in ("b", "a") if case == "reversed" else ("a", "b"):
                yield Request("https://example.invalid/" + rid, request_id=rid, auto_request=False)

        def parse(self, request, response):
            parsed.append(request.request_id)
            if request.request_id in ("a", "b"):
                yield Request(
                    "https://example.invalid/shared",
                    auto_request=False,
                    request_id="explicit" if case == "explicit" else None,
                )
            elif case == "failed":
                raise ValueError("real child failure")

    runner = TaskBatchRunner(
        RuntimeConfig(
            spider_name="filtered",
            queue_id="fp_" + uuid.uuid4().hex,
            thread_count=2 if case == "concurrent" else 1,
            enable_request_filter=case != "disabled",
            retry=RetryConfig(max_retries=0),
        ),
        task_source=src,
        dispatch_store=store,
        queue=q,
        run_id="r",
        parser_registry=ParserRegistry([Parser()]),
        pipelines=[],
        check_task_interval=0.01,
    )
    register = runner.context.notify_child_enqueuing
    claim = q.claim
    started = threading.Event()

    def track(*args, **kwargs):
        action = register(*args, **kwargs)
        registered.append(args)
        if case == "concurrent":
            confirmed.wait(5)
        return action

    def two_roots(*args, **kwargs):
        if case == "full" and not started.is_set():
            if q.stats().ready < 2:
                return []
            started.set()
        return claim(*args, **kwargs)

    with (
        patch.object(runner.context, "notify_child_enqueuing", side_effect=track),
        patch.object(q, "claim", side_effect=two_roots),
    ):
        runner.run_blocking()
    assert parsed.count("a") == parsed.count("b") == 1
    children = [rid for rid in parsed if rid not in ("a", "b")]
    if case in ("failed", "explicit"):
        assert runner.result.source_failed == 1 and runner.result.source_succeeded == 0
        assert q.stats().dead == 1
        if case == "failed":
            assert q.get_dead_letters()[0].request_id == children[0]
        else:
            assert q.get_dead_letters()[0].request_id in ("a", "b")
    else:
        assert runner.result.source_succeeded == 1 and not runner.result.source_failed, (
            parsed,
            registered,
            [(x.request_id, x.last_error) for x in q.get_dead_letters()],
        )
        assert runner.result.delivery_status == "complete" and not q.stats().dead
    assert len(children) == len(set(children)) == (2 if case == "disabled" else 1)
    if case not in ("explicit", "disabled"):
        assert children[0].startswith("fp_")
        assert sorted(registered) == [("a", children[0]), ("b", children[0])]
    assert not runner.dispatch_store.list_pending_nodes("r") and not list(q.iter_pending_root_ack_ids())


@pytest.mark.parametrize("window", ["target", "expired", "retry", "ack", "retry_first", "early"])
def test_filtered_reference_during_owner_loss(single_source, window):
    """两位 Runner 共享同一棵树。首发确认前引用、失租、永久失败及合法重试。"""
    from strider.core.runtime import RuntimeConfig, RetryConfig
    from strider.core.serialization import ParserRegistry
    from strider.core.task_runtime import TaskBatchRunner
    from strider.pipelines import BasePipeline
    from strider.queue.base import QueueFullError

    src, store, factory = single_source
    store = store or src.create_default_dispatch_store()
    q = factory(
        governance=QueueGovernanceConfig(
            max_queue_size=3 if window == "early" else 2, completed_tombstone_ttl_seconds=0
        )
    )
    box = InMemoryEventOutboxStore()
    parsed, references = [], []
    paused, release = threading.Event(), threading.Event()

    class Crash(BaseException):
        pass

    class Target(BasePipeline):
        def save_items(self, table, rows):
            return False

    class Parser(BaseParser):
        def start_requests(self, task):
            for rid in ("a", "b"):
                yield Request("https://example.invalid/" + rid, request_id=rid, auto_request=False)

        def parse(self, request, response):
            parsed.append(request.request_id)
            if request.request_id in ("a", "b"):
                yield Request("https://example.invalid/shared", auto_request=False)
                if window == "target" and len(parsed) == 1:
                    yield Product(value="fail")

    cfg = RuntimeConfig(
        spider_name="joint",
        enable_request_filter=True,
        thread_count=1,
        retry=RetryConfig(max_retries=int(window in ("retry", "ack", "retry_first")), retry_delay_seconds=0),
    )

    def start():
        runner = TaskBatchRunner(
            cfg,
            run_id="r",
            task_source=src,
            dispatch_store=store,
            queue=q,
            event_outbox=box,
            pipelines=[Target()],
            parser_registry=ParserRegistry([Parser()]),
            check_task_interval=0.01,
        )
        runner.context._on_events_staged = lambda: None
        return runner

    first, second = start(), start()
    admit = q.enqueue_child_with_progress

    def full(*args, **kwargs):
        try:
            return admit(*args, **kwargs)
        except QueueFullError:
            references.append(args[1])
            paused.set()
            assert release.wait(5)
            if window in ("expired", "retry"):
                raise Crash()
            raise

    try:
        (task,) = src.claim_tasks(lease_seconds=60)
        first._dispatch_task_record(task)
        (a,) = q.claim("first", lease_seconds=0.1 if window in ("expired", "retry") else 30)
        (b,) = q.claim("second")
        if window == "early":
            consume(first, a)
            consume(first, q.claim("child")[0])
            assert src.get_task_lease_state(task.task_id)[0] == 2
            consume(second, b)
        else:
            with (
                patch.object(q, "enqueue_child_with_progress", side_effect=full),
                ThreadPoolExecutor(1) as pool,
            ):

                def run_first():
                    if window in ("ack", "retry_first"):
                        with patch.object(q, "ack", side_effect=fail_first_ack):
                            consume(first, a)
                    else:
                        consume(first, a)

                ack = q.ack

                def fail_first_ack(rid, token):
                    if rid == a.request_id:
                        raise QueueConnectionError("before parent ACK")
                    return ack(rid, token)

                job = pool.submit(run_first)
                try:
                    assert paused.wait(5)
                    consume(second, b)
                    assert store.get_node_parent("r", references[0]) == a.request_id
                    assert store.get_node_owner("r", b.request_id)[2] == "SUCCEEDED"
                    assert second._reconcile_orphaned_tracked_requests() == 0
                finally:
                    release.set()
                if window in ("expired", "retry"):
                    with pytest.raises(Crash):
                        job.result(timeout=5)
                    time.sleep(0.12)
                    assert q.reap_expired() == ((1, 0) if window == "retry" else (0, 1))
                else:
                    job.result(timeout=5)
            assert len(references) == 1
            if window in ("ack", "retry_first"):
                assert box.stats()["pending"] == 1
                (retry,) = q.claim("retry")
                if window == "retry_first":
                    consume(second, retry)
                    assert box.stats()["pending"] == 1 and not q.stats().active
                    assert src.get_task_lease_state(task.task_id)[0] == 2
                (ev,) = box.claim_events(worker_id="event")
                second.context._handle_deferred_child_publish(ev.event)
                assert box.ack_event(ev.event.event_id, ev.lease_token)
                consume(second, q.claim("child")[0])
                if window == "ack":
                    consume(second, retry)
            if window == "retry":
                start().run_blocking()
        for _ in range(3):
            second._reconcile_orphaned_tracked_requests()
        failed = window in ("expired", "target")
        assert src.get_task_lease_state(task.task_id)[0] == (-1 if failed else 1)
        assert parsed.count(a.request_id) == parsed.count(b.request_id) == 1
        assert len(parsed) == (2 if failed else 3)
        assert (
            not q.stats().active
            and not store.list_pending_nodes("r")
            and not list(q.iter_pending_root_ack_ids())
        )
        assert not box.stats()["pending"] and not box.stats()["leased"]
    finally:
        for runner in (first, second):
            runner._close_seed_parsers()
            runner.context.close()


@pytest.mark.parametrize("window", ["binding", "stage", "prune", "purge_before", "purge_after"])
def test_late_publisher_and_cancellation(single_source, window):
    """旧线程活着跨过失租。撤销和已经取到的延后投递最多一个获胜。"""
    from strider.core.runtime import RuntimeConfig, RetryConfig
    from strider.core.serialization import ParserRegistry
    from strider.core.task_runtime import TaskBatchRunner

    src, store, factory = single_source
    store = store or src.create_default_dispatch_store()
    q = factory(governance=QueueGovernanceConfig(max_queue_size=1, completed_tombstone_ttl_seconds=0))
    box = InMemoryEventOutboxStore()
    pause, resume = threading.Event(), threading.Event()
    cfg = RuntimeConfig(spider_name="late", retry=RetryConfig(max_retries=0))
    writer, scanner = (
        TaskBatchRunner(
            cfg,
            run_id="r",
            task_source=src,
            dispatch_store=store,
            queue=q,
            event_outbox=box,
            pipelines=[],
            parser_registry=ParserRegistry([Parent()]),
        )
        for _ in range(2)
    )
    writer.context._on_events_staged = lambda: None
    ctx = writer.context
    stage = ctx.stage_deferred_children
    binding = ctx.task_child_binding
    prune = store.prune_recovered_child

    def block():
        pause.set()
        assert resume.wait(5)

    def before_stage(events):
        if window != "binding":
            block()
        return stage(events)

    def before_binding(*args, **kwargs):
        if window == "binding" and not pause.is_set():
            block()
        return binding(*args, **kwargs)

    def flush():
        (event,) = box.claim_events(worker_id="event")
        assert event.event.payload["child_identity"]
        scanner.context._handle_deferred_child_publish(event.event)
        assert box.ack_event(event.event.event_id, event.lease_token)

    def after_empty(*args, **kwargs):
        if window == "prune":
            resume.set()
            job.result(timeout=5)
            flush()
        return prune(*args, **kwargs)

    try:
        (task,) = src.claim_tasks(lease_seconds=60)
        writer._dispatch_task_record(task)
        (parent,) = q.claim("old", lease_seconds=0.1)
        with (
            patch.object(ctx, "stage_deferred_children", side_effect=before_stage),
            patch.object(ctx, "task_child_binding", side_effect=before_binding),
            patch.object(store, "prune_recovered_child", side_effect=after_empty),
            ThreadPoolExecutor(1) as pool,
        ):
            job = pool.submit(consume, writer, parent)
            try:
                assert pause.wait(5)
                time.sleep(0.12)
                assert q.reap_expired() == (0, 1)
                assert scanner.context.notify_task_finished("a", "dead", lease_token=parent.lease_token)
                scanner._reconcile_orphaned_tracked_requests()
                if window == "purge_before":
                    assert store.purge_settled_dispatches(run_id="r", max_age_seconds=0) == 1
            finally:
                resume.set()
            job.result(timeout=5)
        if window == "prune":
            assert store.get_node_owner("r", "z")[2] == "PENDING"
            assert not scanner.context.missing_source_settlement
            assert src.get_task_lease_state(task.task_id)[0] == 2
            consume(scanner, q.claim("actual")[0])
        elif window.startswith("purge"):
            from strider.core.events import EventOutboxDispatcher

            if window == "purge_after":
                assert store.purge_settled_dispatches(run_id="r", max_age_seconds=0) == 1
            assert not store.get_node_owner("r", "z") and box.stats()["pending"] == 1
            assert q.enqueue("z", "{}", _root_identity="root1:unrelated")
            foreign, = q.claim("other")
            assert q.nack("z", foreign.lease_token, force_dead=True) == 2
            receipt = q.get_delivery_receipt("z")
            assert receipt and receipt.tree_pending
            dispatcher = EventOutboxDispatcher(
                scanner.context.event_outbox,
                scanner.context.event_handlers,
                retry_backoff_seconds=0,
                record_hook_event=scanner.context.record_hook_event,
            )
            for _ in range(4):
                dispatcher.drain_once()
            assert box.stats()["dead"] == 1 and not box.stats()["succeeded"]
            current = q.get_delivery_receipt("z")
            assert current == receipt and current.tree_pending
        elif box.stats()["pending"]:
            flush()
        assert not q.claim("orphan") and not q.stats().active and not store.list_pending_nodes("r")
        assert not box.stats()["pending"] and not box.stats()["leased"]
        assert src.get_task_lease_state(task.task_id)[0] == -1
    finally:
        for runner in (writer, scanner):
            runner._close_seed_parsers()
            runner.context.close()


def test_matching_deferred_dead_event_settles_just_its_tree(single_source):
    from strider.core.events import EventOutboxDispatcher

    src, store, factory = single_source
    q = factory(governance=QueueGovernanceConfig(max_queue_size=1, completed_tombstone_ttl_seconds=0))
    box = InMemoryEventOutboxStore()
    runner = runner_for(Parent(), src, [], store=store, queue=q, event_outbox=box)
    ctx = runner.context
    ctx._on_events_staged = lambda: None
    try:
        task, = src.claim_tasks(lease_seconds=60)
        runner._dispatch_task_record(task)
        consume(runner, q.claim("writer")[0])
        event_id = ctx._deferred_event_id("z")
        event = box.get_event(event_id)
        assert event and event.event.payload["child_identity"]
        dispatcher = EventOutboxDispatcher(
            ctx.event_outbox, ctx.event_handlers, retry_backoff_seconds=0, record_hook_event=ctx.record_hook_event
        )
        with patch.object(q, "enqueue", side_effect=QueueConnectionError("before child admission")) as insert:
            for _ in range(event.event.max_attempts):
                assert src.get_task_lease_state(task.task_id)[0] == 2
                assert dispatcher.drain_once() == 1
            assert insert.call_count == event.event.max_attempts
        assert src.get_task_lease_state(task.task_id)[0] == -1
        assert not runner.dispatch_store.list_pending_nodes("r") and not q.stats().active
        assert box.stats()["dead"] == 1 and dispatcher.drain_once() == 0
    finally:
        runner._close_seed_parsers()
        ctx.close()
