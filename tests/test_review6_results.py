"""第六轮 R2，普通运行的结论跨死信过期、重启和队列核销保留。"""
import time
import uuid

import pytest

from test_review3_stage1_queue import queue_redis  # noqa: F401
from test_review6_shutdown import worker_result
from strider.core.base_parser import BaseParser
from strider.core.runtime import RuntimeConfig, RuntimeContext, RuntimeExecutor
from strider.core.serialization import ParserRegistry
from strider.network.request import Request
from strider.queue.base import InMemoryLeaseQueue, QueueGovernanceConfig, UncertaintyRecord
from strider.queue.partitioned import PartitionedQueueBackend
from strider.queue.redis_lease import RedisLeaseQueue


class Parser(BaseParser):
    def parse(self, request, response):
        if request.url.endswith("/fail"):
            raise ValueError("permanent")


def enqueue(q, rid, run="r", path="ok"):
    assert q.enqueue_request_with_status(
        Request("https://example.invalid/" + path, parser_name="Parser", auto_request=False),
        request_id=rid, run_id=run, max_retries=0,
    ) == (rid, True)


class Resume(RuntimeExecutor):
    def run_blocking(self, *, seed=False):
        super().run_blocking(seed=seed)


def resume(queue, run="r", allow=False, **kw):
    return Resume(RuntimeContext(
        RuntimeConfig(spider_name="result", thread_count=1, allow_partial_success=allow),
        queue=queue, run_id=run, parser_registry=ParserRegistry([Parser()]), pipelines=[], **kw,
    ))


@pytest.fixture(params=["memory", "redis", "partitioned"])
def backend(request, queue_redis):
    ns = "rr6_" + uuid.uuid4().hex
    q = InMemoryLeaseQueue()
    if request.param == "memory":
        return lambda: q
    if request.param == "redis":
        return lambda: RedisLeaseQueue(ns, redis_client=queue_redis)
    return lambda: PartitionedQueueBackend.redis(ns, num_partitions=2, redis_client=queue_redis)


@pytest.mark.parametrize("mixed", [False, True])
def test_dead_expiry_before_two_restarts(queue_redis, mixed):
    ns = "expire_" + uuid.uuid4().hex
    def reopen():
        return RedisLeaseQueue(ns, redis_client=queue_redis, governance=QueueGovernanceConfig(
            dead_letter_ttl_seconds=0.2))

    q = reopen()
    enqueue(q, "bad", path="fail")
    if mixed:
        enqueue(q, "good")
    for index in range(3):
        executor = resume(reopen())
        code, _, _, result = worker_result(executor)
        assert code and result["dead"] == 1 and result["succeeded"] == int(mixed)
        assert result["delivery_status"] == ("partial_failure" if mixed else "failed")
        if not index:
            deadline = time.monotonic() + 3
            while queue_redis.hexists(q.key_payload, "bad"):
                assert time.monotonic() < deadline
                time.sleep(0.01)
            assert q.stats().dead == 0
    assert worker_result(resume(reopen(), allow=True))[0] == (0 if mixed else 1)
    clean = worker_result(resume(reopen(), run="other"))[3]
    assert clean["delivery_status"] == "complete" and clean["dead"] == clean["succeeded"] == 0


@pytest.mark.parametrize("resolution", ["replay", "independent", "manual", "uncertain_replay", "reap"])
def test_crash_between_terminal_and_notification(backend, resolution):
    q = backend()
    enqueue(q, "x")
    old = q.claim("owner", lease_seconds=0.05)[0]
    uncertain = resolution in ("manual", "uncertain_replay")
    if uncertain:
        assert q.record_uncertainty("x", old.lease_token, UncertaintyRecord(
            "r", "x", "sink", "chunk", "table", "digest", "lost reply"))
    elif resolution == "reap":
        deadline = time.monotonic() + 2
        while not q.reap_expired()[1]:
            assert time.monotonic() < deadline
            time.sleep(0.01)
    else:
        assert q.nack("x", old.lease_token, force_dead=True) == 2
    receipt = q.get_delivery_receipt("x")
    assert receipt and q.release_delivery_receipt("x", receipt)
    assert q.get_delivery_receipt("x") is None
    assert worker_result(resume(backend(), run="unrelated"))[3]["delivery_status"] == "complete"
    for _ in range(2):
        result = worker_result(resume(backend()))[3]
        assert result["delivery_status"] == ("uncertain" if uncertain else "failed")
        assert result["uncertain"] == int(uncertain) and result["dead"] == int(not uncertain)
    if resolution == "manual":
        assert q.resolve_uncertainty("x", action="mark_completed")
    else:
        if resolution == "independent":
            assert q.delete_dead_letter("x")
            enqueue(q, "x")
        elif uncertain:
            assert q.resolve_uncertainty("x", action="replay")
        else:
            assert q.replay_dead_letter("x")
        new = q.claim("resolver")[0]
        assert (new.generation == old.generation) == (resolution != "independent")
        assert q.ack("x", new.lease_token)
    for _ in range(2):
        result = worker_result(resume(backend()))[3]
        assert result["succeeded"] == 1 and result["uncertain"] == 0
        assert result["dead"] == int(resolution == "independent")
        assert result["delivery_status"] == ("partial_failure" if resolution == "independent" else "complete")


def test_reaper_does_not_lend_failure_to_other_run(queue_redis):
    from strider.core.runtime import RetryConfig

    q = RedisLeaseQueue("reap_" + uuid.uuid4().hex, redis_client=queue_redis)
    enqueue(q, "x", "owner")
    assert q.claim("former", lease_seconds=0.05)
    other = Resume(RuntimeContext(RuntimeConfig(spider_name="reap", thread_count=1, retry=RetryConfig(
        reap_interval_seconds=0.02)), queue=q, run_id="other",
        parser_registry=ParserRegistry([Parser()]), pipelines=[]))
    assert worker_result(other)[3]["delivery_status"] == "complete"
    assert q.stats().dead == 1
    for _ in range(2):
        assert worker_result(resume(q, "owner"))[3]["dead"] == 1
        assert worker_result(resume(q, "other"))[3]["dead"] == 0


def test_uncertain_write_restart_then_close_timeout(queue_redis):
    import threading
    from unittest.mock import patch
    from strider.core.runtime import PipelineConfig
    from strider.network.item import Item
    from strider.pipelines import BasePipeline
    from strider.queue.base import QueueConnectionError

    applied, closed = [], []
    entered, release, done = threading.Event(), threading.Event(), threading.Event()
    ns = "shutdown_" + uuid.uuid4().hex

    class Write(BaseParser):
        def parse(self, request, response):
            item = Item(id=1)
            item.table_name = "items"
            yield item

    class Target(BasePipeline):
        pipeline_id = "uncertain"
        def save_items(self, table, rows):
            applied.extend(rows)
            return True
        def close(self):
            closed.append(1)
            if len(closed) == 2:
                entered.set()
                assert release.wait(4)

    def start():
        return Resume(RuntimeContext(
            RuntimeConfig(spider_name="uncertain", thread_count=1, pipeline=PipelineConfig(
                sink_close_timeout_seconds=0.05, progress_persist_retries=0)),
            queue=RedisLeaseQueue(ns, redis_client=queue_redis), run_id="r",
            parser_registry=ParserRegistry([Write()]), pipelines=[Target()]))

    first = start()
    q = first.context.queue
    assert q.enqueue_request_with_status(Request("https://example.invalid/uncertain", auto_request=False,
        parser_name="Write"), request_id="x", run_id="r") == ("x", True)
    with patch.object(q, "record_pipeline_committed", side_effect=QueueConnectionError("lost progress")) as lost:
        code, _, _, result = worker_result(first)
        assert lost.called and code and result["delivery_status"] == "uncertain"
    assert len(q.get_uncertainties()) == 1
    second = start()
    second.add_finalized_callback(done.set)
    try:
        code, _, _, result = worker_result(second)
        assert entered.is_set() and not done.is_set() and not second.context._queue_closed
        assert code and result["uncertain"] == 1 and result["shutdown_incomplete"]
        assert result["delivery_status"] == "incomplete"
    finally:
        release.set()
        assert done.wait(3)
    assert second.result.delivery_status == "incomplete" and second.context._queue_closed
    assert worker_result(start())[3]["delivery_status"] == "uncertain"
    assert q.resolve_uncertainty("x", action="mark_completed")
    assert worker_result(start())[3]["delivery_status"] == "complete"
    assert applied == [{"id": 1}] and len(closed) == 4


@pytest.mark.parametrize("corrupt", ["lost", "read_error"])
def test_run_evidence_missing_cannot_be_partial_success(queue_redis, corrupt):
    from unittest.mock import patch
    q = RedisLeaseQueue("missing_" + uuid.uuid4().hex, redis_client=queue_redis)
    enqueue(q, "bad")
    assert q.nack("bad", q.claim("former")[0].lease_token, force_dead=True) == 2
    assert q.release_delivery_receipt("bad", q.get_delivery_receipt("bad"))
    enqueue(q, "good")
    if corrupt == "lost":
        queue_redis.delete(q.key_run_results)
        result = worker_result(resume(q, allow=True))
    else:
        with patch.object(q, "get_run_outcomes", side_effect=ConnectionError("offline")):
            result = worker_result(resume(q, allow=True))
    assert result[0] and "queue_run_results" in result[3]["missing_evidence"]
    assert result[3]["succeeded"] == 1 and result[3]["dead"] == 1


def test_new_unconfirmed_write_survives_old_success():
    q = InMemoryLeaseQueue(governance=QueueGovernanceConfig(completed_tombstone_ttl_seconds=0))
    enqueue(q, "x")
    first = q.claim("former")[0]
    assert q.ack("x", first.lease_token)
    enqueue(q, "x")
    second = q.claim("current")[0]
    assert second.generation != first.generation
    runner = resume(q)
    try:
        runner.context.record_uncertain("x", generation=second.generation)
        result = runner._compute_run_result("succeeded")[0]
        assert result.uncertain == 1 and result.succeeded == 1 and not result.is_complete
        assert q.ack("x", second.lease_token)
        resolved = runner._compute_run_result("succeeded")[0]
        assert resolved.uncertain == 0 and resolved.succeeded == 2 and resolved.is_complete
    finally:
        runner.context.close()


def test_strict_rejection_belongs_to_payload_run(backend):
    q = backend()
    enqueue(q, "x", "owner")
    rejecting = resume(q, "other")
    result = worker_result(rejecting)[3]
    assert rejecting.context.failed_count == 1 and q.stats().dead == 1
    assert "RunIdMismatchError" in q.get_dead_letters()[0].last_error
    assert result["dead"] == 0 and result["delivery_status"] == "complete"
    for _ in range(2):
        assert worker_result(resume(backend(), "owner"))[3]["dead"] == 1
        assert worker_result(resume(backend(), "other"))[3]["dead"] == 0


def park_unknown(q, lease):
    assert q.record_uncertainty("x", lease.lease_token, UncertaintyRecord(
        "r", "x", "sink", "chunk", "table", "digest", "lost reply"))


def failed_replay(q, failure):
    enqueue(q, "good")
    assert q.ack("good", q.claim("owner")[0].lease_token)
    enqueue(q, "x")
    original = q.claim("owner")[0]
    park_unknown(q, original)
    assert q.resolve_uncertainty("x", action="replay")
    replay = q.claim("resolver", lease_seconds=0.05 if failure == "reap" else 30)[0]
    assert replay.generation == original.generation
    if failure == "reap":
        deadline = time.monotonic() + 3
        while not q.reap_expired()[1]:
            assert time.monotonic() < deadline
            time.sleep(0.01)
    elif failure == "nack":
        assert q.nack("x", replay.lease_token, force_dead=True) == 2
    else:
        park_unknown(q, replay)
    receipt = q.get_delivery_receipt("x")
    assert receipt and receipt.generation == original.generation
    assert q.release_delivery_receipt("x", receipt)
    assert q.stats().dead == int(failure != "unknown")
    return original.generation


@pytest.mark.parametrize("failure", ["nack", "reap", "unknown"])
def test_unconfirmed_write_survives_failed_replay(backend, failure):
    generation = failed_replay(backend(), failure)
    for allow in (True, False):
        code, _, _, result = worker_result(resume(backend(), allow=allow))
        assert (code, result["delivery_status"], result["succeeded"],
                result["uncertain"], result["dead"]) == (1, "uncertain", 1, 1, 0)
        assert not result.get("missing_evidence")
    q = backend()
    if failure == "unknown":
        assert q.resolve_uncertainty("x", action="mark_completed")
        assert not q.resolve_uncertainty("x", action="mark_completed")
    elif failure == "nack":
        assert q.replay_dead_letter("x")
        replay = q.claim("resolver")[0]
        assert replay.generation == generation
        assert q.ack("x", replay.lease_token)
    else:
        assert q.delete_dead_letter("x")
        enqueue(q, "x")
        new = q.claim("independent")[0]
        assert new.generation != generation
        assert q.ack("x", new.lease_token)
    for _ in range(2):
        code, _, _, result = worker_result(resume(backend(), allow=True))
        assert result["succeeded"] == 2 and not result["dead"]
        assert result["uncertain"] == int(failure == "reap")
        assert result["delivery_status"] == ("uncertain" if failure == "reap" else "complete")
        assert code == int(failure == "reap")
    other = worker_result(resume(backend(), run="other"))[3]
    assert other["delivery_status"] == "complete" and not other["succeeded"]


@pytest.mark.parametrize("partitioned", [False, True])
@pytest.mark.parametrize("allow", [False, True])
def test_unknown_replay_with_unattributed_evidence(queue_redis, partitioned, allow):
    ns = "legacy_" + uuid.uuid4().hex
    q = (PartitionedQueueBackend.redis(ns, redis_client=queue_redis, num_partitions=2)
         if partitioned else RedisLeaseQueue(ns, redis_client=queue_redis))
    failed_replay(q, "nack")
    shard = q._all_shards[0] if partitioned else q
    queue_redis.hset(shard.key_prior_failures, "legacy", "{}")
    code, _, _, result = worker_result(resume(q, allow=allow))
    assert code and "queue_run_results" in result["missing_evidence"]
    assert result["uncertain"] == 1 and not result["dead"]


def shared_outbox(kind, client):
    from strider.core.events import InMemoryEventOutboxStore, RedisEventOutboxStore

    ns = "shared6_" + uuid.uuid4().hex
    box = (InMemoryEventOutboxStore() if kind == "memory"
           else RedisEventOutboxStore(ns, redis_client=client))
    seen = []

    def open_run(run, handler=None):
        if kind == "memory":
            queue = InMemoryLeaseQueue()
        elif kind == "partitioned":
            queue = PartitionedQueueBackend.redis(ns, num_partitions=2, redis_client=client)
        else:
            queue = RedisLeaseQueue(ns, redis_client=client)
        return Resume(RuntimeContext(
            RuntimeConfig(spider_name="events", queue_id=ns, thread_count=1,
                          event_outbox_poll_interval=0.01, event_outbox_drain_timeout_seconds=0.25),
            queue=queue, run_id=run, parser_registry=ParserRegistry([Parser()]), pipelines=[],
            event_outbox=box if kind in ("memory", "injected") else None,
            event_handlers={"same": handler or (lambda ev: seen.append((run, ev.run_id, ev.event_id)))},
        ))
    return box, open_run, seen


def run_event(run, eid, **kwargs):
    from strider.core.events import RuntimeEvent
    return RuntimeEvent("post_commit", "same", event_id=eid, run_id=run, request_id="request",
                        payload={"key": eid}, **kwargs)


@pytest.mark.parametrize("kind", ["memory", "redis", "partitioned", "injected"])
@pytest.mark.parametrize("state", ["pending", "leased", "retry", "dead"])
def test_same_namespace_worker_cannot_consume_another_run(queue_redis, kind, state):
    box, open_run, seen = shared_outbox(kind, queue_redis)
    box.stage_events([run_event("a", "old")])
    if state != "pending":
        rec, = box.claim_events(worker_id="a", lease_seconds=30)
        if state != "leased":
            assert box.nack_event("old", rec.lease_token, delay_seconds=30, force_dead=state == "dead")
    before = box.get_event("old")
    b = open_run("b")
    code, _, _, result = worker_result(b)
    assert not seen and before == box.get_event("old")
    assert not code and result["delivery_status"] == "complete"
    assert not result["failed_events"] and not result["pending_events"]
    b = open_run("b")
    b.context.stage_runtime_events([run_event("b", "new")])
    assert worker_result(b)[0] == 0
    assert seen == [("b", "b", "new")] and box.get_event("old") == before
    if state == "leased":
        assert box.nack_event("old", rec.lease_token, delay_seconds=0) == 1
    code, _, _, result = worker_result(open_run("a"))
    if state in ("dead", "retry"):
        assert code == 1 and result["failed_events" if state == "dead" else "pending_events"] == 1
        assert box.get_event("old") == before
    else:
        assert code == 0 and seen[-1] == ("a", "a", "old")
    assert sum(box.stats().values()) == 2


@pytest.mark.parametrize("kind", ["memory", "redis", "partitioned", "injected"])
def test_run_scoped_concurrent_dispatch_and_same_run_workers(queue_redis, kind):
    import threading
    from concurrent.futures import ThreadPoolExecutor

    box, open_run, seen = shared_outbox(kind, queue_redis)
    gate = threading.Barrier(2, timeout=5)

    def consume(run):
        def handle(event):
            seen.append((run, event.run_id, event.event_id))
            gate.wait()
        return handle

    box.stage_events([run_event("a", "a"), run_event("b", "b")])
    a, b = open_run("a", consume("a")), open_run("b", consume("b"))
    with ThreadPoolExecutor(max_workers=2) as pool:
        workers = [pool.submit(runner.run_blocking) for runner in (a, b)]
        for worker in workers:
            worker.result(timeout=10)
    assert a.result.is_complete and b.result.is_complete
    assert sorted(seen) == [("a", "a", "a"), ("b", "b", "b")]
    peers = [open_run("a") for _ in range(2)]
    try:
        box.stage_events([run_event("a", "1"), run_event("a", "2")])

        def take(runner):
            scoped = runner.context.event_outbox
            gate.wait()
            item, = scoped.claim_events(worker_id="peer", limit=1)
            assert scoped.ack_event(item.event.event_id, item.lease_token)
            return item.event.event_id

        with ThreadPoolExecutor(max_workers=2) as pool:
            assert sorted(pool.map(take, peers)) == ["1", "2"]
        assert box.stats()["succeeded"] == 4
    finally:
        for runner in peers:
            runner.context.close()


@pytest.mark.parametrize("kind", ["memory", "redis"])
def test_run_scope_protects_lease_retention_and_explicit_keys(queue_redis, kind):
    from strider.core.events import RuntimeEvent

    box, open_run, _ = shared_outbox(kind, queue_redis)
    a, b = open_run("运行:a"), open_run("运行")
    left, right = a.context.event_outbox, b.context.event_outbox
    try:
        task = RuntimeEvent("task_state", "same", event_id="old", run_id="运行:a",
                            idempotency_key="explicit", request_id="request", max_attempts=1)
        assert left.stage_events([task]) == (1, ["old"])
        assert list(left.iter_active_task_states()) and not list(right.iter_active_task_states())
        assert not right.has_staged_for_request("request") and not right.has_active_event_type("task_state")
        assert left.due_pending_count() == 1 and right.due_pending_count() == 0
        assert right.next_pending_delay_seconds() is None and left.next_pending_delay_seconds() == 0
        for event in (run_event("运行", "old"), run_event("运行", "new", idempotency_key="explicit")):
            with pytest.raises(ValueError, match="another run"):
                right.stage_events([run_event("运行", "before"), event])
            assert box.get_event("before") is None
        with pytest.raises(ValueError, match="another run"):
            right.stage_events([task])
        rec, = left.claim_events(worker_id="a", lease_seconds=0.05)
        assert not right.renew_event("old", rec.lease_token)
        assert not right.ack_event("old", rec.lease_token)
        assert not right.nack_event("old", rec.lease_token)
        assert right.get_event("old") is None and not right.get_event_statuses(["old"])
        deadline = time.monotonic() + 3
        def now():
            if kind == "memory":
                return time.time()
            seconds, micros = queue_redis.time()
            return seconds + micros / 1_000_000

        while now() < rec.lease_expires_at:
            assert time.monotonic() < deadline
            time.sleep(0.01)
        assert right.reap_expired() == (0, 0) and box.get_event("old") == rec
        assert left.reap_expired_detailed() == (0, 1, ["old"])
        assert right.get_task_state_outcome(task) is None and not right.get_dead_events()
        assert not right.replay_dead_event("old")
        assert not right.retention_stats()["dead"] and left.retention_stats()["dead"] == 1
        assert not right.purge_terminal_events(dead_max_age_seconds=0)["dead"]
        assert left.replay_dead_event("old")
        second, = left.claim_events(worker_id="a")
        assert left.renew_event("old", second.lease_token)
        assert not right.renew_events([("old", second.lease_token)])
        assert left.renew_events([("old", second.lease_token)]) == 1
        assert left.ack_event("old", second.lease_token)
        assert left.purge_terminal_events(succeeded_max_age_seconds=0)["succeeded"] == 1
        assert not left.has_staged_for_request("request") and not any(left.stats().values())
        assert right.get_task_state_outcome(task) is None
        assert left.get_task_state_outcome(task).value == "succeeded"
    finally:
        a.context.close()
        b.context.close()


def test_custom_outbox_requires_run_scope_or_exclusive_ownership():
    class Legacy:
        exclusive_run_id = "r"

    store = Legacy()
    with pytest.raises(ValueError, match="exclusive_run_id"):
        resume(InMemoryLeaseQueue(), "other", event_outbox=store)
    executor = resume(InMemoryLeaseQueue(), "r", event_outbox=store)
    try:
        assert executor.context.event_outbox is store
    finally:
        executor.context.close()


def test_active_task_state_scan_does_not_race_other_run_purge(queue_redis):
    from unittest.mock import patch
    from strider.core.events import RedisEventOutboxStore, RuntimeEvent

    box = RedisEventOutboxStore(uuid.uuid4().hex, redis_client=queue_redis)
    a, b = box.for_run("a"), box.for_run("b")
    a.stage_events([RuntimeEvent("task_state", "same", run_id="a", event_id="a")])
    rec, = a.claim_events(worker_id="a")
    b.stage_events([RuntimeEvent("task_state", "same", run_id="b", event_id=str(i),
                                 payload={"i": i}) for i in range(260)])
    scan = queue_redis.zscan

    def remove():
        assert a.ack_event("a", rec.lease_token)
        assert a.purge_terminal_events(succeeded_max_age_seconds=0)["succeeded"] == 1

    def interleave(key, **kw):
        page = scan(key, **kw)
        if key == box.key_leased:
            remove()
        return page

    with patch.object(queue_redis, "zscan", side_effect=interleave):
        events = b.iter_active_task_states()
        first = next(events)
        if box.get_event("a") is not None and not queue_redis.zscan.called:
            remove()
        assert {e.event_id for e in (first, *events)} == {str(i) for i in range(260)}
    assert box.get_event("a") is None
    queue_redis.hdel(box.key_data, "0")
    with pytest.raises(ValueError, match="payload"):
        list(b.iter_active_task_states())


@pytest.mark.parametrize("mode", ["normal", "failure", "sink", "dispatcher"])
def test_shared_namespace_replay_shutdown_and_restart(queue_redis, mode):
    import threading
    from unittest.mock import patch
    from strider.core.events import RedisEventOutboxStore
    from strider.core.runtime import PipelineConfig
    from strider.pipelines import BasePipeline

    ns = "joined_" + uuid.uuid4().hex
    box = RedisEventOutboxStore(ns, redis_client=queue_redis)
    queue = PartitionedQueueBackend.redis(ns, num_partitions=2, redis_client=queue_redis)
    failed_replay(queue, "nack")
    box.stage_events([run_event("r", "dead")])
    rec, = box.claim_events(worker_id="old")
    assert box.nack_event("dead", rec.lease_token, force_dead=True) == 2
    dead = box.get_event("dead")
    entered, release, finalized = threading.Event(), threading.Event(), threading.Event()
    observed, seen = [], []
    late_done = threading.Event()

    class Sink(BasePipeline):
        def save_items(self, table, rows):
            return True

        def close(self):
            if mode == "sink":
                entered.set()
                assert release.wait(5)

    def handler(event):
        seen.append(event.event_id)
        if event.event_id == "wait":
            entered.set()
            assert release.wait(5)

    def start(run, *, block=False):
        return Resume(RuntimeContext(
            RuntimeConfig(spider_name="joined", queue_id=ns, allow_partial_success=True,
                          event_outbox_poll_interval=0.01, event_outbox_drain_timeout_seconds=0.05,
                          pipeline=PipelineConfig(sink_close_timeout_seconds=0.05)),
            queue=PartitionedQueueBackend.redis(ns, num_partitions=2, redis_client=queue_redis),
            run_id=run, parser_registry=ParserRegistry([Parser()]),
            pipelines=[Sink()] if block else [], event_handlers={"same": handler}))

    if mode == "dispatcher":
        box.stage_events([run_event("r", "wait")])
    box.stage_events([run_event("b", "own")])
    assert worker_result(start("b"))[0] == 0 and seen == ["own"]
    a = start("r", block=True)
    a.add_finalized_callback(lambda: (observed.append(a.result), finalized.set()))
    q = a.context.queue
    error = RuntimeError("shard failed") if mode != "normal" else None
    with patch.object(queue_redis, "close", wraps=queue_redis.close) as shared_close, \
            patch.object(q._all_shards[-1], "close", side_effect=error) as close:
        try:
            code, _, _, result = worker_result(a)
            assert code == 1 and result["succeeded"] == result["uncertain"] == result["failed_events"] == 1
            assert result["dead"] == 0 and result["shutdown_incomplete"] == (mode != "normal")
            assert result["delivery_status"] == ("uncertain" if mode == "normal" else "incomplete")
            if mode in ("sink", "dispatcher"):
                assert entered.is_set() and not finalized.is_set() and not close.called
                a.add_finalized_callback(lambda: (observed.append(a.result), late_done.set()))
                a.stop()
                a.context.close()
                a.context.close()
                assert not close.called and not a.context._queue_closed
        finally:
            release.set()
            assert finalized.wait(4)
        if mode in ("sink", "dispatcher"):
            assert late_done.wait(2)
        a.context.close()
        assert a.context.resource_close_failed == (mode != "normal")
        assert a.result.delivery_status == result["delivery_status"] and a.result.uncertain == 1
        assert observed == [a.result] * (2 if mode in ("sink", "dispatcher") else 1)
        close.assert_called_once()
        shared_close.assert_not_called()
        assert queue_redis.ping()
    assert not any(w["thread_alive"] for w in a.context.sink_health())
    assert box.get_event("dead") == dead and queue.stats().dead == 1
    assert seen == (["own", "wait"] if mode == "dispatcher" else ["own"])
    for _ in range(2):
        code, _, _, result = worker_result(start("r"))
        assert code == 1 and result["delivery_status"] == "uncertain"
        assert result["failed_events"] == result["uncertain"] == 1 and result["dead"] == 0
        assert worker_result(start("b"))[0] == 0


def test_owned_partition_client_failure_closes_pool_once(queue_redis):
    from unittest.mock import patch

    ns = "owned_" + uuid.uuid4().hex
    q = PartitionedQueueBackend.redis(ns, num_partitions=2, host="127.0.0.1",
                                      port=queue_redis.connection_pool.connection_kwargs["port"])
    owned = q.get_shared_redis_client()
    close = owned.close

    def fail():
        close()
        raise RuntimeError("owned close failed")

    with patch.object(owned, "close", side_effect=fail) as closing:
        runner = resume(q)
        code, _, _, result = worker_result(runner)
        assert code and result["shutdown_incomplete"] and result["delivery_status"] == "incomplete"
        runner.context.close()
        with pytest.raises(RuntimeError, match="redis_client.*owned close failed"):
            q.close()
        closing.assert_called_once()
    assert queue_redis.ping()
