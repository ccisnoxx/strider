"""F1: a producer reconciles bounded metadata pages while a peer delivers."""
from contextlib import contextmanager
from math import ceil
import time
from unittest.mock import patch
import uuid

import pytest

from test_review3_stage4_outbox import isolated_redis as isolated_redis
from strider.core.events import (
    DEFERRED_CHILD_PUBLISH_HANDLER, EventOutboxStore, EventStatus,
    InMemoryEventOutboxStore, RedisEventOutboxStore, RuntimeEvent,
)
from strider.core.runtime import RuntimeConfig, RuntimeContext, RuntimeExecutor
from strider.core.serialization import ParserRegistry
from strider.queue.base import InMemoryLeaseQueue, QueueGovernanceConfig


def event(i):
    return RuntimeEvent(
        event_type="deferred_child", handler_name=DEFERRED_CHILD_PUBLISH_HANDLER,
        event_id=f"e{i}", run_id="run", request_id="parent",
        payload={"parent_request_id": "parent", "child_id": str(i), "payload_json": "{}"},
    )


@contextmanager
def producer(box, count, *, queue=None, notify=None):
    ctx = RuntimeContext(
        RuntimeConfig(spider_name="producer", thread_count=1),
        run_id="run", queue=queue or InMemoryLeaseQueue(), pipelines=[],
        parser_registry=ParserRegistry([]), event_outbox=box, on_task_finished=notify,
    )
    try:
        assert ctx.stage_deferred_children([event(i) for i in range(count)]) == count
        yield ctx
    finally:
        ctx.close()


@pytest.mark.parametrize("count", [100, 200, 400])
def test_peer_acks_ten_at_a_time_use_one_bounded_redis_read_per_poll(isolated_redis, count):
    ns = "pending_" + uuid.uuid4().hex
    box = RedisEventOutboxStore(ns, redis_client=isolated_redis)
    peer = RedisEventOutboxStore(ns, redis_client=isolated_redis)
    finished, lag, checks_ms = {}, [], []
    fetches = {"hget": 0, "hmget": 0}

    def check(step):
        before = isolated_redis.info("commandstats")
        start = time.perf_counter()
        pending = ctx.has_pending_deferred_children(include_outbox=True)
        checks_ms.append((time.perf_counter() - start) * 1000)
        after = isolated_redis.info("commandstats")
        for cmd in fetches:
            key = f"cmdstat_{cmd}"
            fetches[cmd] += after.get(key, {}).get("calls", 0) - before.get(key, {}).get("calls", 0)
        for eid in list(finished):
            if eid not in ctx._deferred_event_to_child:
                lag.append(step - finished.pop(eid))
        return pending

    with producer(box, count) as ctx:
        with patch.object(box, "get_event_statuses", wraps=box.get_event_statuses) as read:
            assert check(0)
            for step in range(1, count // 10 + 1):
                leases = peer.claim_events(worker_id="peer", limit=10)
                assert len(leases) == 10
                for rec in leases:
                    eid = rec.event.event_id
                    assert peer.ack_event(eid, rec.lease_token)
                    finished[eid] = step
                assert check(step) == (10 * step < count)
            assert max(len(call.args[0]) for call in read.call_args_list) <= 64
        assert fetches == {"hget": 0, "hmget": 1 + count // 10}
        assert len(lag) == count and max(lag) < ceil(count / 64)
        assert not finished and not ctx._pending_deferred_child_ids and not ctx._deferred_event_to_child
        assert peer.stats()["succeeded"] == count
        executor = RuntimeExecutor(ctx)
        start = time.perf_counter()
        executor.run_blocking(seed=False)
        exit_ms = (time.perf_counter() - start) * 1000
        assert ctx._closed and executor.result.delivery_status == "complete"
        print(f"n={count} {fetches} max_lag_polls={max(lag)} "
              f"checks_ms={sum(checks_ms):.2f} exit_ms={exit_ms:.2f}")


def test_early_leases_do_not_hide_a_late_dead_event_and_read_error_keeps_evidence():
    box = InMemoryEventOutboxStore()
    failures = []
    with producer(box, 129, notify=lambda *args: failures.append(args)) as ctx:
        leases = box.claim_events(worker_id="peer", limit=129)
        last = next(r for r in leases if r.event.event_id == "e128")
        box.nack_event("e128", last.lease_token, force_dead=True, error="unpublishable")
        with patch.object(box, "get_event_statuses", side_effect=ConnectionError("unavailable")):
            assert ctx._inspect_pending_deferred_children() == (True, True)
            assert len(ctx._pending_deferred_child_ids) == 129
        with patch.object(box, "get_event", wraps=box.get_event) as read:
            assert ctx.has_pending_deferred_children()
            assert ctx.has_pending_deferred_children()
            read.assert_called_once_with("e128")
        assert failures == [("128", "dead", "unpublishable")]
        assert len(ctx._pending_deferred_child_ids) == 128


def test_backoff_after_idle_passes_does_not_drop_or_starve_new_dependencies():
    box = InMemoryEventOutboxStore()
    with producer(box, 1) as ctx, patch("strider.core.runtime_context.time", wraps=time) as clock:
        clock.monotonic.return_value = 10.0
        with patch.object(box, "get_event_statuses", wraps=box.get_event_statuses) as read:
            for _ in range(10):
                assert ctx.has_pending_deferred_children()
            assert read.call_count == 3
            assert ctx.stage_deferred_children([event(1)]) == 1
            assert ctx.has_pending_deferred_children() and read.call_count == 4
            for _ in range(2):
                assert ctx.has_pending_deferred_children()
            for rec in box.claim_events(worker_id="peer"):
                assert box.ack_event(rec.event.event_id, rec.lease_token)
            clock.monotonic.return_value = 10.21
            assert not ctx.has_pending_deferred_children(include_outbox=True)


def test_unknown_publish_retains_dependency_until_queue_failure_receipt_is_visible():
    now = [1.0]
    queue = InMemoryLeaseQueue(
        clock=lambda: now[0], governance=QueueGovernanceConfig(dead_letter_ttl_seconds=1),
    )
    box, failures = InMemoryEventOutboxStore(), []
    with producer(box, 1, queue=queue, notify=lambda *args: failures.append(args)) as ctx:
        (rec,) = box.claim_events(worker_id="peer")
        assert box.ack_event("e0", rec.lease_token)
        assert box.purge_terminal_events(succeeded_max_age_seconds=0)["succeeded"] == 1
        assert ctx.has_pending_deferred_children()
        assert queue.enqueue("0", "{}")
        (lease,) = queue.claim("peer")
        assert queue.nack("0", lease.lease_token, force_dead=True) == 2
        now[0] += 2
        assert queue.get_request_state("0") is None
        assert not ctx.has_pending_deferred_children()
        assert failures[0][:2] == ("0", "dead")
        assert queue.get_delivery_receipt("0") is None


def test_status_fallback_preserves_custom_store_protocol():
    box = InMemoryEventOutboxStore()
    box.stage_events([event(1)])
    assert EventOutboxStore.get_event_statuses(box, ["e1", "missing"]) == {"e1": EventStatus.PENDING}
