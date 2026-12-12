"""第三轮阶段二：回放容量、代次保护及跨实例事件收敛。"""
import time
from threading import Event
from unittest.mock import patch

import pytest

from strider.core.events import EventOutboxDispatcher, InMemoryEventOutboxStore
from strider.core.runtime import ParserWorker
from strider.core.task_dispatch import InMemoryTaskDispatchStore
from strider.core.task_runtime import InMemoryTaskSource
from strider.queue.base import InMemoryLeaseQueue, QueueFullError, QueueGovernanceConfig, QueueState, UncertaintyRecord
from test_review3_stage1_queue import make_queue, make_runner, close_runner, queue_redis  # noqa: F401


@pytest.mark.parametrize("kind", ["memory", "redis"])
def test_q4_old_nack_cannot_release_new_replay_capacity(kind, queue_redis):
    queue = make_queue(kind, queue_redis)
    assert queue.enqueue("x", "{}")
    token = queue.claim("w")[0].lease_token
    shard = queue._partitions[0]["all"]
    original = shard.nack

    def interleave(*args, **kwargs):
        code = original(*args, **kwargs)
        assert queue.replay_dead_letter("x")
        return code

    with patch.object(shard, "nack", side_effect=interleave):
        assert queue.nack("x", token, force_dead=True) == 2
    with pytest.raises(QueueFullError):
        queue.enqueue("y", "{}")
    assert queue.stats().active == queue.coordinator.active_count() == 1
    assert [lease.request_id for lease in queue.claim("w")] == ["x"]


@pytest.mark.parametrize("kind", ["memory", "redis"])
@pytest.mark.parametrize("uncertain", [False, True])
def test_q4_expired_replay_preserves_terminal_record_and_capacity(kind, uncertain, queue_redis):
    now = [100.0]
    queue = make_queue(kind, queue_redis, now)
    queue._orphan_grace_seconds = 0.02
    assert queue.enqueue("x", "{}")
    token = queue.claim("w")[0].lease_token
    if uncertain:
        record = UncertaintyRecord(request_id="x", run_id="r", pipeline_id="p", progress_key="k",
                                   table="t", chunk_digest="d", reason="unknown")
        assert queue.record_uncertainty("x", token, record)
    else:
        assert queue.nack("x", token, force_dead=True) == 2
    shard = queue._partitions[0]["all"]
    name = "resolve_uncertainty" if uncertain else "replay_dead_letter"
    original = getattr(shard, name)

    def delayed(*args, **kwargs):
        now[0] += 1
        if kind == "redis":
            time.sleep(0.04)
        queue.reconcile_coordinator_state()
        assert queue.enqueue("y", "{}")
        return original(*args, **kwargs)

    with patch.object(shard, name, side_effect=delayed):
        accepted = queue.resolve_uncertainty("x") if uncertain else queue.replay_dead_letter("x")
    assert not accepted
    assert queue.get_request_state("x") == (QueueState.UNCERTAIN if uncertain else QueueState.DEAD)
    assert queue.stats().active == queue.coordinator.active_count() == 1
    other = queue.claim("w")
    assert [lease.request_id for lease in other] == ["y"]
    assert queue.ack("y", other[0].lease_token)
    assert (queue.resolve_uncertainty("x") if uncertain else queue.replay_dead_letter("x"))
    assert [lease.request_id for lease in queue.claim("w")] == ["x"]


@pytest.mark.parametrize("kind", ["memory", "redis"])
def test_q4_reconcile_confirmed_replay_before_owner_activation(kind, queue_redis):
    queue = make_queue(kind, queue_redis)
    assert queue.enqueue("x", "{}")
    token = queue.claim("w")[0].lease_token
    assert queue.nack("x", token, force_dead=True) == 2
    shard = queue._partitions[0]["all"]
    original = shard.activate_staged_publish
    calls = []

    def interleave(*args, **kwargs):
        calls.append(1)
        if len(calls) == 1:
            queue.reconcile_coordinator_state()
            with pytest.raises(QueueFullError):
                queue.enqueue("y", "{}")
        return original(*args, **kwargs)

    with patch.object(shard, "activate_staged_publish", side_effect=interleave):
        assert queue.replay_dead_letter("x")
    assert queue.stats().active == queue.coordinator.active_count() == 1
    assert [lease.request_id for lease in queue.claim("w")] == ["x"]


@pytest.mark.parametrize("purge_event", [False, True])
def test_r1_remote_dispatcher_finishes_producer_local_pending_mirror(purge_event):
    queue = InMemoryLeaseQueue(governance=QueueGovernanceConfig(max_queue_size=1))
    source, box, tree = InMemoryTaskSource([{"id": "t"}]), InMemoryEventOutboxStore(), InMemoryTaskDispatchStore()
    a, b = make_runner(queue, source, box, tree), make_runner(queue, source, box, tree)
    wa, wb = ParserWorker("a", a.context, Event()), ParserWorker("b", b.context, Event())
    try:
        a._dispatch_task_record(source.claim_tasks()[0])
        wa.process_lease(queue.claim("a")[0])
        assert a.context.has_pending_deferred_children()
        EventOutboxDispatcher(box, b.context.event_handlers, retry_backoff_seconds=0).drain_once()
        wb.process_lease(queue.claim("b")[0])
        assert source.get_state("t") == -1
        if purge_event:
            box.purge_terminal_events(succeeded_max_age_seconds=0)
            assert box.stats()["succeeded"] == 0
        handle = a.executor.start_run(seed=False)
        a.executor.finish_input()
        handle.join(timeout=3)
        assert not handle.is_alive()
        assert not a.context.has_pending_deferred_children(include_outbox=True)
        assert a.context._deferred_event_to_child == {}
        assert a.context._pending_deferred_child_ids == set()
    finally:
        close_runner(a, wa)
        close_runner(b, wb)


def test_r1_missing_event_and_unknown_queue_does_not_clear_pending():
    runner = make_runner(InMemoryLeaseQueue())
    runner.context._pending_deferred_child_ids.add("c")
    runner.context._deferred_event_to_child["e"] = "c"
    try:
        assert runner.context.has_pending_deferred_children()
        assert runner.context._pending_deferred_child_ids == {"c"}
        with patch.object(runner.context.queue, "get_request_state", side_effect=ConnectionError("unavailable")):
            assert runner.context.has_pending_deferred_children()
            assert runner.context.has_pending_deferred_children(fail_closed=True)
        with patch.object(runner.context.event_outbox, "get_event", side_effect=ConnectionError("unavailable")):
            assert runner.context.has_pending_deferred_children()
        assert runner.context._pending_deferred_child_ids == {"c"}
    finally:
        runner._close_seed_parsers()
        runner.context.close()
