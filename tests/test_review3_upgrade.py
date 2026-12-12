"""E1-Upgrade: an old explicit marker is not proof of event ownership."""

from dataclasses import replace
from unittest.mock import Mock, patch
import uuid

import pytest

from test_review3_stage4_outbox import isolated_redis as isolated_redis
from strider.core.base_parser import BaseParser
from strider.core.events import (
    EventOutboxDispatcher,
    InMemoryEventOutboxStore,
    RedisEventOutboxStore,
    TaskStateEvent,
)
from strider.core.exceptions import MigrationError
from strider.core.runtime import RuntimeConfig
from strider.core.serialization import ParserRegistry, safe_loads
from strider.core.task_dispatch import (
    InMemoryTaskDispatchStore,
    TaskDispatchRecord,
    TaskDispatchStatus,
)
from strider.core.task_runtime import (
    InMemoryTaskSource,
    RedisTaskSource,
    TaskBatchRunner,
)
from strider.queue.base import InMemoryLeaseQueue


def _runner(src, store, box, *, run="r"):
    class Resume(BaseParser):
        def start_requests(self, task):
            return []

    return TaskBatchRunner(
        RuntimeConfig(spider_name="upgrade", thread_count=1),
        run_id=run,
        task_source=src,
        dispatch_store=store,
        event_outbox=box,
        parser_registry=ParserRegistry([Resume()]),
        pipelines=[],
        queue=InMemoryLeaseQueue(),
    )


def _legacy(src, store, tid="t", *, seed=False, active=False):
    src.add_tasks([{"id": tid}])
    (task,) = src.claim_tasks(limit=1)
    did = f"d-{tid}"
    rid = f"r:task:{task.stable_key}" if seed else f"child-{tid}"
    event = TaskStateEvent(
        tid,
        state=-1,
        lease_token=task.lease_token,
        dispatch_id=did,
        event_id=f"deny-{tid}",
    ).bind_context(
        run_id="r", request_id=rid, parser_name="test", scope="test", logical_index=0
    )
    disp = TaskDispatchRecord(
        dispatch_id=did,
        run_id="r",
        batch_id="",
        task_id=tid,
        task_stable_key=task.stable_key,
        claim_token=task.lease_token,
        status=TaskDispatchStatus.STAGED,
        explicit_updated=True,
        request_events=()
        if seed
        else ({"request_id": f"root-{tid}", "payload_json": "{}"},),
        event_events=(event.to_dict(),) if seed else (),
    )
    assert store.stage_dispatch(disp)[0] == "staged"
    store.mark_published(did, claim_token=task.lease_token)
    if not seed:
        assert store.register_child_enqueuing("r", f"root-{tid}", rid)
        store.finish_node("r", f"root-{tid}", "succeeded")
        if not active:
            store.finish_node("r", rid, "succeeded")
    return event


@pytest.mark.parametrize(
    "fault",
    [
        "missing",
        "conflicting",
        "read_error",
        "wrong_task",
        "wrong_run",
        "wrong_lease",
        "wrong_epoch",
        "wrong_request",
        "wrong_round",
        "dead",
        "other_claim",
        "seed_conflict",
        "active_missing",
    ],
)
def test_legacy_unknown_stops_before_work_or_partial_backfill(fault):
    src = InMemoryTaskSource()
    store, box = InMemoryTaskDispatchStore(), InMemoryEventOutboxStore()
    first = _legacy(src, store, "first")
    box.stage_events([first])
    event = _legacy(
        src, store, seed=fault == "seed_conflict", active=fault == "active_missing"
    )
    if fault == "wrong_request":
        event = replace(event, request_id=first.request_id)
    if fault == "wrong_run":
        event = replace(event, run_id="foreign")
    changes = {
        "wrong_task": {"task_id": "first"},
        "wrong_lease": {"lease_token": "another"},
        "wrong_epoch": {"batch_epoch": 3},
        "seed_conflict": {"state": 1},
    }
    if fault in changes:
        event = replace(event, payload={**event.payload, **changes[fault]})
    if fault == "conflicting":
        box.stage_events(
            [
                replace(
                    event,
                    event_id="second",
                    idempotency_key="second",
                    payload={**event.payload, "state": 1},
                )
            ]
        )
    if fault not in ("missing", "active_missing"):
        box.stage_events([event])
    if fault == "wrong_round":
        store.bump_requeue_epoch_for_dispatch("d-t")
    if fault == "dead":
        for record in box.claim_events(worker_id="old", limit=2):
            if record.event.event_id == event.event_id:
                box.nack_event(event.event_id, record.lease_token, force_dead=True)
    if fault == "other_claim":
        assert src.nack_task("t", lease_token=event.payload["lease_token"])
        assert src.claim_tasks(limit=1)[0].lease_token != event.payload["lease_token"]
    if fault == "read_error":
        box.get_event = Mock(side_effect=ConnectionError("offline"))
    src.add_tasks([{"id": "ready"}])
    before = box.stats()
    runner = _runner(src, store, box)
    with (
        patch.object(src, "claim_tasks", wraps=src.claim_tasks) as claim,
        patch.object(
            runner.executor,
            "start_run",
            side_effect=AssertionError("consumers started"),
        ),
        pytest.raises(ConnectionError if fault == "read_error" else MigrationError),
    ):
        runner.run_blocking()
    claim.assert_not_called()
    assert runner.result.execution_status == "failed"
    assert box.stats() == before
    assert not store.get_dispatch("d-first").state_intent
    assert not store.get_dispatch("d-t").state_intent
    assert src.get_state("t") == 2 and src.get_state("ready") == 0


@pytest.mark.parametrize("seed", [False, True])
@pytest.mark.parametrize("backend", ["memory", "redis"])
def test_legacy_recovery_is_durable_across_crash_before_delivery(
    backend, seed, request
):
    now = [100.0]
    if backend == "redis":
        client = request.getfixturevalue("isolated_redis")
        ns = "e1_" + uuid.uuid4().hex
        src = RedisTaskSource(ns, redis_client=client)
        store = src.create_default_dispatch_store()
        box = RedisEventOutboxStore(ns, redis_client=client)
    else:
        src = InMemoryTaskSource(clock=lambda: now[0])
        store = InMemoryTaskDispatchStore()
        box = InMemoryEventOutboxStore(clock=lambda: now[0])
    event = _legacy(src, store, seed=seed)
    box.stage_events([event])
    (leased,) = box.claim_events(worker_id="old", lease_seconds=30)
    runner = _runner(src, store, box)
    try:
        runner.recover_unfinished_dispatches()
        old = store.get_dispatch("d-t")
        assert safe_loads(old.state_intent) == event.to_dict()
        assert not store.restore_state_intent(old, "conflicting")
        assert box.get_event(event.event_id).lease_token == leased.lease_token
    finally:
        runner.context.close()
    # Crash after backfill but before the old lease is reaped. No second write.
    if backend == "redis":
        client.zadd(box.key_leased, {event.event_id: 1})
        client.zadd(src._leased_key, {"t": 1})
        store = src.create_default_dispatch_store()
    else:
        now[0] += 1000
    assert box.reap_expired(retry_delay_seconds=0) == (1, 0)
    assert src.reap_expired_tasks() == (1, 0)
    runner = _runner(src, store, box)
    try:
        with patch.object(
            store,
            "restore_state_intent",
            side_effect=AssertionError("repeated backfill"),
        ):
            runner.recover_unfinished_dispatches()
        (next_task,) = src.claim_tasks()
        runner._dispatch_task_record(next_task)
        sender = EventOutboxDispatcher(box, runner.context.event_handlers)
        sender.drain_once()
        assert box.get_event(event.event_id).status.value == "succeeded"
        assert src.get_task_lease_state("t")[0] == -1
        assert store.count_unsettled_dispatches("r") == 0
    finally:
        runner._close_seed_parsers()
        runner.context.close()
