"""第五轮：真实 Redis 跨实例清理、同轮接管和精确终态证据。"""

from dataclasses import replace
import json
import time
from unittest.mock import patch
import uuid

import pytest

from test_review2_stage1_fixes import local_redis_stage1 as local_redis_stage1

from strider.core.base_parser import BaseParser
from strider.core.events import EventOutboxDispatcher, EventStatus, InMemoryEventOutboxStore, PostCommitEvent, RedisEventOutboxStore, TaskStateEvent
from strider.core.runtime import RuntimeConfig
from strider.core.serialization import ParserRegistry
from strider.core.task_runtime import RedisTaskSource, TaskBatchRunner
from strider.queue.redis_lease import RedisLeaseQueue


def test_purged_dead_intent_cannot_be_resurrected_by_another_instance_takeover(local_redis_stage1):
    client = local_redis_stage1
    namespace = "review5_dead_" + uuid.uuid4().hex
    source = RedisTaskSource(namespace, redis_client=client)
    source.add_tasks([{"id": "task"}])
    queue = RedisLeaseQueue(namespace + "_q", redis_client=client)
    outbox_name = namespace + "_events"

    class Parser(BaseParser):
        def start_requests(self, task):
            yield TaskStateEvent(task["id"], state=1, event_id="confirm", max_attempts=1)

    def runner(task_source, box):
        return TaskBatchRunner(
            RuntimeConfig(spider_name="review5_dead", thread_count=1),
            task_source=task_source, event_outbox=box, queue=queue, pipelines=[],
            parser_registry=ParserRegistry([Parser()]), run_id="same-run",
            check_task_interval=0.01,
        )

    first_box = RedisEventOutboxStore(outbox_name, redis_client=client)
    first = runner(source, first_box)
    second = None
    try:
        claimed = source.claim_tasks(lease_seconds=0.1)[0]
        first._dispatch_task_record(claimed)
        sender = EventOutboxDispatcher(first_box, first.context.event_handlers, retry_backoff_seconds=0)
        with patch.object(source, "ack_task", side_effect=ConnectionError("source temporarily unavailable")):
            sender.drain_once()
        original = first_box.get_event("confirm")
        assert original.status == EventStatus.DEAD
        assert original.attempts == 1
        assert first_box.purge_terminal_events(dead_max_age_seconds=0)["dead"] == 1
        assert first_box.get_event("confirm") is None
        assert first_box.get_task_state_outcome(original.event) == EventStatus.DEAD
        time.sleep(0.15)
        assert source.reap_expired_tasks() == (1, 0)

        # No replay_dead_event() is requested. A separate instance only follows
        # ordinary startup recovery and takes over the same business round.
        second_source = RedisTaskSource(namespace, redis_client=client)
        second_box = RedisEventOutboxStore(outbox_name, redis_client=client)
        second = runner(second_source, second_box)
        second.run_blocking()
        outcome = dict(
            source=second_source.get_task_lease_state(claimed.task_id)[0],
            delivery=second.result.delivery_status,
            source_failed=second.result.source_failed,
            source_succeeded=second.result.source_succeeded,
            full_event_present=second_box.get_event("confirm") is not None,
            original_outcome=str(second_box.get_task_state_outcome(original.event)),
        )
        print("PURGED_DEAD_TAKEOVER " + json.dumps(outcome, sort_keys=True))
        assert outcome["source"] == -1
        assert outcome["delivery"] == "failed"
        assert outcome["source_failed"] == 1 and outcome["source_succeeded"] == 0
        assert not outcome["full_event_present"]
        assert second_box.get_task_state_outcome(original.event) == EventStatus.DEAD
    finally:
        first._close_seed_parsers()
        first.context.close()
        if second:
            second._close_seed_parsers()
            second.context.close()


def test_new_content_reusing_an_event_id_does_not_hide_old_terminal_receipt(local_redis_stage1):
    client = local_redis_stage1
    namespace = "review5_identity_" + uuid.uuid4().hex
    first = RedisEventOutboxStore(namespace, redis_client=client)
    original = TaskStateEvent("old-task", state=-1, event_id="shared-id").bind_context(
        run_id="old-run", request_id="old-request", parser_name="P", scope="s", logical_index=0,
    )
    first.stage_events([original])
    claimed = first.claim_events(worker_id="old")[0]
    assert first.nack_event(original.event_id, claimed.lease_token, force_dead=True) == 2
    assert first.purge_terminal_events(dead_max_age_seconds=0)["dead"] == 1
    assert first.get_event(original.event_id) is None

    second = RedisEventOutboxStore(namespace, redis_client=client)
    replacement = replace(
        original, run_id="new-run", request_id="new-request", idempotency_key="new-idempotency",
        payload={**original.payload, "task_id": "new-task"},
    )
    assert second.stage_events([replacement])[0] == 1
    assert second.get_event(original.event_id).event.run_id == "new-run"
    before = second.get_task_state_outcome(original)
    print("REUSED_ID_RECEIPT " + json.dumps(dict(old_outcome=str(before), new_pending=second.stats()["pending"])))
    assert before == EventStatus.DEAD
    assert second.get_task_state_outcome(replacement) is None


@pytest.fixture(params=["memory", "redis"])
def outbox_pair(request):
    if request.param == "memory":
        box = InMemoryEventOutboxStore()
        return box, box
    client = request.getfixturevalue("local_redis_stage1")
    namespace = "review5_contract_" + uuid.uuid4().hex
    return (
        RedisEventOutboxStore(namespace, redis_client=client),
        RedisEventOutboxStore(namespace, redis_client=client),
    )


@pytest.mark.parametrize("terminal", [EventStatus.DEAD, EventStatus.SUCCEEDED])
def test_task_state_retention_receipt_is_idempotent_but_does_not_claim_new_identity(outbox_pair, terminal):
    first, second = outbox_pair
    original = TaskStateEvent("t", -1, event_id="state").bind_context(
        run_id="r", request_id="request", parser_name="P", scope="s", logical_index=0,
    )
    first.stage_events([original])
    lease = first.claim_events(worker_id="first")[0]
    if terminal == EventStatus.DEAD:
        assert first.nack_event(original.event_id, lease.lease_token, force_dead=True) == 2
    else:
        assert first.ack_event(original.event_id, lease.lease_token)
    first.purge_terminal_events(succeeded_max_age_seconds=0, dead_max_age_seconds=0)
    assert first.get_event(original.event_id) is None
    # Creation time is not a new logical event and cannot refresh the budget.
    assert second.stage_events([replace(original, created_at=original.created_at + 100)]) == (0, [original.event_id])
    assert second.get_event(original.event_id) is None
    assert second.get_task_state_outcome(original) == terminal
    assert second.claim_events(worker_id="second") == []

    changed = replace(
        original, payload={**original.payload, "state": 1}, idempotency_key="new-intent",
    )
    assert second.stage_events([changed]) == (1, [changed.event_id])
    assert second.get_task_state_outcome(changed) is None
    assert second.get_task_state_outcome(original) == terminal
    assert second.get_event(changed.event_id).event.payload["state"] == 1


def test_explicit_replay_with_live_dead_payload_still_resets_attempts(outbox_pair):
    first, second = outbox_pair
    original = TaskStateEvent("t", -1, event_id="state", max_attempts=1).bind_context(
        run_id="r", request_id="request", parser_name="P", scope="s", logical_index=0,
    )
    first.stage_events([original])
    lease = first.claim_events(worker_id="first")[0]
    first.nack_event(original.event_id, lease.lease_token, force_dead=True)
    assert second.replay_dead_event(original.event_id)
    assert second.get_task_state_outcome(original) is None
    replay = second.claim_events(worker_id="second")[0]
    assert replay.attempts == 1 and replay.event == lease.event


def test_batched_staging_skips_terminal_task_but_preserves_ordinary_retention_contract(outbox_pair):
    first, second = outbox_pair
    state = TaskStateEvent("t", -1, event_id="state").bind_context(
        run_id="r", request_id="request", parser_name="P", scope="s", logical_index=0,
    )
    ordinary = PostCommitEvent("refresh", {"id": 1}, event_id="ordinary").bind_context(
        run_id="r", request_id="request", parser_name="P", scope="s", logical_index=1,
    )
    first.stage_events([ordinary, state])
    for lease in first.claim_events(worker_id="first", limit=2):
        assert first.ack_event(lease.event.event_id, lease.lease_token)
    assert first.purge_terminal_events(succeeded_max_age_seconds=0)["succeeded"] == 2
    next_state = replace(state, event_id="next", idempotency_key="next", payload={**state.payload, "task_id": "new"})
    assert second.stage_events([ordinary, state, next_state]) == (2, ["ordinary", "state", "next"])
    assert second.get_event("state") is None
    assert {lease.event.event_id for lease in second.claim_events(worker_id="second", limit=3)} == {"ordinary", "next"}
