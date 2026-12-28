"""同一派发在实时完成和断点恢复时只能给出相同的一项源结算。"""

import pytest

from test_review6_leases import runner_for
from strider.core.base_parser import BaseParser

from strider.core.task_dispatch import TaskDispatchRecord, TaskDispatchStatus, TreeCompletionDecision


@pytest.mark.parametrize("outcome,action", [("succeeded", "ack"), ("dead", "nack_dead")])
def test_tree_terminal_and_unsettled_replay(batch_source, outcome, action):
    source, store = batch_source
    store = store or source.create_default_dispatch_store()
    task = source.claim_tasks(limit=1, lease_seconds=30)[0]
    record = TaskDispatchRecord(
        "dispatch", "r", "batch", task.task_id, task.stable_key, task.lease_token,
        TaskDispatchStatus.STAGED, batch_epoch=task.batch_epoch,
        request_events=({"request_id": "root", "payload_json": "{}", "root_identity": "owner"},),
    )
    assert store.stage_dispatch(record)[0] == "staged"
    assert store.mark_published("dispatch", claim_token=task.lease_token).action == "none"
    assert store.register_child_enqueuing("r", "root", "child")
    assert store.register_child_enqueued("r", "root", "child")
    assert store.finish_node("r", "root", "succeeded").action == "none"
    assert not store.list_unsettled_dispatches("r")
    assert store.finish_node("r", "child", outcome, expected_dispatch_id="foreign").action == "none"
    decision = store.finish_node("r", "child", outcome, "failed" if outcome == "dead" else None)
    assert decision.action == action and decision.claim_token == task.lease_token
    assert store.finish_node("r", "child", outcome).action == "none"
    pending, = store.list_unsettled_dispatches("r")
    assert TreeCompletionDecision.from_terminal(
        pending.status, dispatch_id=pending.dispatch_id, task_id=pending.task_id,
        claim_token=pending.claim_token, batch_epoch=pending.batch_epoch, error=pending.last_error,
    ) == decision
    assert store.bump_requeue_epoch_for_dispatch("dispatch") == 1
    assert store.bump_requeue_epoch_for_dispatch("dispatch") == 1
    assert store.get_requeue_epoch("r", "batch", task.stable_key) == 1
    runner = runner_for(BaseParser(), source, [], store=store)
    try:
        assert source.get_task_lease_state(task.task_id)[0] == 2
        assert runner.recover_unfinished_dispatches(settlements_only=True) == 1
        assert source.get_task_lease_state(task.task_id)[0] == (1 if action == "ack" else -1)
        assert not store.list_unsettled_dispatches("r")
        assert runner.recover_unfinished_dispatches(settlements_only=True) == 0
    finally:
        runner.context.close()


def test_no_source_ack_for_unfinished_tree():
    with pytest.raises(ValueError, match="non-terminal"):
        TreeCompletionDecision.from_terminal(TaskDispatchStatus.PUBLISHED)
