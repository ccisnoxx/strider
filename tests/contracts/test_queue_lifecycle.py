"""同一业务代次在领取变更和人工回放后仍由同一份运行记录结算。"""

import time

from test_review6_results import enqueue, resume
from strider.queue.base import QueueState


def test_expiry_replay_and_late_old_ack(backend):
    q = backend()
    enqueue(q, "x")
    old = q.claim("old", lease_seconds=0.06)[0]
    assert q.record_pipeline_committed("x", "a", lease_token=old.lease_token)
    deadline = time.monotonic() + 3
    while not q.reap_expired()[1]:
        assert time.monotonic() < deadline
        time.sleep(0.01)
    receipt = q.get_delivery_receipt("x")
    assert receipt and q.release_delivery_receipt("x", receipt)
    assert q.get_request_state("x") == QueueState.DEAD
    key = ("x", old.generation)
    assert q.get_run_outcomes("r").states == {key: QueueState.DEAD}

    reopened = backend()
    assert reopened.replay_dead_letter("x", reset_attempts=True)
    new = reopened.claim("new")[0]
    assert old.generation == new.generation and old.lease_token != new.lease_token
    assert not reopened.ack("x", old.lease_token)
    assert reopened.get_task_progress("x")["pipelines"] == ["a"]
    assert reopened.ack("x", new.lease_token)
    assert reopened.get_run_outcomes("r").states == {key: QueueState.SUCCEEDED}
    assert not reopened.enqueue("x", "{}")
    ex = resume(backend())
    ex.run_blocking()
    assert ex.result.is_complete and ex.result.succeeded == 1 and not ex.result.dead
