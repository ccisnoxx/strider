"""状态事件投递失败时，区分拒写、落库后响应丢失以及 Outbox ACK 丢失。"""

from unittest.mock import patch
import pytest
from test_review3_stage1_tasks import make_t3
from strider.core.events import EventOutboxDispatcher
from strider.core.task_runtime import InMemoryTaskSource


def event_nack(mode="reject"):
    now = [100.0]
    src = InMemoryTaskSource([{"id": "t"}], clock=lambda: now[0])
    r = make_t3(src, task_lease_seconds=3)
    box = r.context.event_outbox
    try:
        r._dispatch_task_record(src.claim_tasks(lease_seconds=3)[0])
        injector = EventOutboxDispatcher(
            box, r.context.event_handlers, retry_backoff_seconds=0
        )
        original = src.nack_task

        def nack(*a, **kw):
            if mode == "lost_reply":
                assert original(*a, **kw)
            if mode == "control":
                return original(*a, **kw)
            raise ConnectionError("synthetic source outage")

        with patch.object(src, "nack_task", side_effect=nack):
            injector.drain_once()
            if mode == "reject":
                injector.drain_once()
                injector.drain_once()
        for _ in range(8):
            injector.drain_once()
            now[0] += 2
            with patch.object(r._bg_stop_event, "wait", side_effect=[False, True]):
                r._task_lease_renewer_loop()
            r.recover_unfinished_dispatches()
            src.reap_expired_tasks()
        ev = box.get_event("ev")
        return dict(
            event=ev.status.value,
            attempts=ev.attempts,
            unsettled=r.dispatch_store.count_unsettled_dispatches("run"),
            source=src.get_state("t"),
            lease_expires=src.get_entry("t")["lease_expires_at"],
            now=now[0],
        )
    finally:
        r._close_seed_parsers()
        r.context.close()


@pytest.mark.parametrize(
    "mode, expected",
    [("control", "succeeded"), ("reject", "dead"), ("lost_reply", "succeeded")],
)
def test_e2_terminal_event_does_not_renew_forever(mode, expected):
    result = event_nack(mode)
    assert result["event"] == expected
    assert result["unsettled"] == 0 and result["source"] == -1
    assert result["lease_expires"] is None
