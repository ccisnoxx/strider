"""R1: a failing drain read must not orphan a healthy event consumer."""
import threading

import pytest

from strider.core.base_parser import BaseParser
from strider.core.events import (
    EventHandlerRegistry,
    EventOutboxDispatcher,
    InMemoryEventOutboxStore,
    PostCommitEvent,
)
from strider.core.runtime import RuntimeConfig, RuntimeContext, RuntimeExecutor
from strider.core.serialization import ParserRegistry
from strider.queue.base import InMemoryLeaseQueue


class FailedDelayProbe(InMemoryEventOutboxStore):
    def __init__(self):
        super().__init__()
        self.caller = threading.current_thread()
        self.fault = ConnectionError("outbox delay read failed")
        self.injected = False

    def next_pending_delay_seconds(self):
        if threading.current_thread() is self.caller and not self.injected:
            self.injected = True
            raise self.fault
        return super().next_pending_delay_seconds()


def test_stop_preserves_exception_and_wakes_sleeping_dispatcher():
    box = FailedDelayProbe()
    dispatcher = EventOutboxDispatcher(box, EventHandlerRegistry(), poll_interval=60)
    dispatcher.start()
    stopped = threading.Event()
    dispatcher.add_stopped_callback(stopped.set)
    try:
        with pytest.raises(ConnectionError) as exc:
            dispatcher.stop(drain_timeout=1)
        assert exc.value is box.fault
        assert dispatcher._stop_event.is_set() and stopped.is_set()
        assert not dispatcher.is_alive()
    finally:
        if dispatcher.is_alive():
            dispatcher.stop(drain_timeout=1)


def test_failed_shutdown_probe_closes_context_without_consuming_future_work():
    finalized, consumed = [], []

    class Empty(BaseParser):
        def start_requests(self):
            return []

        def close(self):
            finalized.append("parser")

    box = FailedDelayProbe()
    ctx = RuntimeContext(
        RuntimeConfig(spider_name="probe", thread_count=1,
                      event_outbox_poll_interval=0.01, event_outbox_drain_timeout_seconds=1),
        queue=InMemoryLeaseQueue(), pipelines=[], event_outbox=box,
        parser_registry=ParserRegistry([Empty()]),
    )
    ctx.register_event_handler("late", lambda ev: consumed.append(ev.event_id))
    executor = RuntimeExecutor(ctx)
    executor.add_finalized_callback(lambda: finalized.append("done"))
    executor.run_blocking()
    try:
        assert box.injected
        assert executor.result.delivery_status == "incomplete"
        assert executor.result.shutdown_incomplete
        assert finalized == ["parser", "done"]
        assert ctx._closed and executor._event_dispatcher is None
        box.stage_events([PostCommitEvent("late", event_id="after-return")])
        assert box.stats()["pending"] == 1 and not consumed
        # A new owner, not the previous worker, can really deliver it.
        new = EventOutboxDispatcher(box, ctx.event_handlers)
        assert new.drain_once() == 1
        assert consumed == ["after-return"] and box.stats()["succeeded"] == 1
    finally:
        if executor._event_dispatcher is not None:
            executor._event_dispatcher.stop(drain_timeout=1)
