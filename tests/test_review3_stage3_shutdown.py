"""R2: live event callbacks and renewal I/O own their resources until exit."""
import threading
import time
from unittest.mock import patch

from strider.core.base_parser import BaseParser
from strider.core.events import (
    EventHandlerRegistry, EventOutboxDispatcher, InMemoryEventOutboxStore,
    PostCommitEvent,
)
from strider.core.runtime import RuntimeConfig, RuntimeContext, RuntimeExecutor
from strider.core.serialization import ParserRegistry
from strider.queue.base import InMemoryLeaseQueue
from strider.core.task_runtime import InMemoryTaskSource, TaskBatchRunner


def test_r2_timeout_defers_cleanup_and_finalizes_after_handler_exit():
    entered, release, finalized = threading.Event(), threading.Event(), threading.Event()
    order = []

    class Parser(BaseParser):
        def start_requests(self):
            yield PostCommitEvent("slow", event_id="slow-event")

        def end_callback(self):
            order.append("parser_end")

        def close(self):
            order.append("parser_close")

    def slow(event):
        order.append("handler_start")
        entered.set()
        assert release.wait(5)
        order.append("handler_end")

    box = InMemoryEventOutboxStore()
    context = RuntimeContext(
        RuntimeConfig(spider_name="r3_shutdown", thread_count=1,
                      event_outbox_drain_timeout_seconds=0.05),
        queue=InMemoryLeaseQueue(), pipelines=[], event_outbox=box,
        parser_registry=ParserRegistry([Parser()]),
    )
    context.register_event_handler("slow", slow)
    executor = RuntimeExecutor(context)
    executor.add_finalized_callback(lambda: (order.append("finalized"), finalized.set()))
    handle = executor.start_run()
    try:
        assert entered.wait(2)
        handle.join(timeout=2)
        assert not handle.is_alive()
        assert not executor._finalized
        assert not context._closed
        assert order == ["handler_start"]
        assert executor.result.shutdown_incomplete
        assert executor.result.delivery_status == "incomplete"
        executor.add_finalized_callback(lambda: order.append("late_finalized"))
        assert "late_finalized" not in order
    finally:
        release.set()
        assert finalized.wait(2)
        handle.join(timeout=2)
    assert order == ["handler_start", "handler_end", "parser_end", "parser_close",
                     "finalized", "late_finalized"]
    assert executor._finalized and context._closed
    assert box.get_event("slow-event").status.value == "succeeded"


def test_r2_stop_retains_live_thread_and_renews_callback_lease():
    entered, release, stopped = threading.Event(), threading.Event(), threading.Event()
    box = InMemoryEventOutboxStore()
    box.stage_events([PostCommitEvent("slow", event_id="e")])

    def slow(event):
        entered.set()
        assert release.wait(5)

    dispatcher = EventOutboxDispatcher(
        box, EventHandlerRegistry({"slow": slow}), poll_interval=0.01,
        lease_seconds=0.12, renew_interval_seconds=0.025,
    )
    dispatcher.start()
    try:
        assert entered.wait(2)
        started = time.monotonic()
        assert dispatcher.stop(drain_timeout=0.03) is False
        assert time.monotonic() - started < 0.3
        assert dispatcher.is_alive()
        assert dispatcher._thread is not None
        dispatcher.add_stopped_callback(stopped.set)
        # Stop requested, but a live callback still needs lease ownership.
        time.sleep(0.2)
        assert box.reap_expired() == (0, 0)
        assert box.get_event("e").status.value == "leased"
    finally:
        release.set()
        assert stopped.wait(2)
    assert dispatcher.stop(drain_timeout=0) is True
    assert not dispatcher.is_alive()
    assert box.get_event("e").status.value == "succeeded"


def test_r2_never_started_stop_runs_callback_off_caller_and_obeys_budget():
    entered, release, stopped = threading.Event(), threading.Event(), threading.Event()
    box = InMemoryEventOutboxStore()
    box.stage_events([PostCommitEvent("slow", event_id="e")])

    def slow(event):
        entered.set()
        assert release.wait(5)

    dispatcher = EventOutboxDispatcher(box, EventHandlerRegistry({"slow": slow}))
    try:
        started = time.monotonic()
        assert dispatcher.stop(drain_timeout=0.05) is False
        assert time.monotonic() - started < 0.3
        assert entered.is_set()
        dispatcher.add_stopped_callback(stopped.set)
    finally:
        release.set()
        assert stopped.wait(2)
    assert not dispatcher.is_alive()


def test_r2_dispatcher_exit_waits_for_inflight_renewal_io():
    entered, release_handler, renewal_entered, release_renewal, stopped = (
        threading.Event() for _ in range(5)
    )

    class BlockingRenewal(InMemoryEventOutboxStore):
        def renew_events(self, pairs, **kwargs):
            renewal_entered.set()
            assert release_renewal.wait(5)
            return super().renew_events(pairs, **kwargs)

    box = BlockingRenewal()
    box.stage_events([PostCommitEvent("slow", event_id="e")])

    def slow(event):
        entered.set()
        assert release_handler.wait(5)

    dispatcher = EventOutboxDispatcher(
        box, EventHandlerRegistry({"slow": slow}), poll_interval=0.01,
        lease_seconds=0.2, renew_interval_seconds=0.02,
    )
    dispatcher.start()
    try:
        assert entered.wait(2)
        assert renewal_entered.wait(2)
        assert not dispatcher.stop(drain_timeout=0.02)
        dispatcher.add_stopped_callback(stopped.set)
        release_handler.set()
        assert not stopped.wait(0.05)
        assert dispatcher.is_alive()
    finally:
        release_handler.set()
        release_renewal.set()
        assert stopped.wait(2)
    assert not dispatcher.is_alive()


def test_r2_task_runner_keeps_owned_store_until_callback_exits():
    entered, release, closed = threading.Event(), threading.Event(), threading.Event()
    order = []

    class Seed(BaseParser):
        def start_requests(self, task):
            yield PostCommitEvent("slow", event_id="seed-event")

        def close(self):
            order.append("parser_close")

    def slow(event):
        entered.set()
        assert release.wait(5)
        order.append("handler_end")

    runner = TaskBatchRunner(
        RuntimeConfig(
            spider_name="slow_seed",
            thread_count=1,
            event_outbox_drain_timeout_seconds=0.05,
        ),
        run_id="r",
        task_source=InMemoryTaskSource([{"id": "t"}]),
        queue=InMemoryLeaseQueue(),
        pipelines=[],
        parser_registry=ParserRegistry([Seed()]),
        check_task_interval=0.01,
        event_handlers={"slow": slow},
    )
    with patch.object(runner.dispatch_store, "close", side_effect=closed.set):
        try:
            runner.run_blocking()
            assert entered.is_set()
            assert (
                runner.result.shutdown_incomplete
                and runner.result.delivery_status == "incomplete"
            )
            assert not closed.is_set() and not runner.context._closed and not order
        finally:
            release.set()
            assert closed.wait(2)
    assert order[0] == "handler_end" and "parser_close" in order
    assert runner.context._closed
