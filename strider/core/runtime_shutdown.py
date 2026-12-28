"""执行器线程退出、延迟关闭和最终回调。"""

import time
from dataclasses import replace
from typing import Callable, List

from strider.utils.log import log
from strider.utils.redact import redact_exception


class _ExecutorShutdown:
    """共享执行器的状态锁，最后一个所有者退出后才关闭资源。"""

    def _init_shutdown(self) -> None:
        self._remaining_workers = 0
        self._seed_thread_active = False
        self._reaper_thread_active = False
        self._deferred_close_armed = False
        self._finalized = False
        self._finalizing = False
        self._on_finalized_callbacks: List[Callable[[], None]] = []
        self.shutdown_incomplete = False


    def add_finalized_callback(self, fn: Callable[[], None]) -> None:
        with self._state_lock:
            already = self._finalized
            if not already:
                self._on_finalized_callbacks.append(fn)
        if already:
            try:
                fn()
            except Exception:
                pass


    def _finish_and_close_parsers(self) -> None:
        """Run finish()/end_callback() for started parsers and close all run/shared parsers."""
        registry = self.context.parser_registry
        for parser_name in list(self._started_parsers):
            try:
                if registry.is_run_parser(parser_name):
                    rp = registry.get_run_parser(parser_name)
                    run_state = self.context.get_run_state(parser_name)
                    self._invoke_optional_arg_hook(rp.finish, run_state)
                elif parser_name in self._run_primary_parsers:
                    primary = self._run_primary_parsers[parser_name]
                    hook = getattr(primary, "end_callback", None)
                    if callable(hook):
                        hook()
                elif parser_name in registry:
                    parser = registry.get(parser_name)
                    hook = getattr(parser, "end_callback", None)
                    if callable(hook):
                        hook()
            except Exception as exc:
                log.warning(
                    "Parser %s finish/end_callback error: %s",
                    parser_name,
                    redact_exception(exc),
                )

        # Close primary factory instances (even if start_callback failed partway)
        for parser_name, primary in list(self._run_primary_parsers.items()):
            if hasattr(primary, "close") and callable(primary.close):
                try:
                    primary.close()
                except Exception as exc:
                    log.warning(
                        "Primary factory parser %s.close() error: %s",
                        parser_name,
                        redact_exception(exc),
                    )
        self._run_primary_parsers.clear()

        # Close RunParsers
        for parser_name in registry.names():
            if registry.is_run_parser(parser_name):
                rp = registry.get_run_parser(parser_name)
                if hasattr(rp, "close") and callable(rp.close):
                    try:
                        rp.close()
                    except Exception as exc:
                        log.warning(
                            "RunParser %s.close() error: %s",
                            parser_name,
                            redact_exception(exc),
                        )

        # Close shared instance-registered parsers uniformly after all workers exited
        for parser_name, shared_parser in registry.shared_parsers():
            if hasattr(shared_parser, "close") and callable(shared_parser.close):
                try:
                    shared_parser.close()
                except Exception as exc:
                    log.warning(
                        "Shared parser %s.close() error: %s",
                        parser_name,
                        redact_exception(exc),
                    )

    def _finalize_run_resources(self, *, ignore_active_tasks: bool = False) -> None:
        """
        Idempotent teardown invoked strictly AFTER all ParserWorker threads have exited.
        Order: drain event outbox -> close render downloaders -> end_callback/finish & close parsers -> close context.
        """
        with self._state_lock:
            if self._finalized or self._finalizing:
                return
            self._finalizing = True
        dispatcher = self._event_dispatcher
        if dispatcher is not None:
            try:
                if dispatcher.is_alive():
                    dispatcher.stop(
                        drain_timeout=self.context.config.event_outbox_drain_timeout_seconds
                    )
            except Exception as exc:
                self.shutdown_incomplete = True
                log.warning("EventOutboxDispatcher stop error: %s", redact_exception(exc))
            if dispatcher.is_alive():
                self.shutdown_incomplete = True
                self._capture_run_result(finalized=False, ignore_active_tasks=ignore_active_tasks)
                with self._state_lock:
                    self._finalizing = False
                dispatcher.add_stopped_callback(
                    lambda: self._finalize_run_resources(ignore_active_tasks=ignore_active_tasks)
                )
                return
        self._event_dispatcher = None
        self.context._on_events_staged = None
        try:
            self.context.close_render_downloaders()
        except Exception as exc:
            log.warning("close_render_downloaders error: %s", redact_exception(exc))
        try:
            # Task seed parsers may share state with handlers, but must close
            # before RunParser.finish tears down their run_state.
            if self._close_seed_parsers is not None:
                self._close_seed_parsers()
            self._finish_and_close_parsers()
        finally:
            def capture() -> None:
                self.shutdown_incomplete |= self.context.sink_shutdown_incomplete
                self._capture_run_result(finalized=True, ignore_active_tasks=ignore_active_tasks)

            self.context._close_after_sinks(capture=capture, finalized=self._signal_finalized)

    def _signal_finalized(self) -> None:
        with self._state_lock:
            if self.context.resource_close_failed and self._result is not None:
                self.shutdown_incomplete = True
                delivery = "failed" if self._result.execution_status == "failed" else "incomplete"
                self._result = replace(self._result, delivery_status=delivery, shutdown_incomplete=True)
                if self._status not in ("failed", "stopped"):
                    self._status = "incomplete"
            self._finalized = True
            self._finalizing = False
            cbs = list(self._on_finalized_callbacks)
            self._on_finalized_callbacks.clear()
        for cb in cbs:
            try:
                cb()
            except Exception as exc:
                log.warning("Finalized callback failed: %s", redact_exception(exc))


    def _has_live_owned_threads_locked(self) -> bool:
        return (
            self._remaining_workers > 0
            or self._seed_thread_active
            or self._reaper_thread_active
        )

    def _mark_owned_thread_exited(self, kind: str) -> None:
        should_finalize = False
        with self._state_lock:
            if kind == "worker":
                self._remaining_workers = max(0, self._remaining_workers - 1)
            elif kind == "seed":
                self._seed_thread_active = False
            elif kind == "reaper":
                self._reaper_thread_active = False
            if self._deferred_close_armed and not self._has_live_owned_threads_locked():
                self._deferred_close_armed = False
                should_finalize = True
        if should_finalize:
            self._finalize_run_resources()

    def _on_worker_exit(self) -> None:
        self._mark_owned_thread_exited("worker")


    def _join_owned_threads(self, timeout: float = 10.0) -> bool:
        deadline = time.monotonic() + max(0.01, timeout)
        for worker in self._workers:
            remaining = max(0.0, deadline - time.monotonic())
            if worker.is_alive() and remaining > 0:
                worker.join(timeout=remaining)
        if self._reaper_thread is not None and self._reaper_thread.is_alive():
            remaining = max(0.0, deadline - time.monotonic())
            if remaining > 0:
                self._reaper_thread.join(timeout=remaining)
        if self._seed_thread is not None and self._seed_thread.is_alive():
            remaining = max(0.0, deadline - time.monotonic())
            if remaining > 0:
                self._seed_thread.join(timeout=remaining)
        workers_dead = all(not w.is_alive() for w in self._workers)
        seed_dead = self._seed_thread is None or not self._seed_thread.is_alive()
        reaper_dead = self._reaper_thread is None or not self._reaper_thread.is_alive()
        return workers_dead and seed_dead and reaper_dead


    def _finish_after_join(self, all_workers_exited: bool) -> None:
        with self._state_lock:
            finalize_now = all_workers_exited or not self._has_live_owned_threads_locked()
            if not finalize_now:
                self.shutdown_incomplete = True
        if finalize_now:
            self._finalize_run_resources()
            return

        # 先取临时结果再允许退出回调关闭资源。两次加锁之间最后一个线程可能已退出。
        self._capture_run_result(finalized=False)
        with self._state_lock:
            self._deferred_close_armed = self._has_live_owned_threads_locked()
            finalize_now = not self._deferred_close_armed
        if finalize_now:
            self._finalize_run_resources()
            return
        still_alive = [w.worker_id for w in self._workers if w.is_alive()]
        if self._seed_thread is not None and self._seed_thread.is_alive():
            still_alive.append(self._seed_thread.name)
        if self._reaper_thread is not None and self._reaper_thread.is_alive():
            still_alive.append(self._reaper_thread.name)
        log.error(
            "RuntimeExecutor shutdown grace period expired with live owned threads %s; "
            "deferring end_callback and close of shared parsers/pipelines/queue until threads exit",
            still_alive,
        )
