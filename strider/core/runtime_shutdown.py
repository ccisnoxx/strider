"""执行器线程退出、延迟关闭和最终回调。"""

import threading
import time
from dataclasses import replace
from enum import Enum, auto
from typing import Callable, List

from strider.utils.log import log
from strider.utils.redact import redact_exception
from strider.utils.tail_thread import thread_launched


class _ShutdownPhase(Enum):
    OPEN = auto()
    WAITING_FOR_WORKERS = auto()
    CLOSING = auto()
    FINALIZED = auto()


class _ExecutorShutdown:
    """共享执行器的状态锁，最后一个所有者退出后才关闭资源。"""

    def _init_shutdown(self) -> None:
        self._remaining_workers = 0
        self._workers_done = threading.Condition(self._state_lock)
        self._maintenance_stop = threading.Event()
        self._maintenance_threads: List[threading.Thread] = []
        self._shutdown_phase = _ShutdownPhase.OPEN
        self._on_finalized_callbacks: List[Callable[[], None]] = []
        self.shutdown_incomplete = False

    @property
    def _finalized(self) -> bool:
        return self._shutdown_phase is _ShutdownPhase.FINALIZED

    def add_finalized_callback(self, fn: Callable[[], None]) -> None:
        with self._state_lock:
            already = self._finalized
            if not already:
                self._on_finalized_callbacks.append(fn)
        if already:
            try:
                fn()
            except Exception as exc:
                log.warning("Finalized callback failed: %s", redact_exception(exc))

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
            if self._remaining_workers or self._shutdown_phase in (
                _ShutdownPhase.CLOSING, _ShutdownPhase.FINALIZED,
            ):
                return
            self._shutdown_phase = _ShutdownPhase.CLOSING
        dispatcher = self._event_dispatcher
        if dispatcher is None:
            self._close_after_dispatcher(ignore_active_tasks)
            return
        try:
            if dispatcher.is_alive():
                dispatcher.stop(
                    drain_timeout=self.context.config.event_outbox_drain_timeout_seconds
                )
        except Exception as exc:
            self.shutdown_incomplete = True
            log.warning("EventOutboxDispatcher stop error: %s", redact_exception(exc))
        except BaseException as exc:
            self.shutdown_incomplete = True
            self._record_failure(exc)
            raise
        finally:
            if dispatcher.is_alive():
                self.shutdown_incomplete = True
                try:
                    self._capture_run_result(finalized=False, ignore_active_tasks=ignore_active_tasks)
                finally:
                    dispatcher.add_stopped_callback(
                        lambda: self._close_after_dispatcher(ignore_active_tasks)
                    )
            else:
                self._close_after_dispatcher(ignore_active_tasks)

    def _close_after_dispatcher(self, ignore_active_tasks: bool) -> None:
        self._event_dispatcher = None
        self.context._on_events_staged = None
        try:
            try:
                self.context.close_render_downloaders()
            except Exception as exc:
                log.warning("close_render_downloaders error: %s", redact_exception(exc))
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
            self._shutdown_phase = _ShutdownPhase.FINALIZED
            cbs = list(self._on_finalized_callbacks)
            self._on_finalized_callbacks.clear()
        for cb in cbs:
            try:
                cb()
            except Exception as exc:
                log.warning("Finalized callback failed: %s", redact_exception(exc))

    def _retain_worker(self) -> None:
        with self._state_lock:
            self._remaining_workers += 1

    def _on_worker_exit(self) -> None:
        with self._state_lock:
            self._remaining_workers -= 1
            if not self._remaining_workers:
                self._workers_done.notify_all()
            finalize = not self._remaining_workers and self._shutdown_phase is _ShutdownPhase.WAITING_FOR_WORKERS
        if finalize:
            self._finalize_run_resources()

    def _start_worker(self, worker: threading.Thread) -> None:
        # 先计入所有者，再启动线程。即使线程在 start 返回前退出也只释放一次。
        self._retain_worker()
        try:
            worker.start()
        except BaseException:
            if not thread_launched(worker):
                self._on_worker_exit()
            raise

    def _start_auxiliary(
        self, target: Callable[[], None], suffix: str, *, maintenance: bool = False,
    ) -> threading.Thread:
        def run() -> None:
            try:
                target()
            finally:
                self._on_worker_exit()

        thread = threading.Thread(
            target=run, name=f"{self.context.config.spider_name}-{suffix}", daemon=False,
        )
        self._start_worker(thread)
        if maintenance:
            with self._state_lock:
                self._maintenance_threads.append(thread)
        return thread

    def _join_owned_threads(self, timeout: float = 10.0) -> bool:
        deadline = time.monotonic() + max(0.01, timeout)
        for thread in (*self._workers, self._reaper_thread, self._seed_thread):
            if thread is not None and thread.is_alive():
                thread.join(timeout=max(0.0, deadline - time.monotonic()))
        # 请求排空期间保持任务续租。超时后仍由每个实际所有者的退出回调负责释放。
        self._maintenance_stop.set()
        with self._state_lock:
            maintenance = tuple(self._maintenance_threads)
        for thread in maintenance:
            thread.join(timeout=max(0.0, deadline - time.monotonic()))
        with self._workers_done:
            return self._workers_done.wait_for(
                lambda: not self._remaining_workers, timeout=max(0.0, deadline - time.monotonic()),
            )

    def _finish_after_join(self, all_workers_exited: bool) -> None:
        with self._state_lock:
            finalize_now = not self._remaining_workers
            if not all_workers_exited:
                self.shutdown_incomplete = True
        if finalize_now:
            self._finalize_run_resources()
            return

        # 先取临时结果再允许退出回调关闭资源。两次加锁之间最后一个线程可能已退出。
        try:
            self._capture_run_result(finalized=False)
        except BaseException as exc:
            self._record_failure(exc)
            raise
        finally:
            with self._state_lock:
                remaining = self._remaining_workers
                if remaining:
                    self._shutdown_phase = _ShutdownPhase.WAITING_FOR_WORKERS
            if not remaining:
                self._finalize_run_resources()
            else:
                log.error("RuntimeExecutor 仍有 %s 个资源使用者，延后关闭", remaining)
