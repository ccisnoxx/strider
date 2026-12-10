# -*- coding: utf-8 -*-
"""
Created on 2024/3/19 20:00
---------
@summary: Spider thread lifecycle base class
---------
@author: Boris
@email: boris_liu@foxmail.com
"""
import threading


class TailThread(threading.Thread):
    """
    Standard non-blocking Thread base class for spiders.

    - `start()` is always non-blocking across all Python versions and never joins
      unrelated threads (such as Flask/Gunicorn/DB pool/logging threads).
    - `join(timeout=None)` waits only for this spider thread itself.
    - `run_blocking(timeout=None)` provides explicit start + join semantics.
    - `stop()` requests graceful shutdown when supported by the subclass.
    """

    def _ensure_tail_state(self) -> None:
        if not hasattr(self, "_run_exception"):
            self._run_exception = None
        if not hasattr(self, "_suppress_thread_exc"):
            self._suppress_thread_exc = False

    def start(self) -> None:
        self._ensure_tail_state()
        self._run_exception = None
        orig_run = self.run
        suppress = bool(self._suppress_thread_exc)

        def _wrapped_run():
            try:
                orig_run()
            except BaseException as exc:
                self._run_exception = exc
                if not suppress:
                    raise
            finally:
                self.run = orig_run

        self.run = _wrapped_run
        try:
            super().start()
        except BaseException:
            self.run = orig_run
            raise

    def join(self, timeout=None) -> None:
        if not self._started.is_set():
            return
        super().join(timeout=timeout)

    def run_blocking(self, timeout=None) -> None:
        self._ensure_tail_state()
        self._suppress_thread_exc = True
        try:
            self.start()
        finally:
            self._suppress_thread_exc = False
        self.join(timeout=timeout)
        exc = getattr(self, "_run_exception", None)
        if exc is not None:
            raise exc

    def stop(self) -> None:
        if hasattr(self, "stop_spider"):
            self.stop_spider()
