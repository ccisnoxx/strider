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


def thread_launched(thread: threading.Thread) -> bool:
    # start 等待启动回执时可能被中断。已登记的线程可能尚未获得 ident，
    # 也可能已经运行结束，此时 ident 仍然有效。
    return thread in threading.enumerate() or thread.ident is not None


class TailThread(threading.Thread):
    """
    Standard non-blocking Thread base class for spiders.

    - `start()` is always non-blocking across all Python versions and never joins
      unrelated threads (such as Flask/Gunicorn/DB pool/logging threads).
    - `join(timeout=None)` waits only for this spider thread itself.
    - `run_blocking(timeout=None)` provides explicit start + join semantics.
    - `stop()` requests graceful shutdown when supported by the subclass.
    """

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._start_lock = threading.RLock()

    def start(self) -> None:
        with self._start_lock:
            super().start()

    def join(self, timeout=None) -> None:
        if self._started.is_set():
            super().join(timeout=timeout)

    def run_blocking(self, timeout=None) -> None:
        # 只有同步调用需要跨线程传递异常。失败的第二次 start 不得抹掉第一次结果。
        failure = None
        with self._start_lock:
            if self._started.is_set():
                raise RuntimeError("threads can only be started once")
            run = self.run

            def capture():
                nonlocal failure
                try:
                    run()
                except BaseException as exc:
                    failure = exc
                finally:
                    self.run = run

            self.run = capture
            try:
                self.start()
            except BaseException:
                if not thread_launched(self):
                    self.run = run
                raise
        self.join(timeout=timeout)
        if failure is not None:
            raise failure

    def stop(self) -> None:
        if hasattr(self, "stop_spider"):
            self.stop_spider()
