"""最后一个线程退出与临时结果捕获交错时，资源仍只关闭一次。"""

from threading import Event, Thread
from unittest.mock import patch

from test_review6_results import resume


def test_last_worker_exits_while_preliminary_result_is_read(backend):
    executor = resume(backend())
    queue = executor.context.queue
    entered, released = Event(), Event()
    callbacks = []
    read = queue.stats

    def blocking_stats():
        entered.set()
        assert released.wait(3)
        return read()

    executor.add_finalized_callback(lambda: callbacks.append(("early", executor.result)))
    executor._remaining_workers = 1
    with patch.object(queue, "stats", side_effect=blocking_stats), patch.object(queue, "close", wraps=queue.close) as close:
        finisher = Thread(target=executor._finish_after_join, args=(False,))
        finisher.start()
        try:
            assert entered.wait(2)
            executor._on_worker_exit()
            assert not callbacks and not close.called
        finally:
            released.set()
            finisher.join(4)
        assert not finisher.is_alive()
        executor.add_finalized_callback(lambda: callbacks.append(("late", executor.result)))
        executor._finalize_run_resources()
        close.assert_called_once()
    assert executor.result.shutdown_incomplete and not executor.result.is_complete
    assert callbacks == [("early", executor.result), ("late", executor.result)]
