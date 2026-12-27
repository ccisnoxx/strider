"""准备期间多次背压，所有已领取任务仍需续租。"""

import threading
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch

from test_review6_leases import Product, runner_for
from strider.core.base_parser import BaseParser
from strider.network.request import Request
from strider.queue.base import InMemoryLeaseQueue, QueueFullError


def test_capacity_wait_renews_even_unpublished_siblings(batch_source):
    source, store = batch_source
    writes, renewed = [], set()
    pressure, both, release = threading.Event(), threading.Event(), threading.Event()
    queue = InMemoryLeaseQueue()
    enqueue, renew = queue.enqueue, source.renew_task

    def until_capacity(*args, **kwargs):
        if not release.is_set():
            pressure.set()
            raise QueueFullError("busy")
        return enqueue(*args, **kwargs)

    def observe(task_id, **kwargs):
        accepted = renew(task_id, **kwargs)
        if pressure.is_set() and accepted:
            renewed.add((task_id, kwargs["lease_token"]))
            if len(renewed) == 2:
                both.set()
        return accepted

    class Parser(BaseParser):
        def start_requests(self, task):
            yield Request(f"https://example.invalid/{task.id}", auto_request=False)

        def parse(self, request, response):
            yield Product(value=request.url.rsplit("/", 1)[1])

    runner = runner_for(Parser(), source, writes, store=store, queue=queue)
    with patch.object(queue, "enqueue", side_effect=until_capacity), patch.object(
        source, "renew_task", side_effect=observe
    ), patch.object(source, "nack_task", wraps=source.nack_task) as nack, ThreadPoolExecutor(1) as pool:
        future = pool.submit(runner.run_blocking)
        try:
            assert pressure.wait(3) and both.wait(3)
            assert {tid for tid, token in renewed} == {"1", "2"}
            assert all(source.get_task_lease_state(tid)[:2] == (2, token) for tid, token in renewed)
            assert not nack.called and not writes
        finally:
            release.set()
        future.result(timeout=6)
    assert sorted(writes) == ["1", "2"]
    assert runner.result.is_complete and runner.tasks_claimed == runner.result.source_succeeded == 2
