# -*- coding: utf-8 -*-
"""
Real subprocess SIGKILL fault-injection integration tests for Phase 1 against local redis-server:
- SK-01: RedisTaskSource claim -> SIGKILL -> lease expiry reap -> takeover & stale token rejection
- SK-02: RedisTaskSource(retain_seed=True) multi-batch execution (Batch 1 + Batch 2 reset)
- SK-03: TaskDispatch staged + partial 1/2 Request enqueue -> SIGKILL -> recovery & lease takeover
         without duplicating Request 1 or losing Request 2
"""

import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time

import pytest
import redis

from strider import BaseParser, BatchSpider, InMemoryBatchCoordinator, Request, Response
from strider.core.runtime import RuntimeConfig
from strider.core.serialization import ParserRegistry
from strider.core.task_dispatch import RedisTaskDispatchStore
from strider.core.task_runtime import RedisTaskSource, TaskBatchRunner
from strider.queue.redis_lease import RedisLeaseQueue


@pytest.fixture(scope="module")
def local_redis_sigkill():
    redis_bin = shutil.which("redis-server")
    if not redis_bin:
        pytest.skip("redis-server not installed")
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()

    tmpdir = tempfile.mkdtemp(prefix="strider_p1_sigkill_")
    proc = subprocess.Popen(
        [
            redis_bin,
            "--port",
            str(port),
            "--bind",
            "127.0.0.1",
            "--save",
            "",
            "--appendonly",
            "no",
            "--dir",
            tmpdir,
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    client = redis.Redis(host="127.0.0.1", port=port, decode_responses=True)
    deadline = time.time() + 5.0
    while time.time() < deadline:
        try:
            if client.ping():
                break
        except Exception:
            time.sleep(0.05)
    else:
        proc.terminate()
        pytest.fail("Failed starting local redis-server for SIGKILL integration tests")

    try:
        yield port, client
    finally:
        try:
            client.close()
        except Exception:
            pass
        proc.terminate()
        try:
            proc.wait(timeout=3)
        except Exception:
            proc.kill()
        shutil.rmtree(tmpdir, ignore_errors=True)


def test_sk01_redis_task_source_sigkill_reap_and_stale_token_fencing(local_redis_sigkill):
    port, client = local_redis_sigkill
    client.flushdb()

    task_key = "sk01:tasks"
    src = RedisTaskSource(task_key, redis_client=client, lease_seconds=0.4, max_attempts=3)
    src.add_tasks([{"id": "victim_1", "url": "https://example.com/victim"}])

    worker_script = f"""
import time, redis
from strider.core.task_runtime import RedisTaskSource

r = redis.Redis(host="127.0.0.1", port={port}, decode_responses=True)
src = RedisTaskSource({task_key!r}, redis_client=r, lease_seconds=0.4, max_attempts=3)
claimed = src.claim_tasks(limit=1, owner_id="doomed_proc")
assert len(claimed) == 1
print(f"CLAIMED:{{claimed[0].task_id}}:{{claimed[0].lease_token}}", flush=True)
time.sleep(30)
"""
    proc = subprocess.Popen(
        [sys.executable, "-c", worker_script],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        line = proc.stdout.readline().strip()
        assert line.startswith("CLAIMED:"), f"Unexpected worker output: {line!r} stderr={proc.stderr.read()!r}"
        _, tid, killed_token = line.split(":", 2)
        os.kill(proc.pid, signal.SIGKILL)
        exit_code = proc.wait(timeout=5)
        assert exit_code == -signal.SIGKILL
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)

    assert src.task_counts()["doing"] == 1
    assert src.task_counts()["todo"] == 0

    # Wait for lease expiry and reap in survivor process
    time.sleep(0.55)
    requeued, dead = src.reap_expired_tasks(limit=10)
    assert (requeued, dead) == (1, 0)
    assert src.task_counts()["todo"] == 1
    assert src.task_counts()["doing"] == 0

    # Survivor claims attempt 2; killed worker's stale lease_token MUST be rejected
    recovered = src.claim_tasks(limit=1, owner_id="survivor_proc")
    assert len(recovered) == 1
    assert recovered[0].task_id == tid
    assert recovered[0].attempt == 2
    assert recovered[0].lease_token != killed_token
    assert src.ack_task(tid, lease_token=killed_token) is False
    assert src.ack_task(tid, lease_token=recovered[0].lease_token) is True
    assert src.task_counts()["succeeded"] == 1
    assert src.task_counts()["doing"] == 0


def test_sk02_redis_batch_spider_second_batch_reset(local_redis_sigkill):
    port, client = local_redis_sigkill
    client.flushdb()

    task_key = "sk02:batch_tasks"
    src = RedisTaskSource(task_key, redis_client=client, lease_seconds=30.0, retain_seed=True)
    src.add_tasks(
        [
            {"id": "item_a", "url": "https://example.com/a"},
            {"id": "item_b", "url": "https://example.com/b"},
            {"id": "item_c", "url": "https://example.com/c"},
        ]
    )

    class StubDL:
        manages_transport_defaults = True

        def open(self, ctx=None):
            pass

        def download(self, request):
            return Response(url=request.url, status_code=200, content=b"ok")

        def close(self, response=None):
            pass

    now = [1_700_100_000.0]
    coord = InMemoryBatchCoordinator("sk02_batch", batch_interval_days=1.0, clock=lambda: now[0])
    results = []

    class TwoBatchRedisSpider(BatchSpider):
        __custom_setting__ = dict(ITEM_PIPELINES=[])

        def start_requests(self, task):
            yield Request(task["url"], tid=task["id"])

        def parse(self, request, response):
            results.append((self.batch_date, request.tid))

    for cycle in range(2):
        if cycle == 1:
            now[0] += 86401.0
        sp = TwoBatchRedisSpider(
            task_source=src,
            batch_coordinator=coord,
            queue=RedisLeaseQueue(f"sk02_q_{cycle}", redis_client=client),
            thread_count=2,
            check_task_interval=0.01,
            pipelines=[],
            downloader_factory=lambda use_session: StubDL(),
            clock=lambda: now[0],
        )
        sp.run()

    assert len(coord.history) == 2
    assert len(results) == 6
    assert src.task_counts()["total"] == 3
    assert src.task_counts()["succeeded"] == 3
    assert src.task_counts()["done"] == 3


def test_sk03_partial_dispatch_sigkill_recovery_no_duplicate_no_lost_request(local_redis_sigkill):
    port, client = local_redis_sigkill
    client.flushdb()

    task_key = "sk03:tasks"
    queue_ns = "sk03_queue"
    run_id = "run_sk03_crash"

    src = RedisTaskSource(task_key, redis_client=client, lease_seconds=0.45, max_attempts=3)
    src.add_tasks([{"id": "t_partial", "url": "https://example.com/p"}])

    # Subprocess claims t_partial, stages TaskDispatch (R1 + R2), enqueues ONLY R1, then pauses to be SIGKILLed!
    crash_script = f"""
import time, redis
from strider import BaseParser, Request
from strider.core.runtime import RuntimeConfig
from strider.core.serialization import ParserRegistry
from strider.core.task_dispatch import RedisTaskDispatchStore
from strider.core.task_runtime import RedisTaskSource, TaskBatchRunner
from strider.queue.redis_lease import RedisLeaseQueue

class PartialCrashQueue(RedisLeaseQueue):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._enqueued = 0

    def enqueue(self, request_id, payload_json, **kwargs):
        self._enqueued += 1
        if self._enqueued == 2:
            print("READY_TO_KILL", flush=True)
            time.sleep(30)
        return super().enqueue(request_id, payload_json, **kwargs)

class TwoReqParser(BaseParser):
    def start_requests(self, task):
        yield Request(task["url"] + "/1")
        yield Request(task["url"] + "/2")

    def parse(self, request, response):
        return []

r = redis.Redis(host="127.0.0.1", port={port}, decode_responses=True)
src = RedisTaskSource({task_key!r}, redis_client=r, lease_seconds=0.45, max_attempts=3)
dstore = RedisTaskDispatchStore({task_key!r}, redis_client=r)
q = PartialCrashQueue({queue_ns!r}, redis_client=r)
runner = TaskBatchRunner(
    RuntimeConfig(spider_name="sk03_crash", thread_count=1),
    parser_registry=ParserRegistry([TwoReqParser()]),
    task_source=src,
    dispatch_store=dstore,
    queue=q,
    run_id={run_id!r},
    pipelines=[],
)
rec = src.claim_tasks(limit=1, owner_id="crash_proc")[0]
runner._dispatch_task_record(rec)
"""
    proc = subprocess.Popen(
        [sys.executable, "-c", crash_script],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        marker = proc.stdout.readline().strip()
        assert marker == "READY_TO_KILL", f"Unexpected marker={marker!r} stderr={proc.stderr.read()!r}"
        os.kill(proc.pid, signal.SIGKILL)
        assert proc.wait(timeout=5) == -signal.SIGKILL
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)

    # Verify exact mid-crash Redis state: 1 request in Queue V2, 1 task in doing, 1 PUBLISHING dispatch
    q_surv = RedisLeaseQueue(queue_ns, redis_client=client)
    dstore_surv = RedisTaskDispatchStore(task_key, redis_client=client)
    assert q_surv.stats().ready == 1
    assert src.task_counts()["doing"] == 1
    active_disps = dstore_surv.list_active_dispatches(run_id)
    assert len(active_disps) == 1
    assert active_disps[0].status.value == "PUBLISHING"

    # Wait for killed process's lease to expire -> survivor reaps, re-claims with NEW claim_token,
    # re-computes IDENTICAL deterministic request IDs, deduplicates R1, enqueues R2, and completes both!
    time.sleep(0.55)
    assert src.reap_expired_tasks(limit=10) == (1, 0)

    processed_urls = []

    class StubDL:
        manages_transport_defaults = True

        def open(self, ctx=None):
            pass

        def download(self, request):
            return Response(url=request.url, status_code=200, content=b"ok")

        def close(self, response=None):
            pass

    class TwoReqParser(BaseParser):
        def start_requests(self, task):
            yield Request(task["url"] + "/1")
            yield Request(task["url"] + "/2")

        def parse(self, request, response):
            processed_urls.append(request.url)

    survivor = TaskBatchRunner(
        RuntimeConfig(spider_name="sk03_crash", thread_count=2),
        parser_registry=ParserRegistry([TwoReqParser()]),
        task_source=src,
        dispatch_store=dstore_surv,
        queue=q_surv,
        run_id=run_id,
        pipelines=[],
        downloader_factory=lambda use_session: StubDL(),
        check_task_interval=0.01,
    )
    survivor.run_blocking()

    assert sorted(processed_urls) == [
        "https://example.com/p/1",
        "https://example.com/p/2",
    ]
    assert src.task_counts()["succeeded"] == 1
    assert src.task_counts()["doing"] == 0
    assert src.task_counts()["todo"] == 0
    assert dstore_surv.count_active_dispatches(run_id) == 0


def test_sk03b_partial_dispatch_sigkill_fast_same_lease_recovery(local_redis_sigkill):
    """
    Crash right after R1 enqueue while the original task lease is STILL active;
    restarted survivor process with same run_id resumes unfinished TaskDispatch
    directly via recover_unfinished_dispatches() and completes R1 + R2 under original token.
    """
    port, client = local_redis_sigkill
    client.flushdb()

    task_key = "sk03b:tasks"
    queue_ns = "sk03b_queue"
    run_id = "run_sk03b_fast"

    src = RedisTaskSource(task_key, redis_client=client, lease_seconds=30.0, max_attempts=3)
    src.add_tasks([{"id": "t_fast", "url": "https://example.com/fast"}])

    crash_script = f"""
import time, redis
from strider import BaseParser, Request
from strider.core.runtime import RuntimeConfig
from strider.core.serialization import ParserRegistry
from strider.core.task_dispatch import RedisTaskDispatchStore
from strider.core.task_runtime import RedisTaskSource, TaskBatchRunner
from strider.queue.redis_lease import RedisLeaseQueue

class PartialCrashQueue(RedisLeaseQueue):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._enqueued = 0

    def enqueue(self, request_id, payload_json, **kwargs):
        self._enqueued += 1
        if self._enqueued == 2:
            print("READY_TO_KILL", flush=True)
            time.sleep(30)
        return super().enqueue(request_id, payload_json, **kwargs)

class FastTwoReqParser(BaseParser):
    def start_requests(self, task):
        yield Request(task["url"] + "/1")
        yield Request(task["url"] + "/2")

    def parse(self, request, response):
        return []

r = redis.Redis(host="127.0.0.1", port={port}, decode_responses=True)
src = RedisTaskSource({task_key!r}, redis_client=r, lease_seconds=30.0, max_attempts=3)
dstore = RedisTaskDispatchStore({task_key!r}, redis_client=r)
q = PartialCrashQueue({queue_ns!r}, redis_client=r)
runner = TaskBatchRunner(
    RuntimeConfig(spider_name="sk03b_fast", thread_count=1),
    parser_registry=ParserRegistry([FastTwoReqParser()]),
    task_source=src,
    dispatch_store=dstore,
    queue=q,
    run_id={run_id!r},
    pipelines=[],
)
rec = src.claim_tasks(limit=1, owner_id="crash_proc")[0]
runner._dispatch_task_record(rec)
"""
    proc = subprocess.Popen(
        [sys.executable, "-c", crash_script],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        marker = proc.stdout.readline().strip()
        assert marker == "READY_TO_KILL", f"Unexpected marker={marker!r} stderr={proc.stderr.read()!r}"
        os.kill(proc.pid, signal.SIGKILL)
        assert proc.wait(timeout=5) == -signal.SIGKILL
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)

    q_surv = RedisLeaseQueue(queue_ns, redis_client=client)
    dstore_surv = RedisTaskDispatchStore(task_key, redis_client=client)
    assert q_surv.stats().ready == 1
    assert src.task_counts()["doing"] == 1

    processed_urls = []

    class StubDL:
        manages_transport_defaults = True

        def open(self, ctx=None):
            pass

        def download(self, request):
            return Response(url=request.url, status_code=200, content=b"ok")

        def close(self, response=None):
            pass

    class FastTwoReqParser(BaseParser):
        def start_requests(self, task):
            yield Request(task["url"] + "/1")
            yield Request(task["url"] + "/2")

        def parse(self, request, response):
            processed_urls.append(request.url)

    survivor = TaskBatchRunner(
        RuntimeConfig(spider_name="sk03b_fast", thread_count=2),
        parser_registry=ParserRegistry([FastTwoReqParser()]),
        task_source=src,
        dispatch_store=dstore_surv,
        queue=q_surv,
        run_id=run_id,
        pipelines=[],
        downloader_factory=lambda use_session: StubDL(),
        check_task_interval=0.01,
    )
    survivor.run_blocking()

    assert sorted(processed_urls) == [
        "https://example.com/fast/1",
        "https://example.com/fast/2",
    ]
    assert src.task_counts()["succeeded"] == 1
    assert src.task_counts()["doing"] == 0
    assert dstore_surv.count_active_dispatches(run_id) == 0
