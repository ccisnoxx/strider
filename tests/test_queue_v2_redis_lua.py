# -*- coding: utf-8 -*-
"""Tests for P1-2: Queue V2 Lease Token state machine against REAL Redis 8 + Lua scripts."""

from concurrent.futures import ThreadPoolExecutor
import shutil
import socket
import subprocess
import tempfile
import time

import pytest
import redis

from feapder import Request
from feapder.core.base_parser import BaseParser
from feapder.core.serialization import ParserRegistry
from feapder.queue import (
    InMemoryLeaseQueue,
    LeaseRenewer,
    QueueConnectionError,
    RedisLeaseQueue,
)


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(scope="module")
def redis_instance():
    redis_bin = shutil.which("redis-server")
    if not redis_bin:
        pytest.skip("redis-server not available in PATH")

    port = _find_free_port()
    tmp_dir = tempfile.mkdtemp(prefix="feapder_redis_test_")
    proc = subprocess.Popen(
        [
            redis_bin,
            "--bind",
            "127.0.0.1",
            "--port",
            str(port),
            "--save",
            "",
            "--appendonly",
            "no",
            "--dir",
            tmp_dir,
            "--loglevel",
            "warning",
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
    )

    client = redis.Redis(host="127.0.0.1", port=port, decode_responses=True)
    deadline = time.time() + 5.0
    while time.time() < deadline:
        try:
            if client.ping():
                break
        except redis.exceptions.RedisError:
            time.sleep(0.05)
    else:
        proc.terminate()
        pytest.fail("Local redis-server failed to start in time")

    try:
        yield port, client
    finally:
        client.close()
        proc.terminate()
        try:
            proc.wait(timeout=3.0)
        except subprocess.TimeoutExpired:
            proc.kill()
        shutil.rmtree(tmp_dir, ignore_errors=True)


class FakeClock:
    def __init__(self, start: float = 1_800_000_000.0):
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


@pytest.fixture(params=["redis", "memory"])
def queue_backend(request, redis_instance):
    clock = FakeClock()
    if request.param == "redis":
        port, client = redis_instance
        client.flushdb()
        q = RedisLeaseQueue(
            queue_id="product_spider",
            host="127.0.0.1",
            port=port,
            clock=clock,
        )
        try:
            yield q, clock
        finally:
            q.close()
    else:
        yield InMemoryLeaseQueue(clock=clock), clock


def test_redis_cluster_single_hash_tag_keys(redis_instance):
    port, _ = redis_instance
    q = RedisLeaseQueue("product_spider", host="127.0.0.1", port=port)
    try:
        all_keys = [
            q.key_ready,
            q.key_delayed,
            q.key_processing,
            q.key_payload,
            q.key_lease,
            q.key_meta,
            q.key_dead,
        ]
        assert all("{product_spider}" in key for key in all_keys)
    finally:
        q.close()


def test_two_workers_cannot_claim_same_task_concurrently(queue_backend):
    q, _ = queue_backend
    for i in range(10):
        assert q.enqueue(f"req_{i}", f'{{"i":{i}}}', priority=100 + i) is True

    # Duplicate active request_id is rejected idempotently
    assert q.enqueue("req_0", '{"i":0}', priority=100) is False

    def claim_worker(worker_idx):
        return q.claim(f"worker_{worker_idx}", lease_seconds=60.0, count=2)

    with ThreadPoolExecutor(max_workers=16) as pool:
        batches = list(pool.map(claim_worker, range(16)))

    claimed = [lease for batch in batches for lease in batch]
    claimed_ids = [lease.request_id for lease in claimed]
    claimed_tokens = [lease.lease_token for lease in claimed]

    assert len(claimed_ids) == 10
    assert len(set(claimed_ids)) == 10
    assert len(set(claimed_tokens)) == 10
    assert q.stats().processing == 10
    assert q.stats().ready == 0


def test_renew_prevents_reap_and_stale_ack_is_rejected(queue_backend):
    q, clock = queue_backend
    q.enqueue("req_long", '{"url":"https://example.com/slow"}', priority=50, max_retries=3)

    # Worker A claims task with 30s lease
    leases_a = q.claim("worker_A", lease_seconds=30.0, count=1)
    assert len(leases_a) == 1
    lease_a = leases_a[0]
    assert lease_a.attempt == 1

    # At t+20s Worker A renews for another 30s (expires at t+50s)
    clock.advance(20.0)
    assert q.renew(lease_a.request_id, lease_a.lease_token, lease_seconds=30.0) is True

    # At t+35s (past original t+30s expiry), reaper MUST NOT reclaim renewed task
    clock.advance(15.0)
    assert q.reap_expired() == (0, 0)
    assert q.stats().processing == 1

    # Now Worker A hangs past t+50s -> reaper reclaims task at t+55s
    clock.advance(20.0)
    assert q.reap_expired() == (1, 0)
    assert q.stats().ready == 1
    assert q.stats().processing == 0

    # Worker B reclaims task with a NEW lease_token and attempt=2, preserving priority=50
    leases_b = q.claim("worker_B", lease_seconds=30.0, count=1)
    assert len(leases_b) == 1
    lease_b = leases_b[0]
    assert lease_b.attempt == 2
    assert lease_b.priority == 50
    assert lease_b.lease_token != lease_a.lease_token

    # Stale Worker A calls ack / renew / nack with token-A -> ALL MUST FAIL
    assert q.ack(lease_a.request_id, lease_a.lease_token) is False
    assert q.renew(lease_a.request_id, lease_a.lease_token, lease_seconds=30.0) is False
    assert q.nack(lease_a.request_id, lease_a.lease_token, error="stale") == 0

    # Worker B's lease and payload remain intact and Worker B acks cleanly
    assert q.stats().processing == 1
    assert q.ack(lease_b.request_id, lease_b.lease_token) is True
    assert q.stats().active == 0


def test_nack_delayed_priority_and_dead_letter_after_max_retries(queue_backend):
    q, clock = queue_backend
    q.enqueue("req_low", '{"p":300}', priority=300, max_retries=1)
    q.enqueue("req_high", '{"p":10}', priority=10, max_retries=1)

    # Priority 10 claimed before 300
    first = q.claim("w1", lease_seconds=30.0, count=1)[0]
    assert first.request_id == "req_high"
    assert first.attempt == 1

    # Nack with 10s delay -> enters DELAYED (not claimable yet)
    assert q.nack("req_high", first.lease_token, delay_seconds=10.0, error="503") == 1
    assert q.stats().delayed == 1

    # Advance 11s -> promoted back to READY with original priority 10 (beats req_low=300)
    clock.advance(11.0)
    second = q.claim("w2", lease_seconds=30.0, count=1)[0]
    assert second.request_id == "req_high"
    assert second.attempt == 2  # exceeds max_retries=1 on next failure

    # Second failure exceeds max_retries -> moves to DEAD letter queue
    assert q.nack("req_high", second.lease_token, delay_seconds=5.0, error="still 503") == 2
    assert q.stats().dead == 1
    dead = q.get_dead_letters()
    assert len(dead) == 1
    assert dead[0].request_id == "req_high"
    assert dead[0].attempts == 2
    assert dead[0].last_error == "still 503"
    assert dead[0].payload == '{"p":10}'


def test_new_worker_startup_never_affects_in_flight_tasks(redis_instance):
    port, client = redis_instance
    client.flushdb()
    clock = FakeClock()

    q_a = RedisLeaseQueue("startup_iso", host="127.0.0.1", port=port, clock=clock)
    q_a.enqueue("req_inflight", '{"v":1}', priority=100)
    lease_a = q_a.claim("worker_A", lease_seconds=60.0, count=1)[0]

    # New worker creates its own RedisLeaseQueue instance on the same queue_id
    q_b = RedisLeaseQueue("startup_iso", host="127.0.0.1", port=port, clock=clock)
    assert q_b.claim("worker_B", lease_seconds=60.0, count=5) == []
    assert q_a.ack(lease_a.request_id, lease_a.lease_token) is True

    q_a.close()
    q_b.close()


def test_lease_renewer_marks_stale_on_lost_lease(redis_instance):
    port, client = redis_instance
    client.flushdb()
    q = RedisLeaseQueue("renewer_test", host="127.0.0.1", port=port)
    try:
        q.enqueue("req_r1", '{"x":1}', priority=100)
        lease = q.claim("w1", lease_seconds=2.0, count=1)[0]

        stale_events = []
        with LeaseRenewer(
            q,
            lease,
            lease_seconds=2.0,
            interval_seconds=0.05,
            on_stale=lambda l: stale_events.append(l.request_id),
        ) as renewer:
            time.sleep(0.15)
            assert renewer.renew_count >= 1
            assert lease.is_stale is False

            # Simulate lease lost (e.g. forcibly acked/cleared externally)
            assert q.ack(lease.request_id, lease.lease_token) is True
            deadline = time.time() + 1.0
            while not lease.is_stale and time.time() < deadline:
                time.sleep(0.02)
            assert lease.is_stale is True
            assert stale_events == ["req_r1"]
    finally:
        q.close()


def test_redis_disconnect_raises_queue_connection_error_without_dropping_tasks(redis_instance):
    port, client = redis_instance
    client.flushdb()
    q = RedisLeaseQueue("disconnect_test", host="127.0.0.1", port=port)
    try:
        q.enqueue("req_persist", '{"ok":true}', priority=100)
        lease = q.claim("w1", lease_seconds=60.0, count=1)[0]

        # Simulate brief Redis disconnect on a broken endpoint
        broken_q = RedisLeaseQueue(
            "disconnect_test",
            host="127.0.0.1",
            port=_find_free_port(),
            socket_connect_timeout=0.2,
            socket_timeout=0.2,
        )
        try:
            with pytest.raises(QueueConnectionError):
                broken_q.ack(lease.request_id, lease.lease_token)
        finally:
            broken_q.close()

        # Original task is still safely in processing on the real Redis server
        assert q.stats().processing == 1
        assert q.ack(lease.request_id, lease.lease_token) is True
        assert q.stats().active == 0
    finally:
        q.close()


def test_enqueue_and_claim_requests_with_schema_v2(redis_instance):
    port, client = redis_instance
    client.flushdb()

    class MyParser(BaseParser):
        def parse_item(self, request, response):
            return []

    parser = MyParser()
    registry = ParserRegistry([parser])
    q = RedisLeaseQueue("req_v2_test", host="127.0.0.1", port=port)
    try:
        req = Request(
            "https://example.com/p/1",
            parser_name=parser.name,
            callback=parser.parse_item,
            client_profile="chrome152",
            session_scope="s1",
            item_id=77,
        )
        req_id = q.enqueue_request(req, run_id="run_9")
        claimed = q.claim_requests("w1", parser_registry=registry)
        assert len(claimed) == 1
        lease, restored_req = claimed[0]
        assert lease.request_id == req_id
        assert restored_req.url == "https://example.com/p/1"
        assert restored_req.callback == "parse_item"
        assert restored_req.client_profile == "chrome152"
        assert restored_req.item_id == 77
        assert q.ack(lease.request_id, lease.lease_token) is True
    finally:
        q.close()
