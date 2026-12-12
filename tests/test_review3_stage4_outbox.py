"""F2: deferred-child activity index, old-data backfill and real Redis timing."""
import shutil
import socket
import statistics
import subprocess
import time
import uuid

import pytest
import redis

from strider.core.events import (
    InMemoryEventOutboxStore, PostCommitEvent, RedisEventOutboxStore, RuntimeEvent,
)


@pytest.fixture(scope="module")
def isolated_redis(tmp_path_factory):
    executable = shutil.which("redis-server")
    if not executable:
        pytest.skip("redis-server not installed")
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    process = subprocess.Popen(
        [executable, "--bind", "127.0.0.1", "--port", str(port), "--save", "",
         "--appendonly", "no", "--dir", str(tmp_path_factory.mktemp("outbox"))],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    client = redis.Redis(host="127.0.0.1", port=port, decode_responses=True)
    try:
        for _ in range(100):
            try:
                client.ping()
                break
            except redis.ConnectionError:
                time.sleep(0.02)
        else:
            raise RuntimeError("isolated Redis failed to start")
        yield client
    finally:
        client.close()
        process.terminate()
        process.wait(timeout=3)


def deferred(eid, attempts=3):
    return RuntimeEvent("deferred_child", "publish", {"child_id": eid},
                        event_id=eid, idempotency_key=eid, max_attempts=attempts)


def store(client):
    return RedisEventOutboxStore(f"r3_{uuid.uuid4().hex}", redis_client=client)


@pytest.mark.parametrize("backend", ["memory", "redis"])
def test_f2_activity_contract_through_retry_terminal_replay_and_purge(backend, isolated_redis):
    box = InMemoryEventOutboxStore() if backend == "memory" else store(isolated_redis)
    assert not box.has_active_event_type("deferred_child")
    # Payload text must not be mistaken for the actual event type.
    ordinary = PostCommitEvent("ordinary", {"text": "deferred_child"}, event_id="ordinary")
    box.stage_events([ordinary])
    assert not box.has_active_event_type("deferred_child")
    ordinary_rec = box.claim_events(worker_id="w")[0]
    assert box.ack_event(ordinary_rec.event.event_id, ordinary_rec.lease_token)
    event = deferred("d")
    box.stage_events([event, event])
    assert box.has_active_event_type("deferred_child")
    rec = box.claim_events(worker_id="w")[0]
    assert box.has_active_event_type("deferred_child")
    assert box.nack_event("d", "stale", force_dead=True) == 0
    assert box.has_active_event_type("deferred_child")
    assert box.nack_event("d", rec.lease_token, delay_seconds=0, consume_attempt=False) == 1
    assert box.has_active_event_type("deferred_child")
    rec = box.claim_events(worker_id="w")[0]
    assert box.nack_event("d", rec.lease_token, force_dead=True) == 2
    assert not box.has_active_event_type("deferred_child")
    assert box.replay_dead_event("d")
    assert box.has_active_event_type("deferred_child")
    rec = box.claim_events(worker_id="w")[0]
    assert box.ack_event("d", rec.lease_token)
    assert not box.has_active_event_type("deferred_child")
    box.purge_terminal_events(succeeded_max_age_seconds=0, dead_max_age_seconds=0)
    assert not box.has_active_event_type("deferred_child")
    box.stage_events([deferred("new")])
    assert box.has_active_event_type("deferred_child")


def test_f2_legacy_pending_and_leased_backfill_and_expiry(isolated_redis):
    box = store(isolated_redis)
    box.stage_events([deferred("leased", attempts=1), deferred("pending")])
    box.claim_events(worker_id="w", limit=1, lease_seconds=0.05)
    # No marker exists in an old persisted queue; first read atomically backfills both inventories.
    isolated_redis.delete(box.key_deferred_active)
    assert box.has_active_event_type("deferred_child")
    assert isolated_redis.scard(box.key_deferred_active) == 3
    time.sleep(0.07)
    assert box.reap_expired(retry_delay_seconds=0) == (0, 1)
    assert box.has_active_event_type("deferred_child")
    rec = box.claim_events(worker_id="w", limit=1)[0]
    assert box.ack_event(rec.event.event_id, rec.lease_token)
    assert not box.has_active_event_type("deferred_child")
    # Rebuild also works when only terminal history remains.
    isolated_redis.delete(box.key_deferred_active)
    assert not box.has_active_event_type("deferred_child")


@pytest.mark.parametrize("count", [100, 1000, 10000, 50000])
def test_f2_indexed_absence_does_not_scan_backlog(isolated_redis, count):
    box = store(isolated_redis)
    for offset in range(0, count, 1000):
        box.stage_events([PostCommitEvent("ordinary", {"i": i}, event_id=f"e{i}")
                          for i in range(offset, min(offset + 1000, count))])
    assert not box.has_active_event_type("deferred_child")
    # Redis command counters establish O(1) inventory work, not machine-specific latency limits.
    before = isolated_redis.info("commandstats")
    timings = []
    for _ in range(20):
        started = time.perf_counter()
        assert not box.has_active_event_type("deferred_child")
        timings.append((time.perf_counter() - started) * 1000)
    after = isolated_redis.info("commandstats")
    for command in ("cmdstat_zrange", "cmdstat_hget"):
        assert after.get(command, {}).get("calls", 0) == before.get(command, {}).get("calls", 0)
    print(f"{count:,} pending, indexed absence median={statistics.median(timings):.3f}ms, "
          f"max={max(timings):.3f}ms")
