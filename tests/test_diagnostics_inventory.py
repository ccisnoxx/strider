"""Console F05 的行为合同。progress_client 同时适用于单机和三主 Cluster。"""
from contextlib import contextmanager
import shutil
import subprocess
import sys
import tempfile
import time
from unittest.mock import patch
from uuid import uuid4

import pytest
import redis

from review6_cutover import prior6  # noqa: F401
from test_review7_progress import progress_client, queue_redis  # noqa: F401
from strider.core.events import InMemoryEventOutboxStore, RedisEventOutboxStore, RuntimeEvent
from strider.diagnostics import InventoryUnavailable, event_inventory, queue_inventory
from strider.queue.base import InMemoryLeaseQueue, QueueGovernanceConfig, UncertaintyRecord
from strider.queue.partitioned import PartitionedQueueBackend
from strider.queue.redis_lease import RedisLeaseQueue


def name():
    return "f05:" + uuid4().hex


def queue_for(client, ns, partitioned, *, bands=True, **options):
    config = QueueGovernanceConfig(**options)
    if partitioned:
        return PartitionedQueueBackend.redis(ns, redis_client=client, num_partitions=2,
                                             enable_priority_fairness=bands, governance=config)
    return RedisLeaseQueue(ns, redis_client=client, governance=config)


def publish(view, n=1):
    events = [RuntimeEvent("post_commit", "test", payload={}, idempotency_key=name(),
                           event_id=name()) for _ in range(n)]
    assert view.stage_events(events)[0] == n


def take(q, rid="x", **options):
    assert q.enqueue(rid, "{}", **options)
    lease, = q.claim("worker")
    assert lease.request_id == rid
    return lease.lease_token


@pytest.mark.parametrize("partitioned", [False, True])
@pytest.mark.parametrize("state", ["ready", "delayed", "processing", "dead", "uncertain", "completed"])
def test_physical_state_and_missing_group(progress_client, partitioned, state):
    ns = name()
    q = queue_for(progress_client, ns, partitioned)
    empty = queue_inventory(q)
    assert not any(empty.values())
    assert empty.scope.namespace == ns and empty.scope.runtime_run_id is None
    assert "tombstone_evictions" not in empty
    with pytest.raises(InventoryUnavailable, match="counter_missing"):
        empty.require("tombstone_evictions")
    if state in ("ready", "delayed"):
        assert q.enqueue("x", "{}", delay_seconds=600 if state == "delayed" else 0)
    else:
        token = take(q)
        if state == "dead":
            assert q.nack("x", token, force_dead=True) == 2
        elif state == "uncertain":
            assert q.record_uncertainty("x", token, UncertaintyRecord("r", "x", "pipe", "key", "t", "d", "timeout"))
        elif state == "completed":
            assert q.ack("x", token)
    result = queue_inventory(queue_for(progress_client, ns, partitioned), expected_scope=empty.scope)
    for key in ("ready", "delayed", "processing", "completed", "dead", "uncertain", "staged"):
        assert result.require(key) == int(state == key)
    assert result["failure_receipts"] == int(state in ("dead", "uncertain"))
    assert all(type(v) is int and v >= 0 for v in result.values())
    assert "cooperative_acks" not in result
    with pytest.raises(InventoryUnavailable, match="F02"):
        result.require("cooperative_acks")
    if partitioned:
        assert result["coordinator_active"] == int(state in ("ready", "delayed", "processing"))
        assert result["reserved"] == 0 and len(result.scope.sources) == 5
    assert not any(queue_inventory(queue_for(progress_client, name(), partitioned)).values())


@pytest.mark.parametrize("partitioned", [False, True])
def test_more_than_one_page_and_tombstone_evidence(progress_client, partitioned):
    q = queue_for(progress_client, name(), partitioned, bands=False, max_completed_tombstones=102)
    for i in range(104):
        assert q.enqueue(str(i), "{}")
    assert queue_inventory(q)["ready"] == 104
    for i in range(104):
        lease, = q.claim("w")
        assert q.ack(lease.request_id, lease.lease_token)
        if i == 101:
            before = queue_inventory(q)
            assert before["completed"] == 102 and before.require("tombstone_evictions") == 0
    after = queue_inventory(q)
    assert after["completed"] == 102 and after["tombstone_evictions"] == 2
    assert after["pending_acks"] == 0
    owner = q.coordinator if partitioned else q
    assert progress_client.zcard(owner.key_completed) == after["completed"]
    assert progress_client.delete(owner.key_tombstone_evictions)
    assert q.ack("next", take(q, "next"))
    lost = queue_inventory(q)
    assert "tombstone_evictions" not in lost and lost.missing["tombstone_evictions"] == "counter_missing"
    for bad in ("-2", "00", "9223372036854775808"):
        progress_client.set(owner.key_tombstone_evictions, bad)
        with pytest.raises(InventoryUnavailable, match="invalid_counter"):
            queue_inventory(q)


@pytest.mark.parametrize("partitioned", [False, True])
def test_ttl_is_not_capacity_eviction(progress_client, partitioned):
    q = queue_for(progress_client, name(), partitioned, completed_tombstone_ttl_seconds=0.15)
    assert q.ack("x", take(q))
    owner = q.coordinator if partitioned else q
    assert queue_inventory(q)["completed"] == 1
    deadline = time.monotonic() + 3
    while progress_client.exists(owner.key_completed):
        assert time.monotonic() < deadline
        time.sleep(0.01)
    result = queue_inventory(q)
    assert result["completed"] == result["tombstone_evictions"] == 0


@pytest.mark.parametrize("point", ["staged", "ack", "tree"])
def test_interrupted_publication_has_separate_obligations(progress_client, point):
    q = queue_for(progress_client, name(), True, bands=False)

    class Stopped(BaseException):
        pass

    if point == "staged":
        with patch.object(q.coordinator, "confirm_published", side_effect=Stopped), pytest.raises(Stopped):
            q.enqueue("x", "{}")
    else:
        token = take(q, _root_identity="tree")
        method = "_confirm_shard_ack" if point == "ack" else "_consume_shard_ack"
        with patch.object(q, method, side_effect=Stopped), pytest.raises(Stopped):
            q.ack("x", token)
    result = queue_inventory(q)
    assert result["staged"] == result["reserved"] == int(point == "staged")
    assert result["pending_acks"] == int(point != "staged")
    assert result["pending_root_acks"] == result["completed"] == int(point == "tree")
    assert result["coordinator_active"] == int(point != "tree")
    assert queue_inventory(q) == result


def test_tree_ack_without_tombstone(progress_client):
    q = queue_for(progress_client, name(), False, completed_tombstone_ttl_seconds=None)
    assert q.ack("x", take(q, _root_identity="tree"))
    result = queue_inventory(q)
    assert result["completed"] == 0 and result["pending_acks"] == 0
    assert result["pending_root_acks"] == 1 and "tombstone_evictions" not in result
    q.release_root_ack("x", "tree")
    assert queue_inventory(q)["pending_root_acks"] == 0


@pytest.mark.parametrize("partitioned", [False, True])
def test_broken_index_never_returns_partial_totals(progress_client, partitioned):
    q = queue_for(progress_client, name(), partitioned)
    assert q.enqueue("x", "{}")
    shard = q._all_shards[-1] if partitioned else q
    progress_client.set(shard.key_staged, "wrong type")
    with pytest.raises(InventoryUnavailable, match="redis_read_failed") as err:
        queue_inventory(q)
    assert isinstance(err.value.__cause__, redis.ResponseError)
    progress_client.delete(shard.key_staged)
    for shard in q._all_shards if partitioned else [q]:
        progress_client.delete(shard.key_payload)
    with pytest.raises(InventoryUnavailable, match="queue_index_mismatch"):
        queue_inventory(q)


def test_mismatched_topology_and_coordinator_rejected(progress_client):
    ns = name()
    q = queue_for(progress_client, ns, True)
    expected = queue_inventory(q).scope
    other = queue_for(progress_client, ns, True, bands=False)
    with pytest.raises(InventoryUnavailable, match="scope_changed"):
        queue_inventory(other, expected_scope=expected)
    with patch.object(q, "_all_shards", q._all_shards[:-1]), pytest.raises(InventoryUnavailable, match="topology"):
        queue_inventory(q)
    assert q.enqueue("x", "{}")
    assert progress_client.delete(q.coordinator.key_active)
    with pytest.raises(InventoryUnavailable, match="active_index_mismatch"):
        queue_inventory(q)


@pytest.mark.parametrize("memory", [False, True])
def test_event_scope_lifecycle_and_busy(progress_client, memory):
    box = InMemoryEventOutboxStore() if memory else RedisEventOutboxStore(name(), redis_client=progress_client)
    a, b = box.for_run("甲"), box.for_run("甲:2")
    publish(a, 3)
    publish(b, 102)
    first, = a.claim_events(worker_id="w", limit=1)
    result = event_inventory(a)
    assert result == dict(pending=2, leased=1, succeeded=0, dead=0)
    assert result.scope.runtime_run_id == "甲" and not result.missing
    assert result == event_inventory(box, runtime_run_id="甲", expected_scope=result.scope) == a.stats()
    assert event_inventory(box)["pending"] == 104 and event_inventory(b)["pending"] == 102
    assert event_inventory(box).scope.runtime_run_id is None
    with pytest.raises(InventoryUnavailable, match="scope_changed"):
        event_inventory(box, expected_scope=result.scope)
    for run in ("", False, "甲:2"):
        with pytest.raises(InventoryUnavailable, match="invalid_run_binding"):
            event_inventory(a, runtime_run_id=run)
    assert a.ack_event(first.event.event_id, first.lease_token)
    second, third = a.claim_events(worker_id="w")
    assert a.nack_event(second.event.event_id, second.lease_token, force_dead=True) == 2
    assert a.nack_event(third.event.event_id, third.lease_token, delay_seconds=600) == 1
    assert a.due_pending_count() == 0
    assert event_inventory(a) == dict(pending=1, leased=0, succeeded=1, dead=1)
    assert event_inventory(b)["pending"] == 102
    if not memory:
        empty = RedisEventOutboxStore(name(), redis_client=progress_client)
        assert not any(event_inventory(empty).values())
        assert event_inventory(empty).scope.namespace != result.scope.namespace


@pytest.mark.parametrize("terminal", ["succeeded", "dead"])
def test_event_terminal_only_then_purge(progress_client, terminal):
    box = RedisEventOutboxStore(name(), redis_client=progress_client)
    view = box.for_run("r")
    publish(view)
    row, = view.claim_events(worker_id="w")
    if terminal == "succeeded":
        assert view.ack_event(row.event.event_id, row.lease_token)
    else:
        assert view.nack_event(row.event.event_id, row.lease_token, force_dead=True) == 2
    result = event_inventory(view)
    assert result[terminal] == sum(result.values()) == 1
    assert view.purge_terminal_events(succeeded_max_age_seconds=0, dead_max_age_seconds=0)[terminal] == 1
    assert not any(event_inventory(view).values())


def test_cold_or_broken_index_cannot_claim_empty_run(progress_client):
    box = RedisEventOutboxStore(name(), redis_client=progress_client)
    with pytest.raises(InventoryUnavailable, match="run_index_unverified"):
        event_inventory(box, runtime_run_id="r")
    assert not progress_client.exists(box.key_run_index)
    bound = box.for_run("r")
    publish(bound)
    progress_client.zrem(box.key_run_index, "!checked-v2")
    with pytest.raises(InventoryUnavailable, match="run_index_unverified"):
        event_inventory(bound)
    assert progress_client.zscore(box.key_run_index, "!checked-v2") is None
    assert event_inventory(box)["pending"] == 1
    box.rebuild_run_index()
    assert event_inventory(bound)["pending"] == 1
    progress_client.delete(box.key_meta)
    with pytest.raises(InventoryUnavailable, match="event_index_mismatch"):
        event_inventory(bound)


def test_memory_queue_and_unsupported_readers():
    q = InMemoryLeaseQueue()
    result = queue_inventory(q)
    assert not any(result.values()) and result["tombstone_evictions"] == 0
    take(q)
    assert queue_inventory(q, expected_scope=result.scope)["processing"] == 1
    with pytest.raises(InventoryUnavailable, match="scope_changed"):
        queue_inventory(InMemoryLeaseQueue(), expected_scope=result.scope)
    for reader in (queue_inventory, event_inventory):
        with pytest.raises(InventoryUnavailable, match="unsupported_backend"):
            reader(object())

def snapshot(client):
    """只对测试独占实例核对所有键内容及写入次数。"""
    data = {key: client.dump(key) for key in client.scan_iter()}
    writes = client.info("persistence")["rdb_changes_since_last_save"]
    commands = client.info("commandstats")
    return data, writes, {k: v["calls"] for k, v in commands.items()}


@pytest.mark.parametrize("partitioned", [False, True])
def test_read_only_and_expired_leases(queue_redis, partitioned):
    ns = name()
    q = queue_for(queue_redis, ns, partitioned)
    assert q.enqueue("lease", "{}") and q.claim("w", lease_seconds=0.02)
    assert q.enqueue("due", "{}", delay_seconds=0.02)
    box = RedisEventOutboxStore(ns, redis_client=queue_redis)
    a = box.for_run("a")
    publish(a)
    assert a.claim_events(worker_id="worker", limit=1, lease_seconds=0.02)
    time.sleep(0.05)
    content, writes, commands = snapshot(queue_redis)
    result = queue_inventory(q)
    assert result["delayed"] == result["processing"] == 1 and result["ready"] == 0
    assert event_inventory(box)["leased"] == event_inventory(a)["leased"] == 1
    after, end, actual = snapshot(queue_redis)
    assert (content, writes) == (after, end)
    changed = {k.removeprefix("cmdstat_") for k, n in actual.items() if n != commands.get(k)}
    assert changed <= {"info", "scan", "dump", "multi", "exec", "zcard", "hlen", "get",
                       "zscore", "scard", "zlexcount", "zrangebylex", "zcount"}


@contextmanager
def local_redis(directory, *options):
    """测试独占的可重启数据目录，显式 SAVE 决定恢复到哪个快照。"""
    with tempfile.TemporaryDirectory(dir="/tmp") as short:
        with server_at(directory, short + "/r.sock", *options) as client:
            yield client


@contextmanager
def server_at(directory, path, *options):
    server = subprocess.Popen(["redis-server", "--port", "0", "--unixsocket", path,
                               "--dir", str(directory), "--save", "", "--appendonly", "no", *options],
                              stdout=subprocess.DEVNULL)
    try:
        with redis.Redis(unix_socket_path=path, decode_responses=True,
                         retry=redis.retry.Retry(redis.backoff.NoBackoff(), 0)) as client:
            deadline = time.monotonic() + 5
            while True:
                try:
                    if client.ping():
                        break
                except redis.ConnectionError:
                    assert server.poll() is None and time.monotonic() < deadline
                    time.sleep(0.01)
            yield client
    finally:
        if server.poll() is None:
            server.terminate()
        server.wait(timeout=5)


@pytest.mark.parametrize("partitioned", [False, True])
def test_restart_disconnect_and_old_backup(tmp_path, partitioned):
    ns = name()
    with local_redis(tmp_path) as client:
        q = queue_for(client, ns, partitioned)
        box = RedisEventOutboxStore(ns, redis_client=client)
        view = box.for_run("r")
        assert q.ack("x", take(q))
        assert client.save()
        shutil.copyfile(tmp_path / "dump.rdb", tmp_path / "old.rdb")
        assert q.record_uncertainty("y", take(q, "y"), UncertaintyRecord("r", "y", "p", "k", "t", "d", "timeout"))
        publish(view, 3)
        assert view.claim_events(worker_id="w", limit=1)
        current_q, current_e = queue_inventory(q), event_inventory(view)
        assert current_q["uncertain"] == current_q["failure_receipts"] == 1
        assert current_e["leased"] == 1 and current_e["pending"] == 2
        assert client.save()
    for read, target in ((queue_inventory, q), (event_inventory, view)):
        with pytest.raises(InventoryUnavailable, match="redis_read_failed") as error:
            read(target)
        assert isinstance(error.value.__cause__, redis.ConnectionError)
    for rollback in (False, True):
        if rollback:
            shutil.copyfile(tmp_path / "old.rdb", tmp_path / "dump.rdb")
        with local_redis(tmp_path) as client:
            q = queue_for(client, ns, partitioned)
            box = RedisEventOutboxStore(ns, redis_client=client)
            with pytest.raises(InventoryUnavailable, match="scope_changed"):
                queue_inventory(q, expected_scope=current_q.scope)
            with pytest.raises(InventoryUnavailable, match="scope_changed"):
                event_inventory(box, runtime_run_id="r", expected_scope=current_e.scope)
            restored_q = queue_inventory(q)
            restored_e = event_inventory(box, runtime_run_id="r")
            if not rollback:
                assert restored_q == current_q and restored_e == current_e
            else:
                assert restored_q["uncertain"] == 0 and not any(restored_e.values())
                assert "cooperative_acks" not in restored_q


def test_other_database_on_same_process(queue_redis):
    ns = name()
    q = queue_for(queue_redis, ns, False)
    assert q.enqueue("x", "{}")
    expected = queue_inventory(q).scope
    port = queue_redis.connection_pool.connection_kwargs["port"]
    with redis.Redis(host="127.0.0.1", port=port, db=1) as other:
        with pytest.raises(InventoryUnavailable, match="scope_changed"):
            queue_inventory(queue_for(other, ns, False), expected_scope=expected)


def test_failed_event_read_is_not_empty(progress_client):
    box = RedisEventOutboxStore(name(), redis_client=progress_client)
    progress_client.set(box.key_leased, "broken")
    with pytest.raises(InventoryUnavailable, match="redis_read_failed"):
        event_inventory(box)


@pytest.mark.parametrize("partitioned", [False, True])
def test_prior_failures_do_not_disappear_on_reuse(progress_client, partitioned):
    q = queue_for(progress_client, name(), partitioned)
    assert q.nack("x", take(q), force_dead=True) == 2
    assert q.delete_dead_letter("x")
    assert queue_inventory(q)["failure_receipts"] == 1
    assert q.enqueue("x", "{}")
    after = queue_inventory(q)
    assert after["failure_receipts"] == 0 and after["prior_failures"] == 1

def test_counter_loss_before_administrative_completion(progress_client):
    q = queue_for(progress_client, name(), False, max_completed_tombstones=1)
    assert q.ack("a", take(q, "a"))
    assert q.record_uncertainty("b", take(q, "b"), UncertaintyRecord("r", "b", "p", "k", "t", "d", "timeout"))
    assert progress_client.delete(q.key_tombstone_evictions)
    assert q.resolve_uncertainty("b", action="mark_completed")
    assert "tombstone_evictions" in queue_inventory(q).missing


@pytest.mark.parametrize("loss", ["one", "all"])
def test_partial_run_index_loss_even_with_verified_markers(progress_client, loss):
    box = RedisEventOutboxStore(name(), redis_client=progress_client)
    a = box.for_run("a")
    publish(a)
    publish(box.for_run("b"))
    keys = progress_client.zrangebylex(box.key_run_index, b"[1:as", b"[1:as\xff")
    assert len(keys) == 1
    if loss == "all":
        keys = progress_client.zrangebylex(box.key_run_index, b"[1:a", b"[1:a\xff")
    assert progress_client.zrem(box.key_run_index, *keys)
    assert a.stats()["pending"] == 0 and event_inventory(box)["pending"] == 2
    with pytest.raises(InventoryUnavailable, match="run_index_mismatch"):
        event_inventory(a)
    box.rebuild_run_index()
    assert event_inventory(a)["pending"] == 1

@pytest.mark.parametrize("partitioned", [False, True])
def test_unavailable_baseline_command_preserves_delivery(tmp_path, partitioned):
    with local_redis(tmp_path, "--rename-command", "MSETNX", "") as client:
        q = queue_for(client, name(), partitioned, max_completed_tombstones=1)
        for rid in ("first", "second"):
            token = take(q, rid)
            assert queue_inventory(q)["processing"] == 1
            assert q.ack(rid, token)
        assert q.stats().completed_tombstone_evictions == 1
        result = queue_inventory(q)
        assert result["completed"] == 1 and "tombstone_evictions" in result.missing


@pytest.mark.parametrize("replace", [False, True])
def test_old_writer_requires_offline_rebuild(prior6, queue_redis, replace):
    ns = name()
    box = RedisEventOutboxStore(ns, redis_client=queue_redis)
    view = box.for_run("r")
    if replace:
        publish(box.for_run("previous"))
    before = event_inventory(view)
    assert before["pending"] == 0
    subprocess.run([sys.executable, "-B", "-I", "-c", """
import sys, redis
sys.path.insert(0, sys.argv[1])
from strider.core.events import RedisEventOutboxStore, RuntimeEvent
with redis.Redis(host='127.0.0.1', port=int(sys.argv[2]), decode_responses=True) as client:
    box = RedisEventOutboxStore(sys.argv[3], redis_client=client)
    assert not hasattr(box, 'key_run_index')
    if sys.argv[4] == 'replace':
        old, = box.claim_events(worker_id='old')
        assert box.ack_event(old.event.event_id, old.lease_token)
        assert box.purge_terminal_events(succeeded_max_age_seconds=0)['succeeded'] == 1
    assert box.stage_events([RuntimeEvent('post_commit', 'test', run_id='r', idempotency_key='k')])[0] == 1
""", str(prior6), str(queue_redis.connection_pool.connection_kwargs["port"]), ns, "replace" if replace else "add"],
                   check=True, cwd=prior6, timeout=30)
    assert event_inventory(box)["pending"] == 1
    if replace:
        # 旧写端等量替换。派生索引仍指向原运行，基数不能证明反向切换已完成。
        assert view.stats()["pending"] == 0 and box.for_run("previous").stats()["pending"] == 1
    else:
        with pytest.raises(InventoryUnavailable, match="run_index_mismatch"):
            event_inventory(view)
    box.rebuild_run_index()
    with pytest.raises(InventoryUnavailable, match="scope_changed"):
        event_inventory(view, expected_scope=before.scope)
    assert event_inventory(view)["pending"] == 1
    assert event_inventory(box, runtime_run_id="previous")["pending"] == 0


def test_anonymous_events_and_request_links_stay_isolated(progress_client):
    box = RedisEventOutboxStore(name(), redis_client=progress_client)
    publish(box)
    view = box.for_run("r")
    publish(view)
    assert view.stage_events([RuntimeEvent("post_commit", "job", request_id="x", idempotency_key="k")])[0] == 1
    assert view.has_staged_for_request("x") and not view.has_staged_for_request("")
    assert event_inventory(view)["pending"] == 2
    assert event_inventory(box)["pending"] == 3
    assert not any(event_inventory(box, runtime_run_id="absent").values())
    progress_client.zrem(box.key_run_index, "!inventory-v1")
    with pytest.raises(InventoryUnavailable, match="run_index_unverified"):
        event_inventory(view)
    box.rebuild_run_index()
    assert event_inventory(view)["pending"] == 2

def test_admission_between_shards_invalidates_summary(progress_client):
    q = queue_for(progress_client, name(), True, bands=False)
    from strider import diagnostics

    read = diagnostics._physical

    def interleave(shard):
        values = read(shard)
        if shard is q._all_shards[0]:
            assert q.enqueue("new", "{}")
        return values

    with patch.object(diagnostics, "_physical", side_effect=interleave):
        with pytest.raises(InventoryUnavailable, match="changed_during_read"):
            queue_inventory(q)
    assert queue_inventory(q)["ready"] == 1
