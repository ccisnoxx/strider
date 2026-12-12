"""第六轮 F1、F3、F2：验证热路径的业务结果，不用机器耗时做门禁。"""
from concurrent.futures import ThreadPoolExecutor
import threading
from unittest.mock import patch
import uuid

import pytest

from test_review3_stage1_queue import queue_redis as queue_redis
from test_review6_queue import BACKENDS, backend as backend
from strider.dedup.redis_item_dedup import RedisItemDedup
from strider.network.item import Item, UpdateItem
from strider.pipelines.sink_router import ItemDedupPlan, normalize_items_into_buckets
from strider.queue.base import InMemoryLeaseQueue, QueueConnectionError, QueueState
from strider.queue.partition_coordinator import InMemoryPartitionCoordinator, PartitionCoordinator
from strider.queue.partitioned import PartitionedQueueBackend


class Product(Item):
    __table_name__ = "products"
    __unique_key__ = ["id"]


class Price(UpdateItem):
    __table_name__ = "products"
    __update_key__ = ("price",)


def test_f1_redis_reads_unique_scoped_keys_and_reuses_decisions(queue_redis):
    dedup = RedisItemDedup(namespace=uuid.uuid4().hex, redis_client=queue_redis)
    existing, _, _ = normalize_items_into_buckets([Product(id=1)], item_dedup=dedup)
    dedup.add(existing[0]["fingerprints"])
    rows = [Product(id=i) for i in range(500)]
    rows.extend([Product(id=1), Product(id=0), Product(id=500)])
    for routes in [("a+b",), ("a", "b")]:
        row = Product(id=1)
        row.pipeline_routes = routes
        rows.append(row)
    rows.extend(Price(id=1, price=p) for p in (10, 20, 10))
    rows.append(Product(id=None, price=3))
    plan = ItemDedupPlan()
    with patch.object(dedup, "_script_get", wraps=dedup._script_get) as read:
        buckets, events, _ = normalize_items_into_buckets(rows, item_dedup=dedup, dedup_plan=plan)
        assert [len(c.kwargs["args"]) - 2 for c in read.call_args_list] == [500, 3]
    assert plan.decisions == "10" + "1" * 498 + "00" + "1" * 7
    assert [b["item_start"] for b in buckets] == [0, 2, 502, 503, 504, 505, 508]
    assert [r["price"] for r in buckets[-2]["rows"]] == [10, 20, 10]
    assert events[-1] == {"route_names": [], "filtered_count": 3}
    assert not buckets[-1]["fingerprints"]
    dedup.add([fp for bucket in buckets for fp in bucket["fingerprints"]])
    retry = ItemDedupPlan()
    with patch.object(dedup, "get", side_effect=AssertionError("unexpected retry read")):
        replayed = normalize_items_into_buckets(
            rows, item_dedup=dedup, replay_decisions=plan.decisions, dedup_plan=retry,
        )
    assert retry == plan and replayed == (buckets, events, False)


def test_f1_short_redis_reply_cannot_select_rows(queue_redis):
    dedup = RedisItemDedup(namespace=uuid.uuid4().hex, redis_client=queue_redis)
    plan = ItemDedupPlan()
    with patch.object(dedup, "_script_get", return_value=[0]), pytest.raises(ValueError, match="incomplete"):
        normalize_items_into_buckets([Product(id=1), Product(id=2)], item_dedup=dedup, dedup_plan=plan)
    assert plan == ItemDedupPlan()


def test_f1_custom_scalar_dedup_remains_scalar():
    class ScalarOnly:
        def get(self, key):
            assert isinstance(key, str)
            return False

    rows = [Product(id=1), Product(id=1), Product(id=2)]
    buckets, _, _ = normalize_items_into_buckets(rows, item_dedup=ScalarOnly())
    assert [b["item_start"] for b in buckets] == [0, 2]


def test_f3_promotes_earliest_due_prefix_then_orders_by_priority_and_id():
    now = [10.0]
    queue = InMemoryLeaseQueue(clock=lambda: now[0])
    # Reverse inserts expose accidental insertion-order or score-only promotion.
    for rid, delay, priority in [
        ("later", 2, 1), ("d", 1, 10), ("c", 1, 30), ("b", 1, 20), ("a", 1, 10),
    ]:
        assert queue.enqueue(rid, "{}", priority=priority, delay_seconds=delay)
    assert not queue.claim("w")
    now[0] += 2
    first, = queue.claim("w")
    assert first.request_id == "a"
    assert queue.stats().delayed == 1 and queue.stats().ready == 3
    assert queue.inspect_shard_state("later")[0] == QueueState.DELAYED
    rest = queue.claim("w", count=4)
    assert [lease.request_id for lease in rest] == ["later", "d", "b", "c"]
    assert [lease.fencing_token for lease in [first, *rest]] == list(range(1, 6))


def test_f3_child_reap_and_replay_have_one_scheduled_entry():
    now = [100.0]
    q = InMemoryLeaseQueue(clock=lambda: now[0])
    q.enqueue("root", "{}")
    parent, = q.claim("w")
    assert q.enqueue_child_with_progress(
        "root", "child", "payload", lease_token=parent.lease_token, delay_seconds=2, priority=7,
    ) == 1
    assert q.ack("root", parent.lease_token)
    assert q.get_request_state("child") == QueueState.DELAYED
    now[0] += 2
    first, = q.claim("w", lease_seconds=1)
    now[0] += 1
    assert q.reap_expired(retry_delay_seconds=3) == (1, 0)
    assert not q.claim("w")
    now[0] += 3
    second, = q.claim("w")
    assert not q.ack("child", first.lease_token)
    assert q.nack("child", second.lease_token, force_dead=True) == 2
    assert q.replay_dead_letter("child", reset_attempts=False, delay_seconds=1)
    assert not q.claim("w")
    now[0] += 1
    third, = q.claim("w", count=4)
    assert (third.attempt, third.priority, third.payload) == (3, 7, "payload")
    assert q.ack("child", third.lease_token)
    assert q.stats().ready == q.stats().processing == q.stats().delayed == 0


def fair_queues(backend, limit):
    opts = dict(num_partitions=1, high_priority_burst_limit=limit)
    if backend is None:
        return [PartitionedQueueBackend.in_memory(**opts)]
    name = "f2_" + uuid.uuid4().hex
    return [PartitionedQueueBackend.redis(name, redis_client=backend, **opts) for _ in range(2)]


@pytest.mark.parametrize("backend", BACKENDS, indirect=True)
@pytest.mark.parametrize("limit, expected", [(1, "hnhnhnhn"), (2, "hhnhhnhh")])
def test_f2_all_workers_choose_before_any_shard_claim(backend, limit, expected, monkeypatch):
    queues = fair_queues(backend, limit)
    q = queues[0]
    for i in range(8):
        assert q.enqueue(f"h{i}", "{}", priority=1)
        assert q.enqueue(f"n{i}", "{}", priority=300)
    gate = threading.Barrier(8, timeout=10)
    local = threading.local()

    def synchronized(reserve):
        def choose(partition, burst):
            turn = reserve(partition, burst)
            local.version = turn.version
            gate.wait()
            return turn
        return choose

    for worker in queues:
        coord = worker.coordinator
        monkeypatch.setattr(coord, "reserve_claim_band", synchronized(coord.reserve_claim_band))

    def take(i):
        worker = queues[i % len(queues)]
        lease, = worker.claim(str(i), failure_run_id="run")
        return local.version, lease

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = sorted(pool.map(take, range(8)))
    assert "".join(lease.request_id[0] for _, lease in results) == expected
    assert len({lease.request_id for _, lease in results}) == 8
    for _, lease in results:
        assert lease.failure_run_id == "run"
        assert q.ack(lease.request_id, lease.lease_token)
    assert q.coordinator.active_count() == 8


@pytest.mark.parametrize("backend", BACKENDS, indirect=True)
def test_f2_fallback_empty_and_delayed_correction(backend):
    queues = fair_queues(backend, 1)
    q, peer = queues[0], queues[-1]
    coord = q.coordinator
    assert q.enqueue("only-normal", "{}", priority=300)
    assert peer.claim("n")[0].request_id == "only-normal"
    assert coord.get_high_streak(0) == 0
    for i in range(3):
        assert q.enqueue(f"h{i}", "{}", priority=1)
    assert [lease.request_id for lease in peer.claim("h", count=2)] == ["h0", "h1"]
    assert coord.get_high_streak(0) == 2
    assert q.enqueue("normal", "{}", priority=300)
    assert peer.claim("n")[0].request_id == "normal"
    assert q.claim("h")[0].request_id == "h2"
    assert peer.claim("empty") == []
    assert coord.get_high_streak(0) == 1

    # An older fallback cannot overwrite a newer turn, even with the same streak.
    old = coord.reserve_claim_band(0, 1)
    peer.coordinator.reserve_claim_band(0, 1)
    current = peer.coordinator.reserve_claim_band(0, 1)
    assert not coord.correct_claim_band(0, old, "high")
    assert coord.get_high_streak(0) == 0
    assert coord.correct_claim_band(0, current, None)
    assert not peer.coordinator.correct_claim_band(0, current, "high")
    assert coord.get_high_streak(0) == 1


def test_f2_unknown_outcome_does_not_block_next_turn_or_hide_issued_lease():
    q = fair_queues(None, 1)[0]
    assert q.enqueue("high", "{}", priority=1)
    assert q.enqueue("normal", "{}", priority=300)
    shard = q._partitions[0]["normal"]
    with patch.object(shard, "claim", side_effect=QueueConnectionError("lost reply")):
        lease, = q.claim("w", count=2)
    assert lease.request_id == "high" and q.ack("high", lease.lease_token)
    assert q.claim("next")[0].request_id == "normal"


def test_f2_legacy_coordinator_and_fairness_disabled():
    class LegacyCoordinator(InMemoryPartitionCoordinator):
        reserve_claim_band = PartitionCoordinator.reserve_claim_band

    coord = LegacyCoordinator()
    q = PartitionedQueueBackend.in_memory(num_partitions=1, high_priority_burst_limit=1, coordinator=coord)
    for i in range(2):
        assert q.enqueue(f"h{i}", "{}", priority=1)
        assert q.enqueue(f"n{i}", "{}", priority=300)
    assert [lease.request_id for lease in q.claim("w", count=4)] == ["h0", "n0", "h1", "n1"]
    plain = PartitionedQueueBackend.in_memory(num_partitions=1, enable_priority_fairness=False)
    with patch.object(plain.coordinator, "reserve_claim_band", side_effect=AssertionError):
        assert plain.enqueue("normal", "{}", priority=300)
        assert plain.claim("w")[0].request_id == "normal"
