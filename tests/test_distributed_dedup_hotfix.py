# -*- coding: utf-8 -*-
"""Tests for P0-2: Distributed task duplication hotfix and ItemBuffer requeue fix."""

import math
from unittest.mock import MagicMock

import strider.setting as setting
import strider.utils.tools as tools
from strider.buffer.item_buffer import ItemBuffer
from strider.core.collector import Collector
from strider.core.scheduler import HEARTBEAT_TIME_KEY, Scheduler
from strider.core.spiders.batch_spider import BatchSpider
from strider.core.spiders.task_spider import TaskSpider
from strider.network.item import Item
from strider.pipelines import BasePipeline


class InMemoryRedisDB:
    """Minimal in-memory RedisDB double supporting ZSET lease semantics."""

    def __init__(self):
        self.zsets = {}
        self.hashes = {}
        self.sets = {}
        self.zadd_calls = []

    def zadd(self, table, values, prioritys=0):
        self.zadd_calls.append((table, list(values) if isinstance(values, list) else [values], prioritys))
        z = self.zsets.setdefault(table, {})
        if isinstance(values, list):
            if isinstance(prioritys, list):
                for v, p in zip(values, prioritys):
                    z[str(v)] = float(p)
            else:
                for v in values:
                    z[str(v)] = float(prioritys)
        else:
            z[str(values)] = float(prioritys)

    def zrem(self, table, values):
        z = self.zsets.setdefault(table, {})
        if isinstance(values, list):
            for v in values:
                z.pop(str(v), None)
        else:
            z.pop(str(values), None)

    def zexists(self, table, values):
        z = self.zsets.get(table, {})
        if isinstance(values, list):
            return [1 if str(v) in z else 0 for v in values]
        return 1 if str(values) in z else 0

    def zget_count(self, table):
        return len(self.zsets.get(table, {}))

    def zrangebyscore_set_score(self, table, priority_min, priority_max, score, count=None):
        z = self.zsets.setdefault(table, {})
        lo = -math.inf if priority_min == "-inf" else float(priority_min)
        hi = math.inf if priority_max == "+inf" else float(priority_max)
        matched = sorted(
            ((k, s) for k, s in z.items() if lo <= s <= hi),
            key=lambda item: item[1],
        )
        if count is not None:
            matched = matched[:count]
        results = []
        for k, _ in matched:
            z[k] = float(score)
            results.append(k)
        return results

    def hset(self, table, key, value):
        self.hashes.setdefault(table, {})[key] = str(value)

    def hget(self, table, key, is_pop=False):
        h = self.hashes.get(table, {})
        return h.pop(key, None) if is_pop else h.get(key)

    def sadd(self, table, value):
        self.sets.setdefault(table, []).append(value)

    def getkeys(self, pattern):
        return []

    def clear(self, key):
        self.zsets.pop(key, None)
        self.hashes.pop(key, None)
        self.sets.pop(key, None)


def test_new_worker_startup_does_not_reset_in_flight_tasks(monkeypatch):
    fake_redis = InMemoryRedisDB()
    monkeypatch.setattr("strider.core.scheduler.RedisDB", lambda *a, **kw: fake_redis)
    monkeypatch.setattr("strider.core.collector.RedisDB", lambda *a, **kw: fake_redis)
    monkeypatch.setattr("strider.buffer.request_buffer.RedisDB", lambda *a, **kw: fake_redis)
    monkeypatch.setattr("strider.core.spiders.task_spider.RedisDB", lambda *a, **kw: fake_redis)
    monkeypatch.setattr("strider.core.spiders.batch_spider.RedisDB", lambda *a, **kw: fake_redis)
    monkeypatch.setattr("strider.core.spiders.batch_spider.MysqlDB", lambda *a, **kw: MagicMock())
    monkeypatch.setattr("strider.core.spiders.task_spider.MysqlDB", lambda *a, **kw: MagicMock())
    monkeypatch.setattr("strider.core.scheduler.metrics.init", lambda **kw: None)
    monkeypatch.setattr(setting, "ITEM_PIPELINES", [])
    monkeypatch.setattr(setting, "REQUEST_LOST_TIMEOUT", 600)

    now = 1_796_800_000
    monkeypatch.setattr(tools, "get_current_timestamp", lambda: now)

    redis_key = "test_dup_spider"
    tab_requests = setting.TAB_REQUESTS.format(redis_key=redis_key)
    tab_status = setting.TAB_SPIDER_STATUS.format(redis_key=redis_key)
    req_payload = "{'url': 'https://example.com/item/1', 'priority': 300}"
    fake_redis.zadd(tab_requests, req_payload, 300)

    # Worker A claims the task and emits a fresh heartbeat
    collector_a = Collector(redis_key)
    claimed_a = collector_a._db.zrangebyscore_set_score(
        tab_requests, "-inf", now, now + setting.REQUEST_LOST_TIMEOUT, count=1
    )
    assert claimed_a == [req_payload]
    fake_redis.hset(tab_status, HEARTBEAT_TIME_KEY, now)
    assert fake_redis.zsets[tab_requests][req_payload] == float(now + 600)

    # Worker B starts (Scheduler, TaskSpider, BatchSpider) while Worker A is alive
    sched_b = Scheduler(redis_key=redis_key)
    TaskSpider(redis_key=redis_key, task_table="t", task_keys=["id"], use_mysql=False)
    BatchSpider(redis_key=redis_key, task_table="t", batch_record_table="br", batch_name="b", batch_interval=1, task_keys=["id"])

    # In-flight task must remain leased to Worker A (score == now + 600, NOT reset to 300)
    assert fake_redis.zsets[tab_requests][req_payload] == float(now + 600)

    # Worker B cannot claim Worker A's unexpired task
    collector_b = Collector(redis_key)
    claimed_b = collector_b._db.zrangebyscore_set_score(
        tab_requests, "-inf", now + 10, now + 610, count=1
    )
    assert claimed_b == []

    # Even explicit reset_task() must NOT reset unexpired tasks
    assert sched_b.reset_task() == 0
    assert fake_redis.zsets[tab_requests][req_payload] == float(now + 600)

    # Once lease expires (Worker A crashed), expired task is reclaimable
    after_expiry = now + 601
    monkeypatch.setattr(tools, "get_current_timestamp", lambda: after_expiry)
    assert sched_b.reset_task() == 1
    assert fake_redis.zsets[tab_requests][req_payload] == 300.0

    # Normal priority items (< 1_000_000_000) are untouched by reset_task()
    normal_req = "{'url': 'https://example.com/item/2', 'priority': 10}"
    fake_redis.zadd(tab_requests, normal_req, 10)
    assert sched_b.reset_task() == 0
    assert fake_redis.zsets[tab_requests][normal_req] == 10.0


def test_item_buffer_failed_export_requeues_only_existing_requests_once(monkeypatch):
    fake_redis = InMemoryRedisDB()

    class AlwaysFailPipeline(BasePipeline):
        def save_items(self, table, items):
            return False

        def update_items(self, table, items, update_keys=()):
            return False

    monkeypatch.setattr(setting, "ITEM_PIPELINES", [])
    monkeypatch.setattr(setting, "ITEM_FILTER_ENABLE", False)
    monkeypatch.setattr(setting, "EXPORT_DATA_MAX_RETRY_TIMES", 5)
    monkeypatch.setattr(setting, "EXPORT_DATA_MAX_FAILED_TIMES", 100)
    monkeypatch.setattr(ItemBuffer, "_ItemBuffer__redis_db", fake_redis)

    buf = ItemBuffer(redis_key="test_requeue")
    buf._pipelines = [AlwaysFailPipeline()]

    tab_req = setting.TAB_REQUESTS.format(redis_key="test_requeue")
    fake_redis.zadd(tab_req, ["req1", "req3"], 1_796_800_600)
    fake_redis.zadd_calls.clear()

    class DummyItem(Item):
        __table_name__ = "dummy_table"

        def __init__(self, val):
            self.val = val

    buf.put_item(DummyItem(1))
    buf.put_item("req1")
    buf.put_item("req2")  # already deleted from Redis!
    buf.put_item("req3")
    buf.flush()

    # Must call zadd ONCE with ONLY existing requests ["req1", "req3"] (never resurrect "req2")
    assert len(fake_redis.zadd_calls) == 1
    _, written_vals, written_score = fake_redis.zadd_calls[0]
    assert written_vals == ["req1", "req3"]
    assert written_score == 300
    assert "req2" not in fake_redis.zsets[tab_req]
