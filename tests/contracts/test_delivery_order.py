"""直写和调度路径共享旧进度，跳过已写项时仍推进重复次数并检查租约。"""

from unittest.mock import Mock

import pytest

from test_review6_sink import deliver, updates
from strider.core.runtime import RuntimeConfig, RuntimeContext
from strider.pipelines import BasePipeline
from strider.pipelines.mysql_pipeline import MysqlPipeline
from strider.pipelines.sink_router import buckets_from_item_events, execute_buckets_for_pipelines
from strider.queue.base import InMemoryLeaseQueue, TaskResult


def test_read_old_snapshot_without_layout():
    snapshot = TaskResult.from_dict(dict(
        result_id="old", request_id="p", payload_digest="d", replayable=True,
        item_events=[{"operation": "save", "table": "t", "rows": [{"id": 1}], "route_label": "routes:a+b"}],
    ))
    assert snapshot.digest_version == 1 and snapshot.sink_batch_size == 0
    bucket, = buckets_from_item_events(snapshot.item_events)
    assert bucket["route_names"] == ("a", "b") and bucket["legacy_native_keys"]
    assert TaskResult.from_dict(snapshot.to_dict()) == snapshot


@pytest.mark.parametrize("direct", [True, False])
@pytest.mark.parametrize("stale", [False, True])
def test_repeated_chunk_resume(direct, stale):
    calls = []

    class Target(BasePipeline):
        pipeline_id = "sink"

        def save_items(self, table, items):
            calls.extend(items)
            return True

    q = InMemoryLeaseQueue()
    assert q.enqueue("p", "{}")
    lease = q.claim("worker")[0]
    event = {"table": "t", "operation": "save", "rows": [{"id": 1}], "ordered": True}
    buckets = buckets_from_item_events([event, event])
    key = "d|default:sink|save|t||v1|0:9db90985616412f5b77dbe96"
    assert q.record_pipeline_committed("p", key, lease_token=lease.lease_token)

    class Progress(set):
        def __contains__(self, item):
            if stale and item == key:
                lease.is_stale = True
            return super().__contains__(item)

    committed = Progress([key])
    if stale:
        assert q.record_pipeline_committed("p", key + ":repeat1", lease_token=lease.lease_token)
        committed.add(key + ":repeat1")
    kwargs = dict(request_id="p", lease_token=lease.lease_token, lease=lease,
                  result_digest="d", committed_pipelines=committed)
    target = Target()
    if direct:
        accepted = execute_buckets_for_pipelines([target], buckets, queue=q, batch_max_size=1, **kwargs)
    else:
        ctx = RuntimeContext(RuntimeConfig(spider_name="order"), queue=q, pipelines=[target])
        try:
            accepted = ctx.commit_items([], buckets=buckets, **kwargs)
        finally:
            ctx.close()
    assert accepted is (not stale)
    assert calls == ([] if stale else [{"id": 1}])
    assert set(q.get_task_progress("p")["pipelines"]) == {key, key + ":repeat1"}


def test_mysql_order_and_receipts_match_capture(mysql_sink_tables):
    db, table, store = mysql_sink_tables
    captured = Mock()
    captured.add_batch.side_effect = lambda sql, values: len(values)
    assert deliver(updates(table, 10), [MysqlPipeline(db=captured)], None, 1).is_complete
    prices = [row[1] for call in captured.add_batch.call_args_list for row in call.args[1]]
    assert prices == [10, 20, 10]
    result = deliver(updates(table, 10), [MysqlPipeline(db=db)], store, 100)
    assert result.is_complete
    assert db.find(f"SELECT price,stock FROM `{table}`") == [(prices[-1], 5)]
    assert db.find(f"SELECT COUNT(*) FROM `{store._receipt_table}`") == [(len(prices),)]


@pytest.mark.parametrize("direct", [True, False])
def test_legacy_bucket_iterator_preserves_confirmed_update(direct):
    writes = []

    class Target(BasePipeline):
        pipeline_id = "sink"

        def save_items(self, table, items):
            raise AssertionError("update expected")

        def update_items(self, table, items, update_keys=()):
            writes.append((items, update_keys))
            return True

    q = InMemoryLeaseQueue()
    assert q.enqueue("p", "{}")
    lease = q.claim("worker")[0]
    key = "d|default:sink|update|t|price|v1|0:faa43363addaf3f7dd823c52"
    assert q.record_pipeline_committed("p", key, lease_token=lease.lease_token)
    bucket, = buckets_from_item_events([{
        "operation": "update", "table": "t", "rows": [{"id": 1, "price": 7}],
    }])
    bucket["update_keys"] = iter(["price"])
    kwargs = dict(request_id="p", lease_token=lease.lease_token, lease=lease,
                  result_digest="d", committed_pipelines={key})
    target = Target()
    if direct:
        assert execute_buckets_for_pipelines([target], [bucket], queue=q, batch_max_size=1, **kwargs)
    else:
        ctx = RuntimeContext(RuntimeConfig(spider_name="legacy"), queue=q, pipelines=[target])
        try:
            assert ctx.commit_items([], buckets=[bucket], **kwargs)
        finally:
            ctx.close()
    assert writes == []
    assert q.get_task_progress("p")["pipelines"] == [key]
