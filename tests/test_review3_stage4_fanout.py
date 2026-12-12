"""F1: 扇出额度按确认/暂存依赖增量计数，不构造逐项并集。"""
from unittest.mock import patch

import pytest

from strider.core.lease_processor import (
    ChildRequestPublisher, CommitCoordinator, LoadedLeaseTask, PreparedLeaseOutput,
)
from strider.core.runtime import RuntimeConfig, RuntimeContext
from strider.network.request import Request
from strider.queue.base import InMemoryLeaseQueue, QueueGovernanceConfig, QueueLimitError


class NoUnionSet(set):
    def __or__(self, other):
        raise AssertionError("fanout must not rebuild the entire child union")


def prepared_parent(queue, ids):
    queue.enqueue("p", "{}")
    task = LoadedLeaseTask(queue.claim("w")[0], Request("https://example.invalid/p"), "P")
    return task, PreparedLeaseOutput("ready", child_entries=[
        {"child_id": cid, "payload_json": "{}"} for cid in ids
    ], enqueued_children=NoUnionSet())


@pytest.mark.parametrize("count", [500, 1000, 2000])
def test_fanout_uses_incremental_membership(count):
    q = InMemoryLeaseQueue(governance=QueueGovernanceConfig(max_children_per_task=count))
    ctx = RuntimeContext(RuntimeConfig(spider_name="fanout"), queue=q, pipelines=[])
    try:
        task, output = prepared_parent(q, [f"c{i}" for i in range(count)])
        assert CommitCoordinator(ctx, ChildRequestPublisher(ctx), lambda *a, **kw: True).commit(task, output).status == "acked"
        assert q.stats().ready == count
        assert len(output.enqueued_children) == count
    finally:
        ctx.close()


def test_replayed_and_duplicate_children_and_self_keep_quota_semantics():
    q = InMemoryLeaseQueue(governance=QueueGovernanceConfig(max_children_per_task=2))
    ctx = RuntimeContext(RuntimeConfig(spider_name="quota"), queue=q, pipelines=[])
    try:
        task, output = prepared_parent(q, ["old", "new", "new", "p"])
        q.enqueue("old", "{}")
        q.record_child_enqueued("p", "old", lease_token=task.lease.lease_token)
        output.enqueued_children.add("old")
        assert CommitCoordinator(ctx, ChildRequestPublisher(ctx), lambda *a, **kw: True).commit(task, output).status == "acked"
        assert output.enqueued_children == {"old", "new"}
        assert q.stats().ready == 2
    finally:
        ctx.close()


@pytest.mark.parametrize("count", [2, 3])
def test_deferred_children_count_toward_same_limit(count):
    q = InMemoryLeaseQueue(governance=QueueGovernanceConfig(max_queue_size=1, max_children_per_task=2))
    ctx = RuntimeContext(RuntimeConfig(spider_name="deferred_quota"), queue=q, pipelines=[])
    try:
        task, output = prepared_parent(q, [f"c{i}" for i in range(count)])
        commit = CommitCoordinator(ctx, ChildRequestPublisher(ctx), lambda *a, **kw: True)
        with patch.object(ctx, "has_active_event_dispatcher", return_value=True):
            if count == 3:
                with pytest.raises(QueueLimitError):
                    commit.commit(task, output)
                assert not q.is_completed("p")
                assert ctx.event_outbox.stats()["pending"] == 0
            else:
                assert commit.commit(task, output).status == "acked"
                assert ctx.event_outbox.stats()["pending"] == 2
                assert q.is_completed("p")
    finally:
        ctx.close()
