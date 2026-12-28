"""公开入口继续返回同一个对象，旧扩展无须更改签名。"""

import strider
from strider.core import (
    delivery, delivery_commit, delivery_snapshot, lease_processor, runtime, runtime_config,
    runtime_context, runtime_results, runtime_worker, task_batches, task_runtime, task_source,
)
from strider.pipelines import delivery as sink_delivery, identity, receipt, sink_router
from strider.queue import base
from strider.queue.partition_coordinator import InMemoryPartitionCoordinator
from strider.queue.partitioned import PartitionedQueueBackend


def test_legacy_entry_points():
    assert runtime.RuntimeConfig is runtime_config.RuntimeConfig
    assert runtime.RuntimeContext is runtime_context.RuntimeContext
    assert runtime.ParserWorker is runtime_worker.ParserWorker
    assert runtime.RunResult is runtime_results.RunResult
    assert runtime.CommitCoordinator is lease_processor.CommitCoordinator is delivery_commit.CommitCoordinator
    assert runtime.TaskResultManager is lease_processor.TaskResultManager is delivery.TaskResultManager
    assert runtime.TaskResult is base.TaskResult is delivery_snapshot.TaskResult
    assert strider.TaskSource is task_runtime.TaskSource is task_source.TaskSource
    assert strider.BatchCoordinator is task_runtime.BatchCoordinator is task_source.BatchCoordinator
    assert task_runtime.MysqlBatchCoordinator is task_batches.MysqlBatchCoordinator
    assert runtime.SinkCommitResult is sink_router.SinkCommitResult is sink_delivery.SinkCommitResult
    assert receipt.default_item_key is sink_router.default_item_key is identity.default_item_key


def test_epoch_only_coordinator_keeps_both_release_paths():
    releases = []

    class Legacy(InMemoryPartitionCoordinator):
        def release_active(self, request_id, *, mark_completed=False, remove_route=False,
                           completed_ttl=0, max_completed_tombstones=0, expected_epoch=0):
            releases.append((request_id, mark_completed, remove_route, expected_epoch))
            return super().release_active(
                request_id, mark_completed=mark_completed, remove_route=remove_route,
                completed_ttl=completed_ttl, max_completed_tombstones=max_completed_tombstones,
                expected_epoch=expected_epoch,
            )

    q = PartitionedQueueBackend(lambda *_: base.InMemoryLeaseQueue(), num_partitions=2, coordinator=Legacy())
    try:
        assert q.enqueue("x", "{}")
        assert q.nack("x", q.claim("first")[0].lease_token, force_dead=True) == 2
        assert q.replay_dead_letter("x")
        assert q.ack("x", q.claim("second")[0].lease_token)
        assert [row[:3] for row in releases] == [("x", False, False), ("x", True, True)]
        assert 0 < releases[0][3] < releases[1][3]
        assert not q.has_unfinished_publications()
    finally:
        q.close()


def test_lease_original_arguments_and_dictionary_round_trip():
    from dataclasses import asdict, replace
    from inspect import Parameter, signature

    names = ("request_id", "worker_id", "lease_token", "attempt_id", "attempt", "lease_expires_at",
             "priority", "payload", "fencing_token", "is_stale", "generation")
    args = ("x", "worker", "token", "attempt", 2, 9.5, 300, "{}", 4, False, "generation")
    params = signature(base.Lease).parameters
    assert tuple(name for name, p in params.items() if p.kind == Parameter.POSITIONAL_OR_KEYWORD) == names
    assert all(params[name].default is Parameter.empty for name in names[:8])
    assert [params[name].default for name in names[8:]] == [0, False, ""]
    lease = base.Lease(*args)
    legacy = dict(zip(names, args))
    assert base.Lease(**legacy) == lease
    assert base.Lease(*args[:8]).generation == "" and not base.Lease(**legacy).result_expected
    lease.result_expected = True
    assert replace(lease, priority=10).result_expected
    assert base.Lease(**asdict(lease)).result_expected
    assert params["result_expected"].kind == Parameter.KEYWORD_ONLY
    assert "result_expected" not in repr(lease) and lease == base.Lease(**legacy)
