"""F2 从独立清单验证 Redis 请求树恢复。"""
import json
from unittest.mock import patch
import uuid

import pytest
from redis.exceptions import ResponseError

from test_review6_tasks import setup_runner
from strider.core.task_dispatch import RedisTaskDispatchStore, TaskDispatchRecord, TaskDispatchStatus
from strider.queue.base import QueueGovernanceConfig, QueueState
from strider.queue.partitioned import PartitionedQueueBackend
from test_review3_stage1_queue import queue_redis  # noqa: F401
from scripts.benchmark_review6 import recovery_sample


def test_mixed_tree_recovery(queue_redis):
    runner, verify, count, _ = recovery_sample(queue_redis, 32)
    assert count == 56
    assert runner.recover_unfinished_dispatches() == 2
    assert runner._reconcile_orphaned_tracked_requests() == 4
    assert runner.recover_unfinished_dispatches() == 0
    assert runner._reconcile_orphaned_tracked_requests() == 0
    verify()


def stage(store, did, ids, *, publish=True):
    rec = TaskDispatchRecord(did, "r", "", did, did, "claim", TaskDispatchStatus.STAGED,
                             request_events=tuple(dict(request_id=rid, root_identity="root:" + rid,
                                                       payload_json="{}") for rid in ids))
    assert store.stage_dispatch(rec)[0] == "staged"
    if publish:
        store.mark_published(did, claim_token="claim")


def test_page_restart_overflow_and_concurrent_changes(queue_redis):
    client = queue_redis
    store = RedisTaskDispatchStore(uuid.uuid4().hex, redis_client=client)
    ids = [f"x{i}" for i in range(261)]
    stage(store, "d", ids)
    stage(store, "waiting", ["w"], publish=False)
    stage(store, "publishing", ["p"], publish=False)
    assert store.mark_publishing("publishing", claim_token="claim")
    pages = iter([(1, {}), (2, {rid: "d" for rid in ids[:257]}), (3, {"x256": "d"}),
                  (0, {**dict.fromkeys(ids[257:], "d"), "w": "waiting", "p": "publishing"})])
    with patch.object(client, "hscan", side_effect=pages) as scan:
        result = list(store.iter_pending_node_pages("r"))
        assert [call.kwargs["cursor"] for call in scan.call_args_list] == [0, 1, 2, 3]
    expected = {(rid, "d") for rid in ids}
    assert max(map(len, result)) == 128
    assert {pair for page in result for pair in page} == expected
    interrupted = store.iter_pending_node_pages("r")
    assert next(interrupted)
    interrupted.close()
    assert store.finish_node("r", "x0", "succeeded").action == "none"
    assert store.register_child_enqueued("r", "x1", "child")
    expected.remove(("x0", "d"))
    expected.add(("child", "d"))
    original = client.hscan
    starts = []

    def invalid(key, *, cursor, count):
        starts.append(cursor)
        if len(starts) == 1:
            return 9, {"x1": "d"}
        if len(starts) == 2:
            raise ResponseError("invalid cursor")
        return original(key, cursor=cursor, count=count)

    with patch.object(client, "hscan", side_effect=invalid):
        assert sorted(store.list_pending_nodes("r")) == sorted(expected)
    assert starts[:3] == [0, 9, 0]
    assert [r.dispatch_id for r in store.list_active_dispatches("r")] == ["d", "waiting", "publishing"]


def test_resumed_legacy_tree_migrates_while_scanning(queue_redis):
    store = RedisTaskDispatchStore(uuid.uuid4().hex, redis_client=queue_redis)
    ids = [f"a{i}" for i in range(135)]
    stage(store, "legacy", ids)
    meta = json.loads(queue_redis.hget(store._dispatches_key, "legacy"))
    meta.pop("tree_format")
    queue_redis.hset(store._dispatches_key, "legacy", json.dumps(meta))
    queue_redis.hset(store._tree_nodes_key, "legacy", json.dumps(dict.fromkeys(ids, "PENDING")))
    queue_redis.hdel(store._pending_nodes_key("r"), *ids)
    pages = store.iter_pending_node_pages("r")
    first = next(pages)
    assert len(first) == 128
    first_id = first[0][0]
    assert store.finish_node("r", first_id, "succeeded").action == "none"
    assert not queue_redis.hexists(store._tree_nodes_key, "legacy")
    assert set(first).union(*pages) == {(rid, "legacy") for rid in ids}
    assert set(store.list_pending_nodes("r")) == {(rid, "legacy") for rid in ids if rid != first_id}


@pytest.mark.parametrize("change", ["owner", "status", "root", "replay", "scalar"])
def test_revalidate_before_settlement(queue_redis, change):
    runner, q, source, _ = setup_runner("redis", queue_redis)
    store = runner.dispatch_store
    try:
        task = source.claim_tasks()[0]
        runner._dispatch_task_record(task)
        did = store.get_node_owner("r", "target")[0]
        lease = q.claim("worker")[0]
        assert q.ack("target", lease.lease_token)
        page = [("target", did)]
        if change == "replay":
            with patch.object(q, "release_root_acks", side_effect=ConnectionError("crash before ack release")):
                with pytest.raises(ConnectionError):
                    runner._reconcile_page(page)
            assert list(q.iter_pending_root_ack_ids()) == ["target"]
            runner.recover_unfinished_dispatches()
            assert not list(q.iter_pending_root_ack_ids())
            assert runner._reconcile_page(page) == 0
            assert source.get_task_lease_state(task.task_id)[0] == 1
        elif change == "scalar":
            with patch.object(q, "inspect_recovery_page", None):
                assert runner._reconcile_page(page) == 1
            assert source.get_task_lease_state(task.task_id)[0] == 1
        else:
            inspect = q.inspect_recovery_page

            def change_after_read(ids):
                result = inspect(ids)
                assert result["target"][0] == QueueState.SUCCEEDED
                if change == "status":
                    assert store.abort_dispatch(did, claim_token=task.lease_token, reason="superseded",
                                                abort_pending_nodes=False)
                elif change == "owner":
                    key = store._req_nodes_key("r")
                    node = json.loads(queue_redis.hget(key, "target"))
                    queue_redis.hset(key, "target", json.dumps(dict(node, dispatch_id="replacement")))
                else:
                    queue_redis.hset(q.key_pending_root_acks, "target", "foreign")
                    result["target"] = (QueueState.SUCCEEDED, "foreign")
                return result

            with patch.object(q, "inspect_recovery_page", side_effect=change_after_read):
                assert not runner._reconcile_page(page)
            assert store.get_node_owner("r", "target")[2] == "PENDING"
            assert source.get_task_lease_state(task.task_id)[0] == 2
            assert list(q.iter_pending_root_ack_ids()) == ["target"]
    finally:
        runner._close_seed_parsers()
        runner.context.close()


def test_partitioned_reads_are_grouped_and_match_single_results(queue_redis):
    q = PartitionedQueueBackend.redis("page_" + uuid.uuid4().hex, num_partitions=3,
                                       enable_priority_fairness=True, redis_client=queue_redis)
    ids = [f"request{i}" for i in range(36)]
    for i, rid in enumerate(ids):
        assert q.enqueue(rid, "{}", priority=1 if i % 2 else 300, delay_seconds=60 if i % 5 == 0 else 0)
    for i in range(9):
        lease = q.claim("worker")[0]
        if i % 3 == 0:
            assert q.ack(lease.request_id, lease.lease_token)
        elif i % 3 == 1:
            assert q.nack(lease.request_id, lease.lease_token, force_dead=True) == 2
    ids.append("missing")
    expected = {rid: q.get_request_state(rid) for rid in ids}
    with patch.object(q.coordinator, "lookup_route", side_effect=AssertionError("individual route")):
        actual = q.inspect_recovery_page(ids)
    assert {rid: state for rid, (state, _) in actual.items()} == expected
    assert set(expected.values()) == {None, QueueState.READY, QueueState.DELAYED, QueueState.LEASED,
                                     QueueState.SUCCEEDED, QueueState.DEAD}


@pytest.mark.parametrize("kind", ["redis", "partitioned"])
@pytest.mark.parametrize("batch", [False, True])
@pytest.mark.parametrize("expire", [False, True])
def test_child_cannot_use_other_runs_root_ack(queue_redis, kind, batch, expire):
    runner, q, source, _ = setup_runner(
        kind, queue_redis, QueueGovernanceConfig(completed_tombstone_ttl_seconds=0 if expire else 60))
    try:
        assert q.enqueue("child", "{}", _root_identity="other-run")
        assert q.ack("child", q.claim("other")[0].lease_token)
        task = source.claim_tasks()[0]
        runner._dispatch_task_record(task)
        store = runner.dispatch_store
        assert store.register_child_enqueuing("r", "target", "child")
        runner.context._pending_deferred_child_ids.add("child")
        assert q.ack("target", q.claim("here")[0].lease_token)
        method = q.inspect_recovery_page if batch else None
        inspect, observed = q.inspect_task_root, []

        def lost_ack(rid):
            result = inspect(rid)
            if expire and rid == "child" and result[1] == "other-run":
                observed.append(result)
                q.release_root_ack(rid, "other-run")
            return result

        with patch.object(q, "inspect_recovery_page", method), patch.object(q, "inspect_task_root", lost_ack):
            assert runner._reconcile_orphaned_tracked_requests() == 1
            assert runner._reconcile_orphaned_tracked_requests() == 0
        assert store.get_node_owner("r", "child")[2] == "PENDING"
        assert store.get_node_owner("r", "target")[2] == "SUCCEEDED"
        assert source.get_task_lease_state(task.task_id)[0] == 2
        if expire:
            assert observed == [(QueueState.SUCCEEDED, "other-run")]
            assert not list(q.iter_pending_root_ack_ids())
        else:
            assert list(q.iter_pending_root_ack_ids()) == ["child"]
    finally:
        runner._close_seed_parsers()
        runner.context.close()


@pytest.mark.parametrize("race", ["owner", "finished", "removed"])
def test_child_pruning_skips_stale_entries_and_continues(queue_redis, race):
    runner, q, source, _ = setup_runner("redis", queue_redis)
    store = runner.dispatch_store
    try:
        task = source.claim_tasks()[0]
        runner._dispatch_task_record(task)
        did = store.get_node_owner("r", "target")[0]
        for child in ("stale", "next", "keep"):
            assert store.register_child_enqueuing("r", "target", child)
        assert q.ack("target", q.claim("here")[0].lease_token)
        assert runner._reconcile_page([("target", did)]) == 1
        runner._req_to_task["stale"] = "new"
        runner._task_pending_reqs["new"] = {"stale"}
        check = q.has_child_progress

        def change(parent, rid):
            if rid == "stale":
                if race == "owner":
                    key = store._req_nodes_key("r")
                    node = json.loads(queue_redis.hget(key, rid))
                    queue_redis.hset(key, rid, json.dumps(dict(node, dispatch_id="replacement")))
                elif race == "finished":
                    store.finish_node("r", rid, "succeeded")
                else:
                    queue_redis.hdel(store._req_nodes_key("r"), rid)
            return check(parent, rid)

        with patch.object(q, "has_child_progress", side_effect=change):
            assert runner._reconcile_page([("stale", did), ("next", did)]) == 1
        assert store.get_node_owner("r", "next") is None
        assert runner._task_pending_reqs["new"] == {"stale"}
        assert runner._req_to_task["stale"] == "new"
        assert ("r", "target", "stale") in store._pre_enqueued
        assert source.get_task_lease_state(task.task_id)[0] == 2
    finally:
        runner._close_seed_parsers()
        runner.context.close()


@pytest.mark.parametrize("success", [True, False])
def test_rejected_scalar_callback_cannot_replace_new_delivery_evidence(queue_redis, success):
    runner, q, source, _ = setup_runner("redis", queue_redis)
    ctx = runner.context
    try:
        task = source.claim_tasks()[0]
        runner._dispatch_task_record(task)
        store = runner.dispatch_store
        did = store.get_node_owner("r", "target")[0]
        lease = q.claim("worker")[0]
        if success:
            assert q.ack("target", lease.lease_token)
            ctx.record_task_outcome("target", "dead", "replacement")
        else:
            assert q.nack("target", lease.lease_token, force_dead=True) == 2
        ctx.record_pending_nack("target", "new-lease")
        before = ctx.get_delivery_evidence()
        finish = store.finish_node

        def takeover(*args, **kwargs):
            assert store.abort_dispatch(did, claim_token=task.lease_token, reason="taken over",
                                        abort_pending_nodes=False)
            return finish(*args, **kwargs)

        with patch.object(store, "finish_node", side_effect=takeover):
            assert runner._reconcile_individually([("target", did)]) == 0
        assert ctx.get_delivery_evidence() == before
        assert ctx._pending_nacks["target"] == {"new-lease"}
        assert store.get_node_owner("r", "target")[2] == "PENDING"
        if success:
            assert ctx._unresolved_generations["target"] == "replacement"
        else:
            assert q.get_delivery_receipt("target").tree_pending
    finally:
        runner._close_seed_parsers()
        ctx.close()


@pytest.mark.parametrize("kind,batch", [
    ("memory", False), ("redis", True), ("redis", False), ("partitioned", True), ("partitioned", False)
])
@pytest.mark.parametrize("evidence", ["active", "expired", "late_dead"])
def test_legacy_child_without_proof_cannot_consume_plain_tombstone(queue_redis, kind, batch, evidence):
    cfg = QueueGovernanceConfig(completed_tombstone_ttl_seconds=0 if evidence == "expired" else 60)
    runner, q, source, _ = setup_runner(kind, queue_redis, cfg)
    try:
        task, = source.claim_tasks()
        runner._dispatch_task_record(task)
        store = runner.dispatch_store
        assert store.register_child_enqueuing("r", "target", "child")
        assert store.register_child_enqueued("r", "target", "child")
        assert q.ack("target", q.claim("parent")[0].lease_token)
        assert q.enqueue("child", "{}")
        lease, = q.claim("other")
        if evidence == "late_dead":
            assert q.nack("child", lease.lease_token, force_dead=True) == 2
            assert q.delete_dead_letter("child")
            assert not runner.context.notify_task_finished("child", "dead", lease_token=lease.lease_token)
            assert q.get_delivery_receipt("child") is not None
        else:
            assert q.ack("child", lease.lease_token)
            if evidence == "expired":
                assert q.get_request_state("child") is None
        with patch.object(q, "inspect_recovery_page", q.inspect_recovery_page if batch else None, create=True):
            for _ in range(2):
                runner._reconcile_orphaned_tracked_requests()
        assert store.get_node_owner("r", "child")[2] == "PENDING"
        assert source.get_task_lease_state(task.task_id)[0] == 2
        assert runner.context.missing_source_settlement
    finally:
        runner._close_seed_parsers()
        runner.context.close()


@pytest.mark.parametrize("recovery", [False, True])
@pytest.mark.parametrize("event_case", ["matching", "other_run", "other_type", "other_handler", "other_parent"])
@pytest.mark.parametrize("foreign", ["dead", "purged", "succeeded"])
def test_legacy_deferred_failure_keeps_foreign_receipt(queue_redis, recovery, event_case, foreign):
    from strider.core.events import DEFERRED_CHILD_PUBLISH_HANDLER, InMemoryEventOutboxStore, RuntimeEvent
    from strider.core.event_identity import deferred_child_identity

    # 管理端注入真实旧记录，包括无 run_id 及异运行的同名反例。
    outbox = InMemoryEventOutboxStore()
    r, q, source, _ = setup_runner("memory", queue_redis, event_outbox=outbox)
    try:
        task, = source.claim_tasks()
        r._dispatch_task_record(task)
        store = r.dispatch_store
        assert store.register_child_enqueuing("r", "target", "child")
        assert store.register_child_enqueued("r", "target", "child")
        assert q.ack("target", q.claim("parent")[0].lease_token)
        assert r._reconcile_orphaned_tracked_requests() == 1
        key, eid = deferred_child_identity("r", "child")
        event = RuntimeEvent(
            event_id=eid, idempotency_key=key, run_id="other" if event_case == "other_run" else "",
            event_type="notification" if event_case == "other_type" else "deferred_child",
            handler_name="other" if event_case == "other_handler" else DEFERRED_CHILD_PUBLISH_HANDLER,
            payload={"child_id": "child", "parent_request_id": "other" if event_case == "other_parent" else "target"},
        )
        assert outbox.stage_events([event])[0] == 1
        claimed, = outbox.claim_events(worker_id="w")
        assert outbox.nack_event(eid, claimed.lease_token, force_dead=True) == 2
        assert q.enqueue("child", "{}")
        lease, = q.claim("other")
        if foreign == "succeeded":
            assert q.ack("child", lease.lease_token)
            assert q.get_request_state("child") == QueueState.SUCCEEDED
        else:
            assert q.nack("child", lease.lease_token, force_dead=True) == 2
            assert q.get_delivery_receipt("child")
            if foreign == "purged":
                assert q.delete_dead_letter("child")
        receipt = q.get_delivery_receipt("child")

        matched = event_case == "matching"
        if recovery:
            assert r._reconcile_orphaned_tracked_requests() == int(matched)
        else:
            assert r.context.notify_task_finished("child", "dead") is matched
        assert r._reconcile_orphaned_tracked_requests() == 0
        assert source.get_task_lease_state(task.task_id)[0] == (-1 if matched else 2)
        assert q.get_delivery_receipt("child") == receipt
    finally:
        r._close_seed_parsers()
        r.context.close()
