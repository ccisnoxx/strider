"""第七轮。保存断连不能令全过滤请求重新查询已过期的历史。"""
import json
from unittest.mock import patch
import uuid

import pytest
import redis

from test_review6_dedup import (
    enqueue_filtered, expire_history, filtered_context, filtered_history, process_once,
)
from test_review6_results import Resume, worker_result
from test_review7_progress import expire, progress_client, queue_redis  # noqa: F401
from strider.queue.redis_lease import RedisLeaseQueue


@pytest.mark.parametrize("full", [True, False])
@pytest.mark.parametrize("size", [1, 3])
@pytest.mark.parametrize("fault", ["before", "after", "exists"])
def test_filtered_selection_survives_save_outage(progress_client, full, size, fault):
    client = progress_client
    ns = "selection_" + uuid.uuid4().hex
    history = filtered_history(client)
    rows, writes, parses, saves, acked = [1] * size, [], [], [], []

    def reopen():
        return RedisLeaseQueue(ns, redis_client=client)

    def worker(queue):
        return Resume(filtered_context(queue, history, rows, writes, parses, full=full))

    q = reopen()
    enqueue_filtered(q)
    script, ack = q._script_task_result, q.ack

    def interrupt(*, keys, args):
        if args[0] == "save":
            saves.append(tuple(args))
            if len(saves) == 1:
                expire_history(client, history)
                if fault == "exists":
                    other = dict(json.loads(args[3]), pipeline_config_version="first", sink_batch_size=41)
                    assert reopen().save_task_result("x", json.dumps(other), lease_token=args[2])[0] == "saved"
                    return script(keys=keys, args=args)
                if fault == "after":
                    script(keys=keys, args=args)
                    assert q.get_task_result("x") == args[3]
                else:
                    assert q.get_task_result("x") is None
                raise redis.ConnectionError(fault)
        return script(keys=keys, args=args)

    def record(rid, token):
        acked.append((token, q.get_task_result(rid)))
        return ack(rid, token)

    with patch.object(history, "get_many", wraps=history.get_many) as get, \
            patch.object(history, "add", wraps=history.add) as add:
        with patch.object(q, "_script_task_result", side_effect=interrupt), \
                patch.object(q, "ack", side_effect=record), patch.object(q, "nack", wraps=q.nack) as nack:
            code, _, _, result = worker_result(worker(q))
        assert code == 0 and result["succeeded"] == 1 and result["delivery_status"] == "complete"
        for _ in range(2):
            assert worker_result(worker(reopen()))[0] == 0
        assert (get.call_count, writes, add.call_count) == (1, [], 0)
        assert parses == [tuple(rows)] and not nack.called
        assert len(saves) == (2 if fault == "before" else 1)
        assert len(set(saves)) == 1 and saves[0][4] == "0"
        (token, raw), = acked
        assert token == saves[0][2]
        snapshot = json.loads(raw)
        assert snapshot["item_dedup_decisions"] == "0" * size and snapshot["replayable"] is full
        assert snapshot["input_digest"] and snapshot["raw_item_digest"]
        if fault == "exists":
            assert snapshot["sink_batch_size"] == 41 and snapshot["pipeline_config_version"] == "first"
        else:
            assert raw == saves[0][3]
        assert client.pttl(history.redis_key) == -2 and reopen().get_task_result("x") is None


@pytest.mark.parametrize("full", [True, False])
@pytest.mark.parametrize("fault", ["offline", "unreadable", "expired", "input", "layout", "digest", "damaged"])
def test_unconfirmed_selection_is_not_reparsed(progress_client, full, fault):
    client = progress_client
    q = RedisLeaseQueue("failure_" + uuid.uuid4().hex, redis_client=client)
    enqueue_filtered(q)
    history, writes, parses, attempts = filtered_history(client), [], [], []
    script = q._script_task_result
    ctx = filtered_context(q, history, [1], writes, parses, full=full)

    def interrupt(*, keys, args):
        if args[0] == "read" and attempts and fault == "unreadable":
            raise redis.TimeoutError("read outage")
        if args[0] == "save":
            attempts.append(tuple(args))
            if len(attempts) == 1:
                expire_history(client, history)
                if fault == "expired":
                    script(keys=keys, args=args)
                    expire(client, keys[1])
                elif fault in ("input", "layout", "digest", "damaged"):
                    other = json.loads(args[3])
                    field = {"input": "input_digest", "layout": "sink_batch_size",
                             "digest": "raw_item_digest", "damaged": "request_id"}[fault]
                    other[field] = 0 if fault == "layout" else "other"
                    raw = json.dumps(other) if fault != "damaged" else "{"
                    script(keys=keys, args=[*args[:3], raw, *args[4:]])
                    return script(keys=keys, args=args)
            raise redis.ConnectionError("write outage")
        return script(keys=keys, args=args)

    with patch.object(q, "_script_task_result", side_effect=interrupt), \
            patch.object(history, "get_many", wraps=history.get_many) as get, \
            patch.object(history, "add", wraps=history.add) as add, patch.object(q, "ack", wraps=q.ack) as ack:
        code, _, _, result = worker_result(Resume(ctx))
    assert code == 1 and result["dead"] == 1 and not result["succeeded"]
    assert (get.call_count, parses, writes, add.call_count, ack.call_count) == (1, [(1,)], [], 0, 0)
    assert len(attempts) == (1 + ctx.config.retry.max_retries if fault == "offline" else 1)
    assert len(set(attempts)) == 1
    assert "TaskResult" in q.get_dead_letters()[0].last_error or "task recovery" in q.get_dead_letters()[0].last_error


@pytest.mark.parametrize("after", [True, False])
def test_lost_lease_never_retries_or_acks(progress_client, after):
    q = RedisLeaseQueue("stale_" + uuid.uuid4().hex, redis_client=progress_client)
    enqueue_filtered(q)
    old, = q.claim("old")
    script = q._script_task_result
    history, writes, saves, claimed = filtered_history(progress_client), [], [], []

    def handoff(*, keys, args):
        if args[0] == "save":
            saves.append(args[3])
            if after:
                script(keys=keys, args=args)
            assert q.nack("x", old.lease_token, delay_seconds=0) == 1
            claimed.extend(q.claim("new"))
            expire_history(progress_client, history)
            raise redis.ConnectionError("handoff")
        return script(keys=keys, args=args)

    with patch.object(q, "_script_task_result", side_effect=handoff), patch.object(q, "ack", wraps=q.ack) as ack:
        process_once(filtered_context(q, history, [1], writes, [], full=False), old)
    new, = claimed
    assert old.is_stale and len(saves) == 1 and not ack.called and not writes
    assert q.verify_lease("x", new.lease_token)
    assert q.get_task_result("x") == (saves[0] if after else None)
    with patch.object(history, "get_many", wraps=history.get_many) as get:
        process_once(filtered_context(q, history, [1], writes, [], full=False), new)
    assert not get.called and not writes
    assert q.is_completed("x") == after and q.stats().dead == int(not after)


@pytest.mark.parametrize("full", [True, False])
def test_shared_outbox_selection_rebuild_and_shard_shutdown(progress_client, full):
    from strider.core.events import RedisEventOutboxStore
    from strider.queue.base import QueueConnectionError, UncertaintyRecord
    from strider.queue.partitioned import PartitionedQueueBackend
    from test_review6_results import enqueue, resume
    from test_review7_events import cold_worker, event, finish

    client = progress_client
    ns = "shared7_" + uuid.uuid4().hex
    box = RedisEventOutboxStore(ns, redis_client=client)

    def reopen():
        return PartitionedQueueBackend.redis(ns, num_partitions=2, redis_client=client)

    q = reopen()
    enqueue(q, "unknown", run="a")
    old, = q.claim("a")
    assert q.record_uncertainty("unknown", old.lease_token, UncertaintyRecord(
        "a", "unknown", "sink", "chunk", "products", "digest", "lost reply"))
    a = box.for_run("a")
    assert a.stage_events([event("a", "old", "k1"), event("a", "old", "k2")])[0] == 1
    finish(a, "success")
    assert a.purge_terminal_events(succeeded_max_age_seconds=0)["succeeded"] == 1
    a.stage_events([event("a", "failed", "k4")])
    finish(a, "dead")
    failed = box.get_event("failed")
    b = box.for_run("r")
    assert b.stage_events([event("r", "old", "k3"), event("r", "new", "k2")]) == (2, ["old", "new"])
    box.rebuild_run_index()
    history, writes, parses, seen, attempts = filtered_history(client), [], [], [], []
    enqueue_filtered(q, "filtered")
    save = q.save_task_result

    def start_b(queue):
        ctx = filtered_context(queue, history, [1, 1, 1], writes, parses, full=full, queue_id=ns)
        ctx.register_event_handler("same", lambda ev: seen.append((ev.run_id, ev.event_id)))
        return Resume(ctx)

    def interrupt(rid, raw, **kw):
        attempts.append((rid, raw, kw["lease_token"]))
        if len(attempts) == 1:
            expire_history(client, history)
            raise QueueConnectionError("before script")
        return save(rid, raw, **kw)

    with patch.object(history, "get_many", wraps=history.get_many) as get, \
            patch.object(history, "add", wraps=history.add) as add:
        with patch.object(q, "save_task_result", side_effect=interrupt), patch.object(q, "ack", wraps=q.ack) as ack:
            code, _, _, result = worker_result(start_b(q))
        assert code == 0 and result["succeeded"] == 1 and result["delivery_status"] == "complete"
        assert not result["uncertain"] and not result["failed_events"]
        assert len(attempts) == 2 and attempts[0] == attempts[1] and ack.call_count == 1
        assert json.loads(attempts[0][1])["item_dedup_decisions"] == "000"
        assert sorted(seen) == [("r", "new"), ("r", "old")]
        assert box.stats()["dead"] == 1 and b.stats()["succeeded"] == 2

        raw = client.hget(box.key_meta, "failed")
        client.hdel(box.key_meta, "failed")
        with pytest.raises(redis.ResponseError, match="failed"):
            box.rebuild_run_index()
        for run in ("a", "r"):
            code, _, error, _ = cold_worker(box, run)
            assert code == 1 and "Outbox" in error
        assert box.stats()["dead"] == 1
        client.hset(box.key_meta, "failed", raw)
        for _ in range(2):
            box.rebuild_run_index()
            code, _, _, result = worker_result(resume(reopen(), "a", event_outbox=box))
            assert code == 1 and result["uncertain"] == result["failed_events"] == 1
            assert result["delivery_status"] == "uncertain" and not result["succeeded"]
            assert worker_result(start_b(reopen()))[0] == 0
        assert (get.call_count, writes, add.call_count, parses) == (1, [], 0, [(1, 1, 1)])
        assert len(seen) == 2

    closing = reopen()
    runner = resume(closing, "a", allow=True, event_outbox=box)
    with patch.object(closing, "get_run_outcomes", side_effect=ConnectionError("missing evidence")), \
            patch.object(closing._all_shards[-1], "close", side_effect=RuntimeError("shard failure")) as close:
        code, _, _, result = worker_result(runner)
    close.assert_called_once()
    assert code == 1 and result["failed_events"] == result["uncertain"] == 1
    assert result["shutdown_incomplete"] and result["delivery_status"] == "incomplete"
    assert "queue_run_results" in result["missing_evidence"]
    assert box.get_event("failed") == failed and client.ping()


@pytest.mark.parametrize("case", ["expired", "progress", "child"])
def test_selection_compare_and_save_after_empty_read(progress_client, case):
    client = progress_client
    q = RedisLeaseQueue("overlap_" + uuid.uuid4().hex, redis_client=client)
    enqueue_filtered(q)
    old, = q.claim("old")
    history, writes, pending = filtered_history(client), [], []
    save, read = q.save_task_result, q.read_task_recovery
    inserted = []

    def interrupt(rid, raw, **kw):
        if not pending:
            pending.append(raw)
            expire_history(client, history)
            raise ConnectionError("before save")
        return save(rid, raw, **kw)

    def racing_read(lease, **kwargs):
        recovery = read(lease, **kwargs)
        if pending and not inserted:
            assert recovery.raw is None
            kw = dict(lease_token=old.lease_token)
            if case == "expired":
                other = json.dumps(dict(json.loads(pending[0]), raw_item_digest="different"))
                assert save("x", other, **kw)[0] == "saved"
                expire(client, q._key_progress_result("x"))
            elif case == "progress":
                assert q.record_pipeline_committed("x", "sink", **kw)
            else:
                assert q.record_child_enqueued("x", "child", **kw)
            inserted.append(case)
        return recovery

    with patch.object(q, "save_task_result", side_effect=interrupt), \
            patch.object(q, "read_task_recovery", side_effect=racing_read), patch.object(q, "ack", wraps=q.ack) as ack:
        process_once(filtered_context(q, history, [1], writes, [], full=False), old)
    assert inserted == [case] and not ack.called and not writes
    assert q.stats().dead == 1 and q.get_task_result("x") is None
    if case == "expired":
        assert json.loads(client.hget(q.key_meta, "x"))["has_result"] == 1
    else:
        assert q.get_task_progress("x")["pipelines" if case == "progress" else "children"]


@pytest.mark.parametrize("winner", ["local", "exists", "after"])
def test_concurrent_full_selection_does_not_run_losing_callback(progress_client, winner):
    q = RedisLeaseQueue("callback_" + uuid.uuid4().hex, redis_client=progress_client)
    enqueue_filtered(q)
    history, writes, calls = filtered_history(progress_client), [], []
    ctx = filtered_context(q, history, [1], writes, [], full=True, allow_non_durable_callbacks=True)
    (_, parser), = ctx.parser_registry.shared_parsers()
    parse, save = parser.parse, q.save_task_result
    saved = []

    def with_callback(request, response):
        yield from parse(request, response)
        yield lambda: calls.append("local")

    def race(rid, raw, **kw):
        assert not json.loads(raw)["replayable"]
        saved.append(raw)
        if winner != "local":
            full = dict(json.loads(raw), replayable=True, children_replayable=True)
            assert save(rid, json.dumps(full), **kw)[0] == "saved"
            if winner == "after":
                raise ConnectionError("lost")
        return save(rid, raw, **kw)

    with patch.object(parser, "parse", side_effect=with_callback), patch.object(q, "save_task_result", side_effect=race):
        code, _, _, result = worker_result(Resume(ctx))
    assert code == 0 and result["succeeded"] == 1 and not writes and len(saved) == 1
    assert calls == (["local"] if winner == "local" else [])


@pytest.mark.parametrize("backend", ["memory", "redis", "partitioned"])
def test_unrecorded_save_and_nack_block_takeover(progress_client, backend):
    import time
    from strider.queue.base import InMemoryLeaseQueue, QueueConnectionError
    from strider.queue.partitioned import PartitionedQueueBackend

    ns = "cut_" + uuid.uuid4().hex
    memory = InMemoryLeaseQueue()

    def reopen():
        if backend == "memory":
            return memory
        if backend == "redis":
            return RedisLeaseQueue(ns, redis_client=progress_client)
        return PartitionedQueueBackend.redis(ns, num_partitions=2, redis_client=progress_client)

    q = reopen()
    enqueue_filtered(q)
    history, writes, parses = filtered_history(progress_client), [], []
    ctx = filtered_context(q, history, [1], writes, parses, full=False)
    old, = q.claim("old", lease_seconds=0.15)
    with patch.object(history, "get_many", wraps=history.get_many) as get, \
            patch.object(history, "add", wraps=history.add) as add:
        with patch.object(q, "save_task_result", side_effect=QueueConnectionError("offline")) as save, \
                patch.object(q, "nack", side_effect=QueueConnectionError("offline")) as nack:
            process_once(ctx, old)
        assert save.call_count == 1 + ctx.config.retry.max_retries
        assert nack.call_count == 1 and nack.call_args.kwargs["force_dead"] and ctx.has_unconfirmed_nacks()
        assert q.get_task_result("x") is None
        expire_history(progress_client, history)
        other = reopen()
        deadline = time.monotonic() + 3
        while not other.reap_expired()[0]:
            assert time.monotonic() < deadline
            time.sleep(0.01)
        for _ in range(2):
            code, _, _, result = worker_result(Resume(
                filtered_context(reopen(), history, [1], writes, parses, full=False)))
            assert code == 1 and result["dead"] == 1 and not result["succeeded"]
        assert "selection" in other.get_dead_letters()[0].last_error.lower()
        assert (get.call_count, add.call_count, writes, parses) == (1, 0, [], [(1,)])


def test_history_failure_before_selection_can_retry(progress_client):
    q = RedisLeaseQueue("lookup_" + uuid.uuid4().hex, redis_client=progress_client)
    enqueue_filtered(q)
    history, writes, parses = filtered_history(progress_client), [], []
    ctx = filtered_context(q, history, [1], writes, parses, full=False)
    with patch.object(history, "get_many", side_effect=[ConnectionError("lookup"), [1]]) as get:
        code, _, _, result = worker_result(Resume(ctx))
    assert code == 0 and result["succeeded"] == 1
    assert (get.call_count, writes, parses) == (2, [], [(1,), (1,)])


@pytest.mark.parametrize("when", ["before", "after"])
@pytest.mark.parametrize("full", [True, False])
@pytest.mark.parametrize("rows,decisions", [([1, 2, 2], "010"), ([2], "1")])
def test_mixed_selection_preserves_normal_retry(progress_client, when, full, rows, decisions):
    q = RedisLeaseQueue("mixed_" + uuid.uuid4().hex, redis_client=progress_client)
    enqueue_filtered(q)
    history, writes, parses = filtered_history(progress_client), [], []
    ctx = filtered_context(q, history, rows, writes, parses, full=full)
    save, attempts = q.save_task_result, []

    def interrupt(rid, raw, **kwargs):
        attempts.append(json.loads(raw)["item_dedup_decisions"])
        if len(attempts) == 1:
            if when == "after":
                save(rid, raw, **kwargs)
            raise ConnectionError(when)
        return save(rid, raw, **kwargs)

    with patch.object(q, "save_task_result", side_effect=interrupt), \
            patch.object(history, "add", wraps=history.add) as add:
        code, _, _, result = worker_result(Resume(ctx))
    assert code == 0 and result["succeeded"] == 1 and not result["dead"]
    assert attempts == [decisions] * (2 if when == "before" else 1)
    assert add.call_count == 1
    assert writes == [{"id": 2}] and history.cardinality() == 2


@pytest.mark.parametrize("rows", [[1], [2]])
def test_pending_marker_reply_loss_precedes_history(progress_client, rows):
    q = RedisLeaseQueue("pending_" + uuid.uuid4().hex, redis_client=progress_client)
    enqueue_filtered(q)
    history, writes, parses, replies = filtered_history(progress_client), [], [], []
    ctx = filtered_context(q, history, rows, writes, parses, full=True)
    script = q._script_task_result

    def interrupt(*, keys, args):
        result = script(keys=keys, args=args)
        if args[0] == "selection" and args[4] and not replies:
            replies.append(result)
            raise redis.ConnectionError("pending reply lost")
        return result

    with patch.object(q, "_script_task_result", side_effect=interrupt), \
            patch.object(history, "get_many", wraps=history.get_many) as get:
        code, _, _, result = worker_result(Resume(ctx))
    assert replies and code == 0 and result["succeeded"] == 1
    assert get.call_count == 1 and writes == ([] if rows == [1] else [{"id": 2}])


@pytest.mark.parametrize("fault", ["before", "after"])
def test_copy_losing_marker_reply_cannot_release_owner(progress_client, fault):
    from copy import copy

    ns = "copy_" + uuid.uuid4().hex
    client = progress_client
    first = RedisLeaseQueue(ns, redis_client=client)
    peer = RedisLeaseQueue(ns, redis_client=client)
    enqueue_filtered(first)
    lease, = first.claim("owner")
    replica = copy(lease)
    history, writes, attempts = filtered_history(client), [], []
    save, script = first.save_task_result, peer._script_task_result

    def lose_reply(*, keys, args):
        if args[0] == "selection" and args[4]:
            attempts.append(fault)
            if fault == "after":
                assert script(keys=keys, args=args)[0] in (b"stale", "stale")
            raise redis.ConnectionError(fault)
        return script(keys=keys, args=args)

    def interleave(rid, raw, **kw):
        expire_history(client, history)
        with patch.object(peer, "_script_task_result", side_effect=lose_reply):
            process_once(filtered_context(peer, history, [1], writes, [], full=False), replica)
        return save(rid, raw, **kw)

    with patch.object(first, "save_task_result", side_effect=interleave), \
            patch.object(history, "get_many", wraps=history.get_many) as get, \
            patch.object(peer, "nack", wraps=peer.nack) as nack:
        process_once(filtered_context(first, history, [1], writes, [], full=False), lease)
        code, _, _, result = worker_result(Resume(filtered_context(
            RedisLeaseQueue(ns, redis_client=client), history, [1], writes, [], full=False)))
    assert code == 0 and result["succeeded"] == 1 and attempts == [fault]
    assert not nack.called and replica.is_stale and not lease.is_stale
    assert get.call_count == 1 and not writes and history.cardinality() == 0
