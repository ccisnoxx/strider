"""第七轮第三阶段。按事件的实际库存核对运行归属、幂等键和处理结果。"""
from concurrent.futures import ThreadPoolExecutor
import json
import os
import subprocess
import sys
import threading
from unittest.mock import patch
import uuid

import pytest
import redis

from review6_cutover import prior6  # noqa: F401
from strider.control.worker_entry import _execute_worker_detailed

from test_review7_progress import progress_client, queue_redis  # noqa: F401
from test_review6_results import resume, worker_result
from strider.core.events import InMemoryEventOutboxStore, RedisEventOutboxStore, RuntimeEvent
from strider.queue.base import InMemoryLeaseQueue


def redis_box(client):
    return RedisEventOutboxStore("ev7_" + uuid.uuid4().hex, redis_client=client)


@pytest.fixture(params=["memory", "redis"])
def box(request):
    return (InMemoryEventOutboxStore() if request.param == "memory"
            else redis_box(request.getfixturevalue("progress_client")))


def event(run, eid, key, kind="post_commit"):
    return RuntimeEvent(kind, "same", payload={"value": key}, run_id=run, event_id=eid,
                        idempotency_key=key, request_id=run + ":request")


def finish(view, status):
    rec, = view.claim_events(worker_id="a")
    eid, tok = rec.event.event_id, rec.lease_token
    if status in ("dead", "replayed"):
        assert view.nack_event(eid, tok, force_dead=True) == 2
        if status == "dead":
            return
        assert view.replay_dead_event(eid)
        rec, = view.claim_events(worker_id="b")
        tok = rec.lease_token
    assert view.ack_event(eid, tok)


def purge(view):
    return view.purge_terminal_events(succeeded_max_age_seconds=0, dead_max_age_seconds=0)


def consume(box, run, seen):
    return worker_result(resume(InMemoryLeaseQueue(), run, event_outbox=box,
                                event_handlers={"same": lambda ev: seen.append(
                                    (run, ev.run_id, ev.event_id, ev.payload["value"]))}))


@pytest.mark.parametrize("status", ["succeeded", "dead", "replayed"])
@pytest.mark.parametrize("reuse", [False, True])
def test_alias_retention_and_worker_delivery(box, status, reuse):
    a, b = box.for_run("a"), box.for_run("b")
    original = event("a", "old", "k1", "task_state")
    assert a.stage_events([original]) == (1, ["old"])
    assert a.stage_events([event("a", "old", "k2")]) == (0, ["old"])
    assert a.get_event("old").event.payload == {"value": "k1"}
    finish(a, status)
    for collision in (event("b", "old", "k3"), event("b", "new", "k2")):
        with pytest.raises(ValueError, match="another run"):
            b.stage_events([event("b", "before", "k4"), collision])
        assert not box.get_event("before") and not b.has_staged_for_request("b:request")
    terminal = "dead" if status == "dead" else "succeeded"
    assert purge(a)[terminal] == 1
    assert not a.has_staged_for_request("a:request") and not box.has_staged_for_request("a:request")
    assert a.get_task_state_outcome(original).value == terminal
    assert b.get_task_state_outcome(original) is None
    assert a.stage_events([original]) == (0, ["old"]) and box.get_event("old") is None
    expected = []
    if reuse:
        assert b.stage_events([event("b", "old", "k3")]) == (1, ["old"])
        expected.append(("b", "b", "old", "k3"))
    assert b.stage_events([event("b", "new", "k2")]) == (1, ["new"])
    expected.append(("b", "b", "new", "k2"))
    assert b.has_staged_for_request("b:request") and not any(purge(a).values())
    assert not any(a.stats().values()) and b.stats()["pending"] == len(expected)
    seen = []
    for run in ("a", "b"):
        code, _, _, result = consume(box, run, seen)
        assert code == 0 and result["delivery_status"] == "complete"
    assert sorted(seen) == sorted(expected)
    assert box.stats()["succeeded"] == b.stats()["succeeded"] == len(expected)
    assert a.get_task_state_outcome(original).value == terminal


def test_alias_concurrent_stage_purge_and_lost_reply(box):
    a, b = box.for_run("a"), box.for_run("b")
    assert a.stage_events([event("a", "old", "k1")])[0] == 1
    gate = threading.Barrier(2, timeout=4)

    def merge(key):
        gate.wait()
        return box.for_run("a").stage_events([event("a", "old", key)])

    with ThreadPoolExecutor(2) as pool:
        assert list(pool.map(merge, ["k2", "k3"])) == [(0, ["old"])] * 2
    finish(a, "succeeded")
    if isinstance(box, RedisEventOutboxStore):
        original = box._script_purge

        def lose(**kwargs):
            assert original(**kwargs) == [1, 0]
            raise ConnectionError("purge reply")

        with patch.object(box, "_script_purge", side_effect=lose), pytest.raises(ConnectionError):
            purge(a)
    else:
        assert purge(a)["succeeded"] == 1
    assert b.stage_events([event("b", "old", "k4")]) == (1, ["old"])
    finish(b, "succeeded")
    assert not any(purge(a).values())
    assert b.stage_events([event("b", "new", "k2"), event("b", "next", "k3")]) == (2, ["new", "next"])

    def take(worker):
        peer = box.for_run("b")
        gate.wait()
        item, = peer.claim_events(worker_id=worker, limit=1)
        assert peer.ack_event(item.event.event_id, item.lease_token)
        return item.event.event_id

    with ThreadPoolExecutor(2) as pool:
        assert sorted(pool.map(take, ("one", "two"))) == ["new", "next"]
    assert b.stats()["succeeded"] == 3 and not any(a.stats().values())


@pytest.mark.parametrize("collision", ["key", "id"])
def test_unscoped_batch_cannot_merge_runs(box, collision):
    left = event("a", "one", "k1")
    right = event("b", "two" if collision == "key" else "one", "k1" if collision == "key" else "k2")
    with pytest.raises(ValueError, match="another run"):
        box.stage_events([left, right])
    assert not any(box.stats().values()) and box.get_event("one") is None
    assert box.stage_events([left]) == (1, ["one"])
    with pytest.raises(ValueError, match="another run"):
        box.stage_events([event("b", "early", "k3"), right])
    assert box.get_event("early") is None


def test_old_unproven_alias_is_not_reassigned(box):
    b = box.for_run("b")
    assert b.stage_events([event("b", "old", "k3")])[0] == 1
    if isinstance(box, RedisEventOutboxStore):
        box._redis.hset(box.key_idem, "k2", "old")
    else:
        box._idem_to_id["k2"] = "old"
    with pytest.raises(ValueError, match="alias"):
        b.stage_events([event("b", "early", "k4"), event("b", "new", "k2")])
    assert b.get_event("early") is None and b.get_event("new") is None
    assert b.get_event("old").event.payload == {"value": "k3"}


def test_id_reuse_races_terminal_purge(box):
    a, b = box.for_run("a"), box.for_run("b")
    assert a.stage_events([event("a", "old", "k1"), event("a", "old", "k2")]) == (1, ["old", "old"])
    finish(a, "dead")
    gate = threading.Barrier(2, timeout=4)
    pair = [event("b", "old", "k3"), event("b", "new", "k2")]

    def take_over():
        gate.wait()
        try:
            return b.stage_events(pair)
        except ValueError as exc:
            assert "another run" in str(exc)
            return None

    with ThreadPoolExecutor(1) as pool:
        result = pool.submit(take_over)
        gate.wait()
        assert purge(a)["dead"] == 1
        if result.result(3) is None:
            assert not any(b.stats().values())
            assert b.stage_events(pair) == (2, ["old", "new"])
        else:
            assert result.result() == (2, ["old", "new"])
    assert purge(a) == {"succeeded": 0, "dead": 0}
    assert b.stage_events(pair) == (0, ["old", "new"])
    assert b.stats()["pending"] == 2


def test_old_reverse_entry_does_not_delete_new_owner(box):
    a, b = box.for_run("a"), box.for_run("b")
    assert a.stage_events([event("a", "old", "k1"), event("a", "old", "k2")])[0] == 1
    finish(a, "succeeded")
    if isinstance(box, RedisEventOutboxStore):
        box._redis.hdel(box.key_idem, "k2")
    else:
        box._idem_to_id.pop("k2")
    assert b.stage_events([event("b", "new", "k2")]) == (1, ["new"])
    assert purge(a)["succeeded"] == 1
    assert b.stage_events([event("b", "other", "k2")]) == (0, ["new"])
    assert b.get_event("other") is None


LOSSES = ("meta", "body", "status_only", "no_status", "wrong_run", "two_status", "bad_id",
          "alias", "wrong_alias", "missing_key", "orphan", "wrong_status", "equal_counts",
          "false_owner", "no_owner")


@pytest.fixture(scope="module")
def old_inventory(prior6, progress_client):
    ns = "cold7_" + uuid.uuid4().hex
    port = ("cluster" if os.environ.get("STRIDER_REDIS_CLUSTER_URL")
            else str(progress_client.connection_pool.connection_kwargs["port"]))
    rollback = RedisEventOutboxStore(ns + "rollback", redis_client=progress_client)
    a = rollback.for_run("a")
    a.stage_events([event("a", "old", "k1"), event("a", "old", "k2")])
    finish(a, "success")
    subprocess.run([sys.executable, "-B", "-I", "-c", """
import sys, os, redis
sys.path.insert(0, sys.argv[1])
from strider.core.events import RedisEventOutboxStore, RuntimeEvent
port, name = sys.argv[2:4]
client = (redis.RedisCluster.from_url(os.environ["STRIDER_REDIS_CLUSTER_URL"], decode_responses=True)
          if port == 'cluster' else redis.Redis(host="127.0.0.1", port=int(port), decode_responses=True))
box = RedisEventOutboxStore(name + "rollback", redis_client=client)
assert box.purge_terminal_events(succeeded_max_age_seconds=0)["succeeded"] == 1
row = RuntimeEvent("post_commit", "same", event_id="old", run_id="b", idempotency_key="k3")
assert box.stage_events([row]) == (1, ["old"])
for case in sys.argv[4:]:
    box = RedisEventOutboxStore(name + case, redis_client=client)
    assert not hasattr(box, "key_run_index")
    row = RuntimeEvent("post_commit", "same", event_id="x", run_id="a", request_id="request", idempotency_key="k")
    assert box.stage_events([row]) == (1, ["x"])
    item, = box.claim_events(worker_id="old")
    assert box.nack_event("x", item.lease_token, force_dead=True) == 2
client.close()
""", str(prior6), port, ns, *LOSSES], check=True, cwd=prior6, timeout=30)
    return ns


def cold_worker(box, run):
    def start(**kwargs):
        return resume(InMemoryLeaseQueue(), run, event_outbox=box,
                      event_handlers={"same": lambda ev: pytest.fail("cross-run consumption")})

    with patch("strider.control.worker_entry._load_target", return_value=start):
        return _execute_worker_detailed("cold", run, {})


@pytest.mark.parametrize("case", LOSSES)
def test_cold_index_rejects_incomplete_legacy_inventory(progress_client, old_inventory, case):
    client = progress_client
    box = RedisEventOutboxStore(old_inventory + case, redis_client=client)
    raw, body = client.hget(box.key_meta, "x"), client.hget(box.key_data, "x")
    score = client.zscore(box.key_dead, "x")
    assert not client.exists(box.key_run_index)
    if case in ("meta", "status_only", "equal_counts"):
        client.hdel(box.key_meta, "x")
    if case in ("body", "status_only"):
        client.hdel(box.key_data, "x")
    if case == "status_only":
        client.hdel(box.key_idem, "k")
    if case in ("no_status", "wrong_status"):
        client.zrem(box.key_dead, "x")
    if case in ("two_status", "wrong_status"):
        client.zadd(box.key_succeeded, {"x": score})
    if case == "wrong_run":
        client.hset(box.key_meta, "x", json.dumps(dict(json.loads(raw), run_id="b")))
    if case in ("false_owner", "no_owner"):
        broken = json.loads(body)
        del broken["run_id"]
        if case == "false_owner":
            broken["run_id"] = False
        client.hset(box.key_data, "x", json.dumps(broken))
    if case == "bad_id":
        client.hset(box.key_data, "x", json.dumps(dict(json.loads(body), event_id="other")))
    if case in ("alias", "orphan"):
        client.hset(box.key_idem, "unproven", "x" if case == "alias" else "gone")
    if case == "wrong_alias":
        client.hset(box.key_meta, "x", json.dumps(dict(json.loads(raw), aliases={"other": True})))
    if case == "missing_key":
        client.hdel(box.key_idem, "k")
    if case == "equal_counts":
        client.hset(box.key_meta, "other", raw)
    before = box.stats()
    if case in ("meta", "status_only", "body", "wrong_run", "two_status", "bad_id", "false_owner", "no_owner"):
        with pytest.raises(redis.ResponseError, match="Outbox"):
            box.purge_terminal_events(dead_max_age_seconds=0)
    with pytest.raises(redis.ResponseError, match="Outbox"):
        box.rebuild_run_index()
    assert client.zscore(box.key_run_index, "!ready") is None
    code, _, error, result = cold_worker(box, "a")
    assert code != 0 and "Outbox" in error and (not result or result["delivery_status"] != "complete")
    assert box.stats() == before
    assert before["dead"] == int(case not in ("no_status", "wrong_status"))
    # 仅测试夹具用原记录修复，重建自身不得猜测缺少的状态。
    client.hset(box.key_meta, "x", raw)
    client.hdel(box.key_meta, "other")
    client.hset(box.key_data, "x", body)
    client.hset(box.key_idem, "k", "x")
    client.hdel(box.key_idem, "unproven")
    client.zadd(box.key_dead, {"x": score})
    client.zrem(box.key_succeeded, "x")
    for _ in range(2):
        box.rebuild_run_index()
        a = box.for_run("a")
        with pytest.raises(ValueError, match="administrative"):
            a.rebuild_run_index()
        assert a.stats() == dict(pending=0, leased=0, succeeded=0, dead=1)
        assert a.has_staged_for_request("request") and not box.for_run("b").has_staged_for_request("request")
        code, _, _, result = cold_worker(box, "a")
        assert code == 1 and result["failed_events"] == 1 and result["delivery_status"] == "failed"
        code, _, _, result = cold_worker(box, "b")
        assert code == 0 and result["delivery_status"] == "complete" and not result["failed_events"]


def test_old_ready_marker_is_not_complete_evidence(progress_client):
    box = redis_box(progress_client)
    a = box.for_run("a")
    a.stage_events([event("a", "x", "k")])
    finish(a, "dead")
    progress_client.delete(box.key_run_index)
    progress_client.zadd(box.key_run_index, {"!ready": 0})
    assert box.for_run("a").stats()["dead"] == 1
    progress_client.hdel(box.key_meta, "x")
    with pytest.raises(redis.ResponseError, match="Outbox"):
        box.rebuild_run_index()
    with pytest.raises(redis.ResponseError, match="index"):
        a.stats()
    with pytest.raises(redis.ResponseError, match="index"):
        a.has_staged_for_request("a:request")
    with pytest.raises(redis.ResponseError, match="index"):
        a.next_pending_delay_seconds()


def test_legacy_purge_then_reuse_needs_verified_alias_repair(progress_client, old_inventory):
    box = RedisEventOutboxStore(old_inventory + "rollback", redis_client=progress_client)
    with pytest.raises(redis.ResponseError, match="alias"):
        box.rebuild_run_index()
    assert progress_client.hget(box.key_idem, "k2") in ("old", b"old")
    assert cold_worker(box, "b")[0] == 1
    # 夹具已确认 k2 只属于 A 的旧库存。停写清除旧别名后才能重新使用。
    progress_client.hdel(box.key_idem, "k2")
    for _ in range(2):
        box.rebuild_run_index()
        assert not any(box.for_run("a").stats().values())
        assert box.for_run("b").stats()["pending"] == 1
    assert box.for_run("b").stage_events([event("b", "new", "k2")]) == (1, ["new"])


def test_rebuild_and_new_inventory_interleave(progress_client):
    box = redis_box(progress_client)
    batch = [event("a", str(i), f"k{i}") for i in range(270)]
    box.stage_events(batch)
    first, second = box.claim_events(worker_id="test", limit=2)
    assert box.ack_event(first.event.event_id, first.lease_token)
    entered, release = threading.Event(), threading.Event()
    original = box._script_backfill
    pages = []

    def delay(**kw):
        pages.append(len(kw["args"]) - 1)
        if not entered.is_set():
            entered.set()
            assert release.wait(6)
        return original(**kw)

    with patch.object(box, "_script_backfill", side_effect=delay), ThreadPoolExecutor(1) as pool:
        future = pool.submit(box.for_run, "a")
        try:
            assert entered.wait(4)
            assert box.nack_event(second.event.event_id, second.lease_token, force_dead=True) == 2
            assert box.purge_terminal_events(succeeded_max_age_seconds=0)["succeeded"] == 1
            assert box.stage_events([event("b", first.event.event_id, "fresh")]) == (1, [first.event.event_id])
            other = RedisEventOutboxStore(box.namespace, redis_client=progress_client)
            assert other.for_run("b").stats()["pending"] == 1
        finally:
            release.set()
        a = future.result(5)
    assert max(pages) <= 128 and len(pages) >= 3
    for _ in range(2):
        assert a.stats() == dict(pending=268, leased=0, dead=1, succeeded=0)
        assert box.for_run("b").stats()["pending"] == 1
        assert a.get_event(first.event.event_id) is None
        assert a.get_dead_events()[0].event.event_id == second.event.event_id


def test_late_publisher_cannot_certify_interrupted_reset(progress_client):
    box = redis_box(progress_client)
    box.stage_events([event("a", "lost", "key")])
    finish(box, "dead")
    original = box._script_index_build
    reset = []

    def interrupt(**kw):
        if kw["args"][0] == "publish" and not reset:
            other = RedisEventOutboxStore(box.namespace, redis_client=progress_client)
            with patch.object(other, "_script_backfill", side_effect=ConnectionError("interrupted")):
                with pytest.raises(ConnectionError, match="interrupted"):
                    other.rebuild_run_index()
            reset.append(True)
        return original(**kw)

    with patch.object(box, "_script_index_build", side_effect=interrupt):
        with pytest.raises(redis.ResponseError, match="index"):
            box.rebuild_run_index()
    assert reset and progress_client.zscore(box.key_run_index, "!ready") is None
    assert box.stats()["dead"] == 1
    assert box.for_run("a").stats()["dead"] == 1
