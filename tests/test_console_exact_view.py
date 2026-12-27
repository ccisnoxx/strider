"""F11 实际 Redis 物理索引与受监视的断点。"""

from hashlib import sha256
from uuid import uuid4

import pytest

from strider.core.serialization import serialize_request_v2
from strider.diagnostics import InventoryUnavailable
from strider.exact_view import ReadBudget, SeedPrefix, exact_view
from test_control_recovery import root_request
from test_diagnostics_inventory import local_redis, queue_for, server_at
from test_review7_progress import progress_client  # noqa: F401
from test_review3_stage1_queue import queue_redis  # noqa: F401


def payload(rid, run="run", body="v"):
    return serialize_request_v2(root_request(rid, body), request_id=rid, run_id=run)


def make_queue(c, split=False, **kwargs):
    return queue_for(c, uuid4().hex + ":run", split, **kwargs)


def consume(view, cursor=None):
    rows, budget = [], ReadBudget(seconds=20)
    while True:
        page = view.read(cursor, budget=budget)
        assert not page.reason
        cursor = page.cursor
        if page.complete:
            assert not page.rows and cursor is None and len(page.seal) == 64
            return rows, page.seal
        assert page.rows and page.seal is None
        rows.extend(page.rows)


@pytest.mark.parametrize("split", [False, True])
def test_physical_coverage(progress_client, split):
    q = make_queue(progress_client, split)
    for rid in ("done", "x", "y", "z", "a", "b", "c"):
        assert q.enqueue(rid, payload(rid), priority=1 if rid in ("a", "b") else 300,
                         delay_seconds=60 if rid in ("y", "z") else 0)
        if rid == "done":
            lease, = q.claim("w")
            assert q.ack(rid, lease.lease_token)
    with exact_view("run", queue=q, page_size=1) as view:
        assert view.total == 7 and view.tombstone_evictions == 0
        rows, seal = consume(view)
    assert len(rows) == 7
    assert {r["request_id"]: r["kind"] for r in rows} == dict(
        done="completed", x="ready", a="ready", b="ready", c="ready", y="delayed", z="delayed",
    )
    for row in rows:
        if row["kind"] != "completed":
            assert row["payload_sha256"] == sha256(payload(row["request_id"]).encode()).hexdigest()
    with exact_view("run", queue=q, page_size=4, expected_seal=seal) as view:
        assert consume(view) == (rows, seal)


def test_budget_and_resume(queue_redis):
    q = make_queue(queue_redis)
    for key in ("a", "b", "c", "d"):
        assert q.enqueue(key, payload(key))
    with exact_view("run", queue=q, page_size=3) as view:
        for budget, reason in [(ReadBudget(seconds=0), "time"), (ReadBudget(max_bytes=1), "bytes")]:
            paused = view.read(None, budget=budget)
            assert paused.reason == reason and not paused.complete and not paused.rows and not paused.cursor
        budget = ReadBudget(max_rows=1)
        first = view.read(None, budget=budget)
        assert first.cursor.offset == len(first.rows) == 1
        assert view.read(first.cursor, budget=budget).reason == "rows"
        second = view.read(first.cursor, budget=ReadBudget(max_bytes=first.response_bytes))
        assert second.response_bytes == first.response_bytes and second.reason == "bytes"
        rest, _ = consume(view, second.cursor)
        assert [r["request_id"] for r in (*first.rows, *second.rows, *rest)] == list("abcd")
    with pytest.raises(InventoryUnavailable, match="closed"):
        view.read(first.cursor, budget=ReadBudget())


@pytest.mark.parametrize("fault", ["replay", "skip", "foreign"])
def test_cursor_is_not_a_rank(queue_redis, fault):
    q = make_queue(queue_redis)
    for rid in ("a", "b", "c"):
        assert q.enqueue(rid, payload(rid))
    with exact_view("run", queue=q, page_size=1) as view:
        first = view.read(None, budget=ReadBudget()).cursor
        if fault == "replay":
            view.read(first, budget=ReadBudget())
        elif fault == "skip":
            first = type(first)(first.view_id, 3, first.token)
        else:
            with exact_view("run", queue=q, page_size=1) as other:
                first = other.read(None, budget=ReadBudget()).cursor
        with pytest.raises(InventoryUnavailable, match="invalid_cursor"):
            view.read(first, budget=ReadBudget())
        with pytest.raises(InventoryUnavailable, match="closed"):
            view.read(None, budget=ReadBudget())


@pytest.mark.parametrize("fault", ["body", "equal_swap", "revert", "delete", "expire", "duplicate", "meta"])
def test_same_count_is_not_identity(queue_redis, fault):
    c = queue_redis
    q = make_queue(c)
    for rid in ("a", "b", "c"):
        assert q.enqueue(rid, payload(rid))
    with exact_view("run", queue=q, page_size=1) as view:
        first = view.read(None, budget=ReadBudget())
        assert first.rows[0]["request_id"] == "a"
        if fault == "equal_swap":
            c.zrem(q.key_ready, "a")
            c.hdel(q.key_payload, "a")
            c.hdel(q.key_meta, "a")
            assert q.enqueue("0", payload("0"))
        elif fault == "duplicate":
            c.zadd(q.key_delayed, {"a": 999})
        elif fault == "delete":
            c.zrem(q.key_ready, "c")
        elif fault == "expire":
            c.pexpire(q.key_payload, 0)
        elif fault == "meta":
            c.hdel(q.key_meta, "a")
        else:
            c.hset(q.key_payload, "a", payload("a", body="changed"))
            if fault == "revert":
                c.hset(q.key_payload, "a", payload("a"))
        with pytest.raises(InventoryUnavailable):
            consume(view, first.cursor)


def test_seed_prefix_and_altered_body(queue_redis):
    c = queue_redis
    q = make_queue(c)
    dataset, _ = q.bind_recovery_seeds("g", None)
    proof = SeedPrefix("g", dataset, 2)
    for index, rid in enumerate(("b", "a")):
        raw = payload(rid)
        assert q.enqueue_recovery_seed(
            index, rid, raw, identity=sha256(raw.encode()).hexdigest(), priority=1, max_retries=2,
            deadline=q.recovery_time()+15, owner_epoch=1, owner_key=None, dataset=dataset,
        )
    with exact_view("run", queue=q, page_size=1, seed_prefix=proof) as view:
        rows, _ = consume(view)
        assert [(r["position"], r["request_id"]) for r in rows if r["kind"] == "seed"] == [(0, "b"), (1, "a")]
    c.hset(q.key_payload, "b", payload("b", body="bad"))
    with pytest.raises(InventoryUnavailable, match="seed_not_covered"), exact_view(
        "run", queue=q, seed_prefix=proof,
    ) as view:
        consume(view)


def test_restart_cannot_resume_or_reuse_seal(tmp_path):
    with local_redis(tmp_path) as c:
        q = make_queue(c)
        assert q.enqueue("a", payload("a"))
        ns = q.queue_id
        with exact_view("run", queue=q) as v:
            _, seal = consume(v)
        assert c.save()
    with local_redis(tmp_path) as c:
        q = queue_for(c, ns, False)
        with pytest.raises(InventoryUnavailable, match="seal_changed"), exact_view(
            "run", queue=q, expected_seal=seal,
        ) as v:
            consume(v)


def test_deadline_crossed_during_exec_cannot_resume(queue_redis, monkeypatch):
    import redis

    c = queue_redis
    q = make_queue(c)
    assert q.enqueue("a", payload("a"))
    with exact_view("run", queue=q) as view:
        last = view.read(None, budget=ReadBudget()).cursor
        original = redis.client.Pipeline.execute
        budget = ReadBudget()

        def slow_exec(pipe, *args, **kwargs):
            result = original(pipe, *args, **kwargs)
            budget._deadline = 0
            return result

        monkeypatch.setattr(redis.client.Pipeline, "execute", slow_exec)
        with pytest.raises(InventoryUnavailable, match="deadline_after_exec"):
            view.read(last, budget=budget)
        c.hset(q.key_payload, "a", payload("a", body="other"))
        with pytest.raises(InventoryUnavailable, match="closed"):
            view.read(last, budget=ReadBudget())


@pytest.mark.parametrize("fault", ["wrong_run", "wrong_id", "missing_payload", "wrong_schema", "missing_meta"])
def test_incomplete_body(queue_redis, fault):
    c = queue_redis
    q = make_queue(c)
    assert q.enqueue("a", payload("a"))
    if fault == "missing_payload":
        c.hdel(q.key_payload, "a")
    elif fault == "missing_meta":
        c.hdel(q.key_meta, "a")
    else:
        c.hset(q.key_payload, "a", {"wrong_run": payload("a", "different"),
                                    "wrong_id": payload("b"), "wrong_schema": "{}"}[fault])
    with pytest.raises(InventoryUnavailable), exact_view("run", queue=q) as view:
        consume(view)


def test_duplicate_across_pages_and_bands(queue_redis):
    c = queue_redis
    q = make_queue(c)
    assert q.enqueue("a", payload("a")) and q.enqueue("b", payload("b"), delay_seconds=60)
    # 保留所有物理数量，延迟项与 ready 项改成同一身份。
    c.zrem(q.key_delayed, "b")
    c.zadd(q.key_delayed, {"a": 100})
    with pytest.raises(InventoryUnavailable), exact_view("run", queue=q, page_size=1) as view:
        consume(view)
    q = make_queue(c, True)
    assert q.enqueue("a", payload("a"))
    part = q.partition_for("a")
    other = q._partitions[1 - part]["high"]
    assert other.enqueue("a", payload("a"))
    with pytest.raises(InventoryUnavailable), exact_view("run", queue=q) as view:
        consume(view)


@pytest.mark.parametrize("fault", ["evicted", "no_baseline", "ttl", "unlinked"])
def test_lost_tombstones_are_not_zero(queue_redis, fault):
    c = queue_redis
    q = make_queue(c, max_completed_tombstones=1)
    for rid in ("a", "b") if fault == "evicted" else ("a",):
        assert q.enqueue(rid, payload(rid))
        lease, = q.claim("w")
        assert q.ack(rid, lease.lease_token)
    if fault == "no_baseline":
        c.delete(q.key_eviction_baseline)
    elif fault == "ttl":
        c.zadd(q.key_completed, {"a": 1})
    elif fault == "unlinked":
        with exact_view("run", queue=q) as v:
            _, seal = consume(v)
        c.delete(q.key_completed)
        with pytest.raises(InventoryUnavailable), exact_view("run", queue=q, expected_seal=seal) as view:
            consume(view)
        return
    with pytest.raises(InventoryUnavailable), exact_view("run", queue=q) as view:
        consume(view)


def test_shard_deadline_pauses_before_route_read(queue_redis, monkeypatch):
    import redis

    q = make_queue(queue_redis, True)
    assert q.enqueue("a", payload("a"))
    with exact_view("run", queue=q) as view:
        original = redis.client.Pipeline.eval
        budget, calls = ReadBudget(), []

        def expire(pipe, *args):
            calls.append(1)
            result = original(pipe, *args)
            budget._deadline = 0
            return result

        with monkeypatch.context() as m:
            m.setattr(redis.client.Pipeline, "eval", expire)
            page = view.read(None, budget=budget)
        assert page.reason == "time" and page.cursor is None and not page.complete and len(calls) == 1
        assert [r["request_id"] for r in consume(view)[0]] == ["a"]


def test_interrupted_redis_watch(queue_redis):
    import redis

    with redis.Redis(host="127.0.0.1", port=queue_redis.connection_pool.connection_kwargs["port"]) as c:
        q = make_queue(c)
        for rid in ("a", "b"):
            assert q.enqueue(rid, payload(rid))
        with pytest.raises(InventoryUnavailable), exact_view("run", queue=q, page_size=1) as view:
            first = view.read(None, budget=ReadBudget())
            c.connection_pool.disconnect()
            consume(view, first.cursor)


def test_paged_payload_size_and_exact_anchor(queue_redis):
    c = queue_redis
    q = make_queue(c)
    for rid in "abcdef":
        assert q.enqueue(rid, payload(rid, body="v" * 900000))
    with exact_view("run", queue=q, page_size=6) as view:
        first = view.read(None, budget=ReadBudget())
        assert len(first.rows) == 4
        tail, seal = consume(view, first.cursor)
        assert [r["request_id"] for r in tail] == ["e", "f"]
    c.hset(q.key_payload, "b", payload("b", body="other"))
    with pytest.raises(InventoryUnavailable, match="seal_changed"), exact_view(
        "run", queue=q, expected_seal=seal,
    ) as view:
        consume(view)


def test_budget_and_request_boundary(queue_redis):
    c = queue_redis
    q = make_queue(c)
    for size in (0, 5001, True, 1.0):
        with pytest.raises(ValueError), exact_view("run", queue=q, page_size=size):
            pass
    for invalid in (dict(max_rows=True), dict(max_bytes=-1), dict(seconds=float("nan"))):
        with pytest.raises(ValueError):
            ReadBudget(**invalid)
    assert not c.exists(q.key_tombstone_evictions)
    with exact_view("run", queue=q) as view:
        assert view.tombstone_evictions is None and view.total == 0
        assert consume(view)[0] == []
    assert not c.exists(q.key_tombstone_evictions)


@pytest.mark.parametrize("damage", ["truncate", "repeat", "skip"])
def test_reject_wrong_backend_page(queue_redis, monkeypatch, damage):
    import redis

    q = make_queue(queue_redis)
    for rid in "abcdef":
        assert q.enqueue(rid, payload(rid))
    with exact_view("run", queue=q, page_size=2) as view:
        original = redis.client.Pipeline.eval
        pages = []

        def broken(pipe, *args):
            page = original(pipe, *args)
            if pages:
                if damage == "repeat":
                    return pages[0]
                if damage == "skip":
                    page[0] += 2
                else:
                    page[-1].pop()
            pages.append(page)
            return page

        monkeypatch.setattr(redis.client.Pipeline, "eval", broken)
        with pytest.raises(InventoryUnavailable):
            consume(view)


def test_restart_during_live_cursor(tmp_path):
    from contextlib import ExitStack
    import tempfile

    with tempfile.TemporaryDirectory(dir="/tmp") as tmp, ExitStack() as session:
        path = tmp + "/cursor.sock"
        with server_at(tmp_path, path) as c:
            q = make_queue(c)
            for rid in ("a", "b"):
                assert q.enqueue(rid, payload(rid))
            assert c.save()
            view = session.enter_context(exact_view("run", queue=q, page_size=1))
            first = view.read(None, budget=ReadBudget())
        with server_at(tmp_path, path) as restored:
            assert restored.zcard(q.key_ready) == 2
            with pytest.raises(InventoryUnavailable):
                consume(view, first.cursor)
