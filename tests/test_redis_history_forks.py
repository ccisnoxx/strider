"""库外文件回放、并发追加和在途取消的恢复边界。"""

from contextlib import closing
from hashlib import sha1
import multiprocessing
import sqlite3
from uuid import uuid4

import pytest

from strider import control
from strider.control.history import HistoryConflict, RecoveryHistory
from test_control_recovery import fail_after_activation, stream_for
from test_cross_redis_authority import business  # noqa: F401
from test_redis_checkpoint_replay import snapshot, witness  # noqa: F401
from test_redis_continuity import pinned
from test_redis_external_history import rewind_pair, start, with_history
from test_review3_stage1_queue import queue_redis  # noqa: F401


def step(parent, name):
    evidence = "a" * 40
    head = sha1(f"{parent}:{name}:{evidence}".encode(), usedforsecurity=False).hexdigest()
    return parent, name, evidence, head


@pytest.mark.parametrize("fault", ["history", "anchor", "both", "fork", "missing", "downgrade"])
def test_paired_files_reject_independent_rewinds_and_mixed_copies(tmp_path, fault):
    path, anchor = tmp_path / "events.db", tmp_path / "tip.db"
    log = RecoveryHistory.create(path, anchor_path=anchor)
    first = step("", "freeze")
    log.advance("run", *first)
    history_copy, tip_copy = path.read_bytes(), anchor.read_bytes()
    log.advance("run", *step(first[-1], "stop"))
    if fault == "downgrade":
        with pytest.raises(control.RecoveryRejectedError):
            RecoveryHistory(path)
        return
    if fault in ("history", "both"):
        path.write_bytes(history_copy)
    if fault in ("anchor", "both"):
        anchor.write_bytes(tip_copy)
    if fault == "missing":
        anchor.unlink()
    if fault == "fork":
        # 用同一祖先产生结构完好、长度相同的另一条链，仅恢复其中的历史文件。
        other_path, other_anchor = tmp_path / "fork.db", tmp_path / "fork-tip.db"
        other_path.write_bytes(history_copy)
        other_anchor.write_bytes(tip_copy)
        other = RecoveryHistory(other_path, anchor_path=other_anchor)
        other.advance("run", *step(first[-1], "branch"))
        path.write_bytes(other_path.read_bytes())
    with pytest.raises(control.RecoveryRejectedError):
        log.head("run")
    if fault != "both":
        with pytest.raises(control.RecoveryRejectedError):
            RecoveryHistory(path, anchor_path=anchor).head("run")
    if fault == "missing":
        assert not anchor.exists()


def test_anchor_write_failure_rolls_back_both_files_and_local_position(tmp_path):
    path, anchor = tmp_path / "events.db", tmp_path / "tip.db"
    log = RecoveryHistory.create(path, anchor_path=anchor)
    with closing(sqlite3.connect(anchor)) as db:
        db.execute("""CREATE TRIGGER fail BEFORE INSERT ON tips
                      BEGIN SELECT RAISE(ABORT, 'blocked'); END""")
    with pytest.raises(control.RecoveryRejectedError):
        log.advance("run", *step("", "first"))
    assert not log.head("run")
    with closing(sqlite3.connect(anchor)) as db:
        db.execute("DROP TRIGGER fail")
    log.advance("run", *step("", "second"))
    assert RecoveryHistory(path, anchor_path=anchor).head("run") == step("", "second")[-1]


def test_worker_requires_the_paired_files_and_connection(
    tmp_path, queue_redis, witness, business, monkeypatch,
):
    from strider.control.worker_entry import connect_worker_store

    path, anchor = tmp_path / "events.db", tmp_path / "tip.db"
    ns = uuid4().hex
    runs = with_history(queue_redis, ns, witness, RecoveryHistory.create(path, anchor_path=anchor))
    active = start(runs, business)
    cfg = dict(type="redis", namespace=ns, host="127.0.0.1", port=queue_redis.connection_pool.connection_kwargs["port"])
    monkeypatch.setenv("STRIDER_RECOVERY_WITNESS_URL", "unix://" + witness.connection_pool.connection_kwargs["path"])
    monkeypatch.setenv("STRIDER_RECOVERY_HISTORY_PATH", str(path))
    monkeypatch.setenv("STRIDER_RECOVERY_ANCHOR_PATH", str(anchor))
    worker, clients = connect_worker_store(cfg)
    with clients:
        assert worker.record_worker_heartbeat(active.run_id, owner_epoch=1, activation_token="current")
    for name in ("STRIDER_RECOVERY_ANCHOR_PATH", "STRIDER_RECOVERY_WITNESS_URL", "STRIDER_RECOVERY_HISTORY_PATH"):
        with monkeypatch.context() as m:
            m.delenv(name)
            assert connect_worker_store(cfg) == (None, None)


def test_pair_requires_rollback_journals_and_matching_file_identity(tmp_path):
    path, anchor = tmp_path / "events.db", tmp_path / "tip.db"
    log = RecoveryHistory.create(path, anchor_path=anchor)
    other = tmp_path / "other-tip.db"
    RecoveryHistory.create(tmp_path / "other.db", anchor_path=other)
    with pytest.raises(control.RecoveryRejectedError):
        RecoveryHistory(path, anchor_path=other)
    with closing(sqlite3.connect(anchor)) as db:
        assert db.execute("PRAGMA journal_mode=WAL").fetchone() == ("wal",)
    with pytest.raises(control.RecoveryRejectedError, match="DELETE"):
        log.advance("run", *step("", "first"))


def append_in_process(path, anchor, gate, result, event):
    log = RecoveryHistory(path, anchor_path=anchor)
    parent = log.head("run")
    gate.wait(timeout=12)
    try:
        log.advance("run", *step(parent, event))
    except HistoryConflict:
        result.put("conflict")
    else:
        result.put(event)


@pytest.mark.parametrize("same", [False, True])
def test_parallel_processes_agree_on_one_child(tmp_path, same):
    path, anchor = tmp_path / "events.db", tmp_path / "tip.db"
    log = RecoveryHistory.create(path, anchor_path=anchor)
    context = multiprocessing.get_context("spawn")
    gate, result = context.Barrier(2), context.Queue()
    processes = [
        context.Process(target=append_in_process, args=(path, anchor, gate, result, name))
        for name in ("a", "a" if same else "b")
    ]
    try:
        for proc in processes:
            proc.start()
        replies = [result.get(timeout=20) for _ in processes]
        for proc in processes:
            proc.join(10)
            assert proc.exitcode == 0
    finally:
        for proc in processes:
            if proc.is_alive():
                proc.terminate()
                proc.join(5)
        result.close()
        result.join_thread()
    assert replies.count("conflict") == int(not same)
    winner = next(value for value in replies if value != "conflict")
    assert log.head("run", full=True) == step("", winner)[-1]
    with closing(sqlite3.connect(path)) as db:
        assert db.execute("SELECT count(*) FROM history").fetchone() == (1,)


def test_four_way_rewind_cannot_revive_a_closed_execution_after_reopen(
    queue_redis, business, witness, tmp_path,
):
    path, anchor = tmp_path / "events.db", tmp_path / "tip.db"
    ns = uuid4().hex
    runs = with_history(queue_redis, ns, witness, RecoveryHistory.create(path, anchor_path=anchor))
    active = start(runs, business)
    with stream_for(runs, active, [], business=business) as (_, q):
        prior = path.read_bytes()
        pair = rewind_pair(runs, q, business, witness)
        rewind_control = snapshot(queue_redis, runs.store._prefix)
        runs.stop_run(active.run_id, recovery_queue=q)
        pair()
        rewind_control()
        path.write_bytes(prior)
    fresh = with_history(queue_redis, ns, witness, RecoveryHistory(path, anchor_path=anchor))
    assert not fresh.store.record_worker_heartbeat(active.run_id, owner_epoch=1, activation_token="current")
    with pytest.raises(control.RecoveryRejectedError):
        with stream_for(fresh, active, [], business=business) as (_, queue):
            queue.claim("revived")
    assert not business.hlen(q.key_lease)


@pytest.mark.parametrize("fault", ["missing", "before_activation", "offline", "older_control"])
def test_stop_with_missing_activation_preserves_revocation_after_restore(
    queue_redis, business, witness, tmp_path, monkeypatch, fault,
):
    from redis.exceptions import ConnectionError as RedisConnectionError

    from test_control_recovery import activate
    from test_redis_continuity import interrupted

    path = tmp_path / "history.db"
    ns = uuid4().hex
    runs = with_history(queue_redis, ns, witness, RecoveryHistory.create(path))
    previous, queue = interrupted(runs, business)
    rid = uuid4().hex
    token = runs.store.freeze_recovery_checkpoint(previous, rid, queue)
    record = pinned(runs, previous, rid, queue, token).record
    before = snapshot(witness, runs.store._prefix)
    active = activate(runs, record)
    with stream_for(runs, active, [], business=business) as (_, q):
        old_control = snapshot(queue_redis, runs.store._prefix)
        lease, = q.claim("once")
        assert q.ack("a", lease.lease_token)
        restore_pair = rewind_pair(runs, q, business, witness)
        restore_control = snapshot(queue_redis, runs.store._prefix)
        with monkeypatch.context() as m:
            if fault == "older_control":
                old_control()
            if fault in ("missing", "older_control"):
                witness.delete(runs.store._witness.prefix + active.seed_generation)
            elif fault == "before_activation":
                before()
            else:
                def offline(*args):
                    raise RedisConnectionError("unavailable")

                m.setattr(witness, "eval", offline)
            with pytest.raises(RedisConnectionError if fault == "offline" else control.RecoveryRejectedError):
                runs.stop_run(rid, recovery_queue=q)
        restore_pair()
        restore_control()
    recovered = with_history(queue_redis, ns, witness, RecoveryHistory(path))
    assert not recovered.store.record_worker_heartbeat(rid, owner_epoch=1, activation_token="current")
    with pytest.raises(control.RecoveryRejectedError):
        with stream_for(recovered, active, [], business=business):
            pytest.fail("缺失的见证不能通过旧快照抹去 STOP")


@pytest.mark.parametrize("fork", [False, True])
def test_replayed_stop_cannot_disable_an_already_confirmed_successor(
    queue_redis, business, witness, tmp_path, fork,
):
    from test_control_recovery import activate

    path = tmp_path / "history.db"
    ns = uuid4().hex
    runs = with_history(queue_redis, ns, witness, RecoveryHistory.create(path))
    first = start(runs, business)
    with stream_for(runs, first, [], business=business) as (_, q):
        parent_pair = rewind_pair(runs, q, business, witness)
        parent_control = snapshot(queue_redis, runs.store._prefix)
        if fork:
            branch = tmp_path / "branch.db"
            branch.write_bytes(path.read_bytes())
            other = with_history(queue_redis, ns, witness, RecoveryHistory(branch))
            with stream_for(other, first, [], business=business) as (_, queue):
                assert queue.claim("fork")
        old_pair = rewind_pair(runs, q, business, witness)
        old_control = snapshot(queue_redis, runs.store._prefix)
        parent_pair()
        parent_control()
    fail_after_activation(runs, first)
    rid = uuid4().hex
    token = runs.store.freeze_recovery_checkpoint(first.run_id, rid, q)
    active = activate(runs, pinned(runs, first.run_id, rid, q, token).record)
    with stream_for(runs, active, [], business=business) as (_, current):
        current_pair = rewind_pair(runs, current, business, witness)
        current_control = snapshot(queue_redis, runs.store._prefix)
        old_pair()
        old_control()
        for _ in range(2):
            with pytest.raises(control.RecoveryRejectedError):
                runs.stop_run(first.run_id, recovery_queue=q)
        current_pair()
        current_control()
        assert current.claim("successor")


def test_repaired_control_head_does_not_transfer_a_prior_stop_to_a_new_revision(
    queue_redis, business, witness, tmp_path,
):
    from test_control_recovery import activate
    from test_redis_continuity import interrupted

    path = tmp_path / "history.db"
    runs = with_history(queue_redis, uuid4().hex, witness, RecoveryHistory.create(path))
    previous, queue = interrupted(runs, business)
    rid = uuid4().hex
    token = runs.store.freeze_recovery_checkpoint(previous, rid, queue)
    record = pinned(runs, previous, rid, queue, token).record
    old = snapshot(queue_redis, runs.store._prefix)
    active = activate(runs, record)
    activated = snapshot(queue_redis, runs.store._prefix)
    assert record.witness_revision != active.witness_revision
    old()
    for _ in range(2):
        with pytest.raises(control.RecoveryRejectedError):
            runs.stop_run(rid)
    activated()
    assert runs.store.record_worker_heartbeat(rid, owner_epoch=1, activation_token="current")


def test_history_change_after_witness_dispatch_cannot_consume_the_grant(
    queue_redis, business, witness, tmp_path, monkeypatch,
):
    path = tmp_path / "events.db"
    runs = with_history(queue_redis, uuid4().hex, witness, RecoveryHistory.create(path))
    active = start(runs, business)
    with stream_for(runs, active, [], business=business) as (_, q):
        prior = path.read_bytes()
        original = witness.eval
        moved = []

        def rewind(*args):
            result = original(*args)
            if args[-1].startswith("dispatch:"):
                moved.append(path.read_bytes())
                path.write_bytes(prior)
            return result

        with monkeypatch.context() as m:
            m.setattr(witness, "eval", rewind)
            with pytest.raises(control.RecoveryRejectedError):
                q.claim("late")
        assert moved and not business.hlen(q.key_lease)
        assert business.zcard(q.key_ready) == 1


def test_transport_watch_error_cannot_refund_an_unknown_transaction(
    queue_redis, business, witness, monkeypatch,
):
    from redis.exceptions import WatchError
    from strider.queue import redis_lease

    runs = with_history(queue_redis, uuid4().hex, witness, None)
    active = start(runs, business)
    with stream_for(runs, active, [], business=business) as (_, q):
        execute = redis_lease._commit_queued
        key = runs.store._witness.prefix + active.seed_generation
        previous = q._witness_cursor()

        def lose_reply(pipe, on_dispatch):
            execute(pipe, on_dispatch)
            raise WatchError("connection lost while watching")

        with monkeypatch.context() as m:
            m.setattr(redis_lease, "_commit_queued", lose_reply)
            with pytest.raises(control.RecoveryRejectedError):
                q.claim("once")
        assert q._witness_cursor() != previous
        assert witness.hmget(key, "cursor", "pending") == [previous, q._witness_cursor()]
        assert business.hlen(q.key_lease) == 1
        business.zadd(q.key_processing, {"a": 1})
        assert q.reap_expired() == (1, 0)
    fail_after_activation(runs, active)
    successor = uuid4().hex
    ticket = runs.store.freeze_recovery_checkpoint(active.run_id, successor, q)
    assert pinned(runs, active.run_id, successor, q, ticket).created


def test_redis_error_before_sending_exec_releases_only_this_reservation(
    queue_redis, business, witness, monkeypatch,
):
    from redis.exceptions import ConnectionError as RedisConnectionError

    runs = with_history(queue_redis, uuid4().hex, witness, None)
    active = start(runs, business)
    original = witness.eval

    def disconnect(*args):
        if args[-1].startswith("dispatch:"):
            raise RedisConnectionError("dispatch offline")
        return original(*args)

    with stream_for(runs, active, [], business=business) as (_, queue):
        with monkeypatch.context() as m:
            m.setattr(witness, "eval", disconnect)
            with pytest.raises(RedisConnectionError):
                queue.claim("failed")
        assert not business.hlen(queue.key_lease)
        assert queue.claim("retry")
