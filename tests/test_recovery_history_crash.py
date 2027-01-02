"""实际进程退出、SQLite 回滚日志恢复，以及由调用方独立保管的历史下限。"""

from contextlib import closing
import json
import multiprocessing
import os
from pathlib import Path
import sqlite3
from uuid import uuid4

import pytest

from strider import control
from strider.control.history import RecoveryHistory
from test_cross_redis_authority import business  # noqa: F401
from test_redis_anchor_recovery import confirm, pair, setup_permit  # noqa: F401
from test_redis_checkpoint_replay import snapshot, witness  # noqa: F401
from test_redis_continuity import pinned
from test_redis_external_history import rewind_pair, start, stream_for, with_history
from test_redis_history_forks import step
from test_review3_stage1_queue import queue_redis  # noqa: F401


def test_shared_progress_does_not_skip_initial_integrity_check(pair):
    path, anchor, log = pair
    log.advance("run", *step("", "first"))
    log.advance("run", *step(log.head("run"), "second"))
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("DELETE FROM history WHERE position=1")
    other = RecoveryHistory(path, anchor_path=anchor)
    with pytest.raises(control.RecoveryRejectedError, match="断链"):
        other.head("run")


def run_children(children, expected):
    started = []
    try:
        for child in children:
            child.start()
            started.append(child)
        for child in started:
            child.join(20)
            assert child.exitcode == expected
    finally:
        for child in started:
            if child.is_alive():
                child.terminate()
                child.join(5)
            child.close()


def exit_during_append(path, anchor, stage):
    log = RecoveryHistory(path, anchor_path=anchor)
    parent, event, evidence, head = step(log.head("run"), "consume")
    insert = log._insert

    def crash(db, *row):
        if stage == "first":
            db.execute("INSERT INTO main.history VALUES (?, ?, ?, ?, ?, ?)", row)
        else:
            insert(db, *row)
        # 用很小的页缓存迫使脏页在提交前落盘。进程直接退出，不能依赖 Python 清理连接。
        for name in (["main"] if stage == "first" else ["main", "guard"]):
            db.execute(f"PRAGMA {name}.cache_size=2")
            db.execute(f"CREATE TABLE {name}.spill (data BLOB)")
            db.execute(f"INSERT INTO {name}.spill VALUES (zeroblob(65536))")
        os._exit(71)

    if stage != "committed":
        log._insert = crash
    log.advance("run", parent, event, evidence, head)
    os._exit(72)


@pytest.mark.parametrize("stage", ["first", "both", "committed"])
def test_double_file_crash_reopens_only_a_complete_commit(pair, stage):
    path, anchor, log = pair
    first = step("", "freeze")
    log.advance("run", *first)
    proc = multiprocessing.get_context("spawn").Process(target=exit_during_append, args=(path, anchor, stage))
    run_children([proc], 72 if stage == "committed" else 71)
    if stage != "committed":
        assert Path(str(path) + "-journal").stat().st_size > 512
        if stage == "both":
            assert Path(str(anchor) + "-journal").stat().st_size > 512
    reopened = RecoveryHistory(path, anchor_path=anchor)
    head = reopened.head("run", full=True)
    assert head == (step(first[-1], "consume")[-1] if stage == "committed" else first[-1])
    for file in (path, anchor):
        with closing(sqlite3.connect(file)) as db:
            assert db.execute("PRAGMA integrity_check").fetchone() == ("ok",)
            assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='spill'").fetchone()
    reopened.advance("run", *step(head, "resume"))
    assert log.head("run", full=True) == step(head, "resume")[-1]


@pytest.mark.parametrize("fault", ["rollback", "fork", "truncated", "duplicate", "unrelated", "advanced"])
def test_checkpoint_verifies_every_pinned_chain_in_a_fresh_copy(pair, tmp_path, fault):
    path, anchor, log = pair
    with pytest.raises(control.RecoveryRejectedError):
        log.checkpoint()
    log.advance("one", *step("", "freeze"))
    old = path.read_bytes(), anchor.read_bytes()
    log.advance("two", *step("", "active"))
    minimum = log.checkpoint()
    if fault == "advanced":
        log.advance("two", *step(log.head("two"), "stop"))
    other, guard = tmp_path / "copy.db", tmp_path / "copy-tip.db"
    if fault == "unrelated":
        RecoveryHistory.create(other, anchor_path=guard)
    else:
        data = old if fault in ("rollback", "fork") else (path.read_bytes(), anchor.read_bytes())
        other.write_bytes(data[0])
        guard.write_bytes(data[1])
    if fault == "fork":
        RecoveryHistory(other, anchor_path=guard).advance("two", *step("", "other"))
    if fault == "truncated":
        minimum = minimum[:-1]
    if fault == "duplicate":
        payload = json.loads(minimum)
        payload[2].append(payload[2][0])
        minimum = json.dumps(payload)
    if fault == "advanced":
        fresh = RecoveryHistory(other, anchor_path=guard, minimum_checkpoint=minimum)
        assert fresh.checkpoint() == log.checkpoint()
        return
    with pytest.raises(control.RecoveryRejectedError):
        RecoveryHistory(other, anchor_path=guard, minimum_checkpoint=minimum)


def test_worker_rejects_five_way_rewind_with_an_independent_checkpoint(
    queue_redis, business, witness, pair, tmp_path, monkeypatch,
):
    from strider.control.worker_entry import connect_worker_store

    path, anchor, log = pair
    ns = uuid4().hex
    runs = with_history(queue_redis, ns, witness, log)
    active = start(runs, business)
    old, guard = tmp_path / "old.db", tmp_path / "old-tip.db"
    with stream_for(runs, active, [], business=business) as (_, queue):
        active_checkpoint = log.checkpoint()
        old.write_bytes(path.read_bytes())
        guard.write_bytes(anchor.read_bytes())
        restore = snapshot(queue_redis, runs.store._prefix)
        rewind = rewind_pair(runs, queue, business, witness)
        runs.stop_run(active.run_id, recovery_queue=queue)
        stopped_checkpoint = log.checkpoint()
        rewind()
        restore()
    cfg = dict(type="redis", namespace=ns, host="127.0.0.1", port=queue_redis.connection_pool.connection_kwargs["port"])
    monkeypatch.setenv("STRIDER_RECOVERY_WITNESS_URL", "unix://" + witness.connection_pool.connection_kwargs["path"])
    monkeypatch.setenv("STRIDER_RECOVERY_HISTORY_PATH", str(old))
    monkeypatch.setenv("STRIDER_RECOVERY_ANCHOR_PATH", str(guard))
    monkeypatch.setenv("STRIDER_RECOVERY_HISTORY_CHECKPOINT", stopped_checkpoint)
    assert connect_worker_store(cfg) == (None, None)
    # 一个更早的可信下限无法证明它之后曾发生过 STOP。
    monkeypatch.setenv("STRIDER_RECOVERY_HISTORY_CHECKPOINT", active_checkpoint)
    worker, clients = connect_worker_store(cfg)
    with clients:
        assert worker.record_worker_heartbeat(active.run_id, owner_epoch=1, activation_token="current")


def test_checkpoint_preserves_a_disputed_stop_across_cold_restart(
    queue_redis, business, witness, pair, tmp_path,
):
    path, anchor, log = pair
    runs = with_history(queue_redis, uuid4().hex, witness, log)
    active = start(runs, business)
    key = runs.store._witness.prefix + active.seed_generation
    with stream_for(runs, active, [], business=business) as (_, q):
        old = path.read_bytes(), anchor.read_bytes()
        witness.delete(key)
        with pytest.raises(control.RecoveryRejectedError, match="撤销证据"):
            runs.stop_run(active.run_id, recovery_queue=q)
    minimum = log.checkpoint()
    copy, guard = tmp_path / "copy.db", tmp_path / "copy-tip.db"
    copy.write_bytes(path.read_bytes())
    guard.write_bytes(anchor.read_bytes())
    fresh = RecoveryHistory(copy, anchor_path=guard, minimum_checkpoint=minimum)
    with pytest.raises(control.RecoveryRejectedError, match="断链撤销"):
        fresh.head(key)
    prior, prior_guard = tmp_path / "prior.db", tmp_path / "prior-tip.db"
    prior.write_bytes(old[0])
    prior_guard.write_bytes(old[1])
    with pytest.raises(control.RecoveryRejectedError, match="可信检查点"):
        RecoveryHistory(prior, anchor_path=prior_guard, minimum_checkpoint=minimum)


def activation_process(files, port, witness_socket, namespace, rid, gate, result):
    import redis
    from strider.control.checkpoints import _CONTROL_HISTORY

    with redis.Redis(host="127.0.0.1", port=port) as ctrl, redis.Redis(
        unix_socket_path=witness_socket, decode_responses=True,
    ) as third:
        log = RecoveryHistory(files[0], anchor_path=files[1], checkpoint_path=files[2])
        store = with_history(ctrl, namespace, third, log).store
        reserve = store._witness.activate
        evaluate = redis.client.Pipeline.eval

        def compete(*args):
            gate.wait(timeout=10)
            return reserve(*args)

        def interrupt(pipe, script, *args):
            if script == _CONTROL_HISTORY:
                os._exit(73)
            return evaluate(pipe, script, *args)

        if gate is None:
            redis.client.Pipeline.eval = interrupt
        else:
            store._witness.activate = compete
        result.put(confirm(store, rid))


@pytest.mark.parametrize("tracked", [False, True])
@pytest.mark.parametrize("crash", [False, True])
def test_activation_consumption_across_real_processes(queue_redis, business, witness, tmp_path, crash, tracked):
    path, anchor = tmp_path / "history.db", tmp_path / "tips.db"
    checkpoint = tmp_path / "checkpoint.db" if tracked else None
    log = RecoveryHistory.create(path, anchor_path=anchor, checkpoint_path=checkpoint)
    runs, prior, queue, rid, token = setup_permit(queue_redis, business, witness, (path, anchor, log))
    record = pinned(runs, prior, rid, queue, token).record
    before = log.checkpoint()
    store = runs.store
    assert store.claim_owner(rid, "sup", "host", 60, activation_token="current")[1]
    ctx = multiprocessing.get_context("spawn")
    gate, results = (None if crash else ctx.Barrier(2)), ctx.Queue()
    args = ((path, anchor, checkpoint), queue_redis.connection_pool.connection_kwargs["port"],
            witness.connection_pool.connection_kwargs["path"], store.namespace, rid, gate, results)
    children = [ctx.Process(target=activation_process, args=args) for _ in range(1 if crash else 2)]
    try:
        run_children(children, 73 if crash else 0)
        if not crash:
            assert sorted(results.get(timeout=2) for _ in children) == [False, True]
    finally:
        results.close()
        results.join_thread()
    key = store._witness.prefix + record.seed_generation
    state, revision, head = witness.hmget(key, "state", "revision", "head")
    expected = f"reserved:{token}:{record.witness_revision}" if crash else "active:" + token
    assert state == expected and log.head(key, full=True) == head
    assert not confirm(store, rid)
    reopened = RecoveryHistory(path, anchor_path=anchor, checkpoint_path=checkpoint, minimum_checkpoint=before)
    assert reopened.head(key) == head
    if tracked:
        assert json.loads(reopened.checkpoint())[2][0] == json.loads(before)[2][0] + (1 if crash else 2)
    assert queue_redis.hget(store._seed_counts_key, "history:" + record.seed_generation).decode() == head
    current = runs.get_run(rid)
    assert (current.witness_revision == revision) == (not crash)
    assert store.record_worker_heartbeat(rid, owner_epoch=1, activation_token="current") == (not crash)
    if crash:
        assert runs.stop_run(rid).status == control.RunStatus.STOPPING
        assert witness.hmget(key, "state", "revision") == ["closed:" + token, record.witness_revision]
