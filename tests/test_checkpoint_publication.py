"""独立检查点回放、刷新竞争和跨库取消。"""

from contextlib import closing
import json
import multiprocessing
import os
import sqlite3
from uuid import uuid4

import pytest
import redis

from strider import control
from strider.queue import redis_lease
from test_cross_redis_authority import business  # noqa: F401
from test_redis_checkpoint_replay import snapshot, witness  # noqa: F401
from test_redis_external_history import rewind_pair, start, stream_for, with_history
from test_redis_history_forks import step
from test_recovery_history_crash import run_children
from test_review3_stage1_queue import queue_redis  # noqa: F401


def files(directory):
    return directory / "history.db", directory / "tips.db", directory / "checkpoint.db"


def history(paths, *, create=False, minimum=None):
    path, anchor, checkpoint = paths
    if create:
        return control.RecoveryHistory.create(path, anchor_path=anchor, checkpoint_path=checkpoint)
    return control.RecoveryHistory(path, anchor_path=anchor, checkpoint_path=checkpoint, minimum_checkpoint=minimum)


def test_old_portable_checkpoint_cannot_override_published_stop(queue_redis, business, witness, tmp_path):
    paths = files(tmp_path)
    log = history(paths, create=True)
    runs = with_history(queue_redis, uuid4().hex, witness, log)
    active = start(runs, business)
    with stream_for(runs, active, [], business=business) as (_, queue):
        old = log.checkpoint()
        prior = [file.read_bytes() for file in paths]
        restore = snapshot(queue_redis, runs.store._prefix)
        rewind = rewind_pair(runs, queue, business, witness)
        runs.stop_run(active.run_id, recovery_queue=queue)
        rewind()
        restore()
    target = tmp_path / "restart"
    target.mkdir()
    copied = files(target)
    for path, data in zip(copied, [prior[0], prior[1], paths[2].read_bytes()]):
        path.write_bytes(data)
    with pytest.raises(control.RecoveryRejectedError):
        history(copied, minimum=old)
    with pytest.raises(control.RecoveryRejectedError):
        control.RecoveryHistory(copied[0], anchor_path=copied[1], minimum_checkpoint=old)


@pytest.mark.parametrize("routed", [False, True])
def test_watched_business_write_uses_the_reserved_connection(queue_redis, business, witness, routed):
    class RoutedControl:
        # 路由客户端只有各节点的连接池，不能通过顶层客户端判断共池。
        def __getattr__(self, name):
            if name == "connection_pool":
                raise AttributeError(name)
            return getattr(queue_redis, name)

    runs = with_history(RoutedControl() if routed else queue_redis, uuid4().hex, witness, None)
    active = start(runs, business)
    path = business.connection_pool.connection_kwargs["path"]
    with redis.Redis(unix_socket_path=path, max_connections=1, decode_responses=True) as single:
        with stream_for(runs, active, [], business=single) as (_, q):
            lease, = q.claim("consume")
            assert q.ack("a", lease.lease_token)


def test_service_resolves_business_queue_at_the_last_dispatch(queue_redis, business, witness, monkeypatch):
    runs = with_history(queue_redis, uuid4().hex, witness, None)
    active = start(runs, business)
    with stream_for(runs, active, [], business=business) as (_, queue):
        resolved = []

        def resolve(queue_id):
            resolved.append(queue_id)
            return queue

        api = control.RunService(runs.store, runs.command_queue, recovery_queue_for_stop=resolve)
        http = control.create_control_app(api, authenticator=lambda request: True).test_client()
        execute = redis_lease._commit_queued

        def stop(pipe, *args, **kwargs):
            if pipe.connection_pool is business.connection_pool and pipe.watching:
                assert http.post(f"/runs/{active.run_id}/stop").status_code == 202
            return execute(pipe, *args, **kwargs)

        monkeypatch.setattr(redis_lease, "_commit_queued", stop)
        with pytest.raises(control.RecoveryRejectedError):
            queue.claim("late")
        assert resolved == [queue.queue_id]
        assert not business.hlen(queue.key_lease)
        assert business.zcard(queue.key_ready) == 1


def copy_history(paths, folder):
    folder.mkdir()
    copied = files(folder)
    for target, source in zip(copied, paths):
        target.write_bytes(source.read_bytes())
    return copied


@pytest.mark.parametrize("fault", ["rollback", "fork", "missing", "old_pair", "old_history", "wal"])
def test_live_and_cold_handles_require_the_same_publication(tmp_path, fault):
    paths = files(tmp_path)
    log = history(paths, create=True)
    log.advance("a", *step("", "freeze"))
    old = copy_history(paths, tmp_path / "old")
    minimum = log.checkpoint()
    log.advance("b", *step("", "active"))
    if fault == "fork":
        history(old).advance("b", *step("", "closed"))
    if fault in ("fork", "rollback"):
        paths[2].write_bytes(old[2].read_bytes())
    if fault in ("old_pair", "old_history"):
        paths[0].write_bytes(old[0].read_bytes())
        if fault == "old_pair":
            paths[1].write_bytes(old[1].read_bytes())
    if fault == "missing":
        paths[2].unlink()
    if fault == "wal":
        with closing(sqlite3.connect(paths[2])) as db:
            assert db.execute("PRAGMA journal_mode=WAL").fetchone() == ("wal",)
    with pytest.raises(control.RecoveryRejectedError):
        log.head("a")
    with pytest.raises(control.RecoveryRejectedError):
        history(paths, minimum=minimum)
    with pytest.raises(control.RecoveryRejectedError):
        log.advance("other", *step("", "late"))
    assert paths[2].exists() == (fault != "missing")


def test_global_order_rejects_an_equally_long_fork_and_an_invalid_prefix(tmp_path):
    paths = files(tmp_path)
    log = history(paths, create=True)
    log.advance("root", *step("", "start"))
    other = copy_history(paths, tmp_path / "other")
    branch = history(other)
    for name in ("a", "b"):
        log.advance(name, *step("", "append"))
    for name in ("b", "a"):
        branch.advance(name, *step("", "append"))
    assert log.checkpoint() != branch.checkpoint()
    with pytest.raises(control.RecoveryRejectedError):
        history(other, minimum=log.checkpoint())
    with closing(sqlite3.connect(paths[0])) as db, db:
        db.execute("UPDATE history SET receipt='broken' WHERE serial=1")
    with pytest.raises(control.RecoveryRejectedError):
        history(paths)
    with pytest.raises(control.RecoveryRejectedError):
        log.checkpoint()


@pytest.mark.parametrize("index, operation", [(0, "INSERT ON history"), (1, "INSERT ON tips"), (2, "UPDATE ON checkpoint")])
def test_failed_checkpoint_refresh_does_not_advance_any_file(tmp_path, index, operation):
    paths = files(tmp_path)
    log = history(paths, create=True)
    first = step("", "start")
    log.advance("one", *first)
    old = log.checkpoint()
    with closing(sqlite3.connect(paths[index])) as db:
        db.execute(f"CREATE TRIGGER skip BEFORE {operation} BEGIN SELECT RAISE(IGNORE); END")
    with pytest.raises(control.RecoveryRejectedError):
        log.advance("one", *step(first[-1], "stop"))
    assert history(paths, minimum=old).checkpoint() == old
    with closing(sqlite3.connect(paths[index])) as db:
        db.execute("DROP TRIGGER skip")
    log.advance("one", *step(first[-1], "stop"))
    assert history(paths, minimum=old).checkpoint() != old


def append_child(paths, name, barrier):
    log = history(paths)
    prior = log.head(name)
    barrier.wait(timeout=15)
    for i in range(4):
        row = step(prior, "append" + str(i))
        log.advance(name, *row)
        log.advance(name, *row)
        prior = row[-1]


def test_processes_refresh_one_checkpoint_without_clobbering_other_chains(tmp_path):
    paths = files(tmp_path)
    log = history(paths, create=True)
    log.advance("prior", *step("", "freeze"))
    saved = log.checkpoint()
    ctx = multiprocessing.get_context("spawn")
    barrier = ctx.Barrier(2)
    run_children([ctx.Process(target=append_child, args=(paths, key, barrier)) for key in ("one", "two")], 0)
    recovered = history(paths, minimum=saved)
    assert json.loads(recovered.checkpoint())[2][0] == 9
    assert log.checkpoint() == recovered.checkpoint()
    for name in ("one", "two"):
        head = ""
        for i in range(4):
            head = step(head, "append" + str(i))[-1]
        assert recovered.head(name) == head


def crash_during_publication(paths, stage):
    log = history(paths)
    insert = log._insert

    def fail(db, *args):
        if stage == "before_tip":
            db.create_function("crash_now", 0, lambda: os._exit(74))
            db.execute("CREATE TEMP TRIGGER crash BEFORE INSERT ON guard.tips BEGIN SELECT crash_now(); END")
        else:
            insert(db, *args)
        for schema in ("main", "guard", "published"):
            db.execute(f"PRAGMA {schema}.cache_size=2")
            db.execute(f"CREATE TABLE {schema}.spill (data BLOB)")
            db.execute(f"INSERT INTO {schema}.spill VALUES (zeroblob(65536))")
        if stage == "before_tip":
            insert(db, *args)
            raise AssertionError("未触发链头写入")
        os._exit(74)

    if stage != "committed":
        log._insert = fail
    log.advance("two", *step("", "stop"))
    os._exit(75)


@pytest.mark.parametrize("stage", ["before_tip", "before_commit", "committed"])
def test_hot_journals_recover_history_tips_and_checkpoint_together(tmp_path, stage):
    paths = files(tmp_path)
    log = history(paths, create=True)
    log.advance("one", *step("", "start"))
    old = log.checkpoint()
    ctx = multiprocessing.get_context("spawn")
    committed = stage == "committed"
    run_children([ctx.Process(target=crash_during_publication, args=(paths, stage))], 75 if committed else 74)
    if not committed:
        for path in paths:
            assert path.with_name(path.name + "-journal").stat().st_size > 512
    fresh = history(paths, minimum=old)
    assert (fresh.checkpoint() == old) == (not committed)
    assert fresh.head("two") == (step("", "stop")[-1] if committed else "")
    fresh.advance("two", *step("", "stop"))
    assert history(paths).checkpoint() == log.checkpoint()
    assert json.loads(log.checkpoint())[2][0] == 2
    for path in paths:
        with closing(sqlite3.connect(path)) as db:
            assert db.execute("PRAGMA integrity_check").fetchone() == ("ok",)
            assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='spill'").fetchone()


def test_stop_resolution_failure_keeps_control_and_witness_closed(queue_redis, business, witness):
    runs = with_history(queue_redis, uuid4().hex, witness, None)
    active = start(runs, business)
    with stream_for(runs, active, [], business=business) as (_, queue):
        def failed(queue_id):
            assert queue_id == queue.queue_id
            raise RuntimeError("queue offline")

        api = control.RunService(runs.store, runs.command_queue, recovery_queue_for_stop=failed)
        with pytest.raises(RuntimeError, match="queue offline"):
            api.stop_run(active.run_id)
        assert runs.get_run(active.run_id).status == control.RunStatus.STOPPING
        key = runs.store._witness.prefix + active.seed_generation
        assert witness.hget(key, "state") == "closed:" + active.recovery_checkpoint
        assert api.stop_run(active.run_id, recovery_queue=queue)
        assert runs.command_queue.stats().pending == 1


def test_shared_control_and_queue_pool_during_recovery(queue_redis, witness):
    port = queue_redis.connection_pool.connection_kwargs["port"]
    with redis.Redis(host="127.0.0.1", port=port, max_connections=1, decode_responses=True) as single:
        runs = with_history(single, uuid4().hex, witness, None)
        active = start(runs, single)
        with stream_for(runs, active, [], business=single) as (_, q):
            lease, = q.claim("consume")
            assert q.ack("a", lease.lease_token)


@pytest.mark.parametrize("fault", ["continuous", "expired", "termination"])
def test_activation_survives_only_continuous_lease_renewal(queue_redis, business, witness, monkeypatch, fault):
    import time
    from test_cross_redis_authority import expire
    from test_redis_continuity import interrupted, pinned

    runs = with_history(queue_redis, uuid4().hex, witness, None)
    prior, q = interrupted(runs, business)
    rid = uuid4().hex
    store = runs.store
    token = store.freeze_recovery_checkpoint(prior, rid, q)
    record = pinned(runs, prior, rid, q, token).record
    assert store.claim_owner(rid, "sup", "host", 0.5 if fault == "continuous" else 30, activation_token="current")[1]
    send = store._script_confirm_activation
    renewals = []

    def race(*, keys, args, **kwargs):
        if args[-1] == token:
            if fault == "termination":
                assert store.claim_termination(rid, expected_owner_epoch=1, terminator_id="sup", allow_same_owner=True)[1]
            else:
                if fault == "expired":
                    expire(store, rid)
                renewals.append(store.renew_owner(rid, "sup", 1, 30)[1])
                if fault == "continuous":
                    time.sleep(0.55)
        return send(keys=keys, args=args, **kwargs)

    monkeypatch.setattr(store, "_script_confirm_activation", race)
    _, confirmed = store.confirm_worker_activation(
        rid, "sup", 1, pid=123, process_birth_time=1.0, activation_token="current",
        owner_lease_seconds=0.5 if fault == "continuous" else 30, execution_ref="pid:123",
    )
    assert confirmed == (fault == "continuous")
    key = store._witness.prefix + record.seed_generation
    if fault == "termination":
        assert witness.hget(key, "state") == "closed:" + token
    else:
        assert renewals == [fault == "continuous"]
    if fault == "expired":
        # 已预留后 WATCH 中止时无法排除同代 STOP 回放。接管不能再次激活，须核实原执行。
        revision = witness.hget(key, "revision")
        assert witness.hget(key, "state") == f"reserved:{token}:{record.witness_revision}"
        assert revision != record.witness_revision
        assert store.claim_owner(rid, "sup", "host", 30, activation_token="next", allow_expired_takeover=True)[1]
        assert not store.confirm_worker_activation(
            rid, "sup", 2, pid=456, process_birth_time=2.0, activation_token="next",
            owner_lease_seconds=30, execution_ref="pid:456",
        )[1]
        assert witness.hget(key, "revision") == revision
        assert runs.stop_run(rid).status == control.RunStatus.STOPPING
        assert witness.hmget(key, "state", "revision") == ["closed:" + token, record.witness_revision]


def test_worker_requires_the_configured_checkpoint_and_rejects_a_fork(
    queue_redis, business, witness, monkeypatch, tmp_path,
):
    from strider.control.worker_entry import connect_worker_store

    paths = files(tmp_path)
    log = history(paths, create=True)
    runs = with_history(queue_redis, uuid4().hex, witness, log)
    active = start(runs, business)
    fork = copy_history(paths, tmp_path / "fork")
    minimum = log.checkpoint()
    cfg = dict(type="redis", namespace=runs.store.namespace, host="127.0.0.1",
               port=queue_redis.connection_pool.connection_kwargs["port"])
    monkeypatch.setenv("STRIDER_RECOVERY_WITNESS_URL", "unix://" + witness.connection_pool.connection_kwargs["path"])
    monkeypatch.setenv("STRIDER_RECOVERY_HISTORY_PATH", str(paths[0]))
    monkeypatch.setenv("STRIDER_RECOVERY_ANCHOR_PATH", str(paths[1]))
    monkeypatch.setenv("STRIDER_RECOVERY_HISTORY_CHECKPOINT", minimum)
    monkeypatch.delenv("STRIDER_RECOVERY_CHECKPOINT_PATH", raising=False)
    assert connect_worker_store(cfg) == (None, None)
    monkeypatch.setenv("STRIDER_RECOVERY_CHECKPOINT_PATH", str(paths[2]))
    worker, clients = connect_worker_store(cfg)
    with clients:
        assert worker.record_worker_heartbeat(active.run_id, owner_epoch=1, activation_token="current")
        history(fork).advance("other", *step("", "branch"))
        paths[2].write_bytes(fork[2].read_bytes())
        assert not worker.record_worker_heartbeat(active.run_id, owner_epoch=1, activation_token="current")
    assert connect_worker_store(cfg) == (None, None)


def test_missing_ack_confirmation_advances_once_across_generations(
    queue_redis, business, witness, monkeypatch, tmp_path,
):
    from test_control_recovery import activate, fail_after_activation
    from test_redis_continuity import pinned

    paths = files(tmp_path)
    log = history(paths, create=True)
    ns = uuid4().hex
    runs = with_history(queue_redis, ns, witness, log)
    active = start(runs, business)
    with stream_for(runs, active, [], business=business) as (_, queue):
        lease, = queue.claim("consume")
        live = runs.store._witness.live

        def disconnect(*args, **kwargs):
            if args[3] == "commit":
                raise ConnectionError("lost confirmation")
            return live(*args, **kwargs)

        with monkeypatch.context() as patch:
            patch.setattr(runs.store._witness, "live", disconnect)
            with pytest.raises(ConnectionError, match="lost confirmation"):
                queue.ack("a", lease.lease_token)
        assert business.zcard(queue.key_completed) == 1
    minimum = log.checkpoint()
    for _ in range(2):
        fail_after_activation(runs, active)
        runs = with_history(queue_redis, ns, witness, history(paths, minimum=minimum))
        old = active.run_id
        successor = uuid4().hex
        permit = runs.store.freeze_recovery_checkpoint(old, successor, queue)
        active = activate(runs, pinned(runs, old, successor, queue, permit).record)
        assert not runs.store.record_worker_heartbeat(old, owner_epoch=1, activation_token="current")
        with stream_for(runs, active, [], business=business) as (_, queue):
            assert queue.claim("successor") == []
            assert business.zcard(queue.key_completed) == 1
    assert history(paths, minimum=minimum).checkpoint() != minimum
