"""提交顺序、激活标记和最后一次跨库授权的故障回放。"""

from contextlib import ExitStack, closing
import gc
import sqlite3
from uuid import uuid4

import pytest
import redis

from strider import control
from strider.queue import redis_lease
from strider.queue.redis_lease import RedisLeaseQueue
from test_checkpoint_publication import copy_history, files, history
from test_control_recovery import activate, fail_after_activation
from test_cross_redis_authority import business, expire  # noqa: F401
from test_diagnostics_inventory import local_redis
from test_redis_anchor_recovery import confirm, setup_permit
from test_redis_checkpoint_replay import snapshot, witness  # noqa: F401
from test_redis_continuity import pinned
from test_redis_external_history import rewind_pair, start, stream_for, with_history
from test_redis_history_forks import step
from test_review3_stage1_queue import queue_redis  # noqa: F401


@pytest.mark.parametrize("damage", ["order", "receipt", "record", "guard"])
def test_full_check_validates_other_chains_on_an_open_handle(tmp_path, damage):
    paths = files(tmp_path)
    log = history(paths, create=True)
    for name in ("other", "next", "current"):
        log.advance(name, *step("", name))
    with closing(sqlite3.connect(paths[int(damage == "guard")])) as db, db:
        if damage == "guard":
            db.execute("DELETE FROM tips WHERE chain='other'")
        elif damage == "order":
            db.execute("UPDATE history SET serial=-1 WHERE serial=1")
        elif damage == "receipt":
            db.execute("UPDATE history SET receipt='broken' WHERE serial=1")
        else:
            db.execute("UPDATE history SET event='late' WHERE serial=1")
    with pytest.raises(control.RecoveryRejectedError):
        log.head("current", full=True)


@pytest.mark.parametrize("damage", ["event", "receipt", "tip"])
def test_last_global_commit_is_verified_before_appending_another_chain(tmp_path, damage):
    paths = files(tmp_path)
    log = history(paths, create=True)
    log.advance("one", *step("", "first"))
    log.advance("two", *step("", "second"))
    with closing(sqlite3.connect(paths[int(damage == "tip")])) as db, db:
        if damage == "event":
            db.execute("UPDATE history SET event='replaced' WHERE serial=2")
        elif damage == "receipt":
            db.execute("DELETE FROM history WHERE serial=1")
        else:
            db.execute("UPDATE tips SET position=3 WHERE chain='two'")
    with pytest.raises(control.RecoveryRejectedError):
        log.advance("three", *step("", "third"))


def test_acknowledged_but_inconsistent_tip_rolls_back_all_files(tmp_path):
    paths = files(tmp_path)
    log = history(paths, create=True)
    first = step("", "one")
    log.advance("run", *first)
    old = log.checkpoint()
    with closing(sqlite3.connect(paths[1])) as db:
        db.execute("""CREATE TRIGGER stale AFTER INSERT ON tips BEGIN
            UPDATE tips SET position=1 WHERE chain=NEW.chain;
        END""")
    with pytest.raises(control.RecoveryRejectedError):
        log.advance("run", *step(first[-1], "two"))
    assert log.checkpoint() == old == history(paths).checkpoint()


@pytest.mark.parametrize("file_count", [1, 2, 3])
def test_observing_another_process_dispute_pins_it_even_when_the_read_is_rejected(tmp_path, file_count):
    paths = files(tmp_path)[:file_count]
    options = dict(anchor_path=paths[1] if file_count >= 2 else None,
                   checkpoint_path=paths[2] if file_count == 3 else None)
    log = control.RecoveryHistory.create(paths[0], **options)
    row = step("", "active:revision")
    log.advance("run", *row)
    old = copy_history(paths, tmp_path / "old")
    branch = copy_history(paths, tmp_path / "writer")
    writer = control.RecoveryHistory(branch[0], anchor_path=branch[1] if file_count >= 2 else None,
                                     checkpoint_path=branch[2] if file_count == 3 else None)
    writer.dispute("run", row[-1], "revision", "stopped")
    for file, newer in zip(paths, branch):
        file.write_bytes(newer.read_bytes())
    with pytest.raises(control.RecoveryRejectedError, match="断链撤销"):
        log.head("run")
    for file, prior in zip(paths, old):
        file.write_bytes(prior.read_bytes())
    with pytest.raises(control.RecoveryRejectedError):
        log.head("run")


def test_reopen_after_six_way_restore_preserves_latest_seen_stop(queue_redis, business, witness, tmp_path):
    paths = files(tmp_path)

    def stop_and_restore():
        log = history(paths, create=True)
        runs = with_history(queue_redis, uuid4().hex, witness, log)
        active = start(runs, business)
        with stream_for(runs, active, [], business=business) as (_, q):
            earlier = log.checkpoint()
            old = copy_history(paths, tmp_path / "old")
            restore = snapshot(queue_redis, runs.store._prefix)
            rewind = rewind_pair(runs, q, business, witness)
            runs.stop_run(active.run_id, recovery_queue=q)
            stopped = log.checkpoint()
            rewind()
            restore()
        for file, backup in zip(paths, old):
            file.write_bytes(backup.read_bytes())
        return earlier, stopped, old

    earlier, stopped, old = stop_and_restore()
    gc.collect()
    with pytest.raises(control.RecoveryRejectedError):
        history(old, minimum=stopped)
    with pytest.raises(control.RecoveryRejectedError):
        history(paths, minimum=earlier)


@pytest.fixture
def claimed(queue_redis, business, witness, tmp_path):
    paths = files(tmp_path)
    log = history(paths, create=True)
    runs, prior, queue, rid, token = setup_permit(queue_redis, business, witness, (*paths[:2], log))
    record = pinned(runs, prior, rid, queue, token).record
    assert runs.store.claim_owner(rid, "sup", "host", 30, activation_token="current")[1]
    return runs.store, rid, runs.store._witness.prefix + record.seed_generation, token


@pytest.mark.parametrize("fault", ["missing", "ttl", "wrong", "wrong_type", "index", "stopping", "tip"])
def test_activation_cannot_recreate_lost_authority(claimed, queue_redis, witness, fault):
    store, rid, key, token = claimed
    marker = store._activation_key(rid)
    if fault == "missing":
        queue_redis.delete(marker)
    elif fault == "ttl":
        queue_redis.expire(marker, 120)
    elif fault == "wrong":
        queue_redis.set(marker, "other")
    elif fault == "wrong_type":
        queue_redis.delete(marker)
        queue_redis.hset(marker, "stale", "1")
    elif fault == "index":
        queue_redis.srem(store._status_keys[control.RunStatus.RUNNING], rid)
    elif fault == "tip":
        queue_redis.hdel(store._seed_counts_key, "latest:" + store.get(rid).seed_generation)
    else:
        queue_redis.sadd(store._status_keys[control.RunStatus.STOPPING], rid)
    assert not store.record_launch_intent(rid, "sup", 1, execution_backend="local_process", execution_ref="pending")[1]
    assert not store.renew_owner(rid, "sup", 1, 30)[1]
    assert not confirm(store, rid)
    assert witness.hget(key, "state") == "spent:" + token


def test_expired_probe_is_reclaimed_without_spending_the_successor(claimed, queue_redis, witness, monkeypatch):
    store, rid, key, token = claimed
    marker = store._activation_key(rid)
    with monkeypatch.context() as patch:
        patch.setattr(store._witness, "activate", lambda *args: None)
        assert not confirm(store, rid)
    assert queue_redis.exists(marker)
    expire(store, rid)
    assert not store.renew_owner(rid, "sup", 1, 30)[1]
    assert not queue_redis.exists(marker)
    assert witness.hget(key, "state") == "spent:" + token
    assert store.claim_owner(rid, "sup", "host", 30, activation_token="next", allow_expired_takeover=True)[1]
    assert store.confirm_worker_activation(
        rid, "sup", 2, pid=123, process_birth_time=1.0, activation_token="next",
        owner_lease_seconds=30, execution_ref="pid:123",
    )[1]
    assert not queue_redis.exists(marker)


@pytest.mark.parametrize("action", ["check", "supervise"])
def test_late_witness_reply_cannot_renew_a_restored_execution(
    queue_redis, business, witness, tmp_path, monkeypatch, action,
):
    log = history(files(tmp_path), create=True)
    runs = with_history(queue_redis, uuid4().hex, witness, log)
    active = start(runs, business)
    rid = active.run_id
    restore = snapshot(queue_redis, runs.store._prefix)
    send = witness.eval
    stopped = []

    def delayed(*args):
        result = send(*args)
        if not stopped and args[-1].startswith(action + ":"):
            stopped.append(runs.stop_run(rid).status)
            restore()
        return result

    monkeypatch.setattr(witness, "eval", delayed)
    if action == "check":
        assert not runs.store.record_worker_heartbeat(rid, owner_epoch=1, activation_token="current")
    else:
        record, renewed = runs.store.renew_owner(rid, "sup", 1, 30)
        assert renewed and record.status == control.RunStatus.STOPPING
    assert stopped == [control.RunStatus.STOPPING]


class RoutedBusiness:
    def __init__(self, target):
        self.target = target

    def __getattr__(self, name):
        if name == "connection_pool":
            raise AttributeError(name)
        return getattr(self.target, name)


@pytest.mark.parametrize("in_flight", [True, False])
@pytest.mark.parametrize("source_db, clone_db", [(0, None), (0, 2), (2, 0), (0, "routed"), (0, "misrouted")])
def test_clone_cannot_confirm_stop_at_dispatch(queue_redis, business, witness, tmp_path, monkeypatch, source_db, clone_db, in_flight):
    runs = with_history(queue_redis, uuid4().hex, witness, None)
    path = business.connection_pool.connection_kwargs["path"]
    with ExitStack() as stack:
        def client(db):
            return stack.enter_context(redis.Redis(unix_socket_path=path, db=db, decode_responses=True))

        business = client(source_db)
        if clone_db in ("routed", "misrouted"):
            clone = RoutedBusiness(client(2))
            if clone_db == "misrouted":
                clone.connection_pool = business.connection_pool
        else:
            clone = stack.enter_context(local_redis(tmp_path)) if clone_db is None else client(clone_db)
        active = start(runs, business)
        _, q = stack.enter_context(stream_for(runs, active, [], business=business))
        wrong = RedisLeaseQueue(q.queue_id, redis_client=clone)
        clone.set(q.key_seed_owner, business.get(q.key_seed_owner))
        clone.hset(q.key_seed_proofs, mapping=business.hgetall(q.key_seed_proofs))
        api = control.RunService(runs.store, runs.command_queue, recovery_queue_for_stop=lambda _: wrong)
        http = control.create_control_app(api, authenticator=lambda request: True).test_client()
        execute = redis_lease._commit_queued
        statuses = []

        def delayed(pipe, on_dispatch):
            if in_flight:
                on_dispatch()
            if pipe.watching and pipe.connection_pool is business.connection_pool:
                statuses.append(http.post(f"/runs/{active.run_id}/stop").status_code)
            return execute(pipe, None if in_flight else on_dispatch)

        monkeypatch.setattr(redis_lease, "_commit_queued", delayed)
        with pytest.raises(control.RecoveryRejectedError):
            q.claim("late")
        assert business.hlen(q.key_lease) == int(in_flight)
        assert statuses == [503]
        assert clone.get(q.key_seed_owner) == business.get(q.key_seed_owner)
        assert api.stop_run(active.run_id, recovery_queue=q).status == control.RunStatus.STOPPING
        assert business.get(q.key_seed_owner).startswith("!")
        assert runs.command_queue.stats().pending == 1


def test_missing_run_prunes_only_its_orphan_marker(claimed, queue_redis):
    store, rid, _, _ = claimed
    marker = store._activation_key(rid)
    assert queue_redis.exists(marker)
    store._prune_indexes([rid])
    assert queue_redis.exists(marker)
    queue_redis.delete(store._run_key(rid))
    assert not store.list_runs(status=control.RunStatus.RUNNING)
    assert not queue_redis.exists(marker)


def test_launch_phase_cannot_replay_an_earlier_marker(claimed, queue_redis):
    store, rid, _, _ = claimed
    marker = store._activation_key(rid)
    original = queue_redis.get(marker)
    assert store.record_launch_intent(
        rid, "sup", 1, execution_backend="local_process", execution_ref="pending",
    )[1]
    spawned = queue_redis.get(marker)
    assert spawned and spawned != original
    assert store.resolve_launch_intent(
        rid, expected_owner_epoch=1, expected_execution_ref="pending",
        actual_execution_ref="pid:123", pid=123, process_birth_time=1.0,
    )[1]
    resolved = queue_redis.get(marker)
    assert resolved and resolved != spawned
    queue_redis.set(marker, spawned)
    assert not confirm(store, rid)
    queue_redis.set(marker, resolved)
    assert store.confirm_worker_activation(
        rid, "sup", 1, pid=123, process_birth_time=1.0, activation_token="current",
        owner_lease_seconds=30, execution_ref="pid:123", execution_backend="local_process",
    )[1]
    assert not queue_redis.exists(marker)


def test_binding_requires_a_known_business_database(queue_redis, business, witness):
    runs = with_history(queue_redis, uuid4().hex, witness, None)
    active = start(runs, business)
    with pytest.raises(control.RecoveryRejectedError, match="逻辑库"):
        with stream_for(runs, active, [], business=RoutedBusiness(business)):
            pytest.fail("无法确认业务库编号时不得绑定")


def test_dispute_after_two_handoffs_cannot_be_erased_by_restoring_redis(
    queue_redis, business, witness, tmp_path,
):
    paths = files(tmp_path)
    log = history(paths, create=True)
    ns = uuid4().hex
    runs = with_history(queue_redis, ns, witness, log)
    active = start(runs, business)
    key = runs.store._witness.prefix + active.seed_generation
    earliest = snapshot(witness, runs.store._prefix)
    for _ in range(2):
        with stream_for(runs, active, [], business=business) as (_, q):
            assert business.zcard(q.key_ready) == 1
        fail_after_activation(runs, active)
        successor = uuid4().hex
        token = runs.store.freeze_recovery_checkpoint(active.run_id, successor, q)
        active = activate(runs, pinned(runs, active.run_id, successor, q, token).record)
    with stream_for(runs, active, [], business=business) as (_, q):
        current = rewind_pair(runs, q, business, witness)
        restore = snapshot(queue_redis, runs.store._prefix)
        earliest()
        with pytest.raises(control.RecoveryRejectedError, match="撤销证据"):
            runs.stop_run(active.run_id, recovery_queue=q)
        minimum = log.checkpoint()
        current()
        restore()
    fresh = history(copy_history(paths, tmp_path / "restart"), minimum=minimum)
    with pytest.raises(control.RecoveryRejectedError, match="断链撤销"):
        fresh.head(key)
    restarted = with_history(queue_redis, ns, witness, fresh)
    assert not restarted.store.record_worker_heartbeat(active.run_id, owner_epoch=1, activation_token="current")
    with pytest.raises(control.RecoveryRejectedError):
        with stream_for(restarted, active, [], business=business):
            pytest.fail("恢复旧快照不得绕过跨代撤销")


@pytest.mark.parametrize("stage", ["claimed", "activated"])
def test_general_update_cannot_replace_a_witnessed_activation(claimed, stage):
    store, rid, _, _ = claimed
    if stage == "activated":
        assert confirm(store, rid)
    original = store.get(rid)
    with pytest.raises(control.RecoveryRejectedError):
        store.transition(
            rid, expected_statuses=(control.RunStatus.RUNNING,),
            updater=lambda rec: setattr(rec, "activation_token", "earlier"),
        )
    assert store.get(rid) == original
    if stage == "claimed":
        assert confirm(store, rid)
    assert not store.record_worker_heartbeat(rid, owner_epoch=1, activation_token="earlier")
    assert store.record_worker_heartbeat(rid, owner_epoch=1, activation_token="current")


def test_corrupt_marker_never_blocks_stop(claimed, queue_redis, witness):
    store, rid, key, token = claimed
    marker = store._activation_key(rid)
    queue_redis.delete(marker)
    queue_redis.hset(marker, "stale", "1")
    runs = control.RunService(store, control.RedisCommandQueue(queue_redis, store.namespace))
    assert runs.stop_run(rid).status == control.RunStatus.STOPPING
    assert not queue_redis.exists(marker)
    assert witness.hget(key, "state") == "closed:" + token


@pytest.mark.parametrize("fault", ["marker", "index"])
def test_activation_rechecks_the_observation_before_reserving(claimed, queue_redis, witness, monkeypatch, fault):
    store, rid, key, token = claimed
    send = store._script_confirm_activation
    before = witness.hget(key, "head")

    def change(*, keys, args, **kwargs):
        result = send(keys=keys, args=args, **kwargs)
        if "client" not in kwargs:
            if fault == "marker":
                marker = store._activation_key(rid)
                queue_redis.delete(marker)
                queue_redis.hset(marker, "stale", "1")
            else:
                queue_redis.sadd(store._status_keys[control.RunStatus.STOPPING], rid)
        return result

    monkeypatch.setattr(store, "_script_confirm_activation", change)
    assert not confirm(store, rid)
    assert witness.hmget(key, "state", "head") == ["spent:" + token, before]


@pytest.mark.parametrize("stage", ["claimed", "activated"])
def test_generic_update_cannot_extend_an_expired_witnessed_lease(claimed, stage):
    store, rid, _, _ = claimed
    if stage == "activated":
        assert confirm(store, rid)
    expire(store, rid)
    with pytest.raises(control.RecoveryRejectedError):
        store.transition(
            rid, expected_statuses=None,
            updater=lambda rec: setattr(rec, "owner_lease_expires_at", store.server_time() + 60),
        )
    assert not confirm(store, rid)
    assert not store.record_worker_heartbeat(rid, owner_epoch=1, activation_token="current")


@pytest.mark.parametrize("update", ["process", "heartbeat", "reopen"])
def test_generic_update_cannot_replace_worker_or_reopen_its_admission(claimed, update):
    store, rid, _, _ = claimed
    assert confirm(store, rid)
    if update == "heartbeat":
        assert store._begin_local_worker(rid, "current", 1, 123)
    if update == "reopen":
        assert store.transition(
            rid, expected_statuses=None, updater=lambda rec: setattr(rec, "status", control.RunStatus.STOPPING),
        )[1]

    def change(rec):
        if update == "process":
            rec.pid, rec.execution_ref = 456, "pid:456"
        elif update == "heartbeat":
            rec.worker_heartbeat_at = None
        else:
            rec.status = control.RunStatus.RUNNING

    with pytest.raises(control.RecoveryRejectedError):
        store.transition(rid, expected_statuses=None, updater=change)
    assert not store._begin_local_worker(rid, "current", 1, 456)
    assert store._begin_local_worker(rid, "current", 1, 123) == (update == "process")
