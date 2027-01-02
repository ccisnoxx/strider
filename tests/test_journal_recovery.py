"""独立写前日志、首报关闭和恢复对账的并发边界。"""

import json
import multiprocessing
import os
from uuid import uuid4

import pytest
import redis

from strider import control
from strider.queue import redis_lease
from test_cross_redis_authority import business, expire  # noqa: F401
from test_receipt_registry import interrupt_publication, registered  # noqa: F401
from test_recovery_admission import copy_files, fence, guard, locations, logged, registry, unavailable  # noqa: F401
from test_recovery_commit_order import claimed  # noqa: F401
from test_recovery_floor import service
from test_recovery_history_crash import run_children
from test_redis_anchor_recovery import confirm
from test_redis_checkpoint_replay import witness  # noqa: F401
from test_redis_external_history import start, stream_for, with_history
from test_redis_failover import proof
from test_redis_history_forks import step
from test_review3_stage1_queue import queue_redis  # noqa: F401


@pytest.mark.parametrize("registered", ["journaled"], indirect=True)
@pytest.mark.parametrize("phase", ["sync", "reopen", "resync"])
def test_selected_journal_cannot_be_forgotten_on_error(registered, registry, guard, tmp_path, monkeypatch, phase):
    paths, log = registered
    journal = log._files.journal
    archive = log._files.archive
    old = copy_files(paths, tmp_path / "old")
    earlier = tmp_path / "old.journal"
    earlier.write_bytes(journal.read_bytes())
    sync = os.fsync

    def interrupt(fd):
        sync(fd)
        if os.path.samestat(os.fstat(fd), journal.stat()):
            raise OSError("写前日志同步结果未知")

    if phase == "sync":
        with monkeypatch.context() as patch:
            patch.setattr(os, "fsync", interrupt)
            with pytest.raises(control.RecoveryRejectedError):
                log.advance("second", *step("", "update"))
    else:
        ctx = multiprocessing.get_context("spawn")
        run_children([ctx.Process(target=interrupt_publication, args=(log._files, False, "intent"))], 76)
        with monkeypatch.context() as patch:
            if phase == "resync":
                patch.setattr(os, "fsync", interrupt)
            else:
                patch.setattr(log._registry, "confirm", unavailable)
            with pytest.raises((control.RecoveryRejectedError, redis.ConnectionError)):
                log.head("second")
    assert len(journal.read_bytes()) == len(earlier.read_bytes()) + 32
    with pytest.raises(control.RecoveryRejectedError):
        logged(old, registry=registry, archive=archive, guard=guard, journal=earlier)
    assert log.head("second") == step("", "update")[-1]


@pytest.mark.parametrize("registered", ["journaled"], indirect=True)
def test_lost_registry_during_journal_sync_does_not_commit_intent(registered, registry, guard, monkeypatch):
    paths, log = registered
    original = guard.get(log._intent.key)
    sync = os.fsync

    def interrupt(fd):
        sync(fd)
        if os.path.samestat(os.fstat(fd), log._files.journal.stat()):
            registry.delete(log._registry.key)

    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", interrupt)
        with pytest.raises(control.RecoveryRejectedError):
            log.advance("second", *step("", "update"))
    assert guard.get(log._intent.key) == original


@pytest.mark.parametrize("action", ["supervise", "check"])
@pytest.mark.parametrize("failure", ["read", "publish", "write", "control", "retry_control"])
def test_close_interruption_cannot_commit_a_checked_heartbeat(claimed, queue_redis, monkeypatch, action, failure):
    from strider.control.checkpoints import _CONTROL_HISTORY

    store, rid, _, _ = claimed
    assert confirm(store, rid)
    assert store._begin_local_worker(rid, "current", 1, 123)
    before = store.get(rid)
    live = store._live_witness
    history = store._witness._history
    advance = history.advance
    evaluate = queue_redis.eval
    stopped = []
    replies = []

    def timeout(*args):
        if args[0] == _CONTROL_HISTORY and not replies:
            replies.append(True)
            raise redis.TimeoutError("首次封闭未送达")
        return evaluate(*args)

    def crash(*args):
        if args[2].startswith("close:"):
            raise TimeoutError("关闭后库外记录尚未提交")
        advance(*args)

    def delayed(rec, verify, *args, **kwargs):
        result = live(rec, verify, *args, **kwargs)
        if verify == action and not stopped:
            with monkeypatch.context() as patch:
                if failure in ("control", "retry_control"):
                    patch.setattr(queue_redis, "hget", unavailable)
                    if failure == "retry_control":
                        with monkeypatch.context() as offline:
                            offline.setattr(history, "head", unavailable)
                            with pytest.raises(redis.ConnectionError):
                                store._close_witness(rec)
                elif failure == "read":
                    patch.setattr(history, "head", unavailable)
                elif failure == "publish":
                    patch.setattr(queue_redis, "eval", timeout)
                else:
                    patch.setattr(history, "advance", crash)
                with pytest.raises((TimeoutError, redis.RedisError)):
                    store._close_witness(rec)
            stopped.append(True)
        return result

    monkeypatch.setattr(store, "_live_witness", delayed)
    if action == "supervise":
        assert store.renew_owner(rid, "sup", 1, 60)[0].status == control.RunStatus.STOPPING
    else:
        assert not store.record_worker_heartbeat(rid, activation_token="current", owner_epoch=1)
        assert store.get(rid).worker_heartbeat_at == before.worker_heartbeat_at
    assert stopped
    assert not store._close_witness(store.get(rid))


@pytest.mark.parametrize("phase", ["admit", "accept"])
@pytest.mark.parametrize("route", ["release", "expired"])
@pytest.mark.parametrize("first", ["both", "control", "history"])
def test_close_during_control_and_history_outage_keeps_single_step_recovery(
    claimed, witness, queue_redis, monkeypatch, phase, route, first,
):
    store, rid, key, token = claimed
    assert confirm(store, rid)
    prior = store.get(rid)
    evaluate = witness.eval
    history = store._witness._history
    interrupted = []

    def stop(*args):
        result = evaluate(*args)
        if args[-1].startswith(phase + ":"):
            interrupted.append(True)
            raise redis.TimeoutError("见证已提交，控制与历史同时离线")
        return result

    def read(*args, **kwargs):
        if interrupted:
            unavailable()
        return original(*args, **kwargs)

    original = queue_redis.hget
    head = history.head
    with monkeypatch.context() as patch:
        patch.setattr(witness, "eval", stop)
        patch.setattr(queue_redis, "hget", read)
        patch.setattr(history, "head", lambda *a, **kw: unavailable() if interrupted else head(*a, **kw))
        with pytest.raises(redis.RedisError):
            store._begin_local_worker(rid, "current", 1, 123)
        with pytest.raises(redis.RedisError):
            store._close_witness(prior)
        assert store.count_active_runs() == 1
    assert interrupted and not store.record_worker_heartbeat(rid, activation_token="current", owner_epoch=1)
    observation = proof(store, rid, 1)
    if first == "both":
        assert store.record_exit_proof(observation)[1]
    else:
        held = witness.hget(key, "head")
        with monkeypatch.context() as patch:
            if first == "control":
                patch.setattr(history, "head", unavailable)
            else:
                patch.setattr(queue_redis, "hget", unavailable)
            with pytest.raises(redis.RedisError):
                store.record_exit_proof(observation)
            with pytest.raises(redis.RedisError):
                store.release_owner(rid, "sup", 1, final_status=control.RunStatus.FAILED, exit_code=1)
            assert store.get(rid).exit_proof == observation
            assert store.count_active_runs() == 1
        assert witness.hmget(key, "head", "closing") == [held, held]
    if route == "expired":
        expire(store, rid)
        settled, changed = store.reconcile_expired_run(rid, expected_owner_epoch=1)
    else:
        settled, changed = store.release_owner(rid, "sup", 1, final_status=control.RunStatus.FAILED, exit_code=1)
    assert changed and settled.status == control.RunStatus.FAILED and not store.count_active_runs()
    assert witness.hget(key, "state") == "closed:" + token
    assert history.head(key) == witness.hget(key, "head")


@pytest.mark.parametrize("route", ["release", "expired", "transition"])
def test_failed_exit_rechecks_normal_close_before_releasing_quota(claimed, queue_redis, monkeypatch, route):
    store, rid, _, _ = claimed
    assert confirm(store, rid)
    assert store.record_exit_proof(proof(store, rid, 1))[1]
    if route == "expired":
        expire(store, rid)
    field = "history:" + store.get(rid).seed_generation
    position = queue_redis.hget(store._seed_counts_key, field)
    check = store._confirm_exit

    def interleave(*args, **kwargs):
        result = check(*args, **kwargs)
        queue_redis.hset(store._seed_counts_key, field, "earlier")
        return result

    def settle():
        if route == "release":
            return store.release_owner(rid, "sup", 1, final_status=control.RunStatus.FAILED, exit_code=1)
        if route == "expired":
            return store.reconcile_expired_run(rid, expected_owner_epoch=1)
        return store.transition(rid, expected_statuses=None,
                                updater=lambda rec: setattr(rec, "status", control.RunStatus.FAILED))

    with monkeypatch.context() as patch:
        patch.setattr(store, "_confirm_exit", interleave)
        try:
            assert not settle()[1]
        except control.RecoveryRejectedError:
            pass
    assert store.count_active_runs() == 1
    queue_redis.hset(store._seed_counts_key, field, position)
    assert settle()[1] and not store.count_active_runs()


def test_stop_with_missing_control_source_still_interrupts_exact_stamp(queue_redis, business, witness, monkeypatch):
    runs = with_history(queue_redis, uuid4().hex, witness, None)
    active = start(runs, business)
    key = runs.store._run_key(active.run_id)
    execute = redis_lease._commit_queued
    stopped = []
    with stream_for(runs, active, [], business=business) as (_, queue):
        def race(pipe, *args, **kwargs):
            if pipe.watching and pipe.connection_pool is business.connection_pool and not stopped:
                stopped.append(business.get(queue.key_seed_owner))
                row = json.loads(queue_redis.get(key))
                assert stopped[0] in row["seed_binding"]
                del row["seed_control_source"]
                queue_redis.set(key, json.dumps(row))
                with pytest.raises(control.RecoveryRejectedError):
                    runs.stop_run(active.run_id, recovery_queue=queue)
            return execute(pipe, *args, **kwargs)

        with monkeypatch.context() as patch:
            patch.setattr(redis_lease, "_commit_queued", race)
            with pytest.raises(control.RecoveryRejectedError):
                queue.claim("late")
        assert stopped and not business.hlen(queue.key_lease)
        assert business.get(queue.key_seed_owner) == "!" + stopped[0]


@pytest.mark.parametrize("phase,missing", [
    ("claimed", "both"), ("reservation", "both"), ("reservation", "control"), ("reservation", "history"),
    ("claimed", "control_first"), ("claimed", "history_first"),
    ("reservation", "control_first"), ("reservation", "history_first"),
])
def test_unpublished_reservation_can_only_retire_after_outage(
    claimed, queue_redis, witness, monkeypatch, phase, missing,
):
    store, rid, key, token = claimed
    rec = store.get(rid)
    history = store._witness._history
    if phase == "reservation":
        execute = witness.eval

        def lose(*args):
            result = execute(*args)
            if args[-1].startswith("reserved:"):
                raise redis.TimeoutError("见证已预留")
            return result

        with monkeypatch.context() as patch:
            patch.setattr(witness, "eval", lose)
            with pytest.raises(redis.RedisError):
                confirm(store, rid)

    failures = {"control_first": ("both", "history"), "history_first": ("both", "control")}
    original = witness.hget(key, "head")
    for offline in failures.get(missing, (missing,)):
        with monkeypatch.context() as patch:
            if offline in ("both", "control"):
                patch.setattr(queue_redis, "hget", unavailable)
            if offline in ("both", "history"):
                patch.setattr(history, "head", unavailable)
            with pytest.raises(redis.RedisError):
                store._close_witness(rec)
            with pytest.raises(redis.RedisError):
                store._activation_position(rec)
        assert witness.hmget(key, "head", "closing") == [original, original]
        assert store.count_active_runs() == 1
    assert not confirm(store, rid)
    expire(store, rid)
    supervisor = control.WorkerSupervisor(store, service(store).command_queue, {"demo": "demo:run"}, host_id="other")
    assert supervisor._handle_start(control.RunCommand(rid, "start"))
    saved = store.get(rid)
    assert saved.status == control.RunStatus.FAILED and saved.owner_epoch == 1
    assert not store.count_active_runs()
    assert witness.hmget(key, "state", "revision") == ["closed:" + token, rec.witness_revision]
    assert history.head(key) == witness.hget(key, "head")


@pytest.mark.parametrize("role,peer", [
    ("fence", "guard"), ("fence", "registry"), ("root", "registry"), ("root", "guard"), ("root", "fence"),
])
def test_position_cannot_share_another_register_process(guard, registry, fence, tmp_path, role, peer):
    client = {"guard": guard, "registry": registry, "fence": fence}[peer]
    with redis.Redis(unix_socket_path=client.connection_pool.connection_kwargs["path"], db=4) as alias:
        with pytest.raises(control.RecoveryRejectedError):
            logged(locations(tmp_path), create=True, registry=registry, archive=tmp_path / "archive", guard=guard,
                   journal=tmp_path / "journal", fence=alias if role == "fence" else fence,
                   fence_log=tmp_path / "position" if role == "root" else None,
                   root=alias if role == "root" else None)


@pytest.mark.parametrize("registered", ["fenced"], indirect=True)
@pytest.mark.parametrize("damage", ["omit", "rollback", "fork", "expired", "missing"])
def test_fence_cannot_be_removed_or_rebuilt_from_complete_logs(registered, guard, registry, fence, damage):
    paths, log = registered
    key = log._fence.key
    first = fence.get(key)
    log.advance("second", *step("", "second"))
    current = fence.get(key)
    if damage == "rollback":
        fence.set(key, first)
    elif damage == "fork":
        fence.set(key, current[:-64] + "0" * 64)
    elif damage == "expired":
        fence.expire(key, 60)
    elif damage == "missing":
        fence.delete(key)
    frozen = fence.get(key)
    with pytest.raises(control.RecoveryRejectedError):
        logged(paths, registry=registry, archive=log._files.archive, guard=guard, journal=log._files.journal,
               fence=None if damage == "omit" else fence)
    if damage != "omit":
        with pytest.raises(control.RecoveryRejectedError):
            log.head("second")
    assert fence.get(key) == frozen


@pytest.mark.parametrize("registered", ["fenced"], indirect=True)
@pytest.mark.parametrize("phase", ["before", "after"])
def test_journal_sync_requires_independent_position_through_guard(registered, guard, fence, monkeypatch, phase):
    paths, log = registered
    selected = fence.get(log._fence.key)
    initial = guard.get(log._intent.key)
    retained = log._files.archive.read_bytes()
    receipts = paths[-1].read_bytes()
    compare = log._intent.confirm
    sync = os.fsync

    def lose(fd):
        sync(fd)
        if os.path.samestat(os.fstat(fd), log._files.journal.stat()):
            fence.set(log._fence.key, selected)

    def lose_reply(progress, prior=None):
        compare(progress, prior)
        if prior is not None:
            fence.set(log._fence.key, selected)

    with monkeypatch.context() as patch:
        if phase == "before":
            patch.setattr(os, "fsync", lose)
        else:
            patch.setattr(log._intent, "confirm", lose_reply)
        with pytest.raises(control.RecoveryRejectedError):
            log.advance("other", *step("", "other"))
    assert (guard.get(log._intent.key) == initial) == (phase == "before")
    with pytest.raises(control.RecoveryRejectedError):
        log.head("other")
    assert fence.get(log._fence.key) == selected
    assert (log._files.archive.read_bytes(), paths[-1].read_bytes()) == (retained, receipts)


@pytest.mark.parametrize("registered", ["journaled", "fenced"], indirect=True)
def test_later_file_failure_cannot_erase_verified_journal_stage(registered):
    paths, log = registered
    journal, archive = log._files.journal, log._files.archive
    prior = journal.read_bytes()
    retained = archive.read_bytes()
    ctx = multiprocessing.get_context("spawn")
    args = (log._files, False, "intent")
    run_children([ctx.Process(target=interrupt_publication, args=args)], 76)
    selected = journal.read_bytes()
    assert len(selected) == len(prior) + 32
    archive.write_bytes(retained[:-32] + bytes(32))
    with pytest.raises(control.RecoveryRejectedError, match="分叉"):
        log.head("second")
    archive.write_bytes(retained)
    journal.write_bytes(prior)
    with pytest.raises(control.RecoveryRejectedError, match="回退"):
        log.head("second")
    assert journal.read_bytes() == prior
    journal.write_bytes(selected)
    assert log.head("second") == step("", "update")[-1]


@pytest.mark.parametrize("history", [True, False])
@pytest.mark.parametrize("damage", ["missing", "fork"])
def test_repeated_disconnected_close_does_not_grow_a_new_branch(
    queue_redis, business, witness, tmp_path, history, damage,
):
    archive = control.RecoveryHistory.create(tmp_path / "history.db") if history else None
    runs = with_history(queue_redis, uuid4().hex, witness, archive)
    active = start(runs, business)
    store, rid = runs.store, active.run_id
    assert store._begin_local_worker(rid, "current", 1, 123)
    assert store.record_exit_proof(proof(store, rid, 1))[1]
    field = "history:" + active.seed_generation
    key = store._witness.prefix + active.seed_generation
    closed = witness.hgetall(key)
    if damage == "missing":
        queue_redis.hdel(store._seed_counts_key, field)
    else:
        queue_redis.hset(store._seed_counts_key, field, "0" * 40)
    for _ in range(2):
        with pytest.raises(control.RecoveryRejectedError):
            store.release_owner(rid, "sup", 1, final_status=control.RunStatus.FAILED, exit_code=1)
        assert witness.hgetall(key) == closed
        assert store.count_active_runs() == 1
        if archive:
            assert archive.head(key) == closed["head"]
    queue_redis.hset(store._seed_counts_key, field, closed["head"])
    assert store.release_owner(rid, "sup", 1, final_status=control.RunStatus.FAILED, exit_code=1)[1]


@pytest.mark.parametrize("sealed", [False, True])
def test_disconnected_failure_retry_is_bound_to_original_control_position(queue_redis, business, witness, sealed):
    runs = with_history(queue_redis, uuid4().hex, witness, None)
    active = start(runs, business)
    store, rid = runs.store, active.run_id
    field = "history:" + active.seed_generation
    key = store._witness.prefix + active.seed_generation
    with stream_for(runs, active, [], business=business) as (_, q):
        prior = queue_redis.hget(store._seed_counts_key, field)
        lease, = q.claim("completed")
        assert q.ack(lease.request_id, lease.lease_token)
    queue_redis.hset(store._seed_counts_key, field, b"!" + prior if sealed else prior)
    if sealed:
        with pytest.raises(control.RecoveryRejectedError):
            store.record_exit_proof(proof(store, rid, 1))
        assert store.get(rid).exit_proof
    else:
        assert store.record_exit_proof(proof(store, rid, 1))[1]
    retired = witness.hgetall(key)
    assert retired["state"].startswith("closed:")
    queue_redis.hset(store._seed_counts_key, field, "0" * 40)

    def release():
        return store.release_owner(rid, "sup", 1, final_status=control.RunStatus.FAILED, exit_code=1)

    with pytest.raises(control.RecoveryRejectedError):
        release()
    assert store.count_active_runs() == 1
    queue_redis.hset(store._seed_counts_key, field, prior)
    if sealed:
        with pytest.raises(control.RecoveryRejectedError):
            release()
        assert store.count_active_runs() == 1
    else:
        assert release()[1] and not store.count_active_runs()
    assert witness.hgetall(key) == retired
    with pytest.raises(control.RecoveryRejectedError):
        store.freeze_recovery_checkpoint(rid, uuid4().hex, q)
