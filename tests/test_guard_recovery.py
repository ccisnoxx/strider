"""写前记录、首报补偿和退出提交的中断边界。"""

import json
import multiprocessing
import os
from uuid import uuid4

import pytest
import redis

from strider import control
from strider.queue import redis_lease
from strider.control.checkpoints import _CONTROL_HISTORY
from strider.control.history import HistoryConflict, _ReceiptFile
from test_control_recovery import root_request
from test_cross_redis_authority import business, expire  # noqa: F401
from test_receipt_registry import interrupt_publication, registered, relocated, reopen  # noqa: F401
from test_recovery_admission import copy_files, guard, logged, registry, unavailable  # noqa: F401
from test_recovery_commit_order import claimed  # noqa: F401
from test_recovery_history_crash import run_children
from test_redis_anchor_recovery import confirm
from test_redis_checkpoint_replay import witness  # noqa: F401
from test_redis_continuity import repromote
from test_redis_external_history import start, stream_for, with_history
from test_redis_failover import proof, terminal
from test_redis_history_forks import step
from test_review3_stage1_queue import queue_redis  # noqa: F401


@pytest.mark.parametrize("registered", ["guarded"], indirect=True)
@pytest.mark.parametrize("fault", ["reply", "verify", "append"])
def test_intent_survives_interruption_before_archive(registered, registry, guard, tmp_path, monkeypatch, fault):
    paths, log = registered
    old = copy_files(paths, tmp_path / "before")
    archive = log._files.archive
    saved = archive.read_bytes()
    prior = guard.get(log._intent.key)
    compare = log._intent.confirm
    committed = []

    def interrupt(current, previous=None):
        compare(current, previous)
        if previous is not None:
            committed.append(guard.get(log._intent.key))
        if committed and (fault == "reply" or (fault == "verify" and previous is None)):
            raise redis.TimeoutError("写前记录失联")

    with monkeypatch.context() as patch:
        patch.setattr(log._intent, "confirm", interrupt)
        if fault == "append":
            patch.setattr(_ReceiptFile, "append", unavailable)
        with pytest.raises((redis.RedisError, control.RecoveryRejectedError)):
            log.advance("second", *step("", "update"))
    assert archive.read_bytes() == saved and len(committed) == 1 and committed[0] != prior
    guard.set(log._intent.key, prior)
    with pytest.raises(control.RecoveryRejectedError):
        logged(old, registry=registry, archive=archive, guard=guard)
    guard.set(log._intent.key, committed[0])
    assert log.head("second") == step("", "update")[-1]
    assert archive.read_bytes()[len(saved):] == paths[-1].read_bytes()[-32:]


@pytest.mark.parametrize("registered", ["guarded"], indirect=True)
def test_intent_cannot_publish_archive_if_registry_changed(registered, registry, monkeypatch):
    paths, log = registered
    compare = log._intent.confirm
    archive = log._files.archive
    before = archive.read_bytes(), paths[-1].read_bytes()

    def lose_registry(current, previous=None):
        compare(current, previous)
        if previous is not None:
            registry.delete(log._registry.key)

    monkeypatch.setattr(log._intent, "confirm", lose_registry)
    with pytest.raises(control.RecoveryRejectedError):
        log.advance("second", *step("", "update"))
    assert (archive.read_bytes(), paths[-1].read_bytes()) == before


@pytest.mark.parametrize("event", ["check", "supervise"])
def test_last_control_write_cannot_outlive_admission_cleanup(claimed, monkeypatch, event):
    store, rid, _, _ = claimed
    assert confirm(store, rid)
    assert store._begin_local_worker(rid, "current", 1, 123)
    before = store.get(rid)
    verify = store._live_witness
    seen = []

    def close(rec, action, *args, **kwargs):
        evidence = verify(rec, action, *args, **kwargs)
        if action == event and not seen:
            seen.append(True)
            store._close_for_cleanup(rec)
        return evidence

    monkeypatch.setattr(store, "_live_witness", close)
    if event == "supervise":
        rec, changed = store.renew_owner(rid, "sup", 1, 60)
        assert changed and rec.status == control.RunStatus.STOPPING
    else:
        assert not store.record_worker_heartbeat(rid, activation_token="current", owner_epoch=1)
        assert store.get(rid).worker_heartbeat_at == before.worker_heartbeat_at
    assert seen


@pytest.mark.parametrize("event", ["check", "supervise", "interrupted_close"])
def test_unpublished_accept_cannot_be_repaired_by_liveness(claimed, witness, queue_redis, monkeypatch, event):
    store, rid, _, _ = claimed
    assert confirm(store, rid)
    execute = witness.eval
    seen = []

    def lost(*args):
        if seen:
            raise redis.ConnectionError("补偿不可达")
        result = execute(*args)
        if args[-1].startswith("accept:"):
            seen.append(True)
            raise redis.TimeoutError("确认回复丢失")
        return result

    with monkeypatch.context() as patch:
        patch.setattr(witness, "eval", lost)
        with pytest.raises(redis.TimeoutError):
            store._begin_local_worker(rid, "current", 1, 123)
    old = store.get(rid)
    assert seen and old.worker_heartbeat_at
    if event == "interrupted_close":
        mirror = queue_redis.eval
        interrupted = []

        def pause(*args):
            result = mirror(*args)
            if args[0] == _CONTROL_HISTORY:
                interrupted.append(True)
                raise TimeoutError("控制端已记下待关闭的位置，进程退出")
            return result

        with monkeypatch.context() as patch:
            patch.setattr(queue_redis, "eval", pause)
            with pytest.raises(TimeoutError):
                store._close_witness(old)
        assert interrupted
        assert not store.record_worker_heartbeat(rid, activation_token="current", owner_epoch=1)
        resumed = control.RedisRunStore(queue_redis, namespace=store.namespace, recovery_witness=witness,
                                        recovery_history=store._witness._history)
        rec, changed = resumed.renew_owner(rid, "sup", 1, 60)
        assert changed and rec.status == control.RunStatus.STOPPING
        assert not resumed._close_witness(rec)
        assert not resumed.record_worker_heartbeat(rid, activation_token="current", owner_epoch=1)
        return
    if event == "supervise":
        with pytest.raises(redis.WatchError):
            store.renew_owner(rid, "sup", 1, 60)
    else:
        assert not store.record_worker_heartbeat(rid, activation_token="current", owner_epoch=1)
    assert store.get(rid) == old
    assert not store._close_witness(old)


@pytest.mark.parametrize("route", ["release", "reconcile", "transition"])
def test_offline_settlement_pins_the_control_tip_until_commit(claimed, witness, queue_redis, monkeypatch, route):
    store, rid, _, _ = claimed
    assert confirm(store, rid)
    with monkeypatch.context() as patch:
        patch.setattr(witness, "eval", unavailable)
        with pytest.raises(redis.ConnectionError):
            store.record_exit_proof(proof(store, rid, 1))
    if route == "reconcile":
        expire(store, rid)
    original = store._witness.confirm_offline_exit
    field = "history:" + store.get(rid).seed_generation
    expected = queue_redis.hget(store._seed_counts_key, field)
    changed = []

    def rewind(*args):
        result = original(*args)
        changed.append(True)
        queue_redis.hset(store._seed_counts_key, field, "earlier")
        return result

    def settle():
        if route == "release":
            return store.release_owner(rid, "sup", 1, final_status=control.RunStatus.FAILED, exit_code=1)
        if route == "transition":
            return store.transition(rid, expected_statuses=None,
                                    updater=lambda rec: setattr(rec, "status", control.RunStatus.FAILED))
        return store.reconcile_expired_run(rid, expected_owner_epoch=1)

    with monkeypatch.context() as patch:
        patch.setattr(store._witness, "confirm_offline_exit", rewind)
        try:
            assert not settle()[1]
        except control.RecoveryRejectedError:
            pass
    assert changed and store.count_active_runs() == 1 and not store.get(rid).status.is_terminal
    queue_redis.hset(store._seed_counts_key, field, expected)
    assert settle()[1] and not store.count_active_runs()


def test_stop_conflicting_dataset_still_interrupts_last_exec(queue_redis, business, witness, monkeypatch):
    runs = with_history(queue_redis, uuid4().hex, witness, None)
    active = start(runs, business)
    key = runs.store._run_key(active.run_id)
    execute = redis_lease._commit_queued
    stopped = []

    with stream_for(runs, active, [], business=business) as (_, q):
        def race(pipe, *args, **kwargs):
            if pipe.watching and pipe.connection_pool is business.connection_pool and not stopped:
                stopped.append(business.get(q.key_seed_owner))
                raw = json.loads(queue_redis.get(key))
                raw["seed_dataset"] = uuid4().hex
                queue_redis.set(key, json.dumps(raw))
                with pytest.raises(control.RecoveryRejectedError):
                    runs.stop_run(active.run_id, recovery_queue=q)
            return execute(pipe, *args, **kwargs)

        with monkeypatch.context() as patch:
            patch.setattr(redis_lease, "_commit_queued", race)
            with pytest.raises(control.RecoveryRejectedError):
                q.claim("late")
        assert stopped and not business.hlen(q.key_lease)
        assert business.get(q.key_seed_owner) == "!" + stopped[0]


@pytest.mark.parametrize("registered", ["journaled"], indirect=True)
@pytest.mark.parametrize("damage", ["rollback", "fork", "omit", "missing"])
def test_intent_journal_is_never_rebuilt_from_redis(registered, guard, registry, damage):
    paths, log = registered
    journal = log._files.journal
    first = journal.read_bytes()
    log.advance("second", *step("", "next"))
    if damage == "rollback":
        journal.write_bytes(first)
    elif damage == "fork":
        journal.write_bytes(first[:-32] + bytes(32) + journal.read_bytes()[-32:])
    elif damage == "missing":
        journal.unlink()
    before = journal.read_bytes() if journal.exists() else None
    with pytest.raises(control.RecoveryRejectedError):
        logged(paths, registry=registry, archive=log._files.archive, guard=guard,
               journal=None if damage == "omit" else journal)
    if damage != "omit":
        with pytest.raises(control.RecoveryRejectedError):
            log.head("second")
    assert (journal.read_bytes() if journal.exists() else None) == before


@pytest.mark.parametrize("registered", ["journaled"], indirect=True)
@pytest.mark.parametrize("fault", ["repromote", "fork", "rollback"])
def test_guard_changed_before_archive_cannot_commit(registered, guard, registry, queue_redis, monkeypatch, fault):
    paths, log = registered
    archive = log._files.archive
    before = archive.read_bytes(), registry.get(log._registry.key), paths[-1].read_bytes()
    previous = guard.get(log._intent.key)
    compare = log._intent.confirm

    def lose(current, prior=None):
        compare(current, prior)
        if prior is None:
            return
        if fault == "repromote":
            repromote(guard, queue_redis)
        elif fault == "fork":
            guard.set(log._intent.key, guard.get(log._intent.key)[:-64] + "0" * 64)
        else:
            guard.set(log._intent.key, previous)

    with monkeypatch.context() as patch:
        patch.setattr(log._intent, "confirm", lose)
        with pytest.raises(control.RecoveryRejectedError):
            log.advance("second", *step("", "update"))
    observed = guard.get(log._intent.key)
    with pytest.raises(control.RecoveryRejectedError):
        logged(paths, registry=registry, archive=archive, guard=guard, journal=log._files.journal)
    assert guard.get(log._intent.key) == observed
    assert (archive.read_bytes(), registry.get(log._registry.key), paths[-1].read_bytes()) == before


def reject_prior(files):
    with pytest.raises(control.RecoveryRejectedError, match="回执日志"):
        with reopen(files):
            pytest.fail("旧快照不能选择另一后继")


@pytest.mark.parametrize("registered", ["journaled"], indirect=True)
@pytest.mark.parametrize("after", [True, False])
def test_independent_log_survives_crash_and_all_redis_rewinds(registered, guard, registry, tmp_path, after):
    paths, log = registered
    journal, archive = log._files.journal, log._files.archive
    old = copy_files(paths, tmp_path / "old")
    earlier = guard.get(log._intent.key)
    prior = registry.get(log._registry.key)
    ctx = multiprocessing.get_context("spawn")
    run_children([ctx.Process(target=interrupt_publication, args=(log._files, after, "intent"))], 76)
    if after:
        assert earlier != guard.get(log._intent.key)
        guard.set(log._intent.key, earlier)
    selected = journal.read_bytes()
    retained = archive.read_bytes()
    run_children([ctx.Process(target=reject_prior, args=(relocated(log._files, old),))], 0)
    assert (journal.read_bytes(), archive.read_bytes()) == (selected, retained)
    assert registry.get(log._registry.key) == prior and guard.get(log._intent.key) == earlier
    assert log.head("second") == step("", "update")[-1]
    assert journal.read_bytes() == selected
    assert archive.read_bytes()[-32:] == selected[-32:] == paths[-1].read_bytes()[-32:]


@pytest.mark.parametrize("registered", ["journaled"], indirect=True)
def test_journal_replaced_during_write_cannot_update_guard(registered, guard, registry, monkeypatch):
    paths, log = registered
    journal = log._files.journal
    before = guard.get(log._intent.key), registry.get(log._registry.key), paths[-1].read_bytes()
    sync = os.fsync

    def replace(fd):
        sync(fd)
        if os.path.samestat(os.fstat(fd), journal.stat()):
            other = journal.with_suffix(".other")
            other.write_bytes(journal.read_bytes()[:-32])
            other.replace(journal)

    monkeypatch.setattr(os, "fsync", replace)
    with pytest.raises(control.RecoveryRejectedError):
        log.advance("second", *step("", "update"))
    assert (guard.get(log._intent.key), registry.get(log._registry.key), paths[-1].read_bytes()) == before


def test_seed_authority_does_not_outlive_admission_compensation(queue_redis, business, witness, monkeypatch):
    runs = with_history(queue_redis, uuid4().hex, witness, None)
    active = start(runs, business)
    store = runs.store
    with stream_for(runs, active, [], business=business) as (executor, _):
        verify = store._live_witness
        closed = []

        def revoke(rec, action, *args, **kwargs):
            evidence = verify(rec, action, *args, **kwargs)
            if action == "check" and not closed:
                store._close_for_cleanup(rec)
                closed.append(True)
            return evidence

        with monkeypatch.context() as patch:
            patch.setattr(store, "_live_witness", revoke)
            with pytest.raises(control.RecoveryRejectedError):
                executor.recovery_stream._check_authority()
        assert closed


@pytest.mark.parametrize("route", ["release", "reconcile"])
def test_terminal_decision_must_match_the_status_that_was_verified(queue_redis, business, witness, monkeypatch, route):
    runs = with_history(queue_redis, uuid4().hex, witness, None)
    active = start(runs, business)
    store, rid = runs.store, active.run_id
    assert store._begin_local_worker(rid, "current", 1, 123)
    with stream_for(runs, active, [], business=business) as (executor, queue):
        stream = executor.recovery_stream
        assert stream.enqueue(root_request("b"), 2)
        stream.finish()
        for lease in queue.claim("consumer", count=2):
            assert queue.ack(lease.request_id, lease.lease_token)
        stream.verify_completion()
        assert terminal(store, rid)[1]
    assert store.record_exit_proof(proof(store, rid))[1]
    if route == "reconcile":
        expire(store, rid)

    def settle():
        if route == "release":
            return store.release_owner(rid, "sup", 1, final_status=control.RunStatus.SUCCEEDED, exit_code=0)
        return store.reconcile_expired_run(rid, expected_owner_epoch=1)

    field = "latest:" + active.seed_generation
    prior = queue_redis.hget(store._seed_counts_key, field)
    queue_redis.hset(store._seed_counts_key, field, "earlier")
    verify = store._confirm_exit
    checked = []

    def restore(record, status, **options):
        checked.append(status)
        queue_redis.hset(store._seed_counts_key, field, prior)
        return verify(record, status, **options)

    with monkeypatch.context() as patch:
        patch.setattr(store, "_confirm_exit", restore)
        assert not settle()[1]
    assert checked == [control.RunStatus.FAILED] and store.count_active_runs() == 1
    result, changed = settle()
    assert changed and result.status == control.RunStatus.SUCCEEDED


@pytest.mark.parametrize("phase", ["before", "after", "persistent", "control_read"])
def test_lagging_history_cannot_complete_accept_during_cleanup(
    queue_redis, business, witness, tmp_path, monkeypatch, phase,
):
    original = tmp_path / "original"
    behind = tmp_path / "cold"
    runs = with_history(queue_redis, uuid4().hex, witness, control.RecoveryHistory.create(original))
    active = start(runs, business)
    rid = active.run_id
    live = runs.store._live_witness

    def keep_parent(rec, action, *args, **kwargs):
        if action == "accept":
            behind.write_bytes(original.read_bytes())
        return live(rec, action, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(runs.store, "_live_witness", keep_parent)
        assert runs.store._begin_local_worker(rid, "current", 1, 123)

    def recover():
        return control.RedisRunStore(queue_redis, namespace=runs.store.namespace, recovery_witness=witness,
                                     recovery_history=control.RecoveryHistory(behind))

    store = recover()
    assert not store.record_worker_heartbeat(rid, activation_token="current", owner_epoch=1)
    history = store._witness._history
    advance = history.advance

    def interrupt(*args):
        if phase == "after":
            advance(*args)
        if phase == "persistent":
            raise HistoryConflict("库外位置持续变化")
        raise TimeoutError("库外补记中断")

    with monkeypatch.context() as patch:
        patch.setattr(history, "advance", interrupt)
        with pytest.raises(RuntimeError if phase == "persistent" else TimeoutError):
            store._close_witness(store.get(rid))
    resumed = recover()
    if phase == "control_read":
        with monkeypatch.context() as patch:
            patch.setattr(queue_redis, "hget", unavailable)
            with pytest.raises(redis.ConnectionError):
                resumed._close_witness(resumed.get(rid))
    assert not resumed.record_worker_heartbeat(rid, activation_token="current", owner_epoch=1)
    assert not resumed._close_witness(resumed.get(rid))
    assert resumed.renew_owner(rid, "sup", 1, 60)[0].status == control.RunStatus.STOPPING
