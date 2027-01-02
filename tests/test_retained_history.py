"""留存发布中断、最后一次授权与退出对账。"""

import json
import multiprocessing
import os
from uuid import uuid4

import pytest
import redis

from strider import control
from strider.queue import redis_lease
from strider.control.receipt_registry import ReceiptRegistry
from test_cross_redis_authority import business, expire  # noqa: F401
from test_receipt_registry import interrupt_publication, registered  # noqa: F401
from test_recovery_admission import copy_files, guard, locations, logged, registry, unavailable  # noqa: F401
from test_recovery_commit_order import claimed  # noqa: F401
from test_recovery_floor import service
from test_recovery_history_crash import run_children
from test_redis_anchor_recovery import confirm, setup_permit
from test_redis_checkpoint_replay import snapshot, witness  # noqa: F401
from test_redis_continuity import pinned, repromote
from test_redis_external_history import start, stream_for, with_history
from test_redis_failover import proof
from test_redis_history_forks import step
from test_review3_stage1_queue import queue_redis  # noqa: F401


@pytest.mark.parametrize("registered", [True], indirect=True)
@pytest.mark.parametrize("interruption", ["before", "lost_reply"])
def test_synced_archive_pins_pending_commit_across_handles(registered, registry, tmp_path, monkeypatch, interruption):
    paths, log = registered
    archive = log._files.archive
    old = copy_files(paths, tmp_path / "copy")
    earlier = tmp_path / "old.receipts"
    earlier.write_bytes(archive.read_bytes())
    parent = registry.get(log._registry.key)
    compare = log._registry.confirm

    def pause(progress, prior=None):
        if prior is None or interruption == "lost_reply":
            compare(progress, prior)
        if prior is not None:
            raise redis.TimeoutError("未取得登记回包")

    with monkeypatch.context() as patch:
        patch.setattr(log._registry, "confirm", pause)
        with pytest.raises(redis.TimeoutError):
            log.advance("second", *step("", "second"))
    assert len(archive.read_bytes()) == len(earlier.read_bytes()) + 32
    registry.set(log._registry.key, parent)
    with pytest.raises(control.RecoveryRejectedError):
        logged(old, registry=registry, archive=earlier)
    assert log.head("second") and json.loads(log.checkpoint())[2][0] == 2


@pytest.mark.parametrize("registered", [True], indirect=True)
def test_replaced_archive_during_register_must_not_publish_ordinary_log(registered, registry, monkeypatch):
    paths, log = registered
    archive = log._files.archive
    older = archive.read_bytes()
    before = paths[-1].read_bytes()
    compare = log._registry.confirm

    def replace(progress, prior=None):
        compare(progress, prior)
        if prior is not None:
            archive.write_bytes(older)

    monkeypatch.setattr(log._registry, "confirm", replace)
    with pytest.raises(control.RecoveryRejectedError):
        log.advance("second", *step("", "second"))
    assert paths[-1].read_bytes() == before


@pytest.mark.parametrize("phase", ["accept_before", "accept_after", "accepted"])
def test_interrupted_acceptance_cannot_be_kept_alive_by_supervision(claimed, monkeypatch, witness, phase):
    store, rid, key, token = claimed
    assert confirm(store, rid)
    verify = store._live_witness

    def interrupt(rec, action, *args, **kwargs):
        if action == "accept" and phase == "accept_before":
            raise control.RecoveryRejectedError("确认前失效")
        value = verify(rec, action, *args, **kwargs)
        if (action, phase) in (("accept", "accept_after"), ("accepted", "accepted")):
            raise redis.TimeoutError("确认回包丢失")
        return value

    with monkeypatch.context() as patch:
        patch.setattr(store, "_live_witness", interrupt)
        if phase == "accept_before":
            assert not store._begin_local_worker(rid, "current", 1, 123)
        else:
            with pytest.raises(redis.TimeoutError):
                store._begin_local_worker(rid, "current", 1, 123)
    assert witness.hget(key, "state") == "closed:" + token
    assert not store.record_worker_heartbeat(rid, activation_token="current", owner_epoch=1)
    rec, renewed = store.renew_owner(rid, "sup", 1, 60)
    assert renewed and rec.status == control.RunStatus.STOPPING


@pytest.mark.parametrize("fault", ["dataset", "partial"])
def test_stop_without_dataset_still_fences_the_identical_activation(queue_redis, business, witness, monkeypatch, fault):
    runs = with_history(queue_redis, uuid4().hex, witness, None)
    active = start(runs, business)
    key = runs.store._run_key(active.run_id)
    execute = redis_lease._commit_queued
    observed = []
    with stream_for(runs, active, [], business=business) as (_, q):
        def race(pipe, *args, **kwargs):
            if pipe.watching and pipe.connection_pool is business.connection_pool:
                observed.append(business.get(q.key_seed_owner))
                raw = json.loads(queue_redis.get(key))
                raw.pop("seed_dataset")
                if fault == "partial":
                    raw.pop("seed_binding")
                queue_redis.set(key, json.dumps(raw))
                with pytest.raises(control.RecoveryRejectedError):
                    runs.stop_run(active.run_id, recovery_queue=q)
            return execute(pipe, *args, **kwargs)

        with monkeypatch.context() as patch:
            patch.setattr(redis_lease, "_commit_queued", race)
            with pytest.raises(control.RecoveryRejectedError):
                q.claim("late")
        assert len(observed) == 1 and not business.hlen(q.key_lease)
        assert business.get(q.key_seed_owner) == "!" + observed[0]


@pytest.mark.parametrize("route", ["release", "expired"])
def test_offline_exit_can_settle_failure_only_after_exact_close(claimed, witness, monkeypatch, route):
    store, rid, key, token = claimed
    assert confirm(store, rid)
    observation = proof(store, rid, 1)
    with monkeypatch.context() as patch:
        patch.setattr(witness, "eval", unavailable)
        with pytest.raises(redis.ConnectionError):
            store.record_exit_proof(observation)
    assert store.get(rid).exit_proof == observation and store.count_active_runs() == 1
    if route == "expired":
        expire(store, rid)

    def settle():
        if route == "release":
            return store.release_owner(rid, "sup", 1, final_status=control.RunStatus.FAILED, exit_code=1)
        return store.reconcile_expired_run(rid, expected_owner_epoch=1)

    result, changed = settle()
    assert changed and result.status == control.RunStatus.FAILED and result.exit_proof == observation
    assert witness.hget(key, "state") == "closed:" + token
    assert not store.count_active_runs()
    assert settle() == (result, False)
    with pytest.raises(control.RecoveryRejectedError, match="断链撤销"):
        store._witness._history.head(key)


@pytest.mark.parametrize("registered", ["guarded"], indirect=True)
@pytest.mark.parametrize("fault", ["missing", "rollback", "fork", "expired", "repromoted", "omitted"])
def test_complete_files_cannot_restore_guard(registered, guard, registry, queue_redis, fault):
    paths, log = registered
    key = log._intent.key
    first = guard.get(key)
    log.advance("second", *step("", "second"))
    if fault == "missing":
        guard.delete(key)
    elif fault == "rollback":
        guard.set(key, first)
    elif fault == "fork":
        guard.set(key, guard.get(key)[:-64] + "0" * 64)
    elif fault == "expired":
        guard.expire(key, 360)
    elif fault == "repromoted":
        repromote(guard, queue_redis)
    before = guard.get(key), registry.get(log._registry.key)
    archive = log._files.archive
    with pytest.raises(control.RecoveryRejectedError):
        logged(paths, registry=registry, archive=archive, guard=None if fault == "omitted" else guard)
    assert (guard.get(key), registry.get(log._registry.key)) == before


def test_guard_and_registry_cannot_share_a_process(registry, tmp_path):
    with redis.Redis(unix_socket_path=registry.connection_pool.connection_kwargs["path"], db=2) as alias:
        with pytest.raises(control.RecoveryRejectedError):
            logged(locations(tmp_path), create=True, registry=registry, archive=tmp_path / "a", guard=alias)


@pytest.mark.parametrize("registered", ["guarded"], indirect=True)
def test_guard_rollback_during_archive_sync_stops_publication(registered, guard, registry, monkeypatch):
    paths, log = registered
    archive = log._files.archive
    old = guard.get(log._intent.key)
    before = registry.get(log._registry.key), paths[-1].read_bytes()
    sync = os.fsync
    synced = []

    def rewind(fd):
        sync(fd)
        if os.path.samestat(os.fstat(fd), archive.stat()):
            synced.append(guard.get(log._intent.key))
            guard.set(log._intent.key, old)

    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", rewind)
        with pytest.raises(control.RecoveryRejectedError):
            log.advance("second", *step("", "second"))
    assert len(synced) == 1 and synced[0] != old
    with pytest.raises(control.RecoveryRejectedError):
        logged(paths, registry=registry, archive=archive, guard=guard)
    assert (registry.get(log._registry.key), paths[-1].read_bytes()) == before
    assert guard.get(log._intent.key) == old
    guard.set(log._intent.key, synced[0])
    assert log.head("second")


@pytest.mark.parametrize("damage", ["earlier", "missing", "repromoted", "control_tip", "inflight"])
def test_outage_does_not_let_an_unconfirmed_close_release_quota(claimed, witness, queue_redis, monkeypatch, damage):
    store, rid, key, _ = claimed
    earlier = snapshot(witness, store._prefix)
    assert confirm(store, rid)
    if damage == "inflight":
        store._live_witness(store.get(rid), "prepare", witness.hget(key, "cursor"), uuid4().hex)
    with monkeypatch.context() as patch:
        patch.setattr(witness, "eval", unavailable)
        with pytest.raises(redis.ConnectionError):
            store.record_exit_proof(proof(store, rid, 1))
    if damage == "earlier":
        earlier()
    elif damage == "missing":
        witness.delete(key)
    elif damage == "repromoted":
        repromote(witness, queue_redis)
    elif damage == "control_tip":
        queue_redis.hset(store._seed_counts_key, "history:" + store.get(rid).seed_generation, "old")
    with pytest.raises(control.RecoveryRejectedError):
        store.release_owner(rid, "sup", 1, final_status=control.RunStatus.FAILED, exit_code=1)
    assert store.count_active_runs() == 1 and not store.get(rid).status.is_terminal


def test_fenced_prelaunch_reconciles_without_a_second_start(claimed, witness, monkeypatch):
    store, rid, key, token = claimed
    with monkeypatch.context() as patch:
        patch.setattr(witness, "eval", unavailable)
        with pytest.raises(redis.ConnectionError):
            store.release_owner(rid, "sup", 1, final_status=control.RunStatus.FAILED)
    expire(store, rid)
    current = store.get(rid)
    assert current.termination_fenced_epoch == 1 and current.exit_proof is None
    supervisor = control.WorkerSupervisor(store, service(store).command_queue, {"demo": "demo:run"}, host_id="other")
    assert supervisor._reconcile_expired(current, store.server_time()) == (True, True)
    result = store.get(rid)
    assert result.status == control.RunStatus.FAILED and result.owner_epoch == 1
    assert witness.hget(key, "state") == "closed:" + token
    assert not store.count_active_runs()


@pytest.mark.parametrize("field", ["witness_revision", "seed_control_source", "seed_generation"])
def test_stop_with_a_missing_dataset_never_revokes_another_execution(queue_redis, business, witness, field):
    runs = with_history(queue_redis, uuid4().hex, witness, None)
    active = start(runs, business)
    with stream_for(runs, active, [], business=business) as (_, q):
        row = runs.store.get(active.run_id)
        before = business.get(q.key_seed_owner)
        row.seed_dataset = None
        setattr(row, field, uuid4().hex)
        with pytest.raises(control.RecoveryRejectedError):
            runs._revoke_witnessed_queue(row, q)
        assert business.get(q.key_seed_owner) == before and not before.startswith("!")


@pytest.mark.parametrize("registered", [True], indirect=True)
def test_repairer_remembers_synced_archive_across_a_second_interruption(registered, registry, tmp_path, monkeypatch):
    paths, log = registered
    archive = log._files.archive
    old = copy_files(paths, tmp_path / "older")
    prior = tmp_path / "earlier.receipts"
    prior.write_bytes(archive.read_bytes())
    ctx = multiprocessing.get_context("spawn")
    run_children([ctx.Process(target=interrupt_publication, args=(log._files, False))], 76)
    confirm_receipt = ReceiptRegistry.confirm

    def interrupt(client, current, previous=None):
        if previous is not None:
            raise redis.TimeoutError("接管补记也失联")
        confirm_receipt(client, current)

    with monkeypatch.context() as patch:
        patch.setattr(ReceiptRegistry, "confirm", interrupt)
        with pytest.raises(redis.TimeoutError):
            logged(paths, registry=registry, archive=archive)
    with pytest.raises(control.RecoveryRejectedError):
        logged(old, registry=registry, archive=prior)
    assert log.head("second") == step("", "update")[-1]


@pytest.mark.parametrize("phase", ["reply", "history", "duplicate", "late", "raced", "replayed"])
def test_lost_initial_admit_only_closes_its_own_reservation(claimed, monkeypatch, witness, phase):
    store, rid, key, token = claimed
    assert confirm(store, rid)
    execute = witness.eval
    advance = store._witness._history.advance
    seen, delayed = [], []

    def lose_reply(*args):
        if not args[-1].startswith("admit:"):
            return execute(*args)
        seen.append(args[-1])
        if phase in ("late", "raced") and len(seen) == 1:
            delayed.append(args)
            if phase == "raced":
                assert store._begin_local_worker(rid, "current", 1, 123)
            raise redis.TimeoutError("首次预留仍在途，补偿先抵达")
        if phase == "replayed":
            execute(*args)
            return execute(*args)
        if phase == "raced":
            return execute(*args)
        if phase == "duplicate" and len(seen) == 1:
            result = execute(*args)
            with pytest.raises(redis.TimeoutError):
                store._begin_local_worker(rid, "current", 1, 123)
            with pytest.raises(redis.WatchError):
                store.renew_owner(rid, "sup", 1, 60)
            return result
        execute(*args)
        raise redis.TimeoutError("首次预留回包丢失")

    def interrupt(chain, previous, event, evidence, head):
        if event.startswith("admit:") and not seen:
            seen.append(event)
            raise control.RecoveryRejectedError("历史写入中断")
        advance(chain, previous, event, evidence, head)

    if phase == "replayed":
        monkeypatch.setattr(witness, "eval", lose_reply)
        assert not store._begin_local_worker(rid, "current", 1, 123)
    elif phase == "history":
        monkeypatch.setattr(store._witness._history, "advance", interrupt)
        assert not store._begin_local_worker(rid, "current", 1, 123)
    else:
        monkeypatch.setattr(witness, "eval", lose_reply)
        if phase == "duplicate":
            assert store._begin_local_worker(rid, "current", 1, 123)
            assert len(set(seen)) == 2
            assert store.record_worker_heartbeat(rid, activation_token="current", owner_epoch=1)
            return
        with pytest.raises(redis.TimeoutError):
            store._begin_local_worker(rid, "current", 1, 123)
    if delayed:
        execute(*delayed[0])
        if phase == "raced":
            assert witness.hget(key, "state") == "admitted:" + token
            assert store.record_worker_heartbeat(rid, activation_token="current", owner_epoch=1)
            return
    assert seen and witness.hget(key, "state") == "closed:" + token
    rec, renewed = store.renew_owner(rid, "sup", 1, 60)
    assert renewed and rec.status == control.RunStatus.STOPPING


def test_unclaimed_failure_can_be_reconciled_after_disconnected_close(queue_redis, business, witness, tmp_path, monkeypatch):
    log = logged(locations(tmp_path), create=True)
    runs, prior, queue, rid, token = setup_permit(queue_redis, business, witness, (None, None, log))
    assert pinned(runs, prior, rid, queue, token).created
    supervisor = control.WorkerSupervisor(runs.store, runs.command_queue, {})
    with monkeypatch.context() as patch:
        patch.setattr(witness, "eval", unavailable)
        with pytest.raises(redis.ConnectionError):
            supervisor._handle_start(control.RunCommand(rid, "start"))
    row = runs.store.get(rid)
    assert row.pending_start_failure and row.owner_epoch == 0 and runs.store.count_active_runs() == 1
    assert supervisor._reconcile_expired(row, runs.store.server_time()) == (True, True)
    assert runs.store.get(rid).status == control.RunStatus.FAILED
    assert not runs.store.count_active_runs()
