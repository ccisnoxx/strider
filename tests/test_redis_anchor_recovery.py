"""双文件崩溃恢复、五端快照回放和并发核销的回归。"""

from uuid import uuid4

import pytest

from strider import control
from strider.control.history import RecoveryHistory
from test_control_recovery import root_request
from test_cross_redis_authority import business  # noqa: F401
from test_redis_checkpoint_replay import snapshot, witness  # noqa: F401
from test_redis_continuity import interrupted, pinned
from test_redis_external_history import rewind_pair, start, stream_for, with_history
from test_redis_failover import terminal
from test_review3_stage1_queue import queue_redis  # noqa: F401


@pytest.fixture
def pair(tmp_path):
    path, anchor = tmp_path / "history.db", tmp_path / "anchor.db"
    return path, anchor, RecoveryHistory.create(path, anchor_path=anchor)


def confirm(store, rid):
    return store.confirm_worker_activation(
        rid, "sup", 1, pid=123, process_birth_time=1.0,
        activation_token="current", owner_lease_seconds=30, execution_ref="pid:123",
    )[1]


def setup_permit(queue_redis, business, witness, pair):
    runs = with_history(queue_redis, uuid4().hex, witness, pair[2])
    prior, q = interrupted(runs, business)
    rid = uuid4().hex
    token = runs.store.freeze_recovery_checkpoint(prior, rid, q)
    return runs, prior, q, rid, token


def test_five_store_restore_cannot_bypass_another_open_handle(queue_redis, business, witness, pair):
    path, anchor, log = pair
    runs = with_history(queue_redis, uuid4().hex, witness, log)
    active = start(runs, business)
    with stream_for(runs, active, [], business=business) as (_, q):
        prior = path.read_bytes(), anchor.read_bytes()
        rewind = rewind_pair(runs, q, business, witness)
        restore = snapshot(queue_redis, runs.store._prefix)
        runs.stop_run(active.run_id, recovery_queue=q)
        rewind()
        restore()
        path.write_bytes(prior[0])
        anchor.write_bytes(prior[1])
    reopened = with_history(queue_redis, runs.store.namespace, witness, RecoveryHistory(path, anchor_path=anchor))
    assert not reopened.store.record_worker_heartbeat(active.run_id, owner_epoch=1, activation_token="current")


@pytest.mark.parametrize("fault", ["missing", "rollback"])
def test_stop_still_closes_witness_when_anchor_unavailable(queue_redis, business, witness, pair, fault):
    path, anchor, log = pair
    old = anchor.read_bytes()
    runs = with_history(queue_redis, uuid4().hex, witness, log)
    active = start(runs, business)
    with stream_for(runs, active, [], business=business) as (_, q):
        current = anchor.read_bytes()
        restore_control = snapshot(queue_redis, runs.store._prefix)
        restore_queue = snapshot(business, f"sq:{{{q.queue_id}}}")
        if fault == "missing":
            anchor.unlink()
        else:
            anchor.write_bytes(old)
        with pytest.raises(control.RecoveryRejectedError):
            runs.stop_run(active.run_id, recovery_queue=q)
        anchor.write_bytes(current)
        restore_control()
        restore_queue()
        assert not runs.store.record_worker_heartbeat(active.run_id, owner_epoch=1, activation_token="current")
        with pytest.raises(control.RecoveryRejectedError):
            q.claim("late")
        assert not business.hlen(q.key_lease)


@pytest.mark.parametrize("fault", ["witness", "anchor"])
def test_spent_permit_requires_its_witness_and_anchor_before_publication(
    queue_redis, business, witness, pair, monkeypatch, fault,
):
    runs, prior, q, rid, token = setup_permit(queue_redis, business, witness, pair)
    authority = runs.store._witness
    consume = authority.consume
    before = snapshot(witness, authority.prefix.removesuffix(":"))
    anchor = pair[1]
    old = anchor.read_bytes()

    def rewind(*args):
        spent = consume(*args)
        assert spent
        if fault == "witness":
            before()
        else:
            anchor.write_bytes(old)
        return spent

    monkeypatch.setattr(authority, "consume", rewind)
    with pytest.raises(control.RecoveryRejectedError):
        pinned(runs, prior, rid, q, token)
    assert runs.get_run(rid) is None
    assert runs.command_queue.stats().pending == 0


def test_control_rewind_after_spend_cannot_publish(queue_redis, business, witness, pair, monkeypatch):
    from strider.control import store

    runs, prior, q, rid, token = setup_permit(queue_redis, business, witness, pair)
    before = snapshot(queue_redis, runs.store._prefix)
    commit = store._commit_queued

    def replay(pipe, on_dispatch):
        before()
        return commit(pipe, on_dispatch)

    monkeypatch.setattr(store, "_commit_queued", replay)
    with pytest.raises((control.RecoveryRejectedError, control.RunCreationUnconfirmedError)):
        pinned(runs, prior, rid, q, token)
    assert runs.get_run(rid) is None
    assert runs.command_queue.stats().pending == 0


@pytest.mark.parametrize("fault", ["rewind", "stop", "stop_replay", "renew", "stop_replay_renew"])
def test_control_changes_after_activation_reservation(queue_redis, business, witness, pair, monkeypatch, fault):
    runs, prior, q, rid, token = setup_permit(queue_redis, business, witness, pair)
    record = pinned(runs, prior, rid, q, token).record
    store = runs.store
    assert store.claim_owner(rid, "sup", "host", 30, activation_token="current")[1]
    before = snapshot(queue_redis, store._prefix)
    send = store._script_confirm_activation

    def race(*, keys, args, **kwargs):
        if args[-1] == token:
            if fault.startswith("stop"):
                snapshot_before_stop = snapshot(queue_redis, store._prefix)
                assert runs.stop_run(rid).status == control.RunStatus.STOPPING
                if fault.startswith("stop_replay"):
                    snapshot_before_stop()
                if fault == "stop_replay_renew":
                    assert store.renew_owner(rid, "sup", 1, 30)[1]
            elif fault == "renew":
                assert store.renew_owner(rid, "sup", 1, 30)[1]
            else:
                before()
        return send(keys=keys, args=args, **kwargs)

    with monkeypatch.context() as m:
        m.setattr(store, "_script_confirm_activation", race)
        assert confirm(store, rid) == (fault == "renew")
    assert store.record_worker_heartbeat(rid, owner_epoch=1, activation_token="current") == (fault == "renew")
    if fault == "stop":
        before()
    assert not confirm(store, rid)
    key = store._witness.prefix + record.seed_generation
    if fault == "rewind":
        assert witness.hget(key, "state") == f"reserved:{token}:{record.witness_revision}"
    else:
        assert witness.hget(key, "state") == ("closed:" if fault.startswith("stop") else "active:") + token


def complete(executor, q):
    stream = executor.recovery_stream
    assert stream.enqueue(root_request("b"), 2)
    stream.finish()
    for lease in q.claim("drain", count=2):
        assert q.ack(lease.request_id, lease.lease_token)
    stream.verify_completion()


@pytest.fixture
def completed(queue_redis, business, witness, pair):
    runs = with_history(queue_redis, uuid4().hex, witness, pair[2])
    active = start(runs, business)
    with stream_for(runs, active, [], business=business) as (executor, q):
        complete(executor, q)
        yield runs, active.run_id, q


def test_activation_and_success_can_use_a_single_control_connection(queue_redis, business, pair, witness):
    import redis

    port = queue_redis.connection_pool.connection_kwargs["port"]
    with redis.Redis(host="127.0.0.1", port=port, max_connections=1) as control_client:
        runs = with_history(control_client, uuid4().hex, witness, pair[2])
        active = start(runs, business)
        with stream_for(runs, active, [], business=business) as (executor, q):
            complete(executor, q)
            assert terminal(runs.store, active.run_id)[1]
            assert runs.get_run(active.run_id).terminal_receipt


def test_connection_loss_after_receipt_exec_does_not_replay_the_transaction(completed, monkeypatch):
    from redis.exceptions import WatchError
    from strider.control import store

    runs, rid, _ = completed
    execute = store._commit_queued
    attempts = []

    def lost(pipe, *args, **kwargs):
        watched = pipe.watching
        result = execute(pipe, *args, **kwargs)
        if watched:
            attempts.append(True)
            raise WatchError("connection lost while watching")
        return result

    with monkeypatch.context() as m:
        m.setattr(store, "_commit_queued", lost)
        with pytest.raises(WatchError, match="connection lost"):
            terminal(runs.store, rid)
    assert attempts == [True]
    receipt = runs.get_run(rid).terminal_receipt
    assert receipt and terminal(runs.store, rid)[1]
    assert runs.get_run(rid).terminal_receipt == receipt


@pytest.mark.parametrize("timing", ["before", "after"])
def test_restore_around_success_seal_cannot_accept_a_late_receipt(
    queue_redis, completed, monkeypatch, timing,
):
    runs, rid, q = completed
    store = runs.store
    before = snapshot(queue_redis, store._prefix)
    execute = store._script_worker_event
    intercepted = []

    def restore(*, keys, args, **kwargs):
        if args[0] == "terminal" and args[-1] and not intercepted:
            intercepted.append(True)
            replay = before if timing == "before" else snapshot(queue_redis, store._prefix)
            runs.stop_run(rid, recovery_queue=q)
            replay()
        return execute(keys=keys, args=args, **kwargs)

    monkeypatch.setattr(store, "_script_worker_event", restore)
    assert not terminal(store, rid)[1]
    assert intercepted and not runs.get_run(rid).terminal_receipt


def test_anchor_loss_during_last_step_repair_still_revokes_the_execution(
    queue_redis, business, witness, pair, monkeypatch,
):
    path, anchor, log = pair
    runs = with_history(queue_redis, uuid4().hex, witness, log)
    active = start(runs, business)
    with stream_for(runs, active, [], business=business) as (_, q):
        lease, = q.claim("first")
        assert q.ack("a", lease.lease_token)
        store = runs.store
        key = store._witness.prefix + active.seed_generation
        queue_redis.hset(store._seed_counts_key, "history:" + active.seed_generation, witness.hget(key, "parent"))
        append = log.advance

        def lose_file(*args):
            anchor.unlink()
            append(*args)

        monkeypatch.setattr(log, "advance", lose_file)
        with pytest.raises(control.RecoveryRejectedError):
            runs.stop_run(active.run_id, recovery_queue=q)
        assert not anchor.exists()
        assert witness.hget(key, "state") == "closed:" + active.recovery_checkpoint


@pytest.mark.parametrize("damage", ["witness", "repromote", "control", "business", "archive"])
def test_publication_after_checked_spend_revalidates_sources(
    queue_redis, business, witness, pair, monkeypatch, damage,
):
    from dataclasses import replace
    from test_redis_continuity import repromote

    runs, prior, q, rid, token = setup_permit(queue_redis, business, witness, pair)
    guard = runs.store._witness
    key = guard.prefix + runs.get_run(prior).seed_generation
    consume = guard.consume
    changes = []

    def delay(*args):
        receipt = consume(*args)

        def late():
            head = receipt.checked_head()
            changes.append(head)
            if damage == "witness":
                assert witness.expire(key, 60)
            elif damage == "repromote":
                repromote(witness, queue_redis)
            elif damage == "control":
                assert queue_redis.hset(runs.store._seed_counts_key, "history:" + runs.get_run(prior).seed_generation,
                                        "0" * 40) == 0
            elif damage == "business":
                repromote(business, queue_redis)
            else:
                pair[1].unlink()
            return head

        return replace(receipt, checked_head=late)

    monkeypatch.setattr(guard, "consume", delay)
    with pytest.raises((control.RecoveryRejectedError, control.RunCreationUnconfirmedError)):
        pinned(runs, prior, rid, q, token)
    assert changes and runs.get_run(rid) is None and runs.command_queue.stats().pending == 0
    assert witness.hget(key, "state") == "spent:" + token


def test_control_change_during_spend_publication(queue_redis, business, witness, pair, tmp_path, monkeypatch):
    from strider.control.checkpoints import _CONTROL_HISTORY
    from test_diagnostics_inventory import local_redis
    from test_redis_continuity import repromote

    with local_redis(tmp_path) as admin:
        runs, prior, q, rid, token = setup_permit(admin, business, witness, pair)
        guard = runs.store._witness
        generation = runs.get_run(prior).seed_generation
        field = "history:" + generation
        before = admin.hget(guard._counts, field)
        changed = []
        execute = admin.eval

        def switch(script, *args):
            if script == _CONTROL_HISTORY and not changed:
                repromote(admin, queue_redis)
                changed.append(True)
            return execute(script, *args)

        monkeypatch.setattr(admin, "eval", switch)
        with pytest.raises((control.RecoveryRejectedError, control.RunCreationUnconfirmedError)):
            pinned(runs, prior, rid, q, token)
        assert changed and runs.get_run(rid) is None and not runs.command_queue.stats().pending
        assert admin.hget(guard._counts, field) == before
        assert witness.hget(guard.prefix + generation, "state") == "spent:" + token


@pytest.mark.parametrize("route", ["control", "witness"])
def test_publication_watch_rejects_restored_key(queue_redis, business, witness, pair, monkeypatch, route):
    from strider.control.checkpoints import RecoverySources

    runs, prior, q, rid, token = setup_permit(queue_redis, business, witness, pair)
    if route == "control":
        db, key = queue_redis, runs.store._run_key(prior)
    else:
        db, key = witness, runs.store._witness.prefix + runs.get_run(prior).seed_generation
    verify = RecoverySources.verify_business
    changes = []

    def interrupt(*args):
        verify(*args)
        assert db.expire(key, 60) and db.persist(key)
        changes.append(True)

    monkeypatch.setattr(RecoverySources, "verify_business", interrupt)
    with pytest.raises((control.RecoveryRejectedError, control.RunCreationUnconfirmedError)):
        pinned(runs, prior, rid, q, token)
    assert changes == [True] and runs.get_run(rid) is None and not runs.command_queue.stats().pending


def test_publication_single_pool_refund(queue_redis, witness, pair):
    import redis

    with redis.Redis(host="127.0.0.1", port=queue_redis.connection_pool.connection_kwargs["port"],
                     max_connections=1) as db:
        runs, prior, q, rid, token = setup_permit(db, db, witness, pair)
        runs.max_active_runs = 0
        with pytest.raises(control.QuotaExceededError):
            pinned(runs, prior, rid, q, token)
        assert runs.get_run(rid) is None and not runs.command_queue.stats().pending
        runs.max_active_runs = 1
        assert pinned(runs, prior, rid, q, token).record.run_id == rid
        assert runs.command_queue.stats().pending == 1
