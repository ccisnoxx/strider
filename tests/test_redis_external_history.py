"""多库同时回放、库外记录断链，以及最后一次授权后的写入竞争。"""

from uuid import uuid4

import pytest

from strider import control
from test_control_recovery import activate, fail_after_activation, stream_for
from test_cross_redis_authority import business  # noqa: F401
from test_redis_checkpoint_replay import guarded, snapshot, witness  # noqa: F401
from test_redis_continuity import interrupted, pinned
from test_review3_stage1_queue import queue_redis  # noqa: F401


def start(runs, business):
    previous, q = interrupted(runs, business)
    rid = uuid4().hex
    ticket = runs.store.freeze_recovery_checkpoint(previous, rid, q)
    return activate(runs, pinned(runs, previous, rid, q, ticket).record)


def rewind_pair(runs, q, business, witness):
    business_snapshot = snapshot(business, f"sq:{{{q.queue_id}}}")
    witness_snapshot = snapshot(witness, runs.store._prefix)

    def rewind():
        business_snapshot()
        witness_snapshot()

    return rewind


@pytest.mark.parametrize("action", ["claim", "heartbeat", "reissue"])
def test_control_remembers_business_and_witness_rewind(queue_redis, business, witness, action):
    runs = guarded(queue_redis, uuid4().hex, witness)
    active = start(runs, business)
    with stream_for(runs, active, [], business=business) as (_, q):
        rewind = rewind_pair(runs, q, business, witness)
        lease, = q.claim("first")
        assert q.ack("a", lease.lease_token)
        if action == "reissue":
            fail_after_activation(runs, active)
        rewind()
        if action == "claim":
            with pytest.raises(control.RecoveryRejectedError):
                q.claim("revived")
            assert not business.hlen(q.key_lease)
        elif action == "heartbeat":
            assert not runs.store.record_worker_heartbeat(active.run_id, owner_epoch=1, activation_token="current")
        else:
            with pytest.raises(control.RecoveryRejectedError):
                runs.store.freeze_recovery_checkpoint(active.run_id, uuid4().hex, q)


@pytest.mark.parametrize("fault", ["stop", "witness", "control"])
def test_loss_during_last_dispatch_cannot_issue_lease(queue_redis, business, witness, monkeypatch, fault):
    runs = guarded(queue_redis, uuid4().hex, witness)
    active = start(runs, business)
    with stream_for(runs, active, [], business=business) as (_, q):
        rewind = snapshot(witness, runs.store._prefix)
        script = q._script_claim

        def delayed(**kwargs):
            result = script(**kwargs)
            if fault == "stop":
                runs.stop_run(active.run_id)
            elif fault == "witness":
                rewind()
            else:
                runs.store.transition(
                    active.run_id, expected_statuses=(control.RunStatus.RUNNING,),
                    updater=lambda row: setattr(row, "status", control.RunStatus.STOPPING),
                )
            return result

        monkeypatch.setattr(q, "_script_claim", delayed)
        with pytest.raises(control.RecoveryRejectedError):
            q.claim("late")
        assert not business.hlen(q.key_lease)
        assert business.zcard(q.key_ready) == 1
    if fault == "stop":
        fail_after_activation(runs, active)
        successor = uuid4().hex
        fresh = runs.store.freeze_recovery_checkpoint(active.run_id, successor, q)
        assert pinned(runs, active.run_id, successor, q, fresh).created


def with_history(client, namespace, witness, history):
    store = control.RedisRunStore(client, namespace, recovery_witness=witness, recovery_history=history)
    return control.RunService(store, control.RedisCommandQueue(client, namespace), max_active_runs=1)


@pytest.fixture
def archive(tmp_path):
    return control.RecoveryHistory.create(tmp_path / "history.db")


@pytest.mark.parametrize("stage", ["issued", "spent", "active", "stopped", "next_generation"])
def test_history_rejects_three_database_rewind(queue_redis, business, witness, archive, tmp_path, stage):
    ns = uuid4().hex
    runs = with_history(queue_redis, ns, witness, archive)
    prev, q = interrupted(runs, business)
    rid = uuid4().hex
    token = runs.store.freeze_recovery_checkpoint(prev, rid, q)
    if stage != "issued":
        record = pinned(runs, prev, rid, q, token).record
    if stage not in ("issued", "spent"):
        active = activate(runs, record)
        with stream_for(runs, active, [], business=business):
            pass

    rewind = rewind_pair(runs, q, business, witness)
    rewind_control = snapshot(queue_redis, runs.store._prefix)
    if stage == "issued":
        assert pinned(runs, prev, rid, q, token).created
    elif stage == "spent":
        activate(runs, record)
    elif stage == "active":
        with stream_for(runs, active, [], business=business) as (_, queue):
            lease, = queue.claim("first")
            assert queue.ack("a", lease.lease_token)
    elif stage == "stopped":
        runs.stop_run(rid, recovery_queue=q)
    else:
        fail_after_activation(runs, active)
        following = uuid4().hex
        fresh = runs.store.freeze_recovery_checkpoint(rid, following, q)
        assert pinned(runs, rid, following, q, fresh).created
    rewind()
    rewind_control()

    runs = with_history(queue_redis, ns, witness, control.RecoveryHistory(tmp_path / "history.db"))
    if stage == "issued":
        with pytest.raises((control.RecoveryRejectedError, control.RunCreationUnconfirmedError)):
            pinned(runs, prev, rid, q, token)
        assert not runs.get_run(rid) and not runs.command_queue.stats().pending
        with pytest.raises(control.RecoveryRejectedError):
            runs.store.freeze_recovery_checkpoint(prev, uuid4().hex, q)
    elif stage == "spent":
        assert runs.store.claim_owner(rid, "sup", "host", 30, activation_token="current")[1]
        assert not runs.store.confirm_worker_activation(
            rid, "sup", 1, pid=123, process_birth_time=1.0, activation_token="current",
            owner_lease_seconds=30, execution_ref="pid:123",
        )[1]
    else:
        assert not runs.store.record_worker_heartbeat(rid, activation_token="current", owner_epoch=1)
        with pytest.raises(control.RecoveryRejectedError):
            with stream_for(runs, active, [], business=business) as (_, queue):
                queue.claim("revived")
        assert not business.hlen(q.key_lease)


@pytest.mark.parametrize("fault", ["missing", "replaced", "downgrade", "other", "broken", "gap"])
def test_missing_or_inconsistent_history_does_not_bootstrap(
    queue_redis, business, witness, archive, tmp_path, fault,
):
    import sqlite3
    from contextlib import closing

    ns = uuid4().hex
    runs = with_history(queue_redis, ns, witness, archive)
    active = start(runs, business)
    with stream_for(runs, active, [], business=business) as (_, q):
        lease, = q.claim("first")
        assert q.ack("a", lease.lease_token)
    file = tmp_path / "history.db"
    if fault == "missing":
        file.unlink()
        with pytest.raises(control.RecoveryRejectedError):
            control.RecoveryHistory(file)
        assert not file.exists()
    elif fault == "replaced":
        file.rename(tmp_path / "original.db")
        control.RecoveryHistory.create(file)
    elif fault == "downgrade":
        runs = guarded(queue_redis, ns, witness)
    elif fault == "other":
        runs = with_history(queue_redis, ns, witness, control.RecoveryHistory.create(tmp_path / "other.db"))
    else:
        with closing(sqlite3.connect(file)) as db, db:
            if fault == "broken":
                db.execute("UPDATE history SET evidence='stale' WHERE position=(SELECT MAX(position) FROM history)")
            else:
                db.execute("DELETE FROM history WHERE position=2")
    if fault == "gap":
        fail_after_activation(runs, active)
        with pytest.raises(control.RecoveryRejectedError, match="断链"):
            runs.store.freeze_recovery_checkpoint(active.run_id, uuid4().hex, q)
    else:
        assert not runs.store.record_worker_heartbeat(active.run_id, activation_token="current", owner_epoch=1)
        with pytest.raises(control.RecoveryRejectedError):
            with stream_for(runs, active, [], business=business) as (_, new_queue):
                new_queue.claim("old")
        assert not business.hlen(q.key_lease)


@pytest.mark.parametrize("where", ["witness_reply", "history_reply", "control_reply"])
def test_last_confirmation_can_be_repaired_once(queue_redis, business, witness, archive, monkeypatch, where):
    from strider.control.checkpoints import _CONTROL_HISTORY

    runs = with_history(queue_redis, uuid4().hex, witness, archive)
    active = start(runs, business)
    with stream_for(runs, active, [], business=business) as (_, q):
        lease, = q.claim("first")
        evaluate = witness.eval
        append = archive.advance
        mirror = queue_redis.eval
        latest = []

        def witness_write(*args):
            result = evaluate(*args)
            if args[-1].startswith("commit:"):
                latest.append(args[-1])
                if where == "witness_reply":
                    raise ConnectionError("witness confirmed")
            return result

        def history_write(*args):
            append(*args)
            if latest and where == "history_reply":
                raise ConnectionError("history confirmed")

        def control_write(*args):
            result = mirror(*args)
            if latest and args[0] == _CONTROL_HISTORY and where == "control_reply":
                raise ConnectionError("control confirmed")
            return result

        with monkeypatch.context() as m:
            m.setattr(witness, "eval", witness_write)
            m.setattr(archive, "advance", history_write)
            m.setattr(queue_redis, "eval", control_write)
            with pytest.raises(ConnectionError, match="confirmed"):
                q.ack("a", lease.lease_token)
        assert latest and business.zcard(q.key_completed) == 1
        assert runs.store.record_worker_heartbeat(active.run_id, activation_token="current", owner_epoch=1)
        assert q.claim("next") == []
        assert not q.ack("a", lease.lease_token)
    fail_after_activation(runs, active)
    following = uuid4().hex
    fresh = runs.store.freeze_recovery_checkpoint(active.run_id, following, q)
    assert pinned(runs, active.run_id, following, q, fresh).created


def test_history_across_processes_and_successors(queue_redis, business, witness, archive, tmp_path):
    import os
    import subprocess
    import sys

    ns = uuid4().hex
    runs = with_history(queue_redis, ns, witness, archive)
    active = start(runs, business)
    with stream_for(runs, active, [], business=business) as (_, q):
        lease, = q.claim("parent")
        assert q.ack("a", lease.lease_token)
    options = queue_redis.connection_pool.connection_kwargs
    source = """
from strider.control.worker_entry import connect_worker_store
import sys
ns, rid, port = sys.argv[1:]
store, clients = connect_worker_store(dict(type='redis', namespace=ns, host='127.0.0.1', port=int(port)))
try:
    assert store.record_worker_heartbeat(rid, activation_token='current', owner_epoch=1)
finally:
    clients.close()
"""
    subprocess.run(
        [sys.executable, "-B", "-c", source, ns, active.run_id, str(options["port"])],
        env=dict(os.environ, STRIDER_RECOVERY_WITNESS_URL="unix://" + witness.connection_pool.connection_kwargs["path"],
                 STRIDER_RECOVERY_HISTORY_PATH=str(tmp_path / "history.db")),
        check=True, timeout=15,
    )
    for _ in range(2):
        fail_after_activation(runs, active)
        following = uuid4().hex
        ticket = runs.store.freeze_recovery_checkpoint(active.run_id, following, q)
        runs = with_history(queue_redis, ns, witness, control.RecoveryHistory(tmp_path / "history.db"))
        active = activate(runs, pinned(runs, active.run_id, following, q, ticket).record)
        with stream_for(runs, active, [], business=business) as (_, queue):
            assert queue.claim("child") == []


@pytest.mark.parametrize("external", [False, True])
def test_concurrent_repair_cannot_stop_a_valid_execution(
    queue_redis, business, witness, archive, monkeypatch, external,
):
    runs = with_history(queue_redis, uuid4().hex, witness, archive if external else None)
    active = start(runs, business)
    store = runs.store
    with stream_for(runs, active, [], business=business) as (_, q):
        original = witness.eval

        def drop(*args):
            result = original(*args)
            if args[-1].startswith("commit:"):
                raise ConnectionError("lost")
            return result

        with monkeypatch.context() as m:
            m.setattr(witness, "eval", drop)
            with pytest.raises(ConnectionError):
                q.claim("one")
        moved = []

        def interleave(*args):
            result = original(*args)
            if not moved and result and result[0] == "sync":
                moved.append(True)
                assert q.claim("two") == []
            return result

        monkeypatch.setattr(witness, "eval", interleave)
        row, ok = store.renew_owner(active.run_id, "sup", 1, 30)
        assert moved and ok and row.status == control.RunStatus.RUNNING
        assert store.record_worker_heartbeat(active.run_id, owner_epoch=1, activation_token="current")


@pytest.mark.parametrize("in_flight", [True, False])
@pytest.mark.parametrize("send_business_stop", [False, True])
def test_stop_at_exec_boundary_checks_actual_business_effect(
    queue_redis, business, witness, archive, monkeypatch, send_business_stop, in_flight,
):
    from strider.queue import redis_lease

    runs = with_history(queue_redis, uuid4().hex, witness, archive)
    active = start(runs, business)
    with stream_for(runs, active, [], business=business) as (_, q):
        original = redis_lease._commit_queued

        def before_send(pipe, on_dispatch):
            if in_flight:
                on_dispatch()
            if send_business_stop:
                runs.stop_run(active.run_id, recovery_queue=q)
            else:
                # STOP 和 EXEC 来自不同进程，取消方的拒绝不能中断已经在途的调用。
                with pytest.raises(control.RecoveryRejectedError, match="在途"):
                    runs.stop_run(active.run_id)
            return original(pipe, None if in_flight else on_dispatch)

        with monkeypatch.context() as m:
            m.setattr(redis_lease, "_commit_queued", before_send)
            with pytest.raises(control.RecoveryRejectedError):
                q.claim("late")
        # 未撤销业务授权时，最后一次核验以后仍然有一次跨库在途窗口。
        delivered = in_flight and not send_business_stop
        assert business.hlen(q.key_lease) == int(delivered)
        assert business.zcard(q.key_ready) == int(not delivered)
        with pytest.raises(control.RecoveryRejectedError):
            q.claim("again")
        assert runs.stop_run(active.run_id, recovery_queue=q).status == control.RunStatus.STOPPING
        assert runs.command_queue.stats().pending == 1
    fail_after_activation(runs, active)
    successor = uuid4().hex
    if delivered:
        with pytest.raises(control.RecoveryRejectedError):
            runs.store.freeze_recovery_checkpoint(active.run_id, successor, q)
        business.zadd(q.key_processing, {"a": 1})
        assert q.reap_expired() == (1, 0)
    ticket = runs.store.freeze_recovery_checkpoint(active.run_id, successor, q)
    assert pinned(runs, active.run_id, successor, q, ticket).created


def test_history_file_creation_is_explicit_and_exclusive(tmp_path, queue_redis):
    path = tmp_path / "history.db"
    history = control.RecoveryHistory.create(path)
    with pytest.raises(FileExistsError):
        control.RecoveryHistory.create(path)
    assert control.RecoveryHistory(path).identity == history.identity
    with pytest.raises(ValueError):
        control.RedisRunStore(queue_redis, recovery_history=history)


def test_disputed_stop_survives_restoring_all_three_to_the_last_healthy_snapshot(
    queue_redis, business, witness, archive, tmp_path,
):
    ns = uuid4().hex
    runs = with_history(queue_redis, ns, witness, archive)
    active = start(runs, business)
    with stream_for(runs, active, [], business=business) as (_, q):
        rewind_old_witness = snapshot(witness, runs.store._prefix)
        lease, = q.claim("once")
        assert q.ack("a", lease.lease_token)
        rewind_pair_to_active = rewind_pair(runs, q, business, witness)
        rewind_control = snapshot(queue_redis, runs.store._prefix)
        rewind_old_witness()
        with pytest.raises(control.RecoveryRejectedError, match="撤销证据"):
            runs.stop_run(active.run_id, recovery_queue=q)
        rewind_pair_to_active()
        rewind_control()
    fresh = with_history(queue_redis, ns, witness, control.RecoveryHistory(tmp_path / "history.db"))
    assert not fresh.store.record_worker_heartbeat(active.run_id, owner_epoch=1, activation_token="current")
    with pytest.raises(control.RecoveryRejectedError):
        with stream_for(fresh, active, [], business=business):
            pytest.fail("不得沿用已断链撤销的执行")


def test_close_rereads_a_torn_snapshot_before_recording_a_fork(
    queue_redis, business, witness, archive, monkeypatch,
):
    runs = with_history(queue_redis, uuid4().hex, witness, archive)
    active = start(runs, business)
    with stream_for(runs, active, [], business=business) as (_, q):
        read = queue_redis.hget
        moved = []

        def race(key, field):
            value = read(key, field)
            if not moved and field == "history:" + active.seed_generation:
                moved.append(q.queue_id)
                lease, = q.claim("first")
                assert q.ack("a", lease.lease_token)
            return value

        with monkeypatch.context() as m:
            m.setattr(queue_redis, "hget", race)
            runs.store._close_witness(active)
        assert moved
    fail_after_activation(runs, active)
    successor = uuid4().hex
    ticket = runs.store.freeze_recovery_checkpoint(active.run_id, successor, q)
    assert pinned(runs, active.run_id, successor, q, ticket).created


def test_one_open_history_cannot_accept_its_own_older_snapshot(
    queue_redis, business, witness, archive, tmp_path,
):
    runs = with_history(queue_redis, uuid4().hex, witness, archive)
    active = start(runs, business)
    with stream_for(runs, active, [], business=business) as (_, q):
        file = tmp_path / "history.db"
        prior = file.read_bytes()
        control_rewind = snapshot(queue_redis, runs.store._prefix)
        pair = rewind_pair(runs, q, business, witness)
        runs.stop_run(active.run_id, recovery_queue=q)
        control_rewind()
        pair()
        file.write_bytes(prior)
        with pytest.raises(control.RecoveryRejectedError):
            q.claim("old")
        assert not business.hlen(q.key_lease)


def test_failed_stop_publication_does_not_reopen_a_closed_queued_ticket(
    queue_redis, business, witness, archive, monkeypatch,
):
    runs = with_history(queue_redis, uuid4().hex, witness, archive)
    previous, q = interrupted(runs, business)
    rid = uuid4().hex
    token = runs.store.freeze_recovery_checkpoint(previous, rid, q)
    assert pinned(runs, previous, rid, q, token).created

    def offline(*args, **kwargs):
        raise ConnectionError("not sent")

    with monkeypatch.context() as m:
        m.setattr(runs.command_queue, "publish", offline)
        with pytest.raises(ConnectionError):
            runs.stop_run(rid)
    assert runs.get_run(rid).status == control.RunStatus.STOPPING
    assert runs.command_queue.get_command_status(f"cmd_stop_{rid}") is None
    runs.stop_run(rid)
    runs.stop_run(rid)
    assert runs.command_queue.stats().pending == 2  # 原先的 START 和补投的一条 STOP


@pytest.mark.parametrize("phase", [
    "control_promotion", "business_promotion", "business_reroute", "confirmation",
    "retry_promotion", "retry_stop", "stop", "stop_control", "lost_reply",
])
def test_claim_does_not_return_a_lease_after_authority_loss(
    queue_redis, business, witness, archive, tmp_path, monkeypatch, phase,
):
    from strider.control.checkpoints import _CONTROL_HISTORY
    from strider.queue import QueueConnectionError, redis_lease
    from test_diagnostics_inventory import local_redis
    from test_redis_continuity import repromote

    with local_redis(tmp_path) as ctl:
        runs = with_history(ctl, uuid4().hex, witness, archive)
        active = start(runs, business)
        key = runs.store._witness.prefix + active.seed_generation
        with stream_for(runs, active, [], business=business) as (_, queue):
            execute, mirror = redis_lease._commit_queued, ctl.eval
            dispatched = []
            evaluate = witness.eval
            retried = []

            def stop_control():
                # STOP 已提交控制状态，调用方在业务撤销和关闭见证前中断。
                def stop(row):
                    row.status = control.RunStatus.STOPPING
                    return True

                assert runs.store._transition_stop(active.run_id, stop)[1]

            def deliver(pipe, on_dispatch):
                result = execute(pipe, on_dispatch)
                if pipe.connection_pool is business.connection_pool:
                    dispatched.append(queue._witness_cursor())
                    assert dispatched == [witness.hget(key, "pending")]
                    if phase in ("control_promotion", "business_promotion"):
                        repromote(ctl if phase == "control_promotion" else business, queue_redis)
                    elif phase == "business_reroute":
                        patch.setattr(queue, "_redis", queue_redis)
                    elif phase == "stop":
                        runs.stop_run(active.run_id, recovery_queue=queue)
                    elif phase == "stop_control":
                        stop_control()
                    elif phase == "lost_reply":
                        raise ConnectionError("业务已提交，回包丢失")
                return result

            def confirm(*args):
                if phase == "confirmation" and dispatched and args[0] == _CONTROL_HISTORY:
                    repromote(ctl, queue_redis)
                return mirror(*args)

            def retry(*args):
                if not args[-1].startswith("commit:"):
                    return evaluate(*args)
                if not retried:
                    assert evaluate(*args)
                    retried.append(args[-1])
                result = evaluate(*args)
                if len(result) == 2:
                    # 补记完成后只返回原回执，不再进入控制发布分支。
                    assert retried == [args[-1]]
                    if phase == "retry_stop":
                        stop_control()
                    else:
                        repromote(ctl, queue_redis)
                return result

            with monkeypatch.context() as patch:
                patch.setattr(redis_lease, "_commit_queued", deliver)
                patch.setattr(ctl, "eval", confirm)
                if phase.startswith("retry_"):
                    patch.setattr(witness, "eval", retry)
                with pytest.raises(QueueConnectionError if phase == "lost_reply" else control.RecoveryRejectedError):
                    queue.claim("late")
            assert dispatched == [queue._witness_cursor()] and dispatched[0]
            assert business.hlen(queue.key_lease) == 1 and not business.zcard(queue.key_ready)
            assert runs.store.count_active_runs() == 1
            pending = witness.hget(key, "pending")
            assert pending == ("" if phase in ("confirmation", "retry_stop", "retry_promotion") else dispatched[0])
            if not pending:
                assert witness.hget(key, "cursor") == dispatched[0]
            if phase == "business_promotion":
                # 新主不能替原主证明业务撤销，控制停止和见证关闭仍须完成。
                with pytest.raises(control.RecoveryRejectedError):
                    runs.stop_run(active.run_id, recovery_queue=queue)
            else:
                runs.stop_run(active.run_id, recovery_queue=queue)
            assert runs.get_run(active.run_id).status == control.RunStatus.STOPPING
            assert runs.command_queue.stats().pending == 1
            assert witness.hget(key, "state") == "closed:" + active.recovery_checkpoint
            with pytest.raises(control.RecoveryRejectedError):
                queue.claim("retry")
