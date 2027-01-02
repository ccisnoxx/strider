"""写前位置、关闭重试及最后一次业务授权的故障回放。"""

from hashlib import sha1
import json
import multiprocessing
import os
from uuid import uuid4

import pytest
import redis

from strider import control
from strider.queue import redis_lease
from test_cross_redis_authority import business, expire  # noqa: F401
from test_receipt_registry import interrupt_publication, registered, relocated, reopen  # noqa: F401
from test_recovery_admission import RECEIPT_LAYERS, audit_registry, commit_registry, decision_log_registry, decision_registry, copy_files, fence, guard, logged, publication_log_registry, publication_registry, registry, root_registry, trusted_position_log_registry, trusted_position_registry, unavailable  # noqa: F401
from test_recovery_commit_order import claimed  # noqa: F401
from test_recovery_history_crash import run_children
from test_redis_anchor_recovery import confirm
from test_redis_checkpoint_replay import snapshot, witness  # noqa: F401
from test_redis_continuity import repromote
from test_redis_external_history import start, stream_for, with_history
from test_redis_failover import proof
from test_redis_history_forks import step
from test_review3_stage1_queue import queue_redis  # noqa: F401


@pytest.mark.parametrize("registered", ["fenced", "rooted", "committed", "indexed", "attested", "decided", "decisions", "arbitrated", "audited", "certified", "audit_logged", "published", "publication_logged", "publication_registered", "position_registered", "position_logged", "position_log_registered"], indirect=True)
@pytest.mark.parametrize("damage", ["rollback", "fork", "repromote"])
def test_position_is_checked_after_other_registers_before_append(
    registered, queue_redis, monkeypatch, damage,
):
    _, log = registered
    position = next(step.registry for step in log._steps if step.registry)
    client, key = position.client, position.key
    prior = client.get(key)
    files = [item.path for item in log._steps if item.registry]
    before = [p.read_bytes() for p in files]
    from strider.control.receipt_registry import ReceiptRegistry

    verify = ReceiptRegistry.verify_all
    changed = []

    def race(registries, progress):
        verify(registries, progress)
        if log._registry in registries and not changed and client.get(key) != prior:
            changed.append(client.get(key))
            if damage == "repromote":
                repromote(client, queue_redis)
            else:
                client.set(key, prior if damage == "rollback" else changed[0][:-64] + "0" * 64)

    with monkeypatch.context() as patch:
        patch.setattr(ReceiptRegistry, "verify_all", staticmethod(race))
        with pytest.raises(control.RecoveryRejectedError):
            log.advance("next", *step("", "next"))
    assert changed and [p.read_bytes() for p in files] == before
    with pytest.raises(control.RecoveryRejectedError):
        log.head("next")


@pytest.mark.parametrize("action", ["supervise", "check", "accepted"])
@pytest.mark.parametrize("interrupted", [
    "complete", "history", "lost_reply", "sealed_retry", "sealed_write", "sealed_parent", "sealed_resync",
    "fork_offline", "fork_detached", "fork_write", "ttl", "missing",
])
def test_control_position_replay_cannot_undo_close_during_final_check(
    claimed, queue_redis, witness, monkeypatch, action, interrupted,
):
    store, rid, key, token = claimed
    assert confirm(store, rid)
    if action != "accepted":
        assert store._begin_local_worker(rid, "current", 1, 123)
    before = store.get(rid)
    field = "history:" + before.seed_generation
    verify = store._live_witness
    checked = []

    def close_and_replay(rec, mode, *args, **kwargs):
        result = verify(rec, mode, *args, **kwargs)
        if mode == action and not checked:
            original = queue_redis.hget(store._seed_counts_key, field)
            checked.append(original)
            if interrupted == "lost_reply":
                evaluate = witness.eval

                def lose(*params):
                    result = evaluate(*params)
                    if params[-1].startswith("close:"):
                        raise redis.TimeoutError("首报已标记关闭，见证回包中断")
                    return result

                with monkeypatch.context() as patch:
                    patch.setattr(witness, "eval", lose)
                    with pytest.raises(redis.TimeoutError):
                        store._close_witness(rec)
                assert witness.hget(key, "closing") == original.decode()
            elif interrupted in ("fork_offline", "fork_detached", "fork_write", "ttl", "missing"):
                counts = store._seed_counts_key
                saved = queue_redis.dump(counts)
                if interrupted.startswith("fork"):
                    queue_redis.hset(counts, field, "0" * 40)
                elif interrupted == "ttl":
                    queue_redis.expire(counts, 60)
                else:
                    queue_redis.delete(counts)
                with monkeypatch.context() as patch:
                    history = store._witness._history
                    if interrupted == "fork_detached":
                        patch.setattr(history, "head", lambda *a, **kw: "1" * 40)
                    else:
                        patch.setattr(history, "advance" if interrupted == "fork_write" else "head", unavailable)
                    error = (redis.ConnectionError if interrupted in ("fork_offline", "fork_write")
                             else control.RecoveryRejectedError)
                    with pytest.raises(error):
                        store._close_witness(rec)
                if interrupted.startswith("fork"):
                    assert queue_redis.hget(counts, field) == b"0" * 40
                elif interrupted == "ttl":
                    assert queue_redis.pttl(counts) > 0
                else:
                    assert not queue_redis.exists(counts)
                if interrupted in ("fork_detached", "fork_write"):
                    assert witness.hget(key, "state") == "closed:" + token
                else:
                    assert witness.hget(key, "closing") == original.decode()
                queue_redis.restore(counts, 0, saved, replace=True)
            elif interrupted == "sealed_resync":
                # 已恢复封闭位置，库外最后一条仍需补记。补记回包丢失不能让恢复的旧运行重新查权。
                queue_redis.hset(store._seed_counts_key, field, b"!" + original)
                with monkeypatch.context() as patch:
                    history = store._witness._history
                    patch.setattr(history, "head", lambda *a, **kw: witness.hget(key, "parent"))
                    patch.setattr(history, "advance", unavailable)
                    with pytest.raises(redis.ConnectionError):
                        store._close_witness(rec)
            elif interrupted == "sealed_parent":
                # 封闭值先恢复到首报的前驱。不得改签这个位置，也不能放过已经查证的旧事务。
                sealed = "!" + witness.hget(key, "parent")
                queue_redis.hset(store._seed_counts_key, field, sealed)
                with pytest.raises(control.RecoveryRejectedError):
                    store._close_witness(rec)
                assert queue_redis.hget(store._seed_counts_key, field) == sealed.encode()
            elif interrupted in ("history", "sealed_retry", "sealed_write"):
                if interrupted != "history":
                    # 控制端先恢复封闭位置，见证仍在原首报位置。重试不得跳过撤销。
                    queue_redis.hset(store._seed_counts_key, field, b"!" + original)
                with monkeypatch.context() as patch:
                    method = "advance" if interrupted == "sealed_write" else "head"
                    patch.setattr(store._witness._history, method, unavailable)
                    with pytest.raises(redis.ConnectionError):
                        store._close_witness(rec)
                assert queue_redis.hget(store._seed_counts_key, field) == b"!" + original
            else:
                assert not store._close_witness(rec)
            # 只回退控制历史位置，运行记录本身未变化。
            queue_redis.hset(store._seed_counts_key, field, original)
        return result

    monkeypatch.setattr(store, "_live_witness", close_and_replay)
    if action == "supervise":
        assert store.renew_owner(rid, "sup", 1, 60)[0].status == control.RunStatus.STOPPING
    elif action == "check":
        assert not store.record_worker_heartbeat(rid, activation_token="current", owner_epoch=1)
        assert store.get(rid).worker_heartbeat_at == before.worker_heartbeat_at
    else:
        assert not store._begin_local_worker(rid, "current", 1, 123)
    assert checked
    assert not store._close_witness(store.get(rid))
    assert store._witness.client.hget(key, "state") == "closed:" + token


@pytest.mark.parametrize("action", ["supervise", "check"])
@pytest.mark.parametrize("timeout", [False, True])
def test_lost_admission_and_cleanup_replies_interrupt_liveness(claimed, queue_redis, witness, monkeypatch, action, timeout):
    from strider.control.checkpoints import _DISPUTED_CLOSE

    store, rid, key, token = claimed
    assert confirm(store, rid)
    verify = store._live_witness
    evaluate = witness.eval
    lost = []

    def disconnect(*args):
        result = evaluate(*args)
        event = args[-1].partition(":")[0]
        if event in ("admit", "close"):
            lost.append(args[-1])
            raise redis.TimeoutError("见证已执行，响应丢失")
        return result

    control_eval = queue_redis.eval
    attempts = []

    def interrupt(*args):
        if args[0] == _DISPUTED_CLOSE and not attempts:
            attempts.append(True)
            raise redis.TimeoutError("见证失联后，首次中断控制事务未送达")
        return control_eval(*args)

    def start_worker(rec, mode, *args, **kwargs):
        result = verify(rec, mode, *args, **kwargs)
        if mode == action and not lost:
            # 保活已查权。预留和原请求补偿均已送到见证，控制位置一直停在预留前。
            with monkeypatch.context() as patch:
                patch.setattr(witness, "eval", disconnect)
                if timeout:
                    patch.setattr(queue_redis, "eval", interrupt)
                with pytest.raises(redis.TimeoutError):
                    store._begin_local_worker(rid, "current", 1, 123)
            assert witness.hget(key, "closing") == witness.hget(key, "head")
        return result

    monkeypatch.setattr(store, "_live_witness", start_worker)
    if action == "supervise":
        assert store.renew_owner(rid, "sup", 1, 60)[0].status == control.RunStatus.STOPPING
    else:
        assert not store.record_worker_heartbeat(rid, activation_token="current", owner_epoch=1)
    assert bool(attempts) == timeout
    assert [event.partition(":")[0] for event in lost] == ["admit", "close", "close"]
    assert lost[1] == lost[2] and store.get(rid).worker_heartbeat_at is None
    assert not store._close_witness(store.get(rid))
    assert witness.hget(key, "state") == "closed:" + token


@pytest.mark.parametrize("reachable,both_first", [
    ("control", False), ("history", False), ("published_history", False),
    ("control", True), ("history", True), ("published_history", True),
    ("write_failed", False), ("write_lost", False),
    ("history_write_failed", False), ("history_write_lost", False), ("history_read_failed", False),
])
@pytest.mark.parametrize("route", ["release", "expired"])
def test_partial_reconnect_must_not_skip_unpublished_business_step(
    claimed, witness, queue_redis, monkeypatch, reachable, route, both_first,
):
    store, rid, key, token = claimed
    assert confirm(store, rid)
    rec = store.get(rid)
    history = store._witness._history
    cursor = witness.hget(key, "cursor")
    issued = uuid4().hex
    store._live_witness(rec, "prepare", cursor, issued)
    evaluate = witness.eval

    def interrupt(*args):
        reply = evaluate(*args)
        if args[-1].startswith("refund:"):
            raise redis.TimeoutError("见证已退还，尚未更新控制和历史位置")
        return reply

    with monkeypatch.context() as patch:
        if reachable in ("published_history", "write_failed", "write_lost"):
            def before_control(*args):
                raise redis.TimeoutError("库外已发布，尚未提交控制位置")
            patch.setattr(queue_redis, "eval", before_control)
        else:
            patch.setattr(witness, "eval", interrupt)
        with pytest.raises(redis.TimeoutError):
            store._live_witness(rec, "refund", cursor, issued)
    pending = witness.hget(key, "head")
    if reachable.startswith("history_"):
        # 模拟库外快照只恢复到直接前驱，控制和见证都已记录同一次业务退还。
        queue_redis.hset(store._seed_counts_key, "history:" + rec.seed_generation, pending)
        assert history.head(key) == witness.hget(key, "parent")
    for restored in ((None, reachable) if both_first else (reachable,)):
        with monkeypatch.context() as patch:
            if restored == "history_read_failed":
                patch.setattr(history, "head", unavailable)
            elif restored in ("history_write_failed", "history_write_lost"):
                append = history.advance

                def interrupt_history(*args):
                    if restored == "history_write_lost":
                        append(*args)
                    raise redis.TimeoutError("库外历史可读，补记结果未知")

                patch.setattr(history, "advance", interrupt_history)
            elif restored in ("write_failed", "write_lost"):
                publish = queue_redis.eval

                def interrupt_write(*args):
                    if restored == "write_lost":
                        publish(*args)
                    raise redis.TimeoutError("控制链头可读，补写结果未知")

                patch.setattr(queue_redis, "eval", interrupt_write)
            else:
                if restored != "control":
                    patch.setattr(queue_redis, "hget", unavailable)
                if restored not in ("history", "published_history"):
                    patch.setattr(history, "head", unavailable)
            with pytest.raises(redis.RedisError):
                store._close_witness(rec)
        assert witness.hmget(key, "head", "closing") == [pending, pending]
        if restored in ("write_failed", "write_lost"):
            tip = queue_redis.hget(store._seed_counts_key, "history:" + rec.seed_generation)
            assert tip.decode() == ("!" + pending if restored == "write_lost" else witness.hget(key, "parent"))
        assert store.count_active_runs() == 1
    assert not store.record_worker_heartbeat(rid, activation_token="current", owner_epoch=1)
    assert store.record_exit_proof(proof(store, rid, 1))[1]
    if route == "expired":
        expire(store, rid)
        final, changed = store.reconcile_expired_run(rid, expected_owner_epoch=1)
    else:
        final, changed = store.release_owner(rid, "sup", 1, final_status=control.RunStatus.FAILED, exit_code=1)
    assert changed and final.status == control.RunStatus.FAILED and not store.count_active_runs()
    assert witness.hmget(key, "state", "head") == ["closed:" + token, history.head(key)]


def test_stop_rewound_binding_and_dataset_cancels_last_dispatch(queue_redis, business, witness, monkeypatch):
    runs = with_history(queue_redis, uuid4().hex, witness, None)
    active = start(runs, business)
    key = runs.store._run_key(active.run_id)
    execute = redis_lease._commit_queued
    stopped = []
    with stream_for(runs, active, [], business=business) as (_, queue):
        def pause(pipe, *args, **kwargs):
            if pipe.watching and pipe.connection_pool is business.connection_pool and not stopped:
                stopped.append(business.get(queue.key_seed_owner))
                row = json.loads(queue_redis.get(key))
                row["seed_binding"] = active.seed_binding
                row["seed_dataset"] = uuid4().hex
                queue_redis.set(key, json.dumps(row))
                with pytest.raises(control.RecoveryRejectedError):
                    runs.stop_run(active.run_id, recovery_queue=queue)
            return execute(pipe, *args, **kwargs)

        monkeypatch.setattr(redis_lease, "_commit_queued", pause)
        with pytest.raises(control.RecoveryRejectedError):
            queue.claim("late")
        assert stopped and not business.hlen(queue.key_lease)
        assert business.get(queue.key_seed_owner) == "!" + stopped[0]


@pytest.mark.parametrize("damage", ["missing", "foreign"])
def test_conflicting_dataset_without_checkpoint_proof_does_not_revoke(queue_redis, business, witness, damage):
    runs = with_history(queue_redis, uuid4().hex, witness, None)
    active = start(runs, business)
    with stream_for(runs, active, [], business=business) as (_, queue):
        original = business.get(queue.key_seed_owner)
        rec = runs.get_run(active.run_id)
        rec.seed_dataset = uuid4().hex
        if damage == "missing":
            rec.seed_binding = None
        else:
            owner = json.loads(active.seed_binding[0])
            owner[2] = uuid4().hex
            rec.seed_binding = (json.dumps(owner), "")
        with pytest.raises(control.RecoveryRejectedError):
            runs._revoke_witnessed_queue(rec, queue)
        assert business.get(queue.key_seed_owner) == original


@pytest.mark.parametrize("registered", ["recorded"], indirect=True)
@pytest.mark.parametrize("damage", ["missing", "short", "partial", "fork", "omit"])
def test_position_log_cannot_be_recreated_from_complete_receipts(registered, registry, guard, fence, damage):
    paths, log = registered
    selected = log._files.fence_log
    log.advance("second", *step("", "next"))
    before = selected.read_bytes()
    if damage == "missing":
        selected.unlink()
    elif damage == "short":
        selected.write_bytes(before[:-32])
    elif damage == "partial":
        selected.write_bytes(before[:-1])
    elif damage == "fork":
        selected.write_bytes(before[:-64] + bytes(32) + before[-32:])
    saved = selected.read_bytes() if selected.exists() else None
    with pytest.raises(control.RecoveryRejectedError):
        logged(paths, registry=registry, archive=log._files.archive, guard=guard, journal=log._files.journal,
               fence=fence, fence_log=None if damage == "omit" else selected)
    assert (selected.read_bytes() if selected.exists() else None) == saved


def reject_prior(files, rooted=False):
    with pytest.raises(control.RecoveryRejectedError, match="登记" if rooted else "回执日志"):
        with reopen(files):
            pytest.fail("旧快照不能重开尚未发布的分支")


@pytest.mark.parametrize("registered", ["recorded"], indirect=True)
@pytest.mark.parametrize("after", [False, True])
def test_crash_and_restore_at_fence_cannot_select_another_branch(registered, fence, tmp_path, after):
    paths, log = registered
    journal, fence_log = log._files.journal, log._files.fence_log
    old = copy_files(paths, tmp_path / "old")
    prior = fence.get(log._fence.key)
    before = journal.read_bytes()
    ctx = multiprocessing.get_context("spawn")
    args = (log._files, after, "fence")
    run_children([ctx.Process(target=interrupt_publication, args=args)], 76)
    assert (fence.get(log._fence.key) != prior) == after
    selected = fence_log.read_bytes()
    fence.set(log._fence.key, prior)
    run_children([ctx.Process(target=reject_prior, args=(relocated(log._files, old),))], 0)
    assert journal.read_bytes() == before and fence.get(log._fence.key) == prior
    assert log.head("second") == step("", "update")[-1]
    assert fence_log.read_bytes() == selected
    assert journal.read_bytes() == before + selected[-32:]
    assert paths[-1].read_bytes()[-32:] == selected[-32:]


@pytest.mark.parametrize("action", ["check", "supervise"])
@pytest.mark.parametrize("fail_at", ["head", "advance", "partial", "lost_close", "sealed_lag", "retry_lag"])
def test_close_after_business_step_interrupts_stale_liveness(
    claimed, witness, queue_redis, monkeypatch, action, fail_at,
):
    store, rid, key, token = claimed
    assert confirm(store, rid)
    assert store._begin_local_worker(rid, "current", 1, 123)
    rec = store.get(rid)
    cursor, issued = witness.hget(key, "cursor"), uuid4().hex
    store._live_witness(rec, "prepare", cursor, issued)
    store._live_witness(rec, "refund", cursor, issued)
    verify = store._live_witness
    history = store._witness._history
    closed = []

    def close(current, mode, *args, **kwargs):
        result = verify(current, mode, *args, **kwargs)
        if mode == action and not closed:
            if fail_at == "retry_lag":
                field = "history:" + current.seed_generation
                head = witness.hget(key, "head")
                with monkeypatch.context() as patch:
                    patch.setattr(history, "head", lambda *a, **kw: witness.hget(key, "parent"))
                    with monkeypatch.context() as offline:
                        offline.setattr(queue_redis, "eval", unavailable)
                        with pytest.raises(redis.ConnectionError):
                            store._close_witness(current)
                    assert witness.hget(key, "closing") == head

                    def crash(*params):
                        raise TimeoutError("关闭重试在补最后一份历史时退出")

                    patch.setattr(history, "advance", crash)
                    with pytest.raises(TimeoutError):
                        store._close_witness(current)
                queue_redis.hset(store._seed_counts_key, field, head)
                closed.append(witness.hget(key, "state"))
                return result
            if fail_at == "sealed_lag":
                field = "history:" + current.seed_generation
                head = witness.hget(key, "head")
                queue_redis.hset(store._seed_counts_key, field, "!" + head)
                with monkeypatch.context() as patch:
                    patch.setattr(history, "head", lambda *a, **kw: witness.hget(key, "parent"))
                    with pytest.raises(control.RecoveryRejectedError):
                        store._close_witness(current)
                queue_redis.hset(store._seed_counts_key, field, head)
                closed.append(witness.hget(key, "state"))
                return result
            if fail_at == "lost_close":
                evaluate = witness.eval

                def lose_reply(*params):
                    result = evaluate(*params)
                    if params[-1].startswith("close:"):
                        raise redis.TimeoutError("关闭已提交，首个回包丢失")
                    return result

                with monkeypatch.context() as lost:
                    lost.setattr(witness, "eval", lose_reply)
                    with pytest.raises(redis.TimeoutError):
                        store._close_witness(current)
                assert witness.hget(key, "state") == "closed:" + token
            with monkeypatch.context() as patch:
                patch.setattr(history, "advance" if fail_at == "advance" else "head", unavailable)
                if fail_at == "partial":
                    with monkeypatch.context() as offline:
                        offline.setattr(queue_redis, "hget", unavailable)
                        with pytest.raises(redis.ConnectionError):
                            store._close_witness(current)
                with pytest.raises(redis.ConnectionError):
                    store._close_witness(current)
            closed.append(witness.hget(key, "state"))
        return result

    monkeypatch.setattr(store, "_live_witness", close)
    if action == "supervise":
        assert store.renew_owner(rid, "sup", 1, 60)[0].status == control.RunStatus.STOPPING
    else:
        assert not store.record_worker_heartbeat(rid, activation_token="current", owner_epoch=1)
        assert store.get(rid).worker_heartbeat_at == rec.worker_heartbeat_at
    assert closed == [("admitted:" if fail_at in ("partial", "sealed_lag", "retry_lag") else "closed:") + token]
    assert not store._close_witness(store.get(rid))
    assert witness.hmget(key, "state", "head", "closing") == ["closed:" + token, history.head(key), None]


@pytest.mark.parametrize("stage", ["claimed", "admitted"])
def test_transient_control_read_failure_is_not_a_witness_dispute(
    claimed, queue_redis, witness, monkeypatch, stage,
):
    store, rid, key, token = claimed
    if stage == "admitted":
        assert confirm(store, rid)
        assert store._begin_local_worker(rid, "current", 1, 123)
    history = store._witness._history
    read = queue_redis.hget
    interrupted = []

    def first_read(*args):
        if args[0] == store._seed_counts_key and not interrupted:
            interrupted.append(True)
            raise redis.ConnectionError("仅第一次控制链头读取失败")
        return read(*args)

    def release():
        return store.release_owner(rid, "sup", 1, final_status=control.RunStatus.FAILED, exit_code=1)

    with monkeypatch.context() as patch:
        patch.setattr(queue_redis, "hget", first_read)
        try:
            if stage == "admitted":
                assert store.record_exit_proof(proof(store, rid, 1))[1]
            else:
                release()
        except redis.ConnectionError:
            assert store.count_active_runs() == 1
    assert interrupted
    saved, _ = release()
    assert saved.status == control.RunStatus.FAILED and store.count_active_runs() == 0
    assert witness.hmget(key, "state", "head") == ["closed:" + token, history.head(key)]


def adjacent_positions(log):
    # 至少启用了独立提交位置的用例。只比较最外两处登记，不受可选前置日志影响。
    return log._files.roles[-1], log._files.roles[-2]


@pytest.mark.parametrize("registered", ["rooted", "indexed", "attested", "decided", "decisions", "arbitrated", "audited", "certified", "audit_logged", "published", "publication_logged", "publication_registered", "position_registered", "position_log_registered"], indirect=True)
@pytest.mark.parametrize("damage", ["rollback", "fork", "repromote", "deleted", "short_log", "fork_log", "resync"])
def test_synced_position_is_checked_before_next_commit(
    registered, queue_redis, monkeypatch, damage,
):
    _, log = registered
    first, role = adjacent_positions(log)
    upper, lower = getattr(log, "_" + first), getattr(log, "_" + role)
    position = next(step.path for step in log._steps if step.registry is upper)
    original = position.read_bytes()
    old = upper.client.get(upper.key)
    prior = lower.client.get(lower.key)
    files = [item.path for item in log._steps if item.registry][1:]
    before = [p.read_bytes() for p in files]
    sync = os.fsync
    selected = []

    def interrupt(fd):
        sync(fd)
        if not os.path.samestat(os.fstat(fd), position.stat()):
            return
        selected.append(upper.client.get(upper.key))
        if damage == "repromote":
            repromote(upper.client, queue_redis)
        elif damage == "deleted":
            upper.client.delete(upper.key)
        elif damage in ("short_log", "resync"):
            position.write_bytes(original)
        elif damage == "fork_log":
            position.write_bytes(original + bytes(32))
        else:
            upper.client.set(upper.key, old if damage == "rollback" else selected[0][:-64] + "0" * 64)

    if damage == "resync":
        ctx = multiprocessing.get_context("spawn")
        args = (log._files, False, role)
        run_children([ctx.Process(target=interrupt_publication, args=args)], 76)
    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", interrupt)
        with pytest.raises(control.RecoveryRejectedError):
            if damage == "resync":
                log.head("second")
            else:
                log.advance("second", *step("", "update"))
    assert len(selected) == 1 and selected[0] != old
    with pytest.raises(control.RecoveryRejectedError):
        log.head("second")
    assert lower.client.get(lower.key) == prior
    assert [p.read_bytes() for p in files] == before


@pytest.mark.parametrize("registered", ["rooted", "indexed", "decided", "arbitrated", "audited", "certified", "published", "publication_registered", "position_registered", "position_log_registered"], indirect=True)
@pytest.mark.parametrize("synced", [False, True])
def test_cold_replay_on_either_side_of_log_sync(registered, tmp_path, synced):
    paths, log = registered
    first, role = adjacent_positions(log)
    upper, lower = getattr(log, "_" + first), getattr(log, "_" + role)
    index = next(i for i, layer in enumerate(RECEIPT_LAYERS) if layer[1] == first)
    name = RECEIPT_LAYERS[index - 1][1]
    position = getattr(log._files, name)
    old = copy_files(paths, tmp_path / "old")
    previous = tmp_path / "previous.log"
    previous.write_bytes(position.read_bytes())
    backups = {name: previous}
    if log._files.audit_log and not log._audit:
        # 仅保留登记位置，外层日志也一并回退，确保拒绝确实来自登记查证。
        backups["audit_log"] = tmp_path / "previous.audit"
        backups["audit_log"].write_bytes(log._files.audit_log.read_bytes())
    before = upper.client.get(upper.key)
    prior = lower.client.get(lower.key)
    ctx = multiprocessing.get_context("spawn")
    args = (log._files, not synced, role if synced else first)
    run_children([ctx.Process(target=interrupt_publication, args=args)], 76)
    selected = upper.client.get(upper.key)
    assert selected != before and lower.client.get(lower.key) == prior
    assert position.stat().st_size - previous.stat().st_size == (32 if synced else 0)
    stale = relocated(log._files, old, **backups)
    run_children([ctx.Process(target=reject_prior, args=(stale, True))], 0)
    assert lower.client.get(lower.key) == prior and upper.client.get(upper.key) == selected
    assert log.head("second") == step("", "update")[-1]
    assert position.read_bytes() == previous.read_bytes() + paths[-1].read_bytes()[-32:]
    assert upper.client.get(upper.key) == selected


@pytest.mark.parametrize("registered,role", [
    ("committed", "root"), ("attested", "commit"), ("decisions", "decision"), ("audited", "decision_log_registry"),
    ("audit_logged", "audit"), ("publication_logged", "publisher"), ("positioned", "publication_log_registry"), ("position_logged", "trusted_position_registry"),
], indirect=["registered"])
@pytest.mark.parametrize("after", [False, True])
def test_independent_log_survives_registry_loss_during_publication(registered, tmp_path, role, after):
    paths, log = registered
    files = log._files
    position = getattr(log, "_" + role)
    first, following = (item.path for item in log._steps[:2])
    assert log._steps[1].registry is position
    old = relocated(files, copy_files(paths, tmp_path / "old"))
    prior = position.client.get(position.key)
    before, downstream = first.read_bytes(), following.read_bytes()
    ctx = multiprocessing.get_context("spawn")
    run_children([ctx.Process(target=interrupt_publication, args=(files, after, role))], 76)
    selected = first.read_bytes()
    assert len(selected) == len(before) + 32 and selected.startswith(before)
    assert (position.client.get(position.key) != prior) == after
    if after:
        position.client.set(position.key, prior)
    run_children([ctx.Process(target=reject_prior, args=(old,))], 0)
    assert position.client.get(position.key) == prior and following.read_bytes() == downstream
    assert log.head("second") == step("", "update")[-1]
    assert first.read_bytes() == selected
    assert following.read_bytes() == downstream + selected[-32:]
    assert paths[-1].read_bytes()[-32:] == selected[-32:]


@pytest.mark.parametrize("registered", ["committed", "indexed", "attested", "decided", "decisions", "arbitrated", "audited", "certified", "audit_logged", "published", "publication_logged", "publication_registered", "position_registered", "position_logged", "position_log_registered"], indirect=True)
@pytest.mark.parametrize("damage", ["missing", "rollback", "fork", "ttl", "repromote", "omit", "short_log", "wrong_log"])
def test_complete_files_must_not_replace_either_commit_position(registered, queue_redis, damage):
    from dataclasses import replace

    _, log = registered
    position = next(step.registry for step in log._steps if step.registry)
    client, key = position.client, position.key
    path = log._steps[0].path
    previous = client.get(key)
    initial = path.read_bytes()
    log.advance("second", *step("", "update"))
    files = log._files
    if damage == "missing":
        client.delete(key)
    elif damage == "rollback":
        client.set(key, previous)
    elif damage == "fork":
        client.set(key, client.get(key)[:-64] + "0" * 64)
    elif damage == "ttl":
        client.expire(key, 60)
    elif damage == "repromote":
        repromote(client, queue_redis)
    elif damage == "omit":
        if log._steps[0].registry:
            files = replace(files, roles=files.roles[:-1])
        else:
            name = next(name for _, name, fixture, _ in RECEIPT_LAYERS
                        if not fixture and getattr(files, name) == path)
            files = replace(files, **{name: None})
    elif damage == "short_log":
        path.write_bytes(initial)
    else:
        path.write_bytes(initial + bytes(32))
    before = client.get(key), path.read_bytes()
    with pytest.raises(control.RecoveryRejectedError):
        with reopen(files):
            pytest.fail("已发布的提交位置或独立日志异常，不能自动重建")
    assert (client.get(key), path.read_bytes()) == before


@pytest.mark.parametrize("action", ["check", "supervise"])
@pytest.mark.parametrize("fault", ["sealed", "missing_witness", "missing_and_offline"])
def test_unconfirmed_close_interrupts_transactions_already_checked(
    claimed, witness, queue_redis, monkeypatch, action, fault,
):
    from strider.control.history import HistoryDisputed

    store, rid, key, _ = claimed
    assert confirm(store, rid)
    assert store._begin_local_worker(rid, "current", 1, 123)
    rec = store.get(rid)
    history = store._witness._history
    field = "history:" + rec.seed_generation
    verify = store._live_witness
    interrupted = []

    def dispute(current, mode, *args, **kwargs):
        result = verify(current, mode, *args, **kwargs)
        if mode == action and not interrupted:
            interrupted.append(True)
            head = history.head(key)
            if fault != "missing_and_offline":
                digest = sha1(rec.witness_revision.encode(), usedforsecurity=False).hexdigest()
                history.dispute(key, head, digest, "1" * 40)
            if fault == "sealed":
                queue_redis.hset(store._seed_counts_key, field, "!" + head)
            else:
                witness.delete(key)
            with monkeypatch.context() as patch:
                if fault == "missing_and_offline":
                    patch.setattr(history, "head", unavailable)
                with pytest.raises(redis.ConnectionError if fault == "missing_and_offline" else HistoryDisputed):
                    store._close_witness(current)
            queue_redis.hset(store._seed_counts_key, field, head)
        return result

    monkeypatch.setattr(store, "_live_witness", dispute)
    if action == "supervise":
        assert store.renew_owner(rid, "sup", 1, 60)[0].status == control.RunStatus.STOPPING
    else:
        assert not store.record_worker_heartbeat(rid, activation_token="current", owner_epoch=1)
        assert store.get(rid).worker_heartbeat_at == rec.worker_heartbeat_at
    assert interrupted
    if fault != "missing_and_offline":
        with pytest.raises(HistoryDisputed):
            history.head(key)


@pytest.mark.parametrize("registered", ["decisions", "audited", "audit_logged", "published", "publication_logged", "publication_registered"], indirect=True)
@pytest.mark.parametrize("phase", ["sync", "decision"])
@pytest.mark.parametrize("damage", ["rollback", "fork", "replace", "partial"])
def test_decision_log_must_remain_identical_through_registration(
    registered, monkeypatch, tmp_path, phase, damage,
):
    _, log = registered
    position, path, following = log._steps[1].registry, log._steps[0].path, log._steps[1].path
    original, prior, downstream = path.read_bytes(), position.client.get(position.key), following.read_bytes()
    confirm_position, sync = position.confirm, os.fsync
    changed = []

    def disturb():
        if damage == "replace":
            replacement = tmp_path / "replacement"
            replacement.write_bytes(path.read_bytes())
            replacement.replace(path)
        else:
            extra = {"rollback": b"", "fork": bytes(32), "partial": bytes(9)}[damage]
            path.write_bytes(original + extra)
        changed.append(path.read_bytes())

    def after_sync(fd):
        sync(fd)
        if phase == "sync" and os.path.samestat(os.fstat(fd), path.stat()) and path.stat().st_size > len(original):
            disturb()

    def after_decision(progress, prior=None):
        confirm_position(progress, prior)
        if phase == "decision" and prior is not None:
            disturb()

    monkeypatch.setattr(os, "fsync", after_sync)
    monkeypatch.setattr(position, "confirm", after_decision)
    with pytest.raises(control.RecoveryRejectedError):
        log.advance("second", *step("", "update"))
    assert changed == [path.read_bytes()] and following.read_bytes() == downstream
    assert (position.client.get(position.key) != prior) == (phase == "decision")


@pytest.mark.parametrize("action", ["supervise", "check"])
@pytest.mark.parametrize("sealed", [True, False])
def test_restored_close_interrupts_liveness_before_repairing_history(
    claimed, queue_redis, witness, monkeypatch, action, sealed,
):
    store, rid, key, token = claimed
    assert confirm(store, rid)
    assert store._begin_local_worker(rid, "current", 1, 123)
    rec = store.get(rid)
    history = store._witness._history
    field = "history:" + rec.seed_generation
    before = history.head(key)
    original = snapshot(witness, store._prefix)

    def crash(*args):
        raise TimeoutError("补齐最后一条关闭事件之前退出")

    with monkeypatch.context() as patch:
        patch.setattr(history, "advance", crash)
        with pytest.raises(TimeoutError):
            store._close_witness(rec)
    assert witness.hget(key, "state") == "closed:" + token
    closed = snapshot(witness, store._prefix)
    target = witness.hget(key, "head")
    original()
    queue_redis.hset(store._seed_counts_key, field, before)
    verify = store._live_witness
    seen = []

    def reconnect(row, mode, *args, **kwargs):
        evidence = verify(row, mode, *args, **kwargs)
        if mode == action and not seen:
            seen.append(True)
            closed()
            queue_redis.hset(store._seed_counts_key, field, "!" + before if sealed else target)
            with monkeypatch.context() as patch:
                patch.setattr(history, "advance", crash)
                with pytest.raises(TimeoutError):
                    store._close_witness(row)
            queue_redis.hset(store._seed_counts_key, field, before)
        return evidence

    monkeypatch.setattr(store, "_live_witness", reconnect)
    if action == "supervise":
        assert store.renew_owner(rid, "sup", 1, 60)[0].status == control.RunStatus.STOPPING
    else:
        assert not store.record_worker_heartbeat(rid, activation_token="current", owner_epoch=1)
        assert store.get(rid).worker_heartbeat_at == rec.worker_heartbeat_at
    assert seen
    assert not store._close_witness(store.get(rid))
    assert history.head(key) == target


@pytest.mark.parametrize("registered", ["audited", "certified", "audit_logged", "published", "publication_logged", "publication_registered"], indirect=True)
@pytest.mark.parametrize("damage", ["first", "tail"])
def test_audit_prefix_must_survive_the_append_itself(registered, monkeypatch, damage):
    from strider.control import history

    _, log = registered
    log.advance("next", *step("", "prior"))
    audit = log._steps[0].path
    downstream = log._steps[1]
    position = downstream.registry
    prior = position.client.get(position.key)
    recorded = downstream.path.read_bytes()
    append = history._append_receipt
    disturbed = []

    def overwrite(stream, digest):
        if os.path.samestat(os.fstat(stream.fileno()), audit.stat()):
            with audit.open("r+b") as writer:
                writer.seek(-64 if damage == "first" else -32, os.SEEK_END)
                writer.write(bytes(32))
            disturbed.append(True)
        return append(stream, digest)

    monkeypatch.setattr(history, "_append_receipt", overwrite)
    with pytest.raises(control.RecoveryRejectedError):
        log.advance("third", *step("", "different"))
    assert disturbed and position.client.get(position.key) == prior
    assert downstream.path.read_bytes() == recorded
    with pytest.raises(control.RecoveryRejectedError):
        log.head("third")


@pytest.mark.parametrize("failure", ["lookup", "unsent", "watch", "reply", "select", "select_lookup"])
def test_transient_stop_disconnect_interrupts_the_last_queued_write(
    queue_redis, business, witness, monkeypatch, failure,
):
    from strider.queue.base import QueueConnectionError

    runs = with_history(queue_redis, uuid4().hex, witness, None)
    active = start(runs, business)
    commit, evaluate = redis_lease._commit_queued, redis.client.Pipeline.eval
    failures = []
    with stream_for(runs, active, [], business=business) as (_, queue):
        cursor = queue._witness_cursor()

        def interrupt(pipe, script, n, *args):
            if pipe.connection_pool is business.connection_pool and args[0] == queue.key_seed_owner and not failures:
                if n == (1 if failure in ("lookup", "select_lookup") else 2):
                    failures.append(True)
                    if failure.startswith("select"):
                        pipe.immediate_execute_command("SELECT", 5)
                        return evaluate(pipe, script, n, *args)
                    if failure == "watch":
                        raise redis.WatchError("撤销期间断开监视连接")
                    raise redis.ConnectionError("STOP 与业务库短暂断连")
            return evaluate(pipe, script, n, *args)

        execute = redis_lease.WatchedCommit.execute

        def lose_reply(self, pipe, commands, *args):
            result = execute(self, pipe, commands, *args)
            if pipe.connection_pool is business.connection_pool and commands[0][2] == 2 and not failures:
                failures.append(True)
                assert business.get(queue.key_seed_owner) == "!" + queue._seed_owner
                raise redis.ConnectionError("撤销已提交但回包丢失")
            return result

        def stop(pipe, on_dispatch):
            with monkeypatch.context() as patch:
                if failure == "reply":
                    patch.setattr(redis_lease.WatchedCommit, "execute", lose_reply)
                else:
                    patch.setattr(redis.client.Pipeline, "eval", interrupt)
                error = control.RecoveryRejectedError if failure.startswith("select") else (QueueConnectionError, redis.WatchError)
                with pytest.raises(error):
                    runs.stop_run(active.run_id, recovery_queue=queue)
            return commit(pipe, on_dispatch)

        with monkeypatch.context() as patch:
            patch.setattr(redis_lease, "_commit_queued", stop)
            with pytest.raises(control.RecoveryRejectedError):
                queue.claim("late")
        if failure.startswith("select"):
            path = business.connection_pool.connection_kwargs["path"]
            with redis.Redis(unix_socket_path=path, db=5) as other:
                assert not other.exists(queue.key_seed_owner, queue.key_lease)
            with business.pipeline() as probe:
                probe.watch(queue.key_seed_owner)
                assert int(probe.client_info()["db"]) == int(business.client_info()["db"]) == 0
        assert failures == [True] and queue._witness_cursor() == cursor
        assert business.get(queue.key_seed_owner) == "!" + queue._seed_owner
        assert not business.hlen(queue.key_lease) and business.zcard(queue.key_ready) == 1
        assert runs.stop_run(active.run_id, recovery_queue=queue).status == control.RunStatus.STOPPING


@pytest.mark.parametrize("route", ["release", "expired"])
@pytest.mark.parametrize("damage", ["witness", "history", "pending", "ttl", "repromote"])
def test_offline_exit_rechecks_closure_after_the_last_reply(claimed, witness, queue_redis, monkeypatch, route, damage):
    store, rid, key, token = claimed
    assert confirm(store, rid)
    rewind = snapshot(witness, store._prefix)
    history = store._witness._history
    checkpoint = history._files.published
    old = checkpoint.read_bytes()
    observation = proof(store, rid, 1)
    with monkeypatch.context() as patch:
        patch.setattr(witness, "eval", unavailable)
        with pytest.raises(redis.ConnectionError):
            store.record_exit_proof(observation)
    if route == "expired":
        expire(store, rid)
    latest = checkpoint.read_bytes()
    assert old != latest
    delayed, evaluate = [], witness.eval

    def settle():
        if route == "expired":
            return store.reconcile_expired_run(rid, expected_owner_epoch=1)
        return store.release_owner(rid, "sup", 1, final_status=control.RunStatus.FAILED, exit_code=1)

    def lose_proof(*args):
        result = evaluate(*args)
        if args[-1] == "held" and not delayed:
            assert witness.hget(key, "state") == "closed:" + token
            delayed.append(snapshot(witness, store._prefix))
            if damage == "witness":
                rewind()
            elif damage == "pending":
                witness.hset(key, "pending", uuid4().hex)
            elif damage == "ttl":
                witness.expire(key, 60)
            elif damage == "repromote":
                repromote(witness, queue_redis)
            else:
                checkpoint.write_bytes(old)
        return result

    with monkeypatch.context() as patch:
        patch.setattr(witness, "eval", lose_proof)
        with pytest.raises(control.RecoveryRejectedError):
            settle()
    assert store.count_active_runs() == 1 and store.get(rid).exit_proof == observation
    assert len(delayed) == 1
    if damage == "repromote":
        with pytest.raises(control.RecoveryRejectedError):
            settle()
        return
    delayed[0]()
    checkpoint.write_bytes(latest)
    result, changed = settle()
    assert changed and result.status == control.RunStatus.FAILED and not store.count_active_runs()
    assert settle() == (result, False)


def change_during_reply(witness, queue_redis, monkeypatch, key, phase, damage):
    original, delayed = witness.eval, []

    def change(*args):
        result = original(*args)
        if not delayed and args[-1].startswith(phase + ":"):
            assert result[0] == "ok"
            delayed.append(witness.hget(key, "head"))
            if damage == "repromote":
                repromote(witness, queue_redis)
            elif damage == "ttl":
                witness.expire(key, 60)
            else:
                witness.hset(key, "pending", uuid4().hex)
            assert delayed == [witness.hget(key, "head")]
        return result

    monkeypatch.setattr(witness, "eval", change)
    return delayed


@pytest.mark.parametrize("phase", ["check", "supervise", "held", "takeover"])
@pytest.mark.parametrize("damage", ["ttl", "pending", "repromote"])
def test_same_head_does_not_keep_a_late_authorization_valid(
    claimed, witness, queue_redis, monkeypatch, phase, damage,
):
    store, rid, key, _ = claimed
    if phase == "takeover":
        expire(store, rid)
    else:
        assert confirm(store, rid)
    delayed = change_during_reply(witness, queue_redis, monkeypatch, key, phase, damage)
    if phase == "supervise":
        current, renewed = store.renew_owner(rid, "sup", 1, 60)
        assert renewed and current.status == control.RunStatus.STOPPING
    elif phase == "takeover":
        with pytest.raises(control.RecoveryRejectedError):
            store._activation_position(store.get(rid))
    elif phase == "held":
        assert not store._begin_local_worker(rid, "current", 1, 123)
    else:
        assert not store.record_worker_heartbeat(rid, activation_token="current", owner_epoch=1)
        assert store.get(rid).worker_heartbeat_at is None
    assert len(delayed) == 1


@pytest.mark.parametrize("damage", ["ttl", "pending", "repromote"])
def test_changed_witness_after_dispatch_check_cannot_issue_a_lease(
    queue_redis, business, witness, monkeypatch, damage,
):
    runs = with_history(queue_redis, uuid4().hex, witness, None)
    active = start(runs, business)
    key = runs.store._witness.prefix + active.seed_generation
    with stream_for(runs, active, [], business=business) as (_, queue):
        cursor = queue._witness_cursor()
        delayed = change_during_reply(witness, queue_redis, monkeypatch, key, "dispatch", damage)
        with pytest.raises(control.RecoveryRejectedError):
            queue.claim("late")
        assert len(delayed) == 1 and queue._witness_cursor() == cursor
        assert not business.hlen(queue.key_lease) and business.zcard(queue.key_ready) == 1


@pytest.mark.parametrize("phase", ["admitting", "accepted", "heartbeat", "renew"])
@pytest.mark.parametrize("damage", ["ttl", "repromote", "pending"])
def test_witness_loss_after_last_read_before_control_exec(
    claimed, witness, queue_redis, monkeypatch, phase, damage,
):
    store, rid, key, _ = claimed
    assert confirm(store, rid)
    load = redis.client.Pipeline.load_scripts
    attempts = []

    def delay(pipe):
        load(pipe)
        if pipe.connection_pool is not queue_redis.connection_pool:
            return
        attempts.append(True)
        if len(attempts) == (2 if phase == "accepted" else 1):
            if damage == "repromote":
                repromote(witness, queue_redis)
            elif damage == "ttl":
                witness.expire(key, 60)
            else:
                witness.hset(key, "pending", uuid4().hex)

    monkeypatch.setattr(redis.client.Pipeline, "load_scripts", delay)
    if phase == "renew":
        row, renewed = store.renew_owner(rid, "sup", 1, 60)
        assert renewed and row.status == control.RunStatus.STOPPING
    elif phase == "heartbeat":
        assert not store.record_worker_heartbeat(rid, owner_epoch=1, activation_token="current")
    else:
        assert not store._begin_local_worker(rid, "current", 1, 123)
    assert attempts
    if phase in ("heartbeat", "admitting"):
        assert store.get(rid).worker_heartbeat_at is None


@pytest.mark.parametrize("registered", ["audit_logged", "published", "publication_logged", "publication_registered"], indirect=True)
@pytest.mark.parametrize("phase", ["heartbeat", "renew"])
@pytest.mark.parametrize("damage", ["rollback", "fork", "offline"])
def test_evidence_lost_after_loading_control_script(
    registered, queue_redis, business, witness, monkeypatch, phase, damage,
):
    _, log = registered
    runs = with_history(queue_redis, uuid4().hex, witness, log)
    rec = start(runs, business)
    store, rid = runs.store, rec.run_id
    path = log._steps[0].path
    saved = path.read_bytes()
    load = redis.client.Pipeline.load_scripts
    changed = []

    def interrupt(pipe):
        load(pipe)
        if changed or pipe.connection_pool is not queue_redis.connection_pool:
            return
        changed.append(True)
        if damage == "offline":
            monkeypatch.setattr(witness, "eval", unavailable)
            monkeypatch.setattr(witness, "pipeline", unavailable)
        elif damage == "rollback":
            path.write_bytes(saved[:-32])
        else:
            path.write_bytes(saved[:-1] + bytes([saved[-1] ^ 1]))

    monkeypatch.setattr(redis.client.Pipeline, "load_scripts", interrupt)
    if phase == "renew":
        row, renewed = store.renew_owner(rid, "sup", 1, 60)
        assert renewed and row.status == control.RunStatus.STOPPING
    elif damage == "offline":
        with pytest.raises(redis.ConnectionError):
            store.record_worker_heartbeat(rid, owner_epoch=1, activation_token="current")
    else:
        assert not store.record_worker_heartbeat(rid, owner_epoch=1, activation_token="current")
    assert changed and store.get(rid).worker_heartbeat_at == rec.worker_heartbeat_at


@pytest.mark.parametrize("layout", ["shared", "pools", "split"])
@pytest.mark.parametrize("operation", ["bind", "claim"])
@pytest.mark.parametrize("damage", ["ttl", "repromote", "pending"])
def test_witness_loss_after_commands_queued_prevents_exec(
    queue_redis, business, witness, monkeypatch, layout, operation, damage,
):
    port = queue_redis.connection_pool.connection_kwargs["port"]
    with redis.Redis(host="localhost", port=port) as peer:
        db = {"shared": queue_redis, "pools": peer, "split": business}[layout]
        runs = with_history(queue_redis, uuid4().hex, witness, None)
        active = start(runs, db)
        key = runs.store._witness.prefix + active.seed_generation
        commit, changes = redis_lease._commit_queued, []

        def delay(pipe, on_dispatch):
            if not changes:
                changes.append(True)
                if damage == "repromote":
                    repromote(witness, queue_redis)
                elif damage == "ttl":
                    witness.expire(key, 60)
                else:
                    witness.hset(key, "pending", uuid4().hex)
            return commit(pipe, on_dispatch)

        if operation == "bind":
            queue = redis_lease.RedisLeaseQueue("demo:" + active.run_context.runtime_run_id, redis_client=db)
            owner = db.get(queue.key_seed_owner)
            monkeypatch.setattr(redis_lease, "_commit_queued", delay)
            with pytest.raises(control.RecoveryRejectedError):
                with stream_for(runs, active, [], business=db):
                    pytest.fail("失权后不能完成换代")
            assert db.get(queue.key_seed_owner) == owner
        else:
            with stream_for(runs, active, [], business=db) as (_, queue):
                cursor = queue._witness_cursor()
                monkeypatch.setattr(redis_lease, "_commit_queued", delay)
                with pytest.raises(control.RecoveryRejectedError):
                    queue.claim("late")
                assert queue._witness_cursor() == cursor
                assert not db.hlen(queue.key_lease) and db.zcard(queue.key_ready) == 1
        assert changes == [True] and db.echo("ok") in ("ok", b"ok")


@pytest.mark.parametrize("operation", ["begin", "heartbeat", "renew"])
@pytest.mark.parametrize("damage", ["ttl", "pending", "repromote"])
def test_control_loses_witness_while_packing_transaction(
    claimed, queue_redis, witness, monkeypatch, operation, damage,
):
    store, rid, key, _ = claimed
    assert confirm(store, rid)
    conn_type = queue_redis.connection_pool.connection_class
    pack = conn_type.pack_commands
    changed = []

    def delay(conn, commands):
        commands = list(commands)
        packet = pack(conn, commands)
        if ("MULTI",) in commands and not changed:
            changed.append(True)
            if damage == "ttl":
                witness.expire(key, 60)
            elif damage == "pending":
                witness.hset(key, "pending", uuid4().hex)
            else:
                repromote(witness, queue_redis)
        return packet

    monkeypatch.setattr(conn_type, "pack_commands", delay)
    if operation == "renew":
        current, renewed = store.renew_owner(rid, "sup", 1, 60)
        assert renewed and current.status == control.RunStatus.STOPPING
    elif operation == "heartbeat":
        assert not store.record_worker_heartbeat(rid, owner_epoch=1, activation_token="current")
    else:
        assert not store._begin_local_worker(rid, "current", 1, 123)
    assert changed and store.get(rid).worker_heartbeat_at is None


@pytest.mark.parametrize("stage", ["extend", "load_scripts"])
def test_control_reconnect_before_queueing_cannot_resume_watch(claimed, monkeypatch, stage):
    store, rid, _, _ = claimed
    assert confirm(store, rid)
    owner = redis_lease.WatchedCommit if stage == "extend" else redis.client.Pipeline
    original = getattr(owner, stage)
    changed = []

    def reconnect(*args):
        result = original(*args)
        pipe = args[1] if stage == "extend" else args[0]
        if pipe.watching and not changed:
            pipe.connection.disconnect()
            pipe.connection.connect()
            changed.append(True)
        return result

    monkeypatch.setattr(owner, stage, reconnect)
    with pytest.raises(control.RecoveryRejectedError, match="监视期间提交连接已改变"):
        store.record_worker_heartbeat(rid, owner_epoch=1, activation_token="current")
    assert changed and store.get(rid).worker_heartbeat_at is None


@pytest.mark.parametrize("side", ["control", "business"])
def test_same_client_id_on_another_server_does_not_preserve_watch(tmp_path, monkeypatch, side):
    from test_diagnostics_inventory import local_redis

    left, right = tmp_path / "left", tmp_path / "right"
    left.mkdir()
    right.mkdir()
    with local_redis(left) as first, local_redis(right) as other:
        assert first.info("server")["run_id"] != other.info("server")["run_id"]
        assert first.client_id() == other.client_id()
        queue = redis_lease.RedisLeaseQueue("route", redis_client=first)
        with first.pipeline(transaction=False) as pipe, other.pipeline(transaction=False) as routed:
            if side == "control":
                watched = redis_lease.WatchedCommit.watch(pipe, "owner")
            else:
                watched = queue._watch_recovery(pipe, "")
            assert routed.immediate_execute_command("CLIENT ID") == watched.client_id
            # 模拟保持前端连接的路由切换。新实例复用同一编号，却没有旧实例上的监视。
            conn = pipe.connection
            with monkeypatch.context() as patch:
                patch.setattr(conn, "send_packed_command", routed.connection.send_packed_command)
                patch.setattr(conn, "read_response", routed.connection.read_response)
                try:
                    with pytest.raises(control.RecoveryRejectedError):
                        watched.execute(pipe, (("SET", "issued", "1"),), redis_lease._commit_queued, None)
                finally:
                    routed.connection.disconnect()
        assert first.get("issued") is None and other.get("issued") is None


@pytest.mark.parametrize("registered", ["publication_logged", "publication_registered", "positioned"], indirect=True)
@pytest.mark.parametrize("operation", ["claim", "heartbeat", "renew"])
@pytest.mark.parametrize("loss", ["log", "publisher", "witness"])
def test_evidence_lost_during_final_witness_read(
    registered, queue_redis, business, witness, monkeypatch, operation, loss,
):
    _, log = registered
    runs = with_history(queue_redis, uuid4().hex, witness, log)
    active = start(runs, business)
    store, rid = runs.store, active.run_id
    key = store._witness.prefix + active.seed_generation
    evaluate, changed = redis.client.Pipeline.eval, []

    def delay(pipe, *args):
        result = evaluate(pipe, *args)
        if not changed and args[-1] == "final":
            changed.append(result)
            if loss == "witness":
                witness.expire(key, 60)
            elif loss == "publisher":
                log._publisher.client.delete(log._publisher.key)
            else:
                path = log._files.publication_log
                path.write_bytes(path.read_bytes()[:-32])
        return result

    with stream_for(runs, active, [], business=business) as (_, queue):
        before = store.get(rid)
        cursor = queue._witness_cursor()
        monkeypatch.setattr(redis.client.Pipeline, "eval", delay)
        if operation == "heartbeat":
            assert not store.record_worker_heartbeat(rid, owner_epoch=1, activation_token="current")
        elif operation == "renew":
            row, renewed = store.renew_owner(rid, "sup", 1, 60)
            assert renewed and row.status == control.RunStatus.STOPPING
        else:
            with pytest.raises(control.RecoveryRejectedError):
                queue.claim("late")
            assert not business.hlen(queue.key_lease) and queue._witness_cursor() == cursor
        assert changed == [1] and store.get(rid).worker_heartbeat_at == before.worker_heartbeat_at


def test_same_connection_cannot_commit_after_original_primary_is_promoted_again(business, queue_redis):
    with business.pipeline(transaction=False) as pipe:
        watched = redis_lease.WatchedCommit.watch(pipe, "owner")
        repromote(business, queue_redis)
        assert pipe.client_id() == watched.client_id
        with pytest.raises(control.RecoveryRejectedError, match="监视期间提交连接已改变"):
            watched.execute(pipe, (("SET", "issued", "1"),), redis_lease._commit_queued, None)
    assert business.get("issued") is None


@pytest.mark.parametrize("side", ["control", "business"])
@pytest.mark.parametrize("phase", ["checkout", "watch", "queued", "reselected"])
def test_selected_database_cannot_change_under_the_same_connection(business, side, phase, monkeypatch):
    path = business.connection_pool.connection_kwargs["path"]
    with redis.Redis(unix_socket_path=path, db=8) as client, redis.Redis(unix_socket_path=path, db=9) as other:
        queue = redis_lease.RedisLeaseQueue("database", redis_client=client)
        key = uuid4().hex
        with client.pipeline(transaction=False) as pipe:
            switched = []
            if phase == "checkout":
                pipe.immediate_execute_command("SELECT", 9)
            if phase == "watch":
                pipe.immediate_execute_command("PING")
                connection = pipe.connection
                send = connection.send_packed_command

                def switch(packet, *args, **kwargs):
                    if not switched and b"\r\nWATCH\r\n" in b"".join(packet):
                        switched.append(True)
                        connection.send_command("SELECT", 9)
                        assert connection.read_response() == b"OK"
                    return send(packet, *args, **kwargs)

                monkeypatch.setattr(connection, "send_packed_command", switch)
            with pytest.raises(control.RecoveryRejectedError):
                watched = (redis_lease.WatchedCommit.watch(pipe, key) if side == "control"
                           else queue._watch_recovery(pipe, ""))
                if phase == "reselected":
                    # 代理反复切库并同步修改连接描述。不能把新的 db 当成最初监视的库。
                    for database in (9, 8, 9):
                        pipe.immediate_execute_command("SELECT", database)
                        pipe.connection.db = database
                else:
                    pipe.immediate_execute_command("SELECT", 9 if phase == "queued" else 8)
                assert pipe.client_id() == watched.client_id
                watched.execute(pipe, (("SET", key, "1"),), redis_lease._commit_queued, None)
        if phase == "watch":
            assert switched
        assert other.get(key) is None and client.get(key) is None
        assert int(client.client_info()["db"]) == 8


@pytest.mark.parametrize("registered", ["publication_registered", "position_registered", "position_log_registered"], indirect=True)
@pytest.mark.parametrize("operation", ["read", "advance"])
def test_registration_does_not_consume_a_clone_after_select(registered, monkeypatch, operation):
    _, log = registered
    reg = log._steps[0].registry
    original = reg.client.get(reg.key)
    accept, calls = redis_lease.WatchedCommit._accept_watch, []

    def change(watched, pipe):
        accept(watched, pipe)
        if pipe.connection_pool is reg.client.connection_pool and not calls:
            pipe.immediate_execute_command("SELECT", 5)
            calls.append(True)

    path = reg.client.connection_pool.connection_kwargs["path"]
    with redis.Redis(unix_socket_path=path, decode_responses=True) as source, redis.Redis(
        unix_socket_path=path, db=5, decode_responses=True,
    ) as other:
        monkeypatch.setattr(reg, "client", source)
        other.set(reg.key, original)
        with monkeypatch.context() as patch:
            patch.setattr(redis_lease.WatchedCommit, "_accept_watch", change)
            with pytest.raises(control.RecoveryRejectedError):
                prior = (1, original.rsplit(":", 1)[1])
                if operation == "read":
                    reg.confirm(prior)
                else:
                    reg.confirm((2, "e" * 64), prior)
        assert calls and other.get(reg.key) == original and reg.client.get(reg.key) == original
        assert int(reg.client.client_info()["db"]) == 0


@pytest.mark.parametrize("registered", ["publication_registered", "positioned", "position_registered", "position_log_registered"], indirect=True)
@pytest.mark.parametrize("operation", ["bind", "claim", "heartbeat", "renew"])
@pytest.mark.parametrize("lost", ["registry", "witness", "restored", "read_invalid"])
def test_last_witness_reply_cannot_hide_lost_evidence(
    registered, queue_redis, business, witness, monkeypatch, operation, lost,
):
    _, log = registered
    reg = next(item.registry for item in log._steps if item.registry)
    runs = with_history(queue_redis, uuid4().hex, witness, log)
    active = start(runs, business)
    store, rid = runs.store, active.run_id
    original, calls = redis.client.Pipeline.eval, []

    def after_reply(pipe, *args):
        result = original(pipe, *args)
        if args[-1] == "final" and not pipe.explicit_transaction:
            calls.append(result)
            if len(calls) == 2 and lost == "registry":
                reg.client.delete(reg.key)
            if lost == "read_invalid":
                if len(calls) == 1:
                    witness.expire(args[2], 60)
                elif len(calls) == 2:
                    witness.persist(args[2])
        return result

    read_head = log.head

    def after_history(key, **kwargs):
        result = read_head(key, **kwargs)
        if len(calls) == 2 and lost in ("witness", "restored"):
            witness.expire(key, 60)
            if lost == "restored":
                witness.persist(key)
        return result

    monkeypatch.setattr(log, "head", after_history)
    if operation == "bind":
        q = redis_lease.RedisLeaseQueue("demo:" + active.run_context.runtime_run_id, redis_client=business)
        before = business.get(q.key_seed_owner)
        monkeypatch.setattr(redis.client.Pipeline, "eval", after_reply)
        with pytest.raises(control.RecoveryRejectedError):
            with stream_for(runs, active, [], business=business):
                pytest.fail("末次见证查询失去登记时不能绑定")
        assert business.get(q.key_seed_owner) == before
    else:
        with stream_for(runs, active, [], business=business) as (_, queue):
            monkeypatch.setattr(redis.client.Pipeline, "eval", after_reply)
            if operation == "claim":
                with pytest.raises(control.RecoveryRejectedError):
                    queue.claim("lost")
                assert not business.hlen(queue.key_lease)
            elif operation == "renew":
                row, renewed = store.renew_owner(rid, "sup", 1, 60)
                assert renewed and row.status == control.RunStatus.STOPPING
            else:
                assert not store.record_worker_heartbeat(rid, owner_epoch=1, activation_token="current")
                assert store.get(rid).worker_heartbeat_at == active.worker_heartbeat_at
    assert calls[:2] == [1, None if lost == "read_invalid" else 1]


def test_explicit_empty_source_can_be_revoked_only_without_witness(business, monkeypatch):
    # 按原 Lua 的 INFO server 错误路径取空串，不改 Redis 权限或模拟事务。
    source = redis_lease.REDIS_SOURCE_LUA
    restricted = source.replace("redis.pcall('INFO', 'server')", "false")
    monkeypatch.setattr(redis_lease, "REDIS_SOURCE_LUA", restricted)
    monkeypatch.setattr(redis_lease, "_PRIMARY_COMMAND", ("EVAL", restricted + "return redis_primary()", 0))
    monkeypatch.setattr(redis_lease, "RECOVERY_SEED_LUA", redis_lease.RECOVERY_SEED_LUA.replace(source, restricted))
    queue = redis_lease.RedisLeaseQueue("local", redis_client=business)
    generation = uuid4().hex
    dataset, _ = queue.bind_recovery_seeds(generation, None)
    owner = [generation, dataset, "local", 1, "", ""]
    stamp = json.dumps(owner)
    business.hset(queue.key_seed_proofs, mapping={"binding": stamp, "prefix": ""})
    business.set(queue.key_seed_owner, stamp)
    with pytest.raises(control.RecoveryRejectedError):
        queue._recovery_owner(require_source=True)
    for invalid in ([*owner, uuid4().hex], [*owner[:-1], "other"]):
        with pytest.raises(control.RecoveryRejectedError, match="主库身份"):
            queue._revoke_recovery_owner(json.dumps(invalid), require_match=True)
    assert queue._recovery_owner(require_source=False) == (stamp, "")
    queue._revoke_recovery_owner(stamp, require_match=True)
    assert business.get(queue.key_seed_owner) == "!" + stamp


@pytest.fixture(scope="module")
def recovery_cluster(tmp_path_factory):
    """三主节点分别持有槽，验证无键 INFO 的默认节点不能代表见证主库。"""
    from contextlib import ExitStack
    import socket
    import time

    from test_diagnostics_inventory import local_redis

    with ExitStack() as stack:
        nodes = []
        for index in range(3):
            for _ in range(100):
                with socket.socket() as sock, socket.socket() as bus:
                    port = 20000 + uuid4().int % 25000
                    try:
                        sock.bind(("127.0.0.1", port))
                        bus.bind(("127.0.0.1", port + 10000))
                    except OSError:
                        continue
                    break
            else:
                pytest.fail("找不到独占 Redis Cluster 端口")
            node = stack.enter_context(local_redis(
                tmp_path_factory.mktemp("cluster"), "--port", str(port), "--bind", "127.0.0.1",
                "--cluster-enabled", "yes", "--cluster-node-timeout", "2000",
            ))
            node.execute_command("CLUSTER", "SET-CONFIG-EPOCH", index + 1)
            node.execute_command("CLUSTER", "ADDSLOTS", *range(index * 16384 // 3, (index + 1) * 16384 // 3))
            if nodes:
                nodes[0].execute_command("CLUSTER MEET", "127.0.0.1", port)
            nodes.append(node)
        deadline = time.monotonic() + 10
        while not all("cluster_state:ok" in n.execute_command("CLUSTER", "INFO") for n in nodes):
            assert time.monotonic() < deadline, [n.execute_command("CLUSTER", "NODES") for n in nodes]
            time.sleep(0.05)
        with redis.RedisCluster(host="127.0.0.1", port=port, decode_responses=True, socket_timeout=3) as cluster:
            yield cluster


@pytest.mark.parametrize("stale", [False, True])
def test_cluster_witness_source_is_slot_primary(recovery_cluster, business, stale, monkeypatch):
    from strider.control.checkpoints import RecoveryWitness

    cluster = recovery_cluster
    for _ in range(100):
        guard = RecoveryWitness(cluster, uuid4().hex, business)
        owner = cluster.get_node_from_key(guard.prefix)
        if owner != cluster.get_default_node():
            break
    assert owner != cluster.get_default_node()
    if stale:
        # 旧节点仍在线，无键 INFO 会成功。实际带键命令由 Cluster 路由到当前槽主。
        monkeypatch.setattr(cluster, "get_node_from_key", lambda key: cluster.get_default_node())
    with pytest.raises(control.RecoveryRejectedError, match="独立"):
        guard.check_source("generation", cluster.get_redis_connection(owner), guard.prefix + "owner")


@pytest.mark.parametrize("operation", ["heartbeat", "claim", "renew"])
def test_cluster_witness_transient_loss_during_final_check(
    recovery_cluster, business, queue_redis, tmp_path, monkeypatch, operation,
):
    log = control.RecoveryHistory.create(tmp_path / "history")
    runs = with_history(queue_redis, uuid4().hex, recovery_cluster, log)
    active = start(runs, business)
    guard = runs.store._witness
    key = guard.prefix + active.seed_generation
    original, read, changed = guard.at_position, log.head, []

    def restore(chain, **kwargs):
        result = read(chain, **kwargs)
        if not changed:
            assert chain == key
            assert recovery_cluster.expire(key, 60)
            assert recovery_cluster.persist(key)
            assert recovery_cluster.hget(key, "head") == result
            changed.append(result)
        return result

    def race(*args):
        with monkeypatch.context() as patch:
            patch.setattr(log, "head", restore)
            return original(*args)

    with stream_for(runs, active, [], business=business) as (_, q):
        monkeypatch.setattr(guard, "at_position", race)
        if operation == "claim":
            with pytest.raises(control.RecoveryRejectedError):
                q.claim("stale")
            assert not business.hlen(q.key_lease)
        elif operation == "renew":
            row, renewed = runs.store.renew_owner(active.run_id, "sup", 1, 60)
            assert renewed and row.status == control.RunStatus.STOPPING
        else:
            assert not runs.store.record_worker_heartbeat(active.run_id, owner_epoch=1, activation_token="current")
            assert runs.store.get(active.run_id).worker_heartbeat_at == active.worker_heartbeat_at
        assert changed


def test_cluster_witness_registry_cannot_consume_restored_position(recovery_cluster, monkeypatch):
    from strider.control.receipt_registry import ReceiptRegistry

    reg = ReceiptRegistry(recovery_cluster, uuid4().hex, "trusted_position_registry")
    reg.initialize()
    saved = recovery_cluster.get(reg.key)
    final = redis_lease.WatchedCommit.eval
    changed = []

    def restore(watched, pipe, *args, **kwargs):
        if args[2] == reg.key:
            changed.append(recovery_cluster.expire(reg.key, 60))
            assert recovery_cluster.persist(reg.key)
        return final(watched, pipe, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(redis_lease.WatchedCommit, "eval", restore)
        with pytest.raises(control.RecoveryRejectedError, match="并发变更"):
            reg.confirm((1, "a" * 64), (0, ""))
    assert changed == [True] and recovery_cluster.get(reg.key) == saved
    reg.confirm((1, "b" * 64), (0, ""))
    reg.confirm((1, "b" * 64))


@pytest.mark.parametrize("role", ["control", "business"])
def test_cluster_witness_recovery_dispatch(recovery_cluster, queue_redis, witness, role):
    admin = recovery_cluster if role == "control" else queue_redis
    db = recovery_cluster if role == "business" else queue_redis
    runs = with_history(admin, uuid4().hex, witness, None)
    active = start(runs, db)
    with stream_for(runs, active, [], business=db) as (_, q):
        lease, = q.claim("running")
        assert lease.request_id == "a"
        assert runs.stop_run(active.run_id, recovery_queue=q).status == control.RunStatus.STOPPING
        with pytest.raises(control.RecoveryRejectedError):
            q.claim("stale")


def test_cluster_witness_freeze_cannot_follow_new_primary(recovery_cluster, queue_redis, business):
    from dataclasses import replace
    from strider.control.checkpoints import RecoveryWitness

    guard = RecoveryWitness(recovery_cluster, uuid4().hex, queue_redis)
    key = guard.prefix + "generation"
    actual = recovery_cluster.get_node_from_key(key)
    previous = next(n for n in recovery_cluster.get_primaries() if n != actual)
    db = recovery_cluster.get_redis_connection(previous)
    source = db.info("server")["run_id"] + ":" + db.info("replication")["master_replid"]
    queue_redis.hset(guard._counts, "fixture", "ready")
    selected = replace(guard.check_source("generation", business, "owner"), witness=source)
    with pytest.raises(control.RecoveryRejectedError):
        guard.current("generation", "prior", None, "", "", None, False, selected)
    assert not recovery_cluster.exists(key)


@pytest.mark.parametrize("stage", ["freeze", "consume"])
@pytest.mark.parametrize("route", ["business", "control"])
def test_source_change_after_independence_check(queue_redis, business, witness, tmp_path, monkeypatch, stage, route):
    from test_diagnostics_inventory import local_redis
    from test_redis_continuity import interrupted, pinned

    with local_redis(tmp_path) as admin:
        runs = with_history(admin, uuid4().hex, witness, None)
        prior, q = interrupted(runs, business)
        rid = uuid4().hex
        guard = runs.store._witness
        key = guard.prefix + runs.get_run(prior).seed_generation
        if stage == "consume":
            token = runs.store.freeze_recovery_checkpoint(prior, rid, q)
        before = witness.hget(key, "state")
        check = guard.check_source
        changed = []

        def reroute(*args):
            selected = check(*args)
            changed.append(True)
            if route == "control":
                repromote(admin, queue_redis)
            else:
                # 查证后改用见证进程上的完整业务副本。内容封存允许一致副本，独立性仍须成立。
                with redis.Redis(unix_socket_path=business.connection_pool.connection_kwargs["path"]) as src, redis.Redis(
                    unix_socket_path=witness.connection_pool.connection_kwargs["path"],
                ) as dst:
                    for item in src.scan_iter(f"sq:{{{q.queue_id}}}:*"):
                        dst.restore(item, 0, src.dump(item))
                monkeypatch.setattr(q, "_redis", witness)
            return selected

        monkeypatch.setattr(guard, "check_source", reroute)
        with pytest.raises((control.RecoveryRejectedError, control.RunCreationUnconfirmedError)):
            if stage == "freeze":
                runs.store.freeze_recovery_checkpoint(prior, rid, q)
            else:
                pinned(runs, prior, rid, q, token)
        assert changed == [True] and runs.get_run(rid) is None and not runs.command_queue.stats().pending
        if stage == "consume" or route == "control":
            assert witness.hget(key, "state") == before


def test_cluster_slot_migration_after_source_check(recovery_cluster, queue_redis, business):
    """在独占三主集群内迁移尚未创建见证的空槽，旧主仍在线且客户端尚未刷新。"""
    from strider.control.checkpoints import RecoveryWitness

    cluster = recovery_cluster
    for _ in range(100):
        guard = RecoveryWitness(cluster, uuid4().hex, queue_redis)
        key = guard.prefix + "generation"
        slot = cluster.keyslot(key)
        original = cluster.get_node_from_key(key)
        old = cluster.get_redis_connection(original)
        if old.execute_command("CLUSTER", "COUNTKEYSINSLOT", slot) == 0:
            break
    else:
        pytest.fail("没有找到空槽")
    queue_redis.hset(guard._counts, "fixture", "ready")
    selected = guard.check_source("generation", business, "owner")
    peers = [cluster.get_redis_connection(n) for n in cluster.get_primaries() if n != original]
    destination = peers[0].execute_command("CLUSTER", "MYID")
    for node in [*peers, old]:
        node.execute_command("CLUSTER", "SETSLOT", slot, "NODE", destination)
    assert old.ping() and cluster.get_node_from_key(key) == original
    with pytest.raises(control.RecoveryRejectedError):
        guard.current("generation", "prior", None, "", "", None, False, selected)
    assert not cluster.exists(key)
    current = guard.check_source("generation", business, "owner")
    assert current.witness != selected.witness
    assert guard.current("generation", "prior", None, "", "", None, False, current).primary == current.witness


@pytest.mark.parametrize("registered", ["position_log_registered"], indirect=True)
@pytest.mark.parametrize("stage", ["freeze", "consume"])
def test_source_change_before_pending_sync(registered, queue_redis, business, witness, monkeypatch, stage):
    from test_redis_continuity import interrupted, pinned

    _, log = registered
    runs = with_history(queue_redis, uuid4().hex, witness, log)
    prior, q = interrupted(runs, business)
    rid = uuid4().hex
    guard = runs.store._witness
    generation = runs.get_run(prior).seed_generation
    key = guard.prefix + generation
    field = "history:" + generation
    if stage == "consume":
        token = runs.store.freeze_recovery_checkpoint(prior, rid, q)

    def attempt():
        if stage == "consume":
            pinned(runs, prior, rid, q, token)
        else:
            runs.store.freeze_recovery_checkpoint(prior, rid, q)

    def evidence():
        registry = log._trusted_position_log_registry
        return queue_redis.hget(guard._counts, field), log.checkpoint(), registry.client.get(registry.key)

    before = evidence()

    def pause(*args):
        raise control.RecoveryRejectedError("中断见证后的补记")

    with monkeypatch.context() as patch:
        patch.setattr(log, "advance", pause)
        with pytest.raises((control.RecoveryRejectedError, control.RunCreationUnconfirmedError)):
            attempt()
    assert witness.hget(key, "parent") == (before[0] or b"").decode()
    assert witness.hget(key, "head") and evidence() == before
    check = guard.check_source
    changed = []

    def switch(*args):
        selected = check(*args)
        repromote(witness, queue_redis)
        changed.append(True)
        return selected

    monkeypatch.setattr(guard, "check_source", switch)
    with pytest.raises((control.RecoveryRejectedError, control.RunCreationUnconfirmedError)):
        attempt()
    assert changed == [True] and evidence() == before
    assert runs.get_run(rid) is None and not runs.command_queue.stats().pending
