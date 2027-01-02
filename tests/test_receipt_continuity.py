"""并发首报、断链退出和独立回执的恢复边界。"""

import json
import os
from uuid import uuid4

import pytest
import redis

from strider import control
from strider.queue import redis_lease
from strider.queue.redis_lease import RedisLeaseQueue
from test_control_recovery import activate, create, fail_after_activation, root_request
from test_cross_redis_authority import business, expire  # noqa: F401
from test_recovery_admission import locations, logged, unavailable
from test_recovery_commit_order import claimed  # noqa: F401
from test_recovery_floor import service
from test_redis_anchor_recovery import confirm
from test_redis_checkpoint_replay import snapshot, witness  # noqa: F401
from test_redis_external_history import archive, start, stream_for, with_history  # noqa: F401
from test_redis_failover import proof
from test_redis_history_forks import step
from test_review3_stage1_queue import queue_redis  # noqa: F401


@pytest.mark.parametrize("race", ["heartbeat", "stop", "rewind"])
def test_report_confirmation_rechecks_authority_after_heartbeat(claimed, queue_redis, monkeypatch, race):
    store, rid, _, _ = claimed
    assert confirm(store, rid)
    live = store._live_witness
    triggered = []

    def interleave(rec, action, *args, **kwargs):
        result = live(rec, action, *args, **kwargs)
        if action == "accept":
            triggered.append(True)
            before = snapshot(queue_redis, store._prefix)
            assert store.renew_owner(rid, "sup", 1, 60)[1]
            if race == "heartbeat":
                assert store.record_worker_heartbeat(rid, activation_token="current", owner_epoch=1)
                assert store.get(rid).worker_heartbeat_at > rec.worker_heartbeat_at
            else:
                assert service(store).stop_run(rid).status == control.RunStatus.STOPPING
                if race == "rewind":
                    before()
        return result

    monkeypatch.setattr(store, "_live_witness", interleave)
    assert bool(store._begin_local_worker(rid, "current", 1, 123)) == (race == "heartbeat")
    assert triggered == [True]
    assert not store._begin_local_worker(rid, "current", 1, 123)
    assert store.record_worker_heartbeat(rid, activation_token="current", owner_epoch=1) == (race == "heartbeat")


@pytest.mark.parametrize("route", ["reconcile", "release", "transition"])
def test_exit_proof_survives_outage_without_freeing_quota(claimed, witness, monkeypatch, route):
    store, rid, _, _ = claimed
    assert confirm(store, rid)
    observation = proof(store, rid, 1)
    with monkeypatch.context() as patch:
        patch.setattr(witness, "eval", unavailable)
        with pytest.raises(redis.ConnectionError):
            store.record_exit_proof(observation)
        if route == "reconcile":
            expire(store, rid)
        saved = store.get(rid)
        assert saved.exit_proof == observation
        with pytest.raises((control.RecoveryRejectedError, redis.ConnectionError)):
            if route == "reconcile":
                store.reconcile_expired_run(rid, expected_owner_epoch=1)
            elif route == "release":
                store.release_owner(rid, "sup", 1, final_status=control.RunStatus.FAILED, exit_code=1)
            else:
                store.transition(rid, expected_statuses=None,
                                 updater=lambda row: setattr(row, "status", control.RunStatus.FAILED))
        assert store.get(rid) == saved and store.count_active_runs() == 1
    assert not store.record_worker_heartbeat(rid, activation_token="current", owner_epoch=1)


@pytest.mark.parametrize("damage", ["prefix", "replaced", "truncated"])
def test_warm_receipt_writer_never_acknowledges_a_rewritten_log(tmp_path, monkeypatch, damage):
    paths = locations(tmp_path)
    log = logged(paths, create=True)
    log.advance("first", *step("", "start"))
    log.advance("second", *step("", "middle"))
    log.advance("last", *step("", "end"))
    receipts = paths[-1]
    previous = receipts.read_bytes()
    insert = log._insert

    def rewrite(*args):
        insert(*args)
        if damage == "replaced":
            replacement = tmp_path / "replacement"
            replacement.write_bytes(previous)
            os.replace(replacement, receipts)
        else:
            receipts.write_bytes(previous[:-32])

    if damage == "prefix":
        receipts.write_bytes(previous[:-96] + bytes(32) + previous[-64:])
    else:
        monkeypatch.setattr(log, "_insert", rewrite)
    with pytest.raises(control.RecoveryRejectedError):
        log.advance("late", *step("", "changed"))
    assert len(receipts.read_bytes()) <= len(previous)
    receipts.write_bytes(previous)
    assert not logged(paths).head("late")


@pytest.mark.parametrize("damage", ["missing", "rewound", "source", "conflict"])
def test_last_bind_commits_between_stop_read_and_revoke(queue_redis, business, witness, monkeypatch, damage):
    runs = with_history(queue_redis, uuid4().hex, witness, None)
    active = start(runs, business)
    q = RedisLeaseQueue("demo:" + active.run_context.runtime_run_id, redis_client=business)
    run_key = runs.store._run_key(active.run_id)
    execute = redis_lease._commit_queued
    read = q._recovery_owner
    committed = []

    def intercept(pipe, on_dispatch):
        if not (pipe.watching and pipe.connection_pool is business.connection_pool):
            return execute(pipe, on_dispatch)
        on_dispatch()  # 终检通过，模拟提交包在途期间的 STOP。
        row = json.loads(queue_redis.get(run_key))
        stamp = row["seed_binding"][1]
        if damage == "source":
            row.pop("seed_control_source")
        elif damage == "rewound":
            row["seed_binding"] = active.seed_binding
        else:
            row.pop("seed_binding")
            if damage == "conflict":
                row["seed_dataset"] = uuid4().hex
        queue_redis.set(run_key, json.dumps(row))

        def finish_bind(**kw):
            observed = read(**kw)
            assert observed[0].startswith("!")
            committed.append(execute(pipe, None))
            assert business.get(q.key_seed_owner) == stamp
            return observed

        monkeypatch.setattr(q, "_recovery_owner", finish_bind)
        with pytest.raises(control.RecoveryRejectedError):
            runs.stop_run(active.run_id, recovery_queue=q)
        assert business.get(q.key_seed_owner) == "!" + stamp
        return committed[0]

    monkeypatch.setattr(redis_lease, "_commit_queued", intercept)
    with pytest.raises(ValueError, match="恢复种子缺少位置"):
        with stream_for(runs, active, [], business=business):
            pytest.fail("停止之后不能恢复该授权")
    assert len(committed) == 1


@pytest.mark.parametrize("status", [control.RunStatus.FAILED, control.RunStatus.STOPPED])
def test_generic_exit_cannot_discard_a_dispatched_write(queue_redis, business, witness, monkeypatch, status):
    runs = with_history(queue_redis, uuid4().hex, witness, None)
    active = start(runs, business)
    store, rid = runs.store, active.run_id
    execute = redis_lease._commit_queued
    observed = []
    with stream_for(runs, active, [], business=business) as (_, queue):
        def pause(pipe, *args, **kwargs):
            if pipe.watching and pipe.connection_pool is business.connection_pool:
                saved, ok = store.record_exit_proof(proof(store, rid, 1))
                assert ok and saved.exit_proof
                with pytest.raises(control.RecoveryRejectedError, match="在途"):
                    store.transition(rid, expected_statuses=None, updater=lambda row: setattr(row, "status", status))
                assert store.get(rid) == saved and store.count_active_runs() == 1
                assert runs.stop_run(rid, recovery_queue=queue) == saved
                observed.append(saved.exit_proof)
            return execute(pipe, *args, **kwargs)

        monkeypatch.setattr(redis_lease, "_commit_queued", pause)
        with pytest.raises(control.RecoveryRejectedError):
            queue.claim("late")
        assert observed == [store.get(rid).exit_proof]
        assert not business.hlen(queue.key_lease)
        assert store.release_owner(rid, "sup", 1, final_status=status, exit_code=1)[1]


def test_same_size_prefix_change_while_syncing_receipts(tmp_path, monkeypatch):
    paths = locations(tmp_path)
    log = logged(paths, create=True)
    log.advance("first", *step("", "start"))
    sync = os.fsync
    injected = []

    def overwrite(fd):
        if os.path.samestat(os.fstat(fd), paths[-1].stat()):
            injected.append(True)
            with paths[-1].open("r+b") as writer:
                writer.seek(-64, os.SEEK_END)
                writer.write(bytes(32))
        return sync(fd)

    with monkeypatch.context() as patch:
        patch.setattr(os, "fsync", overwrite)
        with pytest.raises(control.RecoveryRejectedError):
            log.advance("second", *step("", "next"))
    assert injected == [True]
    with pytest.raises(control.RecoveryRejectedError):
        log.head("second")


@pytest.mark.parametrize("race", ["renew", "heartbeat", "stop_and_rewind"])
def test_last_control_check_retries_only_after_rechecking_admission(claimed, queue_redis, monkeypatch, race):
    store, rid, _, _ = claimed
    assert confirm(store, rid)
    seen = []
    live = store._live_witness

    def interleave(rec, action, *args, **kwargs):
        if action not in ("accept", "accepted"):
            return live(rec, action, *args, **kwargs)
        seen.append(action)
        result = live(rec, action, *args, **kwargs)
        if action == "accepted" and seen.count("accepted") == 1:
            if race == "renew":
                assert store.renew_owner(rid, "sup", 1, 60)[1]
            elif race == "heartbeat":
                assert store.record_worker_heartbeat(rid, activation_token="current", owner_epoch=1)
            else:
                rewind = snapshot(queue_redis, store._prefix)
                assert service(store).stop_run(rid).status == control.RunStatus.STOPPING
                rewind()
        return result

    monkeypatch.setattr(store, "_live_witness", interleave)
    assert store._begin_local_worker(rid, "current", 1, 123) == (race != "stop_and_rewind")
    assert seen == ["accept", "accepted", "accepted"]
    assert not store._begin_local_worker(rid, "current", 1, 123)


def test_stop_cannot_turn_an_unsealed_prior_into_the_new_binding(queue_redis, business, witness, monkeypatch):
    runs = with_history(queue_redis, uuid4().hex, witness, None)
    active = start(runs, business)
    q = RedisLeaseQueue("demo:" + active.run_context.runtime_run_id, redis_client=business)
    read = q._recovery_owner
    execute = redis_lease._commit_queued
    previous = business.get(q.key_seed_owner)
    assert previous.startswith("!")

    def rewind(**kwargs):
        observed = read(**kwargs)
        assert observed[0] == previous
        business.set(q.key_seed_owner, previous[1:])
        business.hset(q.key_seed_proofs, "binding", previous[1:])
        return observed

    def intercept(pipe, *args, **kwargs):
        if pipe.watching and pipe.connection_pool is business.connection_pool:
            monkeypatch.setattr(q, "_recovery_owner", rewind)
            with pytest.raises(control.RecoveryRejectedError):
                runs.stop_run(active.run_id, recovery_queue=q)
        return execute(pipe, *args, **kwargs)

    monkeypatch.setattr(redis_lease, "_commit_queued", intercept)
    with pytest.raises(control.RecoveryRejectedError):
        with stream_for(runs, active, [], business=business):
            pytest.fail("已回退的前序不允许换代")
    assert business.get(q.key_seed_owner) == previous[1:]
    assert business.hget(q.key_seed_proofs, "binding") == previous[1:]


@pytest.mark.parametrize("damage", ["dataset", "generation", "count", "expiry"])
def test_repeated_stop_requires_the_same_persistent_business_evidence(queue_redis, business, witness, damage):
    runs = with_history(queue_redis, uuid4().hex, witness, None)
    active = start(runs, business)
    with stream_for(runs, active, [], business=business) as (_, q):
        def stop():
            return runs.stop_run(active.run_id, recovery_queue=q)

        assert stop().status == control.RunStatus.STOPPING
        sealed = business.get(q.key_seed_owner)
        assert sealed.startswith("!")
        original = business.hgetall(q.key_seed_proofs)
        if damage == "expiry":
            business.expire(q.key_seed_proofs, 60)
        else:
            business.hset(q.key_seed_proofs, damage, "0" if damage == "count" else uuid4().hex)
        with pytest.raises(control.RecoveryRejectedError):
            stop()
        assert business.get(q.key_seed_owner) == sealed
        if damage == "expiry":
            assert 0 < business.ttl(q.key_seed_proofs) <= 60
            business.persist(q.key_seed_proofs)
        else:
            assert business.hget(q.key_seed_proofs, damage) != original[damage]
            business.hset(q.key_seed_proofs, damage, original[damage])
        assert stop().status == control.RunStatus.STOPPING


@pytest.mark.parametrize("rewound", [True, False])
def test_abort_after_ambiguous_bind_only_accepts_a_sealed_predecessor(
    queue_redis, business, witness, monkeypatch, rewound,
):
    from strider.control.seed_stream import RecoverySeedStream

    runs = with_history(queue_redis, uuid4().hex, witness, None)
    active = start(runs, business)
    bind = RecoverySeedStream.bind
    stream = []

    def capture(session, executor):
        stream.append(session)
        return bind(session, executor)

    def interrupt(*args, **kwargs):
        raise redis.TimeoutError("跨库绑定回复不明")

    with monkeypatch.context() as patch:
        patch.setattr(RecoverySeedStream, "bind", capture)
        patch.setattr(RedisLeaseQueue, "_bind_recovery_owner", interrupt)
        with pytest.raises(redis.TimeoutError):
            with stream_for(runs, active, [], business=business):
                pytest.fail("绑定未确认")
    session, = stream
    q = session.queue
    previous = business.get(q.key_seed_owner)
    assert previous.startswith("!")
    if rewound:
        business.set(q.key_seed_owner, previous[1:])
        business.hset(q.key_seed_proofs, "binding", previous[1:])
        with pytest.raises(control.RecoveryRejectedError):
            session.abort()
        expected = previous[1:]
    else:
        session.abort()
        expected = "!" + session._owner_stamp
    assert business.get(q.key_seed_owner) == business.hget(q.key_seed_proofs, "binding") == expected
    assert runs.get_run(active.run_id).seed_revoked


@pytest.mark.parametrize("race", ["lost_reply", "replay", "renew"])
def test_seed_intent_is_committed_only_under_current_witness(
    queue_redis, business, witness, monkeypatch, race,
):
    runs = with_history(queue_redis, uuid4().hex, witness, None)
    active = start(runs, business)
    store, rid = runs.store, active.run_id
    assert store._begin_local_worker(rid, "current", 1, 123)
    with stream_for(runs, active, [], business=business) as (executor, queue):
        stream = executor.recovery_stream
        before = store.get(rid)
        verify = store._live_witness
        evaluate = witness.eval
        checked = []

        def lose_reply(*args):
            result = evaluate(*args)
            if args[-1].startswith("close:"):
                raise redis.TimeoutError("见证已关闭首报，回复丢失")
            return result

        def interleave(rec, action, *args, **kwargs):
            result = verify(rec, action, *args, **kwargs)
            if action == "check" and not checked:
                checked.append(True)
                if race == "renew":
                    assert store.renew_owner(rid, "sup", 1, 60)[1]
                elif race == "lost_reply":
                    with monkeypatch.context() as patch:
                        patch.setattr(witness, "eval", lose_reply)
                        with pytest.raises(redis.TimeoutError):
                            store._close_witness(rec)
                else:
                    field = "history:" + rec.seed_generation
                    original = queue_redis.hget(store._seed_counts_key, field)
                    assert not store._close_witness(rec)
                    queue_redis.hset(store._seed_counts_key, field, original)
            return result

        monkeypatch.setattr(store, "_live_witness", interleave)
        if race == "renew":
            assert stream.enqueue(root_request("b"), 2)
            assert business.zcard(queue.key_ready) == 2
            assert store.get(rid).seed_cursor == before.seed_cursor + 1
        else:
            with pytest.raises(control.RecoveryRejectedError):
                stream.enqueue(root_request("b"), 2)
            assert business.zcard(queue.key_ready) == 1
            assert store.get(rid) == before
        assert checked


@pytest.mark.parametrize("shared_pool,race", [
    (True, "none"), (True, "rewind"), (True, "renew"), (False, "rewind"), (True, "other_chain"),
])
def test_binding_recheck_only_uses_the_existing_preparation(
    queue_redis, business, witness, monkeypatch, shared_pool, race,
):
    port = queue_redis.connection_pool.connection_kwargs["port"]
    with redis.Redis(host="127.0.0.1", port=port, max_connections=1) as client:
        db = client if shared_pool else business
        runs = with_history(client, uuid4().hex, witness, None)
        active = start(runs, db)
        store, rid = runs.store, active.run_id
        old = snapshot(queue_redis, store._prefix)
        bind = RedisLeaseQueue._bind_recovery_owner
        observed = []

        def before_bind(queue, *args, **kwargs):
            assert store.get(rid).seed_binding[1]
            observed.append((queue.key_seed_owner, db.get(queue.key_seed_owner)))
            if race == "rewind":
                old()
            if race in ("renew", "other_chain"):
                recheck = kwargs["revalidate"]

                def after_recheck(pipe):
                    recheck(pipe)
                    if race == "other_chain":
                        queue_redis.hset(store._seed_counts_key, "history:" + uuid4().hex, "1" * 40)
                        return
                    peer = with_history(queue_redis, store.namespace, witness, None)
                    assert peer.store.renew_owner(rid, "sup", 1, 60)[1]

                kwargs["revalidate"] = after_recheck
            return bind(queue, *args, **kwargs)

        monkeypatch.setattr(RedisLeaseQueue, "_bind_recovery_owner", before_bind)
        if race in ("none", "other_chain"):
            with stream_for(runs, active, [], business=db) as (executor, queue):
                assert executor.recovery_stream.enqueue(root_request("b"), 2)
                assert db.zcard(queue.key_ready) == 2
            assert len(observed) == 1
        else:
            with pytest.raises(control.RecoveryRejectedError):
                with stream_for(runs, active, [], business=db):
                    pytest.fail("预留回退或监视中的执行已改变，换代不得提交")
            if race == "rewind":
                assert store.get(rid) == active
            else:
                assert store.get(rid).owner_lease_expires_at > active.owner_lease_expires_at
            (key, original), = observed
            assert db.get(key) == original


@pytest.mark.parametrize("action", ["supervise", "check"])
@pytest.mark.parametrize("failure", ["recovered", "conflict", "touch_timeout", "touch_lost", "first_timeout", "first_lost"])
def test_repeated_close_interrupts_liveness_when_the_control_position_changes(
    queue_redis, business, witness, monkeypatch, action, failure,
):
    from strider.control.checkpoints import _CONTROL_HISTORY

    runs = with_history(queue_redis, uuid4().hex, witness, None)
    active = start(runs, business)
    store, rid = runs.store, active.run_id
    assert store._begin_local_worker(rid, "current", 1, 123)
    rec = store.get(rid)
    field = "history:" + rec.seed_generation
    first = failure.startswith("first_")
    if first:
        cursor = witness.hget(store._witness.prefix + rec.seed_generation, "cursor")
        issued = uuid4().hex
        store._live_witness(rec, "prepare", cursor, issued)
        store._live_witness(rec, "refund", cursor, issued)
    original = queue_redis.hget(store._seed_counts_key, field)
    if not first and failure != "conflict":
        prior = snapshot(witness, store._prefix)
        assert not store._close_witness(rec)
        closed = snapshot(witness, store._prefix)
        completed = queue_redis.hget(store._seed_counts_key, field)
        prior()
        queue_redis.hset(store._seed_counts_key, field, original)
    check = store._live_witness
    evaluate = queue_redis.eval
    intercepted = []

    def move(*args):
        if args[0] == _CONTROL_HISTORY:
            queue_redis.hset(store._seed_counts_key, field, "0" * 40)
        return evaluate(*args)

    def resume(row, mode, *args, **kwargs):
        result = check(row, mode, *args, **kwargs)
        if mode == action and not intercepted:
            intercepted.append(True)
            if failure != "conflict":
                # 旧查证期间两端恢复到已关闭位置。重复关闭本身也必须打断迟到的 EXEC。
                if not first:
                    closed()
                    queue_redis.hset(store._seed_counts_key, field, completed)
                if failure == "recovered":
                    assert not store._close_witness(row)
                else:
                    attempts = []

                    def timeout(*params):
                        if params[0] == _CONTROL_HISTORY and not attempts:
                            attempts.append(True)
                            if failure.endswith("_lost"):
                                evaluate(*params)
                            raise redis.TimeoutError("见证已关闭，控制端中断未获确认")
                        return evaluate(*params)

                    with monkeypatch.context() as patch:
                        patch.setattr(queue_redis, "eval", timeout)
                        with pytest.raises(redis.TimeoutError):
                            store._close_witness(row)
                    assert attempts
            else:
                with monkeypatch.context() as patch:
                    patch.setattr(queue_redis, "eval", move)
                    # 无库外历史时允许按同一核销序号断链关闭，但不能恢复旧权限。
                    assert not store._close_witness(row)
                assert witness.hget(store._witness.prefix + rec.seed_generation, "event").startswith("close:detached:")
                assert queue_redis.hget(store._seed_counts_key, field) == b"0" * 40
            queue_redis.hset(store._seed_counts_key, field, original)
        return result

    monkeypatch.setattr(store, "_live_witness", resume)
    if action == "supervise":
        assert store.renew_owner(rid, "sup", 1, 60)[0].status == control.RunStatus.STOPPING
    else:
        assert not store.record_worker_heartbeat(rid, activation_token="current", owner_epoch=1)
        assert store.get(rid).worker_heartbeat_at == rec.worker_heartbeat_at
    assert intercepted


def replace_seed_intent(store, rid):
    # 控制记录和索引来自另一份一致快照，只有已批准的下一条正文不同。
    from strider.queue.redis_lease import REDIS_SOURCE_LUA

    store.redis_client.eval(REDIS_SOURCE_LUA + """
        local rec = cjson.decode(redis.call("GET", KEYS[1]))
        rec.seed_intent = ARGV[1]
        redis.call("SET", KEYS[1], cjson.encode(rec))
        redis.call("HSET", KEYS[2], "latest:" .. rec.seed_generation, recovery_tip(rec))
    """, 2, store._run_key(rid), store._seed_counts_key, "1" * 64)


def test_changed_intent_before_preparation_does_not_reserve_a_new_owner(queue_redis, witness, monkeypatch):
    runs = with_history(queue_redis, uuid4().hex, witness, None)
    active = start(runs, queue_redis)
    store, rid = runs.store, active.run_id
    report = store._report_seed_progress

    def replace_before_prepare(*args, **kwargs):
        if kwargs.get("binding_step") == "prepare":
            replace_seed_intent(store, rid)
        return report(*args, **kwargs)

    monkeypatch.setattr(store, "_report_seed_progress", replace_before_prepare)
    with pytest.raises(control.RecoveryRejectedError):
        with stream_for(runs, active, []):
            pytest.fail("投种意图已改变，不能再预留业务身份")
    after = store.get(rid)
    assert after.seed_intent == "1" * 64
    assert after.seed_binding == active.seed_binding


def test_same_primary_separate_databases_still_use_cross_store_checks(queue_redis, witness):
    port = queue_redis.connection_pool.connection_kwargs["port"]
    with redis.Redis(host="localhost", port=port, db=2) as db:
        runs = with_history(queue_redis, uuid4().hex, witness, None)
        active = start(runs, db)
        with stream_for(runs, active, [], business=db) as (executor, queue):
            assert executor.recovery_stream.owner_key is None
            assert executor.recovery_stream.enqueue(root_request("b"), 2)
            assert db.zcard(queue.key_ready) == 2 and not queue_redis.exists(queue.key_ready)
            assert runs.stop_run(active.run_id, recovery_queue=queue).status == control.RunStatus.STOPPING
            assert db.get(queue.key_seed_owner).startswith(b"!")


@pytest.mark.parametrize("host", ["127.0.0.1", "localhost", "routed", "misrouted"])
@pytest.mark.parametrize("race", ["restore", "close", "stop", "history", "intent"])
def test_same_database_distinct_pools_keep_the_control_watch_until_binding(
    queue_redis, witness, monkeypatch, race, host,
):
    port = queue_redis.connection_pool.connection_kwargs["port"]
    from test_recovery_commit_order import RoutedBusiness

    routed = host in ("routed", "misrouted")
    client = RoutedBusiness(queue_redis) if routed else queue_redis
    if host == "misrouted":
        # 路由包装器的池指向另一逻辑库，实际命令仍送往控制库。
        client.connection_pool = redis.ConnectionPool(host="127.0.0.1", port=port, db=2)
    with redis.Redis(host="localhost" if routed else host, port=port) as db:
        runs = with_history(client, uuid4().hex, witness, None)
        active = start(runs, db)
        store, rid = runs.store, active.run_id
        bind = RedisLeaseQueue._bind_recovery_owner
        restore = snapshot(queue_redis, store._prefix)
        seen = []

        def interleave(queue, *args, **kwargs):
            if race == "intent":
                replace_seed_intent(store, rid)
                seen.append((queue.key_seed_owner, db.get(queue.key_seed_owner)))
                return bind(queue, *args, **kwargs)
            recheck = kwargs["revalidate"]

            def late(pipe):
                recheck(pipe)
                seen.append((queue.key_seed_owner, db.get(queue.key_seed_owner)))
                if race == "restore":
                    prepared = snapshot(queue_redis, store._prefix)
                    restore()
                    prepared()
                elif race == "history":
                    queue_redis.hset(store._seed_counts_key, "history:" + active.seed_generation, "0" * 40)
                elif race == "close":
                    assert not store._close_witness(store.get(rid))
                else:
                    runs.stop_run(rid, recovery_queue=queue)

            kwargs["revalidate"] = late
            return bind(queue, *args, **kwargs)

        monkeypatch.setattr(RedisLeaseQueue, "_bind_recovery_owner", interleave)
        with pytest.raises(control.RecoveryRejectedError):
            with stream_for(runs, active, [], business=db):
                pytest.fail("控制查证后失权的绑定不得落地")
        (key, before), = seen
        assert db.get(key).startswith(b"!")
        if race != "stop":
            assert db.get(key) == before


@pytest.mark.parametrize("shared", [True, False])
@pytest.mark.parametrize("race", [
    "close", "close_and_restore", "history", "renew", "heartbeat", "other_chain", "stop_and_restore", "repeat",
])
def test_same_database_dispatch_rechecks_only_this_execution(queue_redis, witness, monkeypatch, shared, race):
    port = queue_redis.connection_pool.connection_kwargs["port"]
    with redis.Redis(host="127.0.0.1", port=port) as peer:
        runs = with_history(queue_redis, uuid4().hex, witness, None)
        db = queue_redis if shared else peer
        active = start(runs, db)
        store = runs.store
        with stream_for(runs, active, [], business=db) as (_, queue):
            previous = queue._witness_cursor()
            live = store._live_witness
            changes = []
            rid = active.run_id
            field = "history:" + active.seed_generation

            def interleave(rec, action, *args, **kwargs):
                result = live(rec, action, *args, **kwargs)
                if action == "dispatch" and (not changes or race == "repeat"):
                    changes.append(action)
                    head = queue_redis.hget(store._seed_counts_key, field)
                    if race == "stop_and_restore":
                        restore = snapshot(queue_redis, store._prefix)
                        assert runs.stop_run(rid, recovery_queue=queue).status == control.RunStatus.STOPPING
                        restore()
                    elif race in ("heartbeat", "repeat"):
                        assert store.record_worker_heartbeat(rid, activation_token="current", owner_epoch=1)
                    elif race == "renew":
                        assert store.renew_owner(rid, "sup", 1, 60)[1]
                    elif race == "other_chain":
                        queue_redis.hset(store._seed_counts_key, "history:" + uuid4().hex, "1" * 40)
                    elif race == "history":
                        queue_redis.hset(store._seed_counts_key, field, b"!" + head)
                    else:
                        assert store._close_witness(rec)
                        if race == "close_and_restore":
                            queue_redis.hset(store._seed_counts_key, field, head)
                return result

            with monkeypatch.context() as patch:
                patch.setattr(store, "_live_witness", interleave)
                if race in ("heartbeat", "renew", "other_chain"):
                    lease, = queue.claim("live")
                    assert lease.request_id == "a" and changes
                    assert not db.zcard(queue.key_ready) and db.hlen(queue.key_lease) == 1
                    assert queue._witness_cursor() != previous
                    return
                with pytest.raises(control.RecoveryRejectedError):
                    queue.claim("late")
            assert changes
            assert db.zcard(queue.key_ready) == 1 and not db.hlen(queue.key_lease)
            assert queue._witness_cursor() == previous
            if race == "repeat":
                assert len(changes) == 4
                lease, = queue.claim("next")
                assert lease.request_id == "a"
            if race == "close":
                assert not store._close_witness(store.get(rid))


@pytest.mark.parametrize("race", ["renew", "history", "lost_exec"])
def test_same_database_seed_exec_only_retries_proven_abort(queue_redis, witness, monkeypatch, race):
    runs = with_history(queue_redis, uuid4().hex, witness, None)
    active = start(runs, queue_redis)
    store, rid = runs.store, active.run_id
    with stream_for(runs, active, []) as (executor, queue):
        stream = executor.recovery_stream
        previous = queue._witness_cursor()
        live = store._live_witness
        commit = redis_lease._commit_queued
        dispatches = []

        def intercept(rec, action, *args, **kwargs):
            result = live(rec, action, *args, **kwargs)
            if action == "dispatch":
                dispatches.append(args)
                if len(dispatches) == 1:
                    if race == "renew":
                        assert store.renew_owner(rid, "sup", 1, 60)[1]
                    elif race == "history":
                        queue_redis.hset(store._seed_counts_key, "history:" + rec.seed_generation, "0" * 40)
            return result

        def lose_reply(pipe, *args, **kwargs):
            result = commit(pipe, *args, **kwargs)
            if dispatches and race == "lost_exec":
                raise redis.WatchError("connection lost while watching")
            return result

        with monkeypatch.context() as patch:
            patch.setattr(store, "_live_witness", intercept)
            patch.setattr(redis_lease, "_commit_queued", lose_reply)
            if race == "renew":
                assert stream.enqueue(root_request("b"), 2)
                assert len(dispatches) == 2 and dispatches[0] == dispatches[1]
            else:
                with pytest.raises(control.RecoveryRejectedError):
                    stream.enqueue(root_request("b"), 2)
                assert len(dispatches) == 1
        assert queue_redis.zcard(queue.key_ready) == (1 if race == "history" else 2)
        assert (queue._witness_cursor() == previous) == (race == "history")
        assert store.get(rid).seed_cursor == (2 if race == "renew" else 1)
        if race == "lost_exec":
            key = store._witness.prefix + active.seed_generation
            assert witness.hget(key, "pending") == queue._witness_cursor()


@pytest.mark.parametrize("shared", [True, False])
@pytest.mark.parametrize("race", ["early_heartbeat", "early_renew", "retry_watch", "retry_cursor"])
def test_authorization_before_dispatch_and_rewatch(queue_redis, witness, monkeypatch, shared, race):
    from strider.queue.base import QueueConnectionError

    port = queue_redis.connection_pool.connection_kwargs["port"]
    with redis.Redis(host="127.0.0.1", port=port) as peer:
        runs = with_history(queue_redis, uuid4().hex, witness, None)
        db = queue_redis if shared else peer
        active = start(runs, db)
        store, rid = runs.store, active.run_id
        with stream_for(runs, active, [], business=db) as (_, queue):
            cursor = queue._witness_cursor()
            claim = queue._script_claim
            live = store._live_witness
            owner, method = ((redis_lease.WatchedCommit, "extend") if race == "retry_watch"
                             else (redis.client.Pipeline, "hget"))
            original = getattr(owner, method)
            injected = []

            def before_check(**kwargs):
                if not injected:
                    injected.append("early")
                    if race == "early_heartbeat":
                        assert store.record_worker_heartbeat(rid, activation_token="current", owner_epoch=1)
                    else:
                        assert store.renew_owner(rid, "sup", 1, 60)[1]
                return claim(**kwargs)

            def after_dispatch(rec, action, *args, **kwargs):
                result = live(rec, action, *args, **kwargs)
                if action == "dispatch" and not injected:
                    injected.append("dispatch")
                    assert store.renew_owner(rid, "sup", 1, 60)[1]
                return result

            def interrupt(pipe, *args, **kwargs):
                if injected == ["dispatch"] and queue.key_seed_proofs in args:
                    injected.append("offline")
                    raise redis.ConnectionError("事务确定中止，重新监视期间断连")
                return original(pipe, *args, **kwargs)

            with monkeypatch.context() as patch:
                if race.startswith("early"):
                    patch.setattr(queue, "_script_claim", before_check)
                    lease, = queue.claim("first")
                    assert injected == ["early"] and lease.request_id == "a"
                    assert db.hlen(queue.key_lease) == 1 and not db.zcard(queue.key_ready)
                    return
                patch.setattr(store, "_live_witness", after_dispatch)
                patch.setattr(owner, method, interrupt)
                with pytest.raises(QueueConnectionError):
                    queue.claim("first")
            assert injected == ["dispatch", "offline"]
            assert queue._witness_cursor() == cursor and db.zcard(queue.key_ready) == 1
            assert witness.hget(store._witness.prefix + active.seed_generation, "pending") == ""
            lease, = queue.claim("next")
            assert lease.request_id == "a"


@pytest.mark.parametrize("shared", [False, True])
@pytest.mark.parametrize("phase", [
    "prepare_before", "prepare_late", "prepare_replay", "prepare_replay_close", "prepare_replay_stop",
    "prepare_reply", "prepare_history", "refund_before", "refund_reply",
])
def test_unsubmitted_transaction_does_not_leave_an_orphan_reservation(
    queue_redis, business, witness, archive, monkeypatch, shared, phase,
):
    db = queue_redis if shared else business
    runs = with_history(queue_redis, uuid4().hex, witness, archive)
    active = start(runs, db)
    store = runs.store
    key = store._witness.prefix + active.seed_generation
    with stream_for(runs, active, [], business=db) as (_, q):
        cursor = q._witness_cursor()
        evaluate, advance = witness.eval, archive.advance
        interrupted = []
        late = []

        def timeout(*args):
            operation = args[-1].split(":", 1)[0]
            if operation == "dispatch" and phase.startswith("refund"):
                raise redis.ConnectionError("终检未通过，EXEC 尚未发送")
            if phase.startswith(operation + "_") and phase != "prepare_history" and not interrupted:
                interrupted.append(operation)
                if phase == "prepare_late":
                    late.append(args)
                elif phase.startswith("prepare_replay"):
                    evaluate(*args)
                    if phase == "prepare_replay_close":
                        assert store._close_witness(store.get(active.run_id))
                    elif phase == "prepare_replay_stop":
                        assert runs.stop_run(active.run_id, recovery_queue=q).status == control.RunStatus.STOPPING
                    return evaluate(*args)
                if phase.endswith("reply"):
                    evaluate(*args)
                raise redis.TimeoutError("预留或补偿未获确认")
            return evaluate(*args)

        def offline(*args):
            if phase == "prepare_history" and args[2].startswith("prepare:") and not interrupted:
                interrupted.append("history")
                raise redis.ConnectionError("见证已预留，历史补记暂时失联")
            return advance(*args)

        with monkeypatch.context() as patch:
            patch.setattr(witness, "eval", timeout)
            patch.setattr(archive, "advance", offline)
            with pytest.raises(control.RecoveryRejectedError if phase.startswith("prepare_replay") else redis.RedisError):
                q.claim("unsent")
        if phase == "prepare_late":
            # 超时连接上的原命令在另一连接完成补偿后才抵达见证库。
            evaluate(*late[0])
        assert interrupted and db.zcard(q.key_ready) == 1 and not db.hlen(q.key_lease)
        assert q._witness_cursor() == cursor and witness.hget(key, "pending") == ""
        if phase in ("prepare_replay_close", "prepare_replay_stop"):
            assert witness.hget(key, "state") == "closed:" + active.recovery_checkpoint
            assert archive.head(key) == witness.hget(key, "head")
            with pytest.raises(control.RecoveryRejectedError):
                q.claim("replay")
            fail_after_activation(runs, active)
            assert store.freeze_recovery_checkpoint(active.run_id, uuid4().hex, q)
            return
        lease, = q.claim("next")
        assert lease.request_id == "a" and archive.head(key) == witness.hget(key, "head")


@pytest.mark.parametrize("race", ["missing", "restored", "none"])
def test_control_only_binding_rechecks_without_reissuing(queue_redis, monkeypatch, race):
    port = queue_redis.connection_pool.connection_kwargs["port"]
    with redis.Redis(host="127.0.0.1", port=port) as db:
        runs = with_history(queue_redis, uuid4().hex, None, None)
        active = start(runs, db)
        store = runs.store
        old = snapshot(queue_redis, store._prefix)
        seen = []
        bind = RedisLeaseQueue._bind_recovery_owner

        def interleave(queue, *args, **kwargs):
            seen.append((queue.key_seed_owner, db.get(queue.key_seed_owner)))
            if race == "missing":
                old()
            elif race == "restored":
                recheck = kwargs["revalidate"]

                def late(pipe):
                    recheck(pipe)
                    prepared = snapshot(queue_redis, store._prefix)
                    old()
                    prepared()

                kwargs["revalidate"] = late
            return bind(queue, *args, **kwargs)

        monkeypatch.setattr(RedisLeaseQueue, "_bind_recovery_owner", interleave)
        if race == "none":
            with stream_for(runs, active, [], business=db) as (_, q):
                assert q.claim("ok")
            return
        with pytest.raises(control.RecoveryRejectedError):
            with stream_for(runs, active, [], business=db):
                pytest.fail("终检不能补签回退的投种预留")
        (key, value), = seen
        assert db.get(key) == value
        if race == "missing":
            assert store.get(active.run_id) == active


@pytest.mark.parametrize("shared", [False, True])
@pytest.mark.parametrize("retry", [False, True])
def test_exhausted_dispatch_recheck_refunds_only_the_unsubmitted_transaction(
    queue_redis, witness, monkeypatch, shared, retry,
):
    port = queue_redis.connection_pool.connection_kwargs["port"]
    with redis.Redis(host="127.0.0.1", port=port) as peer:
        runs = with_history(queue_redis, uuid4().hex, witness, None)
        db = queue_redis if shared else peer
        active = start(runs, db)
        store = runs.store
        key = store._witness.prefix + active.seed_generation
        with stream_for(runs, active, [], business=db) as (_, q):
            verify = store._live_witness
            cursor, checked = q._witness_cursor(), []

            def conflict(rec, action, *args, **kwargs):
                if action == "dispatch":
                    checked.append(args)
                    if len(checked) > int(retry):
                        raise RuntimeError("见证历史持续变化，未取得稳定的操作凭据")
                result = verify(rec, action, *args, **kwargs)
                if action == "dispatch":
                    assert store.renew_owner(rec.run_id, "sup", 1, 60)[1]
                return result

            with monkeypatch.context() as patch:
                patch.setattr(store, "_live_witness", conflict)
                with pytest.raises(RuntimeError, match="见证历史持续变化"):
                    q.claim("unsent")
            assert len(checked) == 1 + int(retry)
            assert q._witness_cursor() == cursor and witness.hget(key, "pending") == ""
            assert db.zcard(q.key_ready) == 1 and not db.hlen(q.key_lease)
            assert q.claim("next")[0].request_id == "a"


@pytest.mark.parametrize("phase", ["prior_pending", "competing"])
def test_delayed_preparation_does_not_clear_another_pending_write(claimed, witness, monkeypatch, phase):
    store, rid, key, _ = claimed
    assert confirm(store, rid)
    assert store._begin_local_worker(rid, "current", 1, 123)
    rec = store.get(rid)
    cursor, other = witness.hget(key, "cursor"), uuid4().hex
    if phase == "prior_pending":
        store._live_witness(rec, "prepare", cursor, other)
    execute = witness.eval
    delayed = []

    def delay(*args):
        if args[-1].startswith("prepare:") and not delayed:
            delayed.append(args)
            if phase == "competing":
                store._live_witness(rec, "prepare", cursor, other)
            raise redis.TimeoutError("待核写入不能由另一笔超时操作确认")
        return execute(*args)

    with monkeypatch.context() as patch:
        patch.setattr(witness, "eval", delay)
        previous = other if phase == "prior_pending" else cursor
        with pytest.raises(redis.TimeoutError):
            store._live_witness(rec, "prepare", previous, uuid4().hex)
    execute(*delayed[0])
    assert witness.hmget(key, "cursor", "pending") == [cursor, other]
    assert store._witness._history.head(key) == witness.hget(key, "head")
    store._live_witness(rec, "refund", cursor, other)


@pytest.mark.parametrize("kind", ["admit", "prepare"])
@pytest.mark.parametrize("winner", [False, True])
def test_retry_denied_before_the_original_reservation_arrives(claimed, witness, monkeypatch, kind, winner):
    store, rid, key, token = claimed
    assert confirm(store, rid)
    if kind == "prepare":
        assert store._begin_local_worker(rid, "current", 1, 123)
    row = store.get(rid)
    previous, other = witness.hget(key, "cursor"), uuid4().hex
    execute = witness.eval
    late = []

    def replay(*args):
        if not args[-1].startswith(kind + ":") or late:
            return execute(*args)
        # 首次命令仍在途，透明重试期间见证短暂丢失。应用只看到第二次的拒绝。
        late.append(args)
        restore = snapshot(witness, store._prefix)
        witness.delete(key)
        denied = execute(*args)
        assert denied is None
        restore()
        if winner:
            if kind == "admit":
                assert store._begin_local_worker(rid, "current", 1, 123)
            else:
                store._live_witness(row, "prepare", previous, other)
        return denied

    with monkeypatch.context() as patch:
        patch.setattr(witness, "eval", replay)
        if kind == "admit":
            assert not store._begin_local_worker(rid, "current", 1, 123)
        else:
            with pytest.raises(control.RecoveryRejectedError):
                store._live_witness(row, "prepare", previous, uuid4().hex)
    execute(*late[0])
    if kind == "admit":
        assert witness.hget(key, "state") == ("admitted:" if winner else "closed:") + token
        assert store.record_worker_heartbeat(rid, activation_token="current", owner_epoch=1) == winner
    else:
        assert witness.hmget(key, "pending", "cursor") == [other if winner else "", previous]
    assert store._witness._history.head(key) == witness.hget(key, "head")


@pytest.mark.parametrize("shared", [True, False])
@pytest.mark.parametrize("race", ["intent", "restored", "renew", "none"])
def test_initial_binding_revalidates_preparation_without_a_predecessor(
    queue_redis, monkeypatch, shared, race,
):
    runs = with_history(queue_redis, uuid4().hex, None, None)
    active = activate(runs, create(runs, uuid4().hex).record)
    store, rid = runs.store, active.run_id
    port = queue_redis.connection_pool.connection_kwargs["port"]
    bind = RedisLeaseQueue._bind_recovery_owner
    seen = []

    def interleave(queue, *args, **kwargs):
        assert kwargs["expected_seal"] is None
        seen.append(queue.key_seed_owner)
        if race == "intent":
            replace_seed_intent(store, rid)
        elif race == "renew":
            assert store.renew_owner(rid, "sup", 1, 60)[1]
        elif race == "restored":
            recheck = kwargs["revalidate"]

            def late(pipe):
                recheck(pipe)
                snapshot(queue_redis, store._prefix)()

            kwargs["revalidate"] = late
        return bind(queue, *args, **kwargs)

    monkeypatch.setattr(RedisLeaseQueue, "_bind_recovery_owner", interleave)
    with redis.Redis(host="localhost", port=port) as peer:
        db = queue_redis if shared else peer
        if race in ("intent", "restored"):
            with pytest.raises(control.RecoveryRejectedError):
                with stream_for(runs, active, [], business=db):
                    pytest.fail("不能沿用意图变化之前的换代预留")
            assert db.get(seen[0]) is None
        else:
            with stream_for(runs, active, [], business=db):
                assert db.get(seen[0])


@pytest.mark.parametrize("action", ["commit", "refund"])
def test_witness_retry_can_only_confirm_the_original_receipt(queue_redis, business, witness, archive, monkeypatch, action):
    runs = with_history(queue_redis, uuid4().hex, witness, archive)
    active = start(runs, business)
    store = runs.store
    key = store._witness.prefix + active.seed_generation
    execute, replayed = witness.eval, []

    def replay(*args):
        if args[-1].startswith(action + ":") and not replayed:
            assert execute(*args)
            replayed.append(witness.hget(key, "head"))
        return execute(*args)

    with stream_for(runs, active, [], business=business) as (_, queue):
        previous = queue._witness_cursor()
        monkeypatch.setattr(witness, "eval", replay)
        if action == "commit":
            lease, = queue.claim("once")
            assert lease.request_id == "a" and business.hlen(queue.key_lease) == 1
            assert previous != queue._witness_cursor()
        else:
            row, issued = store.get(active.run_id), uuid4().hex
            store._live_witness(row, "prepare", previous, issued)
            store._live_witness(row, action, previous, issued)
            with pytest.raises(control.RecoveryRejectedError):
                store._live_witness(row, action, previous, issued)
        assert witness.hmget(key, "cursor", "pending") == [queue._witness_cursor(), ""]
        assert replayed == [archive.head(key)] == [witness.hget(key, "head")]
        assert queue_redis.hget(store._seed_counts_key, "history:" + active.seed_generation).decode() == replayed[0]


@pytest.mark.parametrize("action", ["check", "supervise"])
@pytest.mark.parametrize("denied", [False, True])
def test_retry_after_closing_a_delayed_admission_interrupts_liveness(claimed, witness, monkeypatch, action, denied):
    store, rid, key, token = claimed
    assert confirm(store, rid)
    verify, execute = store._live_witness, witness.eval
    late, closed = [], []

    def retry(*args):
        if args[-1].startswith("admit:"):
            late.append(args)
            raise redis.TimeoutError("首报超时")
        if args[-1].startswith("close:") and not closed:
            assert execute(*args)
            closed.append(witness.hget(key, "head"))
            if denied:
                restore = snapshot(witness, store._prefix)
                witness.delete(key)
                reply = execute(*args)
                restore()
                return reply
        return execute(*args)

    def interleave(rec, mode, *args, **kwargs):
        result = verify(rec, mode, *args, **kwargs)
        if mode == action and not late:
            with monkeypatch.context() as patch:
                patch.setattr(witness, "eval", retry)
                with pytest.raises(redis.TimeoutError):
                    store._begin_local_worker(rid, "current", 1, 123)
        return result

    monkeypatch.setattr(store, "_live_witness", interleave)
    if action == "supervise":
        assert store.renew_owner(rid, "sup", 1, 60)[0].status == control.RunStatus.STOPPING
    else:
        assert not store.record_worker_heartbeat(rid, activation_token="current", owner_epoch=1)
    execute(*late[0])
    assert not store._close_witness(store.get(rid))
    assert closed == [witness.hget(key, "head")] == [store._witness._history.head(key)]
    assert witness.hget(key, "state") == "closed:" + token


def replay_final_packet(pipe, execute, on_dispatch, *, aborted):
    # 原样重发真实提交包。中间层只能重发 EXEC，不能在失去 WATCH 后重新排队业务命令。
    conn = pipe.connection
    send = conn.send_packed_command
    packets = []

    def capture(command, *args, **kwargs):
        packets.append(b"".join(command))
        return send(command, *args, **kwargs)

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(conn, "send_packed_command", capture)
        result = execute(pipe, on_dispatch)
    assert (result is None) == aborted
    assert packets == [b"".join(conn.pack_command("EXEC"))]
    send(packets, check_health=False)
    return conn.read_response()


@pytest.mark.parametrize("shared", [False, True])
def test_transparent_exec_retry_cannot_confirm_the_rejection_of_a_committed_write(
    queue_redis, business, witness, monkeypatch, shared,
):
    from strider.queue.base import QueueConnectionError

    db = queue_redis if shared else business
    runs = with_history(queue_redis, uuid4().hex, witness, None)
    active = start(runs, db)
    key = runs.store._witness.prefix + active.seed_generation
    with stream_for(runs, active, [], business=db) as (_, queue):
        lease, = queue.claim("first")
        previous = queue._witness_cursor()
        execute = redis_lease._commit_queued
        replayed = []

        def replay(pipe, on_dispatch):
            if pipe.connection_pool is not db.connection_pool or not pipe.watching or replayed:
                return execute(pipe, on_dispatch)
            replayed.append(True)
            return replay_final_packet(pipe, execute, on_dispatch, aborted=False)

        with monkeypatch.context() as patch:
            patch.setattr(redis_lease, "_commit_queued", replay)
            with pytest.raises(QueueConnectionError):
                queue.ack(lease.request_id, lease.lease_token)
        committed = queue._witness_cursor()
        assert replayed == [True] and committed != previous
        assert witness.hmget(key, "cursor", "pending") == [previous, committed]
        assert db.zcard(queue.key_completed) == 1 and not db.hlen(queue.key_lease)
        assert queue.claim("after") == []
        assert witness.hget(key, "pending") == ""


@pytest.mark.parametrize("shared", [True, False])
def test_losing_admission_does_not_interrupt_binding_of_the_winner(queue_redis, witness, monkeypatch, shared):
    port = queue_redis.connection_pool.connection_kwargs["port"]
    runs = with_history(queue_redis, uuid4().hex, witness, None)
    with redis.Redis(host="localhost", port=port) as peer:
        db = queue_redis if shared else peer
        active = start(runs, db)
        store, rid = runs.store, active.run_id
        assert store._begin_local_worker(rid, "current", 1, 123)
        bind, seen = RedisLeaseQueue._bind_recovery_owner, []

        def interleave(queue, *args, **kwargs):
            recheck = kwargs["revalidate"]

            def late(pipe):
                recheck(pipe)
                seen.append(True)
                # 另一个请求已经读过首次报到前的控制记录，此时才向见证申请预留。
                with pytest.raises(control.RecoveryRejectedError):
                    store._live_witness(active, "admit")

            kwargs["revalidate"] = late
            return bind(queue, *args, **kwargs)

        monkeypatch.setattr(RedisLeaseQueue, "_bind_recovery_owner", interleave)
        with stream_for(runs, active, [], business=db) as (_, queue):
            assert seen == [True] and queue.claim("winner")


@pytest.mark.parametrize("initial", [True, False])
def test_replayed_transaction_after_stop_cannot_bypass_aborted_watch(
    queue_redis, business, witness, monkeypatch, initial,
):
    from strider.queue.base import QueueConnectionError

    runs = with_history(queue_redis, uuid4().hex, witness, None)
    active = activate(runs, create(runs, uuid4().hex).record) if initial else start(runs, business)
    queue = RedisLeaseQueue("demo:" + active.run_context.runtime_run_id, redis_client=business)
    execute = redis_lease._commit_queued
    interrupted = []

    def replay(pipe, on_dispatch):
        if pipe.connection_pool is not business.connection_pool or not pipe.watching or interrupted:
            return execute(pipe, on_dispatch)
        on_dispatch()
        interrupted.append(business.get(queue.key_seed_owner))
        rewind = snapshot(business, f"sq:{{{queue.queue_id}}}")
        assert runs.stop_run(active.run_id, recovery_queue=queue).status == control.RunStatus.STOPPING
        rewind()
        return replay_final_packet(pipe, execute, None, aborted=True)

    if initial:
        monkeypatch.setattr(redis_lease, "_commit_queued", replay)
        with pytest.raises((QueueConnectionError, control.RecoveryRejectedError)):
            with stream_for(runs, active, [], business=business):
                pytest.fail("失去 WATCH 后不能绑定")
    else:
        with stream_for(runs, active, [], business=business) as (_, live):
            monkeypatch.setattr(redis_lease, "_commit_queued", replay)
            with pytest.raises((QueueConnectionError, control.RecoveryRejectedError)):
                live.claim("late")
    assert interrupted == [business.get(queue.key_seed_owner)]
    assert not business.hlen(queue.key_lease)


@pytest.mark.parametrize("stage", ["queued", "witness"])
@pytest.mark.parametrize("shared", [False, True])
def test_disconnect_after_queueing_before_exec_can_refund_without_reusing_multi(
    queue_redis, business, witness, monkeypatch, shared, stage,
):
    from strider.queue.base import QueueConnectionError

    db = queue_redis if shared else business
    runs = with_history(queue_redis, uuid4().hex, witness, None)
    active = start(runs, db)
    key = runs.store._witness.prefix + active.seed_generation
    with stream_for(runs, active, [], business=db) as (_, queue):
        cursor, interrupted = queue._witness_cursor(), []

        commit = redis_lease._commit_queued
        position = runs.store._witness.at_position

        def disconnect(pipe, on_dispatch):
            assert pipe.connection_pool is db.connection_pool
            if stage == "queued":
                interrupted.append(True)
                raise redis.ConnectionError("业务脚本已排队，尚未发送 EXEC")

            def drop_connection(*args):
                valid = position(*args)
                interrupted.append(valid)
                pipe.connection.disconnect()
                return valid

            patch.setattr(runs.store._witness, "at_position", drop_connection)
            return commit(pipe, on_dispatch)

        with monkeypatch.context() as patch:
            patch.setattr(redis_lease, "_commit_queued", disconnect)
            with pytest.raises(QueueConnectionError):
                queue.claim("unsent")
        assert interrupted == [True] and queue._witness_cursor() == cursor
        assert witness.hmget(key, "cursor", "pending") == [cursor, ""]
        assert db.zcard(queue.key_ready) == 1 and not db.hlen(queue.key_lease)
        lease, = queue.claim("next")
        assert lease.request_id == "a"


@pytest.mark.parametrize("initial", [True, False])
@pytest.mark.parametrize("fault", ["multi_rejected", "disconnect"])
def test_writes_cannot_escape_a_rejected_or_disconnected_multi(
    queue_redis, business, witness, monkeypatch, initial, fault,
):
    from strider.queue.base import QueueConnectionError

    runs = with_history(queue_redis, uuid4().hex, witness, None)
    active = activate(runs, create(runs, uuid4().hex).record) if initial else start(runs, business)
    queue = RedisLeaseQueue("demo:" + active.run_context.runtime_run_id, redis_client=business)
    connection = business.connection_pool.connection_class
    pack, intercepted = connection.pack_commands, []

    def interrupt(conn, commands):
        commands = list(commands)
        if conn.path == business.connection_pool.connection_kwargs["path"] and not intercepted:
            if fault == "multi_rejected" and ("MULTI",) in commands:
                # 只令服务器拒绝 MULTI，后续命令本身仍合法。不要修改测试实例的权限。
                intercepted.append(True)
                commands[commands.index(("MULTI",))] = ("MULTI", "invalid")
            elif fault == "disconnect" and commands[0][0] in ("EVAL", "EVALSHA"):
                intercepted.append(True)
                conn.disconnect()
        return pack(conn, commands)

    with monkeypatch.context() as patch:
        if initial:
            patch.setattr(connection, "pack_commands", interrupt)
            with pytest.raises((redis.ResponseError, QueueConnectionError, control.RecoveryRejectedError)):
                with stream_for(runs, active, [], business=business):
                    pytest.fail("事务被拒绝后不得直接绑定")
            assert not business.exists(queue.key_seed_owner)
        else:
            with stream_for(runs, active, [], business=business) as (_, live):
                key = runs.store._witness.prefix + active.seed_generation
                cursor = live._witness_cursor()
                patch.setattr(connection, "pack_commands", interrupt)
                with pytest.raises((redis.ResponseError, QueueConnectionError, control.RecoveryRejectedError)):
                    live.claim("unsent")
                assert not business.hlen(queue.key_lease) and live._witness_cursor() == cursor
                assert witness.hmget(key, "cursor", "pending") == [cursor, ""]
                assert live.claim("next")
    assert intercepted == [True]


@pytest.mark.parametrize("layout", ["shared", "pools", "split"])
@pytest.mark.parametrize("race", ["intent", "renew"])
def test_control_confirmation_cannot_replace_the_prepared_intent(
    queue_redis, business, witness, monkeypatch, layout, race,
):
    port = queue_redis.connection_pool.connection_kwargs["port"]
    runs = with_history(queue_redis, uuid4().hex, witness, None)
    with redis.Redis(host="localhost", port=port) as other:
        db = {"shared": queue_redis, "pools": other, "split": business}[layout]
        active = start(runs, db)
        store, rid = runs.store, active.run_id
        bind = RedisLeaseQueue._bind_recovery_owner
        committed = []

        def after_business(queue, *args, **kwargs):
            result = bind(queue, *args, **kwargs)
            committed.append(store.get(rid).seed_binding)
            assert committed[0][1] == queue._seed_owner
            if race == "intent":
                replace_seed_intent(store, rid)
            else:
                assert store.renew_owner(rid, "sup", 1, 60)[1]
            return result

        monkeypatch.setattr(RedisLeaseQueue, "_bind_recovery_owner", after_business)
        if race == "renew":
            with stream_for(runs, active, [], business=db) as (_, queue):
                assert queue.claim("live")
            return
        with pytest.raises(control.RecoveryRejectedError):
            with stream_for(runs, active, [], business=db):
                pytest.fail("不能将旧绑定确认到改写后的意图上")
        assert committed == [store.get(rid).seed_binding]
        assert store.get(rid).seed_intent == "1" * 64


@pytest.mark.parametrize("fault", ["health", "rejected", "reconnect"])
def test_final_exec_cannot_leak_queued_commands_into_the_pool(
    queue_redis, business, witness, monkeypatch, fault,
):
    from strider.queue.base import QueueConnectionError

    runs = with_history(queue_redis, uuid4().hex, witness, None)
    active = start(runs, business)
    key = runs.store._witness.prefix + active.seed_generation
    with stream_for(runs, active, [], business=business) as (_, queue):
        connection = business.connection_pool.connection_class
        send, seen = connection.send_packed_command, []
        cursor = queue._witness_cursor()

        def interrupt(conn, command, *args, **kwargs):
            raw = b"".join(command)
            if conn.path == business.connection_pool.connection_kwargs["path"] and b"\r\nEXEC\r\n" in raw and not seen:
                seen.append(True)
                if fault == "health":
                    patch.setattr(conn, "health_check_interval", 1)
                    patch.setattr(conn, "next_health_check", 0)
                elif fault == "rejected":
                    raise redis.ResponseError("提交指令未送达")
                else:
                    conn.disconnect()
            return send(conn, command, *args, **kwargs)

        with monkeypatch.context() as patch:
            patch.setattr(connection, "send_packed_command", interrupt)
            if fault == "health":
                assert queue.claim("live")
            else:
                with pytest.raises((QueueConnectionError, control.RecoveryRejectedError)):
                    queue.claim("unknown")
        assert seen == [True]
        # 归还连接前必须退出 MULTI。若遗留排队命令，下一次 ECHO 收到的是 QUEUED。
        assert business.echo("clean") == "clean"
        if fault != "health":
            assert witness.hget(key, "pending") and queue._witness_cursor() == cursor
            assert business.hlen(queue.key_lease) == 0


@pytest.mark.parametrize("action", ["admit", "prepare"])
@pytest.mark.parametrize("outage", ["missing", "unsent", "winner"])
def test_delayed_reservation_cannot_cross_transient_compensation_failure(
    claimed, witness, monkeypatch, action, outage,
):
    store, rid, key, token = claimed
    assert confirm(store, rid)
    if action == "prepare":
        assert store._begin_local_worker(rid, "current", 1, 123)
    row = store.get(rid)
    cursor, other = witness.hget(key, "cursor"), uuid4().hex
    operation = "close" if action == "admit" else "refund"
    execute, late, attempts = witness.eval, [], []

    def reorder(*args):
        if not late and args[-1].startswith(action + ":"):
            late.append(args)
            raise redis.TimeoutError("预留在途")
        if args[-1].startswith(operation + ":"):
            attempts.append(args[-1])
            if len(attempts) == 1:
                if outage == "unsent":
                    raise redis.TimeoutError("首次补偿未送达")
                restore = snapshot(witness, store._prefix)
                witness.delete(key)
                result = execute(*args)
                restore()
                if outage == "winner":
                    if action == "admit":
                        assert store._begin_local_worker(rid, "current", 1, 123)
                    else:
                        store._live_witness(row, "prepare", cursor, other)
                return result
        return execute(*args)

    with monkeypatch.context() as patch:
        patch.setattr(witness, "eval", reorder)
        with pytest.raises(redis.TimeoutError):
            if action == "admit":
                store._begin_local_worker(rid, "current", 1, 123)
            else:
                store._live_witness(row, "prepare", cursor, uuid4().hex)
    execute(*late[0])
    if action == "admit":
        assert witness.hget(key, "state") == ("admitted:" if outage == "winner" else "closed:") + token
        assert store.record_worker_heartbeat(rid, activation_token="current", owner_epoch=1) == (outage == "winner")
    else:
        assert witness.hmget(key, "cursor", "pending") == [cursor, other if outage == "winner" else ""]
    assert store._witness._history.head(key) == witness.hget(key, "head")
    assert len(attempts) <= 2 and len(set(attempts)) == 1


@pytest.mark.parametrize("when", ["prepare", "recheck", "confirm"])
@pytest.mark.parametrize("split", [False, True])
def test_confirmed_binding_cannot_be_reopened_by_restoring_its_reservation(
    queue_redis, business, witness, monkeypatch, when, split,
):
    port = queue_redis.connection_pool.connection_kwargs["port"]
    runs = with_history(queue_redis, uuid4().hex, witness, None)
    with redis.Redis(host="localhost", port=port) as peer:
        db = business if split else peer
        active = start(runs, db)
        store, rid = runs.store, active.run_id
        bind, restores = RedisLeaseQueue._bind_recovery_owner, []

        def pending(queue, *args, **kwargs):
            assert store.get(rid).seed_binding[1]
            restores.append((snapshot(queue_redis, store._prefix), snapshot(db, f"sq:{{{queue.queue_id}}}")))
            return bind(queue, *args, **kwargs)

        with monkeypatch.context() as patch:
            patch.setattr(RedisLeaseQueue, "_bind_recovery_owner", pending)
            with stream_for(runs, active, [], business=db) as (_, queue):
                stamp = queue._seed_owner
                assert store.get(rid).seed_binding == (stamp, "")
        (rewind_control, rewind_business), = restores
        if when == "prepare":
            # 业务先回退到已封存前序，控制仍是已确认状态，本次重入没有重验前序封存。
            rewind_business()
        owner = db.get(queue.key_seed_owner)
        report, restored = store._report_seed_progress, []

        def rollback(*args, **kwargs):
            phase = "recheck" if kwargs.get("check_member") else kwargs.get("binding_step")
            if phase == when and not restored:
                restored.append(True)
                rewind_control()
            return report(*args, **kwargs)

        monkeypatch.setattr(store, "_report_seed_progress", rollback)
        with pytest.raises(control.RecoveryRejectedError):
            with stream_for(runs, active, [], business=db):
                pytest.fail("不能将已回退的预留重新确认为本次绑定")
        assert restored and store.get(rid).seed_binding[1] == stamp
        assert db.get(queue.key_seed_owner) == owner


@pytest.mark.parametrize("layout", ["pools", "split"])
@pytest.mark.parametrize("phase", ["opened", "constructor", "confirmed"])
def test_binding_rejects_rewind_across_stream_creation_or_confirmation(
    queue_redis, business, witness, monkeypatch, layout, phase,
):
    from strider.control.seed_stream import RecoverySeedStream

    runs = with_history(queue_redis, uuid4().hex, witness, None)
    store = runs.store
    port = queue_redis.connection_pool.connection_kwargs["port"]
    with redis.Redis(host="localhost", port=port) as peer:
        db = business if layout == "split" else peer
        active = start(runs, db)
        rid = active.run_id
        bind, saved = RedisLeaseQueue._bind_recovery_owner, []

        def capture(q, *args, **kwargs):
            saved.append((snapshot(db, f"sq:{{{q.queue_id}}}"), snapshot(queue_redis, store._prefix),
                          q.key_seed_owner, store.get(rid)))
            return bind(q, *args, **kwargs)

        monkeypatch.setattr(RedisLeaseQueue, "_bind_recovery_owner", capture)
        changed = []
        if phase in ("opened", "constructor"):
            with stream_for(runs, active, [], business=db) as (_, q):
                assert store.get(rid).seed_binding == (q._seed_owner, "")
            enter = RecoverySeedStream.bind
            if phase == "constructor":
                # 首次 get 读到预留，构造器的控制查证已经读到并发完成的确认。
                get = store.get

                def stale_first(run_id):
                    monkeypatch.setattr(store, "get", get)
                    assert run_id == rid
                    return saved[0][3]

                monkeypatch.setattr(store, "get", stale_first)

            def restore_after_open(session, executor):
                rewind, control_snapshot, key, _ = saved[0]
                rewind()
                control_snapshot()
                changed.append(db.get(key))
                return enter(session, executor)

            monkeypatch.setattr(RecoverySeedStream, "bind", restore_after_open)
        else:
            verify = RedisLeaseQueue.verify_recovery_seed

            def after_verify(q, *args, **kwargs):
                result = verify(q, *args, **kwargs)
                rewind, _, key, _ = saved[0]
                rewind()
                changed.append(db.get(key))
                return result

            monkeypatch.setattr(RedisLeaseQueue, "verify_recovery_seed", after_verify)
        with pytest.raises(control.RecoveryRejectedError):
            with stream_for(runs, active, [], business=db):
                pytest.fail("回退后不能重新确认原换代")
        assert changed == [db.get(saved[0][2])] and store.get(rid).seed_binding[1]


def test_exec_result_filter_is_not_evidence_of_a_watch_abort(queue_redis, business, witness, monkeypatch):
    runs = with_history(queue_redis, uuid4().hex, witness, None)
    active = start(runs, business)
    key = runs.store._witness.prefix + active.seed_generation
    with stream_for(runs, active, [], business=business) as (_, q):
        cursor = q._witness_cursor()
        # 客户端对普通命令的结果转换不能把已经提交的 EXEC 解释为 WATCH 中止。
        monkeypatch.setitem(business.response_callbacks, "EXEC", lambda result, **kwargs: None)
        lease, = q.claim("once")
        assert lease.request_id == "a" and business.hlen(q.key_lease) == 1
        assert q._witness_cursor() != cursor
        assert witness.hmget(key, "cursor", "pending") == [q._witness_cursor(), ""]


@pytest.mark.parametrize("failure", ["queue", "pack"])
def test_unsent_local_failure_releases_pending_without_reusing_multi(
    queue_redis, business, witness, monkeypatch, failure,
):
    runs = with_history(queue_redis, uuid4().hex, witness, None)
    active = start(runs, business)
    key = runs.store._witness.prefix + active.seed_generation
    with stream_for(runs, active, [], business=business) as (_, q):
        cursor = q._witness_cursor()
        cls = business.connection_pool.connection_class
        method = "pack_command" if failure == "pack" else "pack_commands"
        pack = getattr(cls, method)

        def invalid(conn, *args):
            command = args[0] if failure == "pack" else args[0][0][0]
            if conn.path == business.connection_pool.connection_kwargs["path"] and command in ("EXEC", "EVALSHA"):
                raise ValueError("本地编码中断")
            return pack(conn, *args)

        with monkeypatch.context() as patch:
            patch.setattr(cls, method, invalid)
            with pytest.raises(ValueError, match="本地编码中断"):
                q.claim("unsent")
        assert business.echo("clean") == "clean" and not business.hlen(q.key_lease)
        assert witness.hmget(key, "cursor", "pending") == [cursor, ""]
        assert q.claim("retry")[0].request_id == "a"


@pytest.mark.parametrize("observed_at", ["prepare", "recheck"])
def test_repeated_binding_cannot_forget_concurrent_confirmation(
    queue_redis, business, witness, monkeypatch, observed_at,
):
    runs = with_history(queue_redis, uuid4().hex, witness, None)
    active = start(runs, business)
    store, rid = runs.store, active.run_id
    bind, pending = RedisLeaseQueue._bind_recovery_owner, []

    def capture(q, *args, **kwargs):
        pending.append(snapshot(queue_redis, store._prefix))
        return bind(q, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(RedisLeaseQueue, "_bind_recovery_owner", capture)
        with stream_for(runs, active, [], business=business) as (_, q):
            stamp = q._seed_owner
    confirmed = snapshot(queue_redis, store._prefix)
    pending[0]()
    report, changes = store._report_seed_progress, []

    def interleave(*args, **kwargs):
        phase = "recheck" if kwargs.get("check_member") else kwargs.get("binding_step")
        if phase == observed_at and not changes:
            confirmed()
            result = report(*args, **kwargs)
            assert result.seed_binding == (stamp, "")
            changes.append(phase)
            pending[0]()
            return result
        return report(*args, **kwargs)

    monkeypatch.setattr(store, "_report_seed_progress", interleave)
    with pytest.raises(control.RecoveryRejectedError):
        with stream_for(runs, active, [], business=business):
            pytest.fail("已观察到并发确认，不能重放待核预留")
    assert changes == [observed_at] and store.get(rid).seed_binding[1] == stamp


@pytest.mark.parametrize("layout", ["shared", "pools", "split"])
@pytest.mark.parametrize("operation", ["bind", "claim"])
def test_local_cancel_while_waiting_for_final_witness(
    queue_redis, business, witness, monkeypatch, layout, operation,
):
    from strider.control.seed_stream import RecoverySeedStream

    port = queue_redis.connection_pool.connection_kwargs["port"]
    with redis.Redis(host="localhost", port=port) as peer:
        db = {"shared": queue_redis, "pools": peer, "split": business}[layout]
        runs = with_history(queue_redis, uuid4().hex, witness, None)
        active = start(runs, db)
        key = runs.store._witness.prefix + active.seed_generation
        require = RecoverySeedStream._require_position
        original = runs.store._witness.at_position
        cancelled = []

        def intercept(stream, head):
            def late(*args):
                result = original(*args)
                stream.cancel()
                cancelled.append(result)
                return result
            with monkeypatch.context() as patch:
                patch.setattr(runs.store._witness, "at_position", late)
                require(stream, head)

        if operation == "bind":
            q = RedisLeaseQueue("demo:" + active.run_context.runtime_run_id, redis_client=db)
            prior = db.get(q.key_seed_owner)
            monkeypatch.setattr(RecoverySeedStream, "_require_position", intercept)
            with pytest.raises(control.RecoveryRejectedError):
                with stream_for(runs, active, [], business=db):
                    pytest.fail("取消后不能完成绑定")
            assert db.get(q.key_seed_owner) == prior
        else:
            with stream_for(runs, active, [], business=db) as (_, q):
                cursor = q._witness_cursor()
                monkeypatch.setattr(RecoverySeedStream, "_require_position", intercept)
                with pytest.raises(control.RecoveryRejectedError):
                    q.claim("late")
                assert not db.hlen(q.key_lease) and db.zcard(q.key_ready) == 1
                assert witness.hmget(key, "cursor", "pending") == [cursor, ""]
        assert cancelled == [True]


def test_business_reconnect_after_watch_cannot_consume_a_lease(queue_redis, business, witness, monkeypatch):
    runs = with_history(queue_redis, uuid4().hex, witness, None)
    active = start(runs, business)
    key = runs.store._witness.prefix + active.seed_generation
    with stream_for(runs, active, [], business=business) as (_, queue):
        cursor = queue._witness_cursor()
        watch = redis_lease.WatchedCommit.extend
        changed = []

        def reconnect(watched, pipe, *keys):
            result = watch(watched, pipe, *keys)
            if queue.key_seed_owner in keys and not changed:
                pipe.connection.disconnect()
                business.set(queue.key_seed_owner, business.get(queue.key_seed_owner))
                changed.append(True)
            return result

        with monkeypatch.context() as patch:
            patch.setattr(redis_lease.WatchedCommit, "extend", reconnect)
            with pytest.raises(control.RecoveryRejectedError, match="监视期间提交连接已改变"):
                queue.claim("lost-watch")
        assert changed and not business.hlen(queue.key_lease)
        assert witness.hmget(key, "cursor", "pending") == [cursor, ""]
        assert queue.claim("next")



@pytest.mark.parametrize("stage", ["extend", "retry", "unwatch"])
def test_single_pool_watch_failure_refunds_unsent_reservation(queue_redis, witness, monkeypatch, stage):
    port = queue_redis.connection_pool.connection_kwargs["port"]
    with redis.Redis(host="127.0.0.1", port=port, max_connections=1) as db:
        runs = with_history(db, uuid4().hex, witness, None)
        active = start(runs, db)
        key = runs.store._witness.prefix + active.seed_generation
        with stream_for(runs, active, [], business=db) as (_, queue):
            cursor = queue._witness_cursor()
            run_key = runs.store._run_key(active.run_id)
            extend = redis_lease.WatchedCommit.extend
            changed = []

            def redirect(self, pipe, *keys):
                if pipe.connection_pool is db.connection_pool:
                    if stage == "unwatch" and run_key in keys:
                        extend(self, pipe, *keys)
                        changed.append("rejected")
                        connection = pipe.connection
                        send = connection.send_command

                        def timeout(command, *args, **kwargs):
                            if command == "UNWATCH":
                                raise redis.TimeoutError("清理监视超时")
                            return send(command, *args, **kwargs)

                        patch.setattr(connection, "send_command", timeout)
                        raise control.RecoveryRejectedError("派发前拒绝")
                    if (stage == "extend" and run_key in keys
                            or stage == "retry" and queue.key_seed_owner in keys and changed):
                        pipe.immediate_execute_command("SELECT", 5)
                        changed.append("redirect")
                    elif stage == "retry" and run_key in keys:
                        extend(self, pipe, *keys)
                        queue_redis.set(run_key, queue_redis.get(run_key))
                        changed.append("abort")
                        return
                return extend(self, pipe, *keys)

            with monkeypatch.context() as patch:
                patch.setattr(redis_lease.WatchedCommit, "extend", redirect)
                with pytest.raises(control.RecoveryRejectedError):
                    queue.claim("unsent")
            assert changed == {"retry": ["abort", "redirect"], "extend": ["redirect"], "unwatch": ["rejected"]}[stage]
            assert witness.hmget(key, "cursor", "pending") == [cursor, ""]
            assert int(db.client_info()["db"]) == 0 and not db.hlen(queue.key_lease)
            assert queue.claim("next")


def test_single_witness_pool_releases_rejected_watch(queue_redis, business, witness, monkeypatch):
    path = witness.connection_pool.connection_kwargs["path"]
    with redis.Redis(unix_socket_path=path, decode_responses=True, max_connections=1) as client:
        runs = with_history(queue_redis, uuid4().hex, client, None)
        active = start(runs, business)
        guard = runs.store._witness
        key = guard.prefix + active.seed_generation
        head = witness.hget(key, "head")
        send = redis.connection.UnixDomainSocketConnection.send_command

        def timeout(conn, command, *args, **kwargs):
            if conn.path == path and command == "UNWATCH":
                raise redis.TimeoutError("清理监视超时")
            return send(conn, command, *args, **kwargs)

        with monkeypatch.context() as patch:
            patch.setattr(redis.connection.UnixDomainSocketConnection, "send_command", timeout)
            assert not guard.at_position(active.seed_generation, "0" * 40)
        assert guard.at_position(active.seed_generation, head)
