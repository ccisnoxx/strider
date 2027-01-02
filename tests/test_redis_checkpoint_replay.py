"""接续许可的签发、换代、双库回放和跨库停止。只使用测试独占的 Redis。"""

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from uuid import uuid4

import pytest

from strider import control
from strider.queue import RedisLeaseQueue
from test_control_create_once import service
from test_control_recovery import activate, create, fail_after_activation, root_request, stream_for
from test_control_recovery import runs  # noqa: F401
from test_cross_redis_authority import business  # noqa: F401
from test_diagnostics_inventory import local_redis
from test_redis_continuity import frozen_ack, interrupted, pinned
from test_review3_stage1_queue import queue_redis  # noqa: F401


@pytest.mark.parametrize("rollback", ["same_id", "fork", "downgrade"])
def test_only_latest_freeze_may_publish(runs, business, rollback):
    prior, q = interrupted(runs, business)
    successor = uuid4().hex
    token = runs.store.freeze_recovery_checkpoint(prior, successor, q)
    selected = successor if rollback == "same_id" else uuid4().hex
    current = runs.store.freeze_recovery_checkpoint(prior, selected, q)
    with pytest.raises(control.RecoveryRejectedError):
        if rollback == "downgrade":
            create(runs, successor, prior)
        else:
            pinned(runs, prior, successor, q, token)
    assert not runs.get_run(successor) and not runs.get_run(prior).successor_run_id
    assert pinned(runs, prior, selected, q, current).created
    assert not pinned(runs, prior, selected, q, current).created
    assert runs.command_queue.stats().pending == 1


@pytest.mark.parametrize("successor", ["bad_e12", " bad", "a" * 65])
def test_invalid_successor_cannot_freeze(runs, business, successor):
    prior, q = interrupted(runs, business)
    before = business.get(q.key_seed_owner)
    with pytest.raises(control.RecoveryRejectedError):
        runs.store.freeze_recovery_checkpoint(prior, successor, q)
    assert business.get(q.key_seed_owner) == before


@pytest.mark.parametrize("mode", ["mutate", "aba", "reissue"])
def test_validate_through_publish_callback(runs, business, mode):
    prior, q = interrupted(runs, business)
    successor = uuid4().hex
    token = runs.store.freeze_recovery_checkpoint(prior, successor, q)

    def race():
        if mode == "reissue":
            runs.store.freeze_recovery_checkpoint(prior, uuid4().hex, q)
            return
        business.zincrby(q.key_ready, 1, "a")
        if mode == "aba":
            business.zincrby(q.key_ready, -1, "a")

    with pytest.raises(control.RecoveryRejectedError):
        pinned(runs, prior, successor, q, token, before_publish=race)
    assert runs.command_queue.stats().pending == 0
    assert runs.store.lookup_creation(successor) is None


def test_freeze_fences_outstanding_grants(runs, business):
    rid, successor = uuid4().hex, uuid4().hex
    active = activate(runs, create(runs, rid).record)
    with stream_for(runs, active, [], business=business) as (executor, q):
        assert executor.recovery_stream.enqueue(root_request(), 2)
        delayed = frozen_ack(q)
    fail_after_activation(runs, active)
    token = runs.store.freeze_recovery_checkpoint(rid, successor, q)
    with pytest.raises(control.RecoveryRejectedError):
        delayed.claim("late")
    assert pinned(runs, rid, successor, q, token).created


@pytest.mark.parametrize("action", ["claim", "ack", "renew", "child", "publish"])
def test_stop_fences_inflight_business_writes_without_worker_reply(runs, business, action, monkeypatch):
    rid = uuid4().hex
    active = activate(runs, create(runs, rid).record)
    with stream_for(runs, active, [], business=business) as (executor, q):
        seed = executor.recovery_stream
        assert seed.enqueue(root_request(), 2)
        if action not in ("claim", "publish"):
            lease, = q.claim("first")
        delayed = frozen_ack(q)

        def stop():
            assert runs.stop_run(rid, recovery_queue=q).status == control.RunStatus.STOPPING

        if action == "publish":
            send = q._script_enqueue

            def race(**kwargs):
                stop()
                return send(**kwargs)

            monkeypatch.setattr(q, "_script_enqueue", race)
            with pytest.raises(control.RecoveryRejectedError):
                seed.enqueue(root_request("b"), 2)
            assert not business.hexists(q.key_payload, "b")
            return
        stop()
        if action == "claim":
            with pytest.raises(control.RecoveryRejectedError):
                delayed.claim("late")
        elif action == "child":
            assert not delayed.enqueue_child_with_progress("a", "child", "{}", lease_token=lease.lease_token)
        else:
            assert not getattr(delayed, action)("a", lease.lease_token)
        assert not business.zcard(q.key_completed)


@pytest.fixture(scope="module")
def witness(tmp_path_factory):
    with local_redis(tmp_path_factory.mktemp("witness")) as client:
        yield client


def guarded(client, namespace, witness):
    return control.RunService(
        control.RedisRunStore(client, namespace, recovery_witness=witness),
        control.RedisCommandQueue(client, namespace),
        max_active_runs=1,
    )


def snapshot(client, prefix):
    """保存测试命名空间的全部数据，不重启实例，不改变主从角色。"""
    import redis

    def binary():
        kwargs = client.connection_pool.connection_kwargs
        if kwargs.get("path"):
            return redis.Redis(unix_socket_path=kwargs["path"])
        return redis.Redis(host=kwargs["host"], port=kwargs["port"], db=kwargs.get("db", 0))

    with binary() as c:
        data = {k: c.dump(k) for k in c.scan_iter(prefix + ":*")}
        assert data

    def restore():
        with binary() as c, c.pipeline() as txn:
            for key in c.scan_iter(prefix + ":*"):
                txn.delete(key)
            for key, value in data.items():
                txn.restore(key, 0, value)
            txn.execute()

    return restore


@pytest.mark.parametrize("state", ["issued", "published", "claimed"])
def test_two_databases_rewound_together_do_not_reopen_spent_permit(queue_redis, business, witness, state):
    ns = uuid4().hex
    runs = guarded(queue_redis, ns, witness)
    prior, q = interrupted(runs, business)
    successor = uuid4().hex
    token = runs.store.freeze_recovery_checkpoint(prior, successor, q)

    def claim():
        assert runs.store.claim_owner(successor, "sup", "host", 30, activation_token="current")[1]
        cmd = runs.command_queue.consume()
        assert cmd.run_id == successor and runs.command_queue.ack(cmd.command_id, receipt_token=cmd.receipt_token)

    def confirm():
        return runs.store.confirm_worker_activation(
            successor, "sup", 1, pid=123, process_birth_time=1.0,
            activation_token="current", owner_lease_seconds=30, execution_ref="pid:123",
        )

    if state != "issued":
        assert pinned(runs, prior, successor, q, token).created
    if state == "claimed":
        claim()
    rewind_control = snapshot(queue_redis, runs.store._prefix)
    rewind_business = snapshot(business, f"sq:{{{q.queue_id}}}")
    if state == "issued":
        assert pinned(runs, prior, successor, q, token).created
    if state != "claimed":
        claim()
    active, ok = confirm()
    assert ok
    with stream_for(runs, active, [], business=business) as (executor, _):
        assert executor.recovery_stream.enqueue(root_request("b"), 2)
    rewind_control()
    rewind_business()
    runs = guarded(queue_redis, ns, witness)
    if state == "issued":
        with pytest.raises(control.RunCreationUnconfirmedError):
            pinned(runs, prior, successor, q, token)
        with pytest.raises(control.RecoveryRejectedError):
            runs.store.freeze_recovery_checkpoint(prior, uuid4().hex, q)
        with pytest.raises(control.RecoveryRejectedError):
            create(runs, uuid4().hex, prior)
        assert not runs.get_run(successor) and not runs.command_queue.stats().pending
    else:
        if state == "published":
            claim()
        assert not confirm()[1]
    assert business.zrange(q.key_ready, 0, -1) == ["a"]


@pytest.mark.parametrize("source", ["control", "business"])
def test_witness_disallows_reusing_one_of_the_two_databases(queue_redis, business, source):
    runs = guarded(queue_redis, uuid4().hex, queue_redis if source == "control" else business)
    prior, q = interrupted(runs, business)
    stamp = business.get(q.key_seed_owner)
    with pytest.raises(control.RecoveryRejectedError):
        runs.store.freeze_recovery_checkpoint(prior, uuid4().hex, q)
    assert stamp == business.get(q.key_seed_owner)


def test_witness_is_required_through_activation_and_next_generation(queue_redis, business, witness):
    ns = uuid4().hex
    runs = guarded(queue_redis, ns, witness)
    other = service(queue_redis, ns)
    prior, q = interrupted(runs, business)
    successor = uuid4().hex
    token = runs.store.freeze_recovery_checkpoint(prior, successor, q)
    with pytest.raises(control.RecoveryRejectedError):
        other.store.freeze_recovery_checkpoint(prior, uuid4().hex, q)
    with pytest.raises(control.RecoveryRejectedError):
        pinned(other, prior, successor, q, token)
    active = activate(runs, pinned(runs, prior, successor, q, token).record)
    with stream_for(runs, active, [], business=business):
        pass
    fail_after_activation(runs, active)
    next_id = uuid4().hex
    with pytest.raises(control.RecoveryRejectedError):
        other.store.freeze_recovery_checkpoint(successor, next_id, q)
    second = runs.store.freeze_recovery_checkpoint(successor, next_id, q)
    next_run = activate(runs, pinned(runs, successor, next_id, q, second).record)
    with stream_for(runs, next_run, [], business=business) as (executor, _):
        assert executor.recovery_stream.enqueue(root_request("b"), 2)
    assert not pinned(runs, prior, successor, q, token).created


@pytest.mark.parametrize("response", ["before", "after", "quota"])
def test_external_spend_distinguishes_ambiguous_publication_and_definite_rejection(
    queue_redis, business, witness, monkeypatch, response,
):
    from strider.control import store

    runs = guarded(queue_redis, uuid4().hex, witness)
    prior, q = interrupted(runs, business)
    successor = uuid4().hex
    token = runs.store.freeze_recovery_checkpoint(prior, successor, q)
    commit = store._commit_queued

    def lose(pipe, on_dispatch):
        if response == "after":
            commit(pipe, on_dispatch)
        else:
            on_dispatch()
        raise ConnectionError("lost publish result")

    if response == "quota":
        runs.max_active_runs = 0
        with pytest.raises(control.QuotaExceededError):
            pinned(runs, prior, successor, q, token)
        runs.max_active_runs = 1
    else:
        with monkeypatch.context() as m:
            m.setattr(store, "_commit_queued", lose)
            with pytest.raises(control.RunCreationUnconfirmedError):
                pinned(runs, prior, successor, q, token)
    if response == "before":
        with pytest.raises(control.RunCreationUnconfirmedError):
            pinned(runs, prior, successor, q, token)
        assert not runs.get_run(successor) and not runs.command_queue.stats().pending
    else:
        assert pinned(runs, prior, successor, q, token).created == (response == "quota")
        assert runs.command_queue.stats().pending == 1


@pytest.mark.parametrize("external", [False, True])
def test_concurrent_checkpoint_rotation_has_one_winner(queue_redis, business, witness, monkeypatch, external):
    runs = guarded(queue_redis, uuid4().hex, witness if external else None)
    prior, q = interrupted(runs, business)
    original = runs.store._recovery_snapshot
    gate = Barrier(2)

    def race(*args, **kwargs):
        result = original(*args, **kwargs)
        gate.wait(timeout=5)
        return result

    def issue(rid):
        try:
            return rid, runs.store.freeze_recovery_checkpoint(prior, rid, q)
        except control.RecoveryRejectedError:
            return None

    # 先封住前序，使并发冻结都能完成只读核验，再竞争最后的签发。
    runs.store.freeze_recovery_checkpoint(prior, uuid4().hex, q)
    with monkeypatch.context() as m, ThreadPoolExecutor(max_workers=2) as pool:
        m.setattr(runs.store, "_recovery_snapshot", race)
        results = list(pool.map(issue, [uuid4().hex, uuid4().hex]))
    (rid, token), = [r for r in results if r]
    assert pinned(runs, prior, rid, q, token).created
    assert runs.command_queue.stats().pending == 1


def test_stopping_retries_revocation_without_another_stop_command(runs, business, monkeypatch):
    rid = uuid4().hex
    active = activate(runs, create(runs, rid).record)
    with stream_for(runs, active, [], business=business) as (executor, q):
        assert executor.recovery_stream.enqueue(root_request(), 2)
        late = frozen_ack(q)

        def disconnect(*args, **kwargs):
            raise ConnectionError("business offline")

        with monkeypatch.context() as m:
            m.setattr(q, "_revoke_recovery_owner", disconnect)
            with pytest.raises(ConnectionError):
                runs.stop_run(rid, recovery_queue=q)
        assert runs.get_run(rid).status == control.RunStatus.STOPPING
        assert runs.command_queue.stats().pending == 1
        runs.stop_run(rid, recovery_queue=q)
        assert runs.command_queue.stats().pending == 1
        with pytest.raises(control.RecoveryRejectedError):
            late.claim("stale")


@pytest.mark.parametrize("replace", ["empty", "cleared"])
def test_switching_witness_cannot_fork_authority(queue_redis, business, witness, tmp_path, replace):
    ns = uuid4().hex
    runs = guarded(queue_redis, ns, witness)
    prior, q = interrupted(runs, business)
    successor = uuid4().hex
    token = runs.store.freeze_recovery_checkpoint(prior, successor, q)
    with local_redis(tmp_path) as other:
        target = other
        if replace == "cleared":
            generation = runs.get_run(prior).seed_generation
            assert witness.delete(f"sc:{{{ns}}}:recovery:{generation}") == 1
            target = witness
        with pytest.raises(control.RecoveryRejectedError):
            guarded(queue_redis, ns, target).store.freeze_recovery_checkpoint(prior, uuid4().hex, q)
    if replace == "empty":
        assert pinned(runs, prior, successor, q, token).created
    else:
        with pytest.raises(control.RunCreationUnconfirmedError):
            pinned(runs, prior, successor, q, token)


def test_retry_stop_after_exit_fences_old_grant_only(runs, business, monkeypatch):
    rid = uuid4().hex
    active = activate(runs, create(runs, rid).record)
    with stream_for(runs, active, [], business=business) as (executor, q):
        assert executor.recovery_stream.enqueue(root_request(), 2)
        late = frozen_ack(q)

        def failed(*args, **kwargs):
            raise ConnectionError("lost cancellation")

        with monkeypatch.context() as m:
            m.setattr(q, "_revoke_recovery_owner", failed)
            with pytest.raises(ConnectionError):
                runs.stop_run(rid, recovery_queue=q)
        fail_after_activation(runs, active)
        runs.stop_run(rid, recovery_queue=q)
        with pytest.raises(control.RecoveryRejectedError):
            late.claim("after-exit")
        cmd = runs.command_queue.consume()
        assert cmd.action == "stop" and runs.command_queue.ack(cmd.command_id, receipt_token=cmd.receipt_token)
    current = activate(runs, create(runs, uuid4().hex, rid).record)
    with stream_for(runs, current, [], business=business) as (_, successor):
        runs.stop_run(rid, recovery_queue=q)
        assert successor.claim("current")


def test_wrong_queue_never_stops_active_run(runs, business):
    rid = uuid4().hex
    activate(runs, create(runs, rid).record)
    with pytest.raises(control.RecoveryRejectedError):
        runs.stop_run(rid, recovery_queue=RedisLeaseQueue("other:" + rid, redis_client=business))
    assert runs.get_run(rid).status == control.RunStatus.RUNNING


@pytest.mark.parametrize("error", ["before", "after"])
def test_first_unconfirmed_binding_can_start_a_verified_chain(runs, business, monkeypatch, error):
    rid, successor = uuid4().hex, uuid4().hex
    active = activate(runs, create(runs, rid).record)
    bind = RedisLeaseQueue._bind_recovery_owner

    def lose(*args, **kwargs):
        if error == "after":
            bind(*args, **kwargs)
        raise ConnectionError("no bind reply")

    with monkeypatch.context() as m:
        m.setattr(RedisLeaseQueue, "_bind_recovery_owner", lose)
        with pytest.raises(ConnectionError):
            with stream_for(runs, active, [], business=business):
                pytest.fail("绑定响应丢失")
    fail_after_activation(runs, active)
    q = RedisLeaseQueue("demo:" + rid, redis_client=business)
    token = runs.store.freeze_recovery_checkpoint(rid, successor, q)
    current = activate(runs, pinned(runs, rid, successor, q, token).record)
    with stream_for(runs, current, [], business=business) as (executor, _):
        assert executor.recovery_stream.enqueue(root_request(), 2)


def test_expired_pre_activation_does_not_spend_the_next_attempt(queue_redis, business, witness):
    from test_cross_redis_authority import expire

    runs = guarded(queue_redis, uuid4().hex, witness)
    prior, q = interrupted(runs, business)
    successor = uuid4().hex
    token = runs.store.freeze_recovery_checkpoint(prior, successor, q)
    assert pinned(runs, prior, successor, q, token).created
    store = runs.store
    assert store.claim_owner(successor, "sup", "host", 30, activation_token="expired")[1]
    expire(store, successor)
    assert not store.confirm_worker_activation(
        successor, "sup", 1, pid=123, process_birth_time=1.0,
        activation_token="expired", owner_lease_seconds=30, execution_ref="pid:123",
    )[1]
    assert store.claim_owner(
        successor, "sup", "host", 30, activation_token="current", allow_expired_takeover=True,
    )[1]
    args = dict(pid=123, process_birth_time=1.0, activation_token="current", owner_lease_seconds=30,
                execution_ref="pid:123")
    assert not service(queue_redis, store.namespace).store.confirm_worker_activation(successor, "sup", 2, **args)[1]
    assert store.confirm_worker_activation(successor, "sup", 2, **args)[1]


def test_stop_while_revalidating_inventory_cannot_bind(runs, business, monkeypatch):
    from strider.exact_view import ExactView

    prior, q = interrupted(runs, business)
    successor = uuid4().hex
    token = runs.store.freeze_recovery_checkpoint(prior, successor, q)
    active = activate(runs, pinned(runs, prior, successor, q, token).record)
    original = business.get(q.key_seed_owner)
    read = ExactView.read

    def stop(*args, **kwargs):
        page = read(*args, **kwargs)
        if page.complete:
            runs.stop_run(successor)
        return page

    monkeypatch.setattr(ExactView, "read", stop)
    with pytest.raises(control.RecoveryRejectedError):
        with stream_for(runs, active, [], business=business):
            pytest.fail("STOP 已在绑定核验完成前可见")
    assert business.get(q.key_seed_owner) == original


def test_concurrent_witnessed_publication_spends_permit_once(queue_redis, business, witness):
    runs = guarded(queue_redis, uuid4().hex, witness)
    prior, q = interrupted(runs, business)
    successor = uuid4().hex
    token = runs.store.freeze_recovery_checkpoint(prior, successor, q)
    gate = Barrier(2)

    def publish(_):
        try:
            return pinned(runs, prior, successor, q, token, before_publish=lambda: gate.wait(timeout=5)).created
        except control.RunCreationUnconfirmedError:
            return None

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(publish, range(2)))
    assert results.count(True) == 1
    assert not pinned(runs, prior, successor, q, token).created
    assert runs.command_queue.stats().pending == 1


@pytest.mark.parametrize("fault", ["takeover", "not_sent", "reply_lost"])
def test_witness_activation_refunds_only_a_definite_rejection(queue_redis, business, witness, monkeypatch, fault):
    from test_cross_redis_authority import expire

    runs = guarded(queue_redis, uuid4().hex, witness)
    prior, q = interrupted(runs, business)
    rid = uuid4().hex
    token = runs.store.freeze_recovery_checkpoint(prior, rid, q)
    assert pinned(runs, prior, rid, q, token).created
    store = runs.store
    assert store.claim_owner(rid, "sup", "host", 30, activation_token="one")[1]
    original = store._script_confirm_activation
    before = snapshot(queue_redis, store._prefix)

    def takeover():
        expire(store, rid)
        assert store.claim_owner(rid, "sup", "host", 30, activation_token="two", allow_expired_takeover=True)[1]

    def race(*, keys, args, **kwargs):
        if args[-1] != token:
            return original(keys=keys, args=args, **kwargs)
        if fault == "takeover":
            takeover()
            return original(keys=keys, args=args, **kwargs)
        if fault == "reply_lost":
            original(keys=keys, args=args, **kwargs)
            assert kwargs["client"].execute()[0][0] == b"confirmed"
        raise ConnectionError("activation result unknown")

    def confirm(epoch, activation):
        return store.confirm_worker_activation(
            rid, "sup", epoch, pid=123, process_birth_time=1.0,
            activation_token=activation, owner_lease_seconds=30, execution_ref="pid:123",
        )[1]

    refunds = []
    reserve = store._witness.activate

    def capture(*args):
        refund = reserve(*args)
        refunds.append(refund)
        return refund

    with monkeypatch.context() as m:
        m.setattr(store._witness, "activate", capture)
        m.setattr(store, "_script_confirm_activation", race)
        if fault == "takeover":
            assert not confirm(1, "one")
        else:
            with pytest.raises(ConnectionError):
                confirm(1, "one")
            before()
            takeover()
    assert confirm(2, "two") == (fault == "takeover")

    if fault == "takeover":
        # 旧代的退还请求晚于新代激活到达，不能再开放相同的许可。
        with pytest.raises(control.RecoveryRejectedError):
            refunds[0]()
        before()
        takeover()
        assert not confirm(2, "two")
