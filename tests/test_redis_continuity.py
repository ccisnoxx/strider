"""真实 Redis 保持进程不变，回放历史数据或重新提升原主。"""

import json
from uuid import uuid4

import pytest

from strider import control
from strider.diagnostics import InventoryUnavailable, queue_inventory
from strider.exact_view import SeedPrefix, exact_view
from test_console_exact_view import consume
from strider.queue import RedisLeaseQueue
from test_control_create_once import service
from test_control_recovery import PLAN, activate, create, fail_after_activation, root_request, stream_for
from test_control_recovery import runs  # noqa: F401
from test_cooperative_acks import group_members, sealed_records
from test_cross_redis_authority import business  # noqa: F401
from test_diagnostics_inventory import local_redis
from test_redis_failover import EMPTY, proof
from test_review3_stage1_queue import queue_redis  # noqa: F401


def repromote(client, primary):
    process = client.info("server")["run_id"]
    old = client.info("replication")["master_replid"]
    # 独占实例先降为从库再提升，在全量同步覆盖旧数据前切回。
    with client.pipeline(transaction=False) as pipe:
        pipe.replicaof("127.0.0.1", primary.connection_pool.connection_kwargs["port"])
        pipe.replicaof("NO", "ONE")
        pipe.execute()
    role = client.info("replication")
    assert role["role"] == "master" and role["master_replid"] != old
    assert client.info("server")["run_id"] == process


def frozen_ack(q):
    captured = q._worker_grant()
    old = RedisLeaseQueue(q.queue_id, redis_client=q.get_shared_redis_client())
    old._bind_cooperation(lambda: captured, None)
    return old


@pytest.mark.parametrize("side", ["control", "business", "both"])
def test_original_primary_promotion_expires_execution(queue_redis, tmp_path, business, side):
    rid = uuid4().hex
    with local_redis(tmp_path) as ctl:
        runs = service(ctl, rid)
        active = activate(runs, create(runs, rid).record)
        with stream_for(runs, active, [], business=business) as (executor, q):
            assert executor.recovery_stream.enqueue(root_request(), 2)
            lease, = q.claim("first")
            old = frozen_ack(q)
            if side != "business":
                repromote(ctl, queue_redis)
                assert not runs.store.record_worker_heartbeat(rid, activation_token="current", owner_epoch=1)
            if side != "control":
                repromote(business, queue_redis)
                assert not old.ack("a", lease.lease_token)
            assert business.hexists(q.key_lease, "a")
            with pytest.raises(ValueError):
                executor.recovery_stream.enqueue(root_request("b"), 2)
        fail_after_activation(runs, active)
        resumed = activate(runs, create(runs, uuid4().hex, rid).record)
        with stream_for(runs, resumed, [], business=business) as (executor, queue):
            assert executor.recovery_stream.enqueue(root_request("b"), 2)
            executor.recovery_stream.finish()
            assert business.hget(queue.key_seed_proofs, "count") == "2"


@pytest.mark.parametrize("sealed", [True, False])
def test_group_cannot_trust_old_primary_after_repromotion(queue_redis, tmp_path, sealed):
    with local_redis(tmp_path) as c, group_members(c, 0 if sealed else 1) as (group, a, b):
        if sealed:
            rows = sealed_records(a, b)
            seal = rows[0].terminal_receipt["run_result"]["cooperation_seal"]
        else:
            lease, = a.queue.claim("w")
            old = frozen_ack(a.queue)
        repromote(c, queue_redis)
        if sealed:
            assert "cooperative_acks" not in queue_inventory(a.queue)
            assert group.settle(rows) is None
            assert group.settle(rows, expected_cooperation_seal=seal).succeeded == 0
        else:
            assert not old.ack(lease.request_id, lease.lease_token)
            assert not a.store.record_worker_heartbeat("seeder", activation_token="current", owner_epoch=1)


@pytest.mark.parametrize("rollback", ["owner", "owner_and_control"])
def test_rollback_of_revoked_owner_cannot_revive_inflight_grant(runs, business, rollback):
    rid = uuid4().hex
    active = activate(runs, create(runs, rid).record)
    with stream_for(runs, active, [], business=business) as (executor, q):
        seed = executor.recovery_stream
        assert seed.enqueue(root_request(), 2)
        lease, = q.claim("old")
        old = frozen_ack(q)
        key, c = runs.store._run_key(rid), runs.store.redis_client
        before, owner = c.get(key), business.get(q.key_seed_owner)
        seed.abort()
        business.set(q.key_seed_owner, owner)
        if rollback == "owner_and_control":
            c.set(key, before)
        assert not old.ack("a", lease.lease_token)
        assert not old.renew("a", lease.lease_token)
        assert business.hexists(q.key_lease, "a") and not business.hlen(q.key_run_results)


@pytest.mark.parametrize("side", ["control", "business", "both"])
def test_in_place_rewind_below_live_stream_prefix(runs, business, side):
    rid = uuid4().hex
    active = activate(runs, create(runs, rid).record)
    with stream_for(runs, active, [], business=business) as (executor, q):
        seed = executor.recovery_stream
        assert seed.enqueue(root_request(), 2)
        key, c = runs.store._run_key(rid), runs.store.redis_client
        prior = c.get(key)
        tips = c.hgetall(runs.store._seed_counts_key)
        initial = business.hgetall(q.key_seed_proofs)
        assert seed.enqueue(root_request("b"), 2)
        if side != "business":
            c.set(key, prior)
            if side == "both":
                c.hset(runs.store._seed_counts_key, mapping=tips)
        if side != "control":
            business.delete(q.key_seed_proofs)
            business.hset(q.key_seed_proofs, mapping=initial)
            business.zrem(q.key_ready, "b")
            business.hdel(q.key_payload, "b")
            business.hdel(q.key_meta, "b")
        with pytest.raises(ValueError):
            q.claim("old")
        assert not business.hlen(q.key_lease)


@pytest.mark.parametrize("action", ["heartbeat", "claim", "renew"])
def test_control_record_rollback_after_stop_cannot_override_status_index(runs, business, action):
    rid = uuid4().hex
    active = activate(runs, create(runs, rid).record)
    with stream_for(runs, active, [], business=business) as (executor, q):
        assert executor.recovery_stream.enqueue(root_request(), 2)
        store = runs.store
        key, c = store._run_key(rid), store.redis_client
        before = c.get(key)
        runs.stop_run(rid)
        c.set(key, before)
        if action == "heartbeat":
            assert not store.record_worker_heartbeat(rid, activation_token="current", owner_epoch=1)
        elif action == "claim":
            with pytest.raises(ValueError):
                q.claim("after-stop")
        else:
            row, ok = store.renew_owner(rid, "sup", 1, 30)
            assert ok and row.status == control.RunStatus.STOPPING
        assert c.sismember(store._status_keys[control.RunStatus.STOPPING], rid)
        assert not c.sismember(store._status_keys[control.RunStatus.RUNNING], rid)


@pytest.mark.parametrize("conflict", [False, True])
def test_late_file_cannot_sign_success_after_in_place_stop_rollback(runs, business, conflict):
    rid = uuid4().hex
    active = activate(runs, create(runs, rid, plan=EMPTY).record)
    with stream_for(runs, active, [], business=business) as (executor, q):
        executor.recovery_stream.finish()
        store = runs.store
        key, c = store._run_key(rid), store.redis_client
        before = c.get(key)
        runs.stop_run(rid)
        c.set(key, before)
        if conflict:
            c.sadd(store._status_keys[control.RunStatus.RUNNING], rid)
        late = dict(run_id=rid, status="succeeded", exit_code=0, owner_epoch=1)
        row, ok = store.record_exit_proof(proof(store, rid), receipt=late)
        assert ok and row.exit_proof and not row.terminal_receipt
        row, _ = store.release_owner(rid, "sup", 1, final_status=control.RunStatus.SUCCEEDED, exit_code=0)
        assert row.status != control.RunStatus.SUCCEEDED


def test_control_rewind_cannot_fork_already_bound_predecessor(runs, business):
    rid, first, other = uuid4().hex, uuid4().hex, uuid4().hex
    active = activate(runs, create(runs, rid).record)
    with stream_for(runs, active, [], business=business):
        pass
    fail_after_activation(runs, active)
    key, c = runs.store._run_key(rid), runs.store.redis_client
    prior = c.get(key)
    choice = activate(runs, create(runs, first, rid).record)
    fail_after_activation(runs, choice)
    c.set(key, prior)
    with pytest.raises(control.RecoveryRejectedError):
        create(runs, other, rid)
    assert not runs.get_run(other) and runs.command_queue.stats().pending == 0
    assert not create(runs, first, rid).created


def test_substituted_confirmed_position_must_not_become_a_checkpoint(runs, business):
    rid = uuid4().hex
    active = activate(runs, create(runs, rid).record)
    with stream_for(runs, active, [], business=business) as (executor, q):
        assert executor.recovery_stream.enqueue(root_request(), 2)
        lease, = q.claim("first")
        assert q.ack("a", lease.lease_token)
    fail_after_activation(runs, active)
    row = json.loads(business.hget(q.key_seed_proofs, "0"))
    row[1] = "d" * 64
    business.hset(q.key_seed_proofs, "0", json.dumps(row))
    second = activate(runs, create(runs, uuid4().hex, rid).record)
    with pytest.raises(ValueError):
        with stream_for(runs, second, [], business=business):
            pytest.fail("已确认的正文身份已被替换")


@pytest.mark.parametrize("change", ["promote", "revoke", "none"])
def test_exact_view_validates_bound_seed_and_primary(runs, queue_redis, business, change):
    rid = uuid4().hex
    active = activate(runs, create(runs, rid).record)
    with stream_for(runs, active, [], business=business) as (executor, q):
        seed = executor.recovery_stream
        assert seed.enqueue(root_request(), 2)
        prefix = SeedPrefix(seed.generation, seed.dataset, 1)
        with exact_view(rid, queue=q, seed_prefix=prefix, send_keys=()) as view:
            rows, seal = consume(view)
            assert len(rows) == 2 and seal
            view.verify_send()
            if change == "none":
                view.verify_send()
                return
            if change == "promote":
                repromote(business, queue_redis)
            else:
                seed.abort()
            with pytest.raises(InventoryUnavailable):
                view.verify_send()


def pinned(runs, prior, successor, q, checkpoint, **kwargs):
    return runs.create_run_once(
        successor, "demo", {}, "d", PLAN, prior, recovery_queue=q,
        expected_recovery_checkpoint=checkpoint, **kwargs,
    )


def interrupted(runs, business):
    rid = uuid4().hex
    active = activate(runs, create(runs, rid).record)
    with stream_for(runs, active, [], business=business) as (executor, q):
        assert executor.recovery_stream.enqueue(root_request(), 2)
    fail_after_activation(runs, active)
    return rid, q


@pytest.mark.parametrize("split", [False, True])
@pytest.mark.parametrize("change", ["none", "body", "control", "fork", "both", "pin"])
def test_external_checkpoint_prevents_divergent_recovery(runs, business, split, change):
    c = runs.store.redis_client
    db = business if split else c
    prior, q = interrupted(runs, db)
    successor = uuid4().hex
    key = runs.store._run_key(prior)
    original = c.get(key)
    snapshot = db.hgetall(q.key_meta)
    if change == "both":
        # 两份旧值都结构完好。冻结后分别回退，run_id、数量、dataset 和 generation 均不变。
        runs.store.transition(prior, expected_statuses=None, updater=lambda row: setattr(row, "error", "observed"))
        meta = json.loads(db.hget(q.key_meta, "a"))
        db.hset(q.key_meta, "a", json.dumps(dict(meta, generation=uuid4().hex)))
    token = runs.store.freeze_recovery_checkpoint(prior, successor, q)
    if change == "none":
        choice = pinned(runs, prior, successor, q, token)
        assert choice.created and not pinned(runs, prior, successor, q, token).created
        active = activate(runs, choice.record)
        with stream_for(runs, active, [], business=db) as (executor, _):
            assert executor.recovery_stream.enqueue(root_request("b"), 2)
            executor.recovery_stream.finish()
        assert not pinned(runs, prior, successor, q, token).created
        with pytest.raises(control.RunIdentityConflictError):
            create(runs, successor, prior)
        fail_after_activation(runs, active)
        with pytest.raises(control.RecoveryRejectedError):
            create(runs, uuid4().hex, successor)
        return
    if change == "both":
        c.set(key, original)
        db.hset(q.key_meta, mapping=snapshot)
    elif change == "control":
        runs.store.transition(prior, expected_statuses=None, updater=lambda row: setattr(row, "error", "stale"))
    elif change == "body":
        meta = json.loads(db.hget(q.key_meta, "a"))
        db.hset(q.key_meta, "a", json.dumps(dict(meta, generation=uuid4().hex)))
    elif change == "fork":
        successor = uuid4().hex
    else:
        token = "v1:" + "0" * 64 + ":" + token.split(":", 2)[-1]
    with pytest.raises(control.RecoveryRejectedError):
        pinned(runs, prior, successor, q, token)
    assert not runs.get_run(successor) and not runs.get_run(prior).successor_run_id
    assert not c.sismember(runs.store._prefix + ":runs:once", successor)
    assert runs.command_queue.stats().pending == 0


@pytest.mark.parametrize("stage", ["after_publish", "before_exec", "pin_removed"])
def test_rollback_after_checked_publication_cannot_overwrite_owner(runs, business, monkeypatch, stage):
    prior, q = interrupted(runs, business)
    successor = uuid4().hex
    token = runs.store.freeze_recovery_checkpoint(prior, successor, q)
    active = activate(runs, pinned(runs, prior, successor, q, token).record)
    owner = business.get(q.key_seed_owner)
    if stage == "after_publish":
        business.zincrby(q.key_ready, 1, "a")
    elif stage == "pin_removed":
        c, key = runs.store.redis_client, runs.store._run_key(successor)
        record = json.loads(c.get(key))
        del record["recovery_checkpoint"]
        c.set(key, json.dumps(record))
    else:
        from strider.queue import redis_lease

        execute = redis_lease._commit_queued

        def race(pipe, *args, **kwargs):
            if pipe.watching and pipe.connection_pool is business.connection_pool:
                business.zincrby(q.key_ready, 1, "a")
                business.zincrby(q.key_ready, -1, "a")
            return execute(pipe, *args, **kwargs)

        monkeypatch.setattr(redis_lease, "_commit_queued", race)
    with pytest.raises(control.RecoveryRejectedError):
        with stream_for(runs, active, [], business=business):
            pytest.fail("接管前必须再次核实检查点")
    assert business.get(q.key_seed_owner) == owner and not business.hlen(q.key_lease)


def test_refused_handoff_keeps_prior_owner_and_requires_original_proof(runs, business, monkeypatch):
    from strider.control.seed_stream import RecoverySeedStream

    prior, q = interrupted(runs, business)
    middle, last = uuid4().hex, uuid4().hex
    token = runs.store.freeze_recovery_checkpoint(prior, middle, q)
    active = activate(runs, pinned(runs, prior, middle, q, token).record)
    stamp = business.get(q.key_seed_owner)
    business.zincrby(q.key_ready, 1, "a")
    bind = RecoverySeedStream.bind

    def cancel_on_error(self, executor):
        try:
            bind(self, executor)
        except control.RecoveryRejectedError:
            self.abort()
            raise

    monkeypatch.setattr(RecoverySeedStream, "bind", cancel_on_error)
    with pytest.raises(control.RecoveryRejectedError):
        with stream_for(runs, active, [], business=business):
            pytest.fail("接管不能改写已偏离检查点的队列")
    assert business.get(q.key_seed_owner) == stamp
    fail_after_activation(runs, active)
    with pytest.raises(control.RecoveryRejectedError):
        runs.store.freeze_recovery_checkpoint(middle, last, q)
    business.zincrby(q.key_ready, -1, "a")
    token = runs.store.freeze_recovery_checkpoint(middle, last, q)
    assert pinned(runs, middle, last, q, token).created


@pytest.mark.parametrize("cooperative", [False, True])
@pytest.mark.parametrize("stage", ["queued", "expired", "intent", "activation"])
def test_restored_start_cannot_erase_stop_index(queue_redis, runs, cooperative, stage):
    from test_control_cooperation import create as create_member, plan
    from test_cross_redis_authority import expire

    if cooperative:
        runs, record = create_member(queue_redis, plan(), "seeder")
    else:
        record = create(runs, uuid4().hex).record
    store, rid = runs.store, record.run_id
    if stage != "queued":
        assert store.claim_owner(rid, "sup", "host", 30, activation_token="current")[1]
        if stage == "expired":
            expire(store, rid)
    key = store._run_key(rid)
    before = queue_redis.get(key)
    status = store.get(rid).status
    assert runs.stop_run(rid).status == control.RunStatus.STOPPING
    queue_redis.set(key, before)
    queue_redis.sadd(store._status_keys[status], rid)
    if stage == "intent":
        result = store.record_launch_intent(rid, "sup", 1, execution_backend="local_process", execution_ref="pending")
    elif stage == "activation":
        result = store.confirm_worker_activation(
            rid, "sup", 1, pid=123, process_birth_time=1.0, activation_token="current",
            owner_lease_seconds=30, execution_ref="pid:123",
        )
    else:
        result = store.claim_owner(rid, "peer", "host", 30, activation_token="peer", allow_expired_takeover=True)
    assert not result[1] and queue_redis.get(key) == before
    assert queue_redis.sismember(store._status_keys[control.RunStatus.STOPPING], rid)


@pytest.mark.parametrize("action", ["ack", "renew", "child", "claim"])
@pytest.mark.parametrize("cooperative", [False, True])
@pytest.mark.parametrize("conflict", [False, True])
def test_issued_local_grant_rechecks_stop_index(queue_redis, runs, action, cooperative, conflict):
    def check(store, q, rid, request_id):
        if action != "claim":
            lease, = q.claim("w")
        captured = q._worker_grant()
        old = RedisLeaseQueue(q.queue_id, redis_client=queue_redis)
        old._bind_cooperation(lambda: captured, q._member_owner)
        key = store._run_key(rid)
        before = queue_redis.get(key)
        service(queue_redis, store.namespace).stop_run(rid)
        queue_redis.set(key, before)
        if conflict:
            queue_redis.sadd(store._status_keys[control.RunStatus.RUNNING], rid)
        if action == "claim":
            with pytest.raises(ValueError):
                old.claim("late")
            return
        if action == "child":
            assert not old.enqueue_child_with_progress(request_id, "late", "{}", lease_token=lease.lease_token)
        else:
            assert not getattr(old, action)(request_id, lease.lease_token)
        assert queue_redis.hexists(q.key_lease, request_id)

    if cooperative:
        with group_members(queue_redis) as (_, a, _):
            check(a.store, a.queue, "seeder", "r:0")
    else:
        rid = uuid4().hex
        active = activate(runs, create(runs, rid).record)
        with stream_for(runs, active, []) as (executor, q):
            assert executor.recovery_stream.enqueue(root_request(), 2)
            check(runs.store, q, rid, "a")


@pytest.mark.parametrize("change", ["fence", "attempts"])
@pytest.mark.parametrize("after", [True, False])
def test_checkpoint_includes_retry_history(runs, business, change, after):
    rid, successor = uuid4().hex, uuid4().hex
    active = activate(runs, create(runs, rid).record)
    with stream_for(runs, active, [], business=business) as (executor, q):
        assert executor.recovery_stream.enqueue(root_request(), 2)
        lease, = q.claim("w")
        q.nack("a", lease.lease_token)
        assert q.stats().ready == 1
    fail_after_activation(runs, active)
    token = runs.store.freeze_recovery_checkpoint(rid, successor, q)
    if after:
        active = activate(runs, pinned(runs, rid, successor, q, token).record)
    if change == "fence":
        business.set(q.key_fence, 0)
    else:
        meta = json.loads(business.hget(q.key_meta, "a"))
        assert meta["attempts"] == 1
        business.hset(q.key_meta, "a", json.dumps(dict(meta, attempts=0)))
    with pytest.raises(control.RecoveryRejectedError):
        if after:
            with stream_for(runs, active, [], business=business):
                pytest.fail("领取序号回退")
        else:
            pinned(runs, rid, successor, q, token)


@pytest.mark.parametrize("fault", ["bind_before", "bind_after", "intent_before", "intent_after"])
def test_pinned_recovery_preserves_pending_authorization(runs, business, monkeypatch, fault):
    prior, q = interrupted(runs, business)
    middle, last = uuid4().hex, uuid4().hex
    token = runs.store.freeze_recovery_checkpoint(prior, middle, q)
    active = activate(runs, pinned(runs, prior, middle, q, token).record)
    operation = "_bind_recovery_owner" if fault.startswith("bind") else "enqueue_recovery_seed"
    send = getattr(RedisLeaseQueue, operation)

    def lose(*args, **kwargs):
        if fault.endswith("after"):
            send(*args, **kwargs)
        raise ConnectionError("lost response")

    with monkeypatch.context() as m:
        m.setattr(RedisLeaseQueue, operation, lose)
        with pytest.raises(ConnectionError):
            with stream_for(runs, active, [], business=business) as (executor, _):
                executor.recovery_stream.enqueue(root_request("b"), 2)
    fail_after_activation(runs, active)
    token = runs.store.freeze_recovery_checkpoint(middle, last, q)
    active = activate(runs, pinned(runs, middle, last, q, token).record)
    with stream_for(runs, active, [], business=business) as (executor, _):
        seed = executor.recovery_stream
        assert seed.enqueue(root_request("b"), 2) == (fault != "intent_after")
        seed.finish()
        assert business.hget(q.key_seed_proofs, "count") == "2"


def test_bound_seed_and_output_share_verified_checkpoint(runs, queue_redis, business):
    from strider.runtime_bindings import bind_output_routes

    rid, successor = uuid4().hex, uuid4().hex
    active = activate(runs, create(runs, rid).record)
    with stream_for(runs, active, [], business=business) as (executor, q):
        bind_output_routes(q, ["dataset:1"])
        assert executor.recovery_stream.enqueue(root_request(), 2)
        lease, = q.claim("first")
        assert q.freeze_output(lease, rid, "empty", "", {})
        assert q.ack("a", lease.lease_token)
    fail_after_activation(runs, active)
    token = runs.store.freeze_recovery_checkpoint(rid, successor, q)
    repromote(business, queue_redis)
    assert pinned(runs, rid, successor, q, token).created


@pytest.mark.parametrize("diverged", [False, True])
def test_unconfirmed_bind_retry_must_still_match_checkpoint(runs, business, monkeypatch, diverged):
    prior, q = interrupted(runs, business)
    successor = uuid4().hex
    token = runs.store.freeze_recovery_checkpoint(prior, successor, q)
    active = activate(runs, pinned(runs, prior, successor, q, token).record)
    send = RedisLeaseQueue._bind_recovery_owner

    def lose(*args, **kwargs):
        send(*args, **kwargs)
        raise ConnectionError("lost bind response")

    with monkeypatch.context() as m:
        m.setattr(RedisLeaseQueue, "_bind_recovery_owner", lose)
        with pytest.raises(ConnectionError):
            with stream_for(runs, active, [], business=business):
                pytest.fail("换代回包丢失")
    if diverged:
        business.zincrby(q.key_ready, 1, "a")
        with pytest.raises(control.RecoveryRejectedError):
            with stream_for(runs, active, [], business=business):
                pytest.fail("未确认的同代重入必须核实队列")
    else:
        with stream_for(runs, active, [], business=business) as (executor, _):
            assert executor.recovery_stream.enqueue(root_request("b"), 2)


@pytest.mark.parametrize("after", [False, True])
def test_checkpoint_rejects_rollback_of_both_revocation_copies(runs, business, after):
    rid, successor = uuid4().hex, uuid4().hex
    active = activate(runs, create(runs, rid).record)
    with stream_for(runs, active, [], business=business) as (executor, q):
        assert executor.recovery_stream.enqueue(root_request(), 2)
        stamp = business.get(q.key_seed_owner)
        executor.recovery_stream.abort()
    fail_after_activation(runs, active)
    token = runs.store.freeze_recovery_checkpoint(rid, successor, q)
    if after:
        active = activate(runs, pinned(runs, rid, successor, q, token).record)
    assert business.get(q.key_seed_owner) == "!" + stamp
    business.set(q.key_seed_owner, stamp)
    business.hset(q.key_seed_proofs, "binding", stamp)
    with pytest.raises(control.RecoveryRejectedError):
        if after:
            with stream_for(runs, active, [], business=business):
                pytest.fail("受理后不得恢复已撤销身份")
        else:
            pinned(runs, rid, successor, q, token)


@pytest.mark.parametrize("split", [True, False])
@pytest.mark.parametrize("stage", ["enqueue", "completion"])
def test_bound_prefix_is_checked_at_write_and_settlement(runs, business, split, stage):
    db = business if split else runs.store.redis_client
    rid = uuid4().hex
    active = activate(runs, create(runs, rid).record)
    with stream_for(runs, active, [], business=db) as (executor, q):
        seed = executor.recovery_stream
        assert seed.enqueue(root_request(), 2)
        if stage == "completion":
            assert seed.enqueue(root_request("b"), 2)
            seed.finish()
            leases = q.claim("w", count=2)
            assert len(leases) == 2
            for lease in leases:
                assert q.ack(lease.request_id, lease.lease_token)
            seed.verify_completion()
        db.hset(q.key_seed_proofs, "prefix", "0" * 40)
        with pytest.raises(ValueError):
            if stage == "completion":
                seed.verify_completion()
            else:
                seed.enqueue(root_request("b"), 2)
        assert not db.hexists(q.key_payload, "b")


@pytest.mark.parametrize("rollback", [None, "before_read", "before_revoke"])
def test_inherited_pending_cannot_mask_prior_revocation_rollback(runs, business, monkeypatch, rollback):
    prior, middle, last = uuid4().hex, uuid4().hex, uuid4().hex
    active = activate(runs, create(runs, prior).record)
    with stream_for(runs, active, [], business=business) as (executor, q):
        assert executor.recovery_stream.enqueue(root_request(), 2)
        stamp = business.get(q.key_seed_owner)
        executor.recovery_stream.abort()
    fail_after_activation(runs, active)
    token = runs.store.freeze_recovery_checkpoint(prior, middle, q)
    active = activate(runs, pinned(runs, prior, middle, q, token).record)

    def disconnect(*args, **kwargs):
        raise ConnectionError("before bind")

    with monkeypatch.context() as m:
        m.setattr(RedisLeaseQueue, "_bind_recovery_owner", disconnect)
        with pytest.raises(ConnectionError):
            with stream_for(runs, active, [], business=business):
                pytest.fail("业务换代尚未提交")
    fail_after_activation(runs, active)
    assert business.get(q.key_seed_owner) == "!" + stamp
    token = runs.store.freeze_recovery_checkpoint(middle, last, q)
    active = activate(runs, pinned(runs, middle, last, q, token).record)

    def rewind():
        business.set(q.key_seed_owner, stamp)
        business.hset(q.key_seed_proofs, "binding", stamp)

    if rollback:
        if rollback == "before_revoke":
            revoke = RedisLeaseQueue._revoke_recovery_owner

            def race(*args, **kwargs):
                rewind()
                return revoke(*args, **kwargs)

            monkeypatch.setattr(RedisLeaseQueue, "_revoke_recovery_owner", race)
        else:
            rewind()
        with pytest.raises(control.RecoveryRejectedError):
            with stream_for(runs, active, [], business=business):
                pytest.fail("待核换代不得改写原先的撤销回退")
        assert business.get(q.key_seed_owner) == business.hget(q.key_seed_proofs, "binding") == stamp
    else:
        with stream_for(runs, active, [], business=business) as (executor, _):
            assert executor.recovery_stream.enqueue(root_request("b"), 2)
            executor.recovery_stream.finish()
