"""控制库、业务库与队列脚本之间的失权和恢复交错，使用测试独占的真实 Redis。"""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import replace
import json
import tempfile
from types import SimpleNamespace
from uuid import uuid4

import pytest

from strider import control
from strider.control import worker_entry
from strider.control.seed_stream import RecoverySeedStream
from strider.queue.base import QueueConnectionError
from strider.queue import RedisLeaseQueue, UncertaintyRecord
from test_control_cooperation import plan, stream, until
from test_control_create_once import service
from test_control_recovery import PLAN, activate, create, fail_after_activation, root_request, stream_for
from test_control_recovery import runs  # noqa: F401
from test_cooperative_acks import group_members
from test_diagnostics_inventory import local_redis, server_at
from test_review3_stage1_queue import queue_redis  # noqa: F401


@pytest.fixture(scope="module")
def business(tmp_path_factory):
    with local_redis(tmp_path_factory.mktemp("business")) as client:
        yield client


@contextmanager
def separated(c, business, n=1):
    p = plan(n)
    group = control.RedisCooperation(business, "demo", p, {})
    group.prepare()
    with stream(c, p, "seeder", business=business) as a, stream(c, p, "consumer", business=business) as b:
        assert not a.arrive() and b.arrive() and a.arrive()
        yield group, a, b


def expire(store, rid):
    key = store._run_key(rid)
    raw = json.loads(store.redis_client.get(key))
    store.redis_client.set(key, json.dumps(dict(raw, owner_lease_expires_at=1)))


@pytest.mark.parametrize("fault", ["stop", "expire", "fence"])
@pytest.mark.parametrize("action", ["publish", "finish"])
def test_waiting_for_peer_does_not_extend_seeder_authority(queue_redis, business, fault, action):
    c = queue_redis
    with separated(c, business, int(action == "publish")) as (g, a, b), ThreadPoolExecutor(max_workers=1) as pool:
        job = pool.submit(a.enqueue, root_request(), 3) if action == "publish" else pool.submit(a.finish)
        until(lambda: g._proposal())
        if fault == "stop":
            service(c, g.plan.runtime_run_id + "seeder").stop_run("seeder")
        elif fault == "expire":
            expire(a.store, "seeder")
        else:
            assert a.store.claim_termination("seeder", expected_owner_epoch=1, terminator_id="sup", allow_same_owner=True)[1]
        try:
            b.observed_exhaustion()
        except ValueError:
            assert g._state().state == "aborted"
        with pytest.raises(ValueError):
            job.result(timeout=2)
        assert not business.hlen(a.queue.key_payload)
        assert g._state().state != "seeded" and not a.store.get("seeder").seed_complete


@pytest.mark.parametrize("fault", ["stop", "expire", "fence"])
def test_heartbeat_and_late_success_do_not_mask_loss(runs, fault):
    rid = uuid4().hex
    active = activate(runs, create(runs, rid).record)
    if fault == "stop":
        runs.stop_run(rid)
    elif fault == "expire":
        expire(runs.store, rid)
    else:
        assert runs.store.claim_termination(rid, expected_owner_epoch=1, terminator_id="sup", allow_same_owner=True)[1]
    args = dict(run_id=rid, owner_epoch=active.owner_epoch, activation_token="current")
    before = runs.get_run(rid)
    assert not runs.store.record_worker_heartbeat(**args)
    assert not runs.store.record_worker_terminal(**args, status=control.RunStatus.SUCCEEDED, exit_code=0)[1]
    assert runs.get_run(rid) == before


def mutate(q, lease, action):
    rid, token = lease.request_id, lease.lease_token
    if action == "renew":
        return q.renew(rid, token)
    if action == "verify":
        return q.verify_lease(rid, token)
    if action == "nack":
        return q.nack(rid, token, force_dead=True)
    if action == "save":
        return q.save_task_result(rid, "{}", lease_token=token)[0] != "stale"
    if action == "reset":
        return q.reset_task_progress(rid, lease_token=token)
    if action == "child":
        return q.enqueue_child_with_progress(rid, "child", "{}", lease_token=token)
    if action == "progress":
        return q.record_pipeline_committed(rid, "sink", lease_token=token)
    if action == "selection":
        return q.set_item_selection_pending(lease, True, "pick")
    if action == "uncertain":
        return q.record_uncertainty(rid, token, UncertaintyRecord("demo", rid, "sink", "k", "t", "d", "interrupted"))
    assert action == "ack"
    return q.ack(rid, token)


ACTIONS = ["renew", "verify", "nack", "save", "reset", "child", "progress", "selection", "uncertain", "ack"]


@pytest.mark.parametrize("action", ACTIONS)
@pytest.mark.parametrize("actor", ["peer", "unbound", "expired", "stopped"])
def test_all_worker_writes_use_same_authority(queue_redis, action, actor):
    c = queue_redis
    with group_members(c, 1) as (g, a, b):
        q = a.queue
        lease, = q.claim("worker")
        if actor == "expired":
            c.zadd(q.key_processing, {lease.request_id: 1})
        if actor == "stopped":
            service(c, g.plan.runtime_run_id + "seeder").stop_run("seeder")
        other = (b.queue if actor == "peer" else RedisLeaseQueue(g.namespace, redis_client=c)
                 if actor == "unbound" else q)
        before = c.hget(q.key_lease, lease.request_id), c.hget(q.key_meta, lease.request_id)
        try:
            assert not mutate(other, lease, action)
        except control.RecoveryRejectedError:
            assert actor == "stopped"
        assert (c.hget(q.key_lease, lease.request_id), c.hget(q.key_meta, lease.request_id)) == before
        assert not q.has_task_progress(lease.request_id) and not q.get_task_result(lease.request_id)
        assert not c.hexists(q.key_payload, "child") and not c.hlen(q.key_run_results)


@pytest.mark.parametrize("action", ["save", "child", "progress", "reset"])
def test_cooperation_cannot_skip_lease_by_omission(queue_redis, action):
    with group_members(queue_redis, 1) as (g, a, b):
        lease, = a.queue.claim("worker")
        assert not mutate(b.queue, replace(lease, lease_token=""), action)
        assert not a.queue.has_task_progress(lease.request_id)


@pytest.mark.parametrize("action", ACTIONS + ["claim"])
def test_split_recovery_queue_refuses_new_authority_after_stop(runs, business, action):
    rid = uuid4().hex
    active = activate(runs, create(runs, rid).record)
    with stream_for(runs, active, [], business=business) as (executor, q):
        assert executor.recovery_stream.enqueue(root_request(), 3)
        if action != "claim":
            lease, = q.claim("worker")
        runs.stop_run(rid)
        with pytest.raises(control.RecoveryRejectedError):
            if action == "claim":
                q.claim("late")
            else:
                mutate(q, lease, action)
        assert not business.hlen(q.key_run_results) and not q.has_task_progress("a")


@pytest.mark.parametrize("target", ["cancel", "successor"])
def test_old_publication_cannot_cross_business_fence(runs, business, monkeypatch, target):
    rid, next_id = uuid4().hex, uuid4().hex
    active = activate(runs, create(runs, rid).record)
    with stream_for(runs, active, [], business=business) as (executor, q):
        seed = executor.recovery_stream
        publish = q._script_enqueue

        def interleave(**kwargs):
            if target == "cancel":
                runs.stop_run(rid)
                seed.abort()
            else:
                fail_after_activation(runs, active)
                new = activate(runs, create(runs, next_id, rid).record)
                with stream_for(runs, new, [], business=business):
                    pass
            return publish(**kwargs)

        monkeypatch.setattr(q, "_script_enqueue", interleave)
        with pytest.raises(ValueError):
            seed.enqueue(root_request(), 3)
        assert business.hget(q.key_seed_proofs, "count") == "0"
        assert not business.hlen(q.key_payload)
        assert runs.get_run(rid).seed_intent and not runs.get_run(rid).seed_cursor
        if target == "successor":
            seed.abort()
            with stream_for(runs, runs.get_run(next_id), [], business=business) as (next_exec, _):
                assert next_exec.recovery_stream.enqueue(root_request(), 3)


@pytest.mark.parametrize("action", ["claim", "progress", "enqueue"])
@pytest.mark.parametrize("damage", ["missing", "revoked"])
def test_lost_or_revoked_fence_never_downgrades_to_plain_queue(runs, business, damage, action):
    rid = uuid4().hex
    active = activate(runs, create(runs, rid).record)
    with stream_for(runs, active, [], business=business) as (executor, q):
        seed = executor.recovery_stream
        assert seed.enqueue(root_request(), 3)
        if damage == "missing":
            business.delete(q.key_seed_owner)
        else:
            seed.abort()
        other = RedisLeaseQueue(q.queue_id, redis_client=business)
        if action == "progress":
            assert not other.record_pipeline_committed("a", "late")
        else:
            with pytest.raises(ValueError):
                if action == "claim":
                    other.claim("stranger")
                else:
                    other.enqueue("late", "{}")
        assert not q.has_task_progress("a") and not business.hlen(q.key_lease)
        assert business.zrange(q.key_ready, 0, -1) == ["a"]


@pytest.mark.parametrize("kind", ["cooperation", "recovery"])
def test_expired_owner_may_only_renew_for_supervised_exit(runs, business, kind):
    def check(store, q, rid):
        expire(store, rid)
        row, renewed = store.renew_owner(rid, "sup", 1, 60)
        assert renewed and row.status == control.RunStatus.STOPPING
        c = store.redis_client
        assert not c.sismember(store._status_keys[control.RunStatus.RUNNING], rid)
        assert c.sismember(store._status_keys[control.RunStatus.STOPPING], rid)
        assert c.zscore(store._lease_exp_key, rid) == pytest.approx(row.owner_lease_expires_at, abs=0.001, rel=0)
        assert not store.record_worker_heartbeat(rid, activation_token="current", owner_epoch=1)
        with pytest.raises(control.RecoveryRejectedError):
            q.claim("late")
        proof = control.LocalExitProof(
            rid, 1, "host", "sup", "pid:123", 0, "local_process.poll", store.server_time(), 123, 1.0,
        )
        receipt = dict(run_id=rid, status="succeeded", exit_code=0, owner_epoch=1)
        proved, ok = store.record_exit_proof(proof, receipt=receipt)
        assert ok and not proved.terminal_receipt
        done, ok = store.release_owner(rid, "sup", 1, final_status=control.RunStatus.SUCCEEDED, exit_code=0)
        assert ok and done.status == control.RunStatus.STOPPED and done.exit_proof == proof

    if kind == "cooperation":
        with group_members(runs.store.redis_client, 1) as (_, a, b):
            check(b.store, b.queue, "consumer")
    else:
        rid = uuid4().hex
        active = activate(runs, create(runs, rid).record)
        with stream_for(runs, active, [], business=business) as (executor, q):
            assert executor.recovery_stream.enqueue(root_request(), 3)
            check(runs.store, q, rid)


@pytest.mark.parametrize("stage", ["before_enqueue", "after_gate", "after_seeded"])
def test_split_abort_rejects_in_flight_writes(queue_redis, business, monkeypatch, stage):
    with separated(queue_redis, business) as (g, a, b), ThreadPoolExecutor(max_workers=1) as pool:
        q = a.queue
        if stage == "before_enqueue":
            send = q._script_enqueue

            def cancel(**kwargs):
                b.abort()
                return send(**kwargs)

            monkeypatch.setattr(q, "_script_enqueue", cancel)
        job = pool.submit(a.enqueue, root_request(), 3)
        until(lambda: g._proposal())
        assert not b.observed_exhaustion()
        if stage == "before_enqueue":
            with pytest.raises(ValueError):
                job.result(timeout=2)
            assert not business.hlen(q.key_payload)
            return
        assert job.result(timeout=2)
        if stage == "after_seeded":
            prior = g._proposal()
            finish = pool.submit(a.finish)
            until(lambda: g._proposal() != prior)
            until(b.observed_exhaustion)
            finish.result(timeout=2)
        lease, = q.claim("holder")
        ack = q._script_ack

        def abort_during_ack(**kwargs):
            b.abort()
            return ack(**kwargs)

        monkeypatch.setattr(q, "_script_ack", abort_during_ack)
        assert not q.ack("a", lease.lease_token)
        assert g._state().state == "aborted" and not business.hlen(q.key_run_results)
        assert not q.renew("a", lease.lease_token)
        assert not q.record_child_enqueued("a", "late", lease_token=lease.lease_token)


def test_restored_pre_stop_control_snapshot_does_not_reauthorize_live_stream(business, tmp_path):
    rid = uuid4().hex
    with tempfile.TemporaryDirectory(dir="/tmp") as short:
        path = short + "/c.sock"
        with server_at(tmp_path, path) as c:
            runs = service(c, rid)
            active = activate(runs, create(runs, rid).record)
            with stream_for(runs, active, [], business=business) as (executor, q):
                seed = executor.recovery_stream
                assert seed.enqueue(root_request(), 3)
                assert c.save()
                runs.stop_run(rid)
        with server_at(tmp_path, path) as restored:
            seed.store = service(restored, rid).store
            assert seed.store.get(rid).status == control.RunStatus.RUNNING
            with pytest.raises(control.RecoveryRejectedError):
                q.claim("late")
            with pytest.raises(control.RecoveryRejectedError):
                seed.enqueue(root_request("b"), 3)
            assert business.zrange(q.key_ready, 0, -1) == ["a"]


def test_split_lost_payload_cannot_advance_checkpoint(runs, business, monkeypatch):
    rid = uuid4().hex
    active = activate(runs, create(runs, rid).record)
    with stream_for(runs, active, [], business=business) as (executor, q):
        send = q.enqueue_recovery_seed

        def lose_payload(*args, **kwargs):
            assert send(*args, **kwargs)
            business.delete(q.key_payload)
            return True

        monkeypatch.setattr(q, "enqueue_recovery_seed", lose_payload)
        with pytest.raises(ValueError):
            executor.recovery_stream.enqueue(root_request(), 3)
        row = runs.get_run(rid)
        assert row.seed_cursor == 0 and row.seed_intent


def test_plain_queue_keeps_unleased_progress_and_normal_worker_path(queue_redis):
    q = RedisLeaseQueue(uuid4().hex, redis_client=queue_redis)
    assert q.enqueue("root", "{}")
    assert q.record_pipeline_committed("root", "legacy")
    lease, = q.claim("ordinary")
    assert q.verify_lease("root", lease.lease_token)
    assert q.renew("root", lease.lease_token)
    assert q.ack("root", lease.lease_token)


@pytest.mark.parametrize("exited", [False, True])
def test_stop_cannot_restore_execution_after_cancellation_was_observed(runs, business, monkeypatch, exited):
    rid = uuid4().hex
    active = activate(runs, create(runs, rid).record)
    with stream_for(runs, active, [], business=business) as (executor, q):
        def lost(command):
            assert not runs.store.record_worker_heartbeat(rid, owner_epoch=1, activation_token="current")
            raise ConnectionError("stop not published")

        with monkeypatch.context() as patch:
            patch.setattr(runs.command_queue, "publish", lost)
            with pytest.raises(ConnectionError):
                runs.stop_run(rid)
        assert runs.get_run(rid).status == control.RunStatus.STOPPING
        with pytest.raises(control.RecoveryRejectedError):
            q.claim("late")
        assert runs.command_queue.stats().pending == 0
        if exited:
            from test_redis_failover import proof

            assert runs.store.record_exit_proof(proof(runs.store, rid, 1))[1]
            assert runs.stop_run(rid).exit_proof
            assert runs.command_queue.stats().pending == 0
            return
        assert runs.stop_run(rid).status == control.RunStatus.STOPPING
        cmd = runs.command_queue.consume()
        assert cmd and cmd.action == "stop" and cmd.run_id == rid
        assert runs.command_queue.ack(cmd.command_id, receipt_token=cmd.receipt_token)
        assert runs.stop_run(rid).status == control.RunStatus.STOPPING
        assert runs.command_queue.stats().pending == 0


@pytest.mark.parametrize("fault", ["control", "business"])
def test_worker_retries_disconnect_but_reports_rejected_claim(runs, business, monkeypatch, fault):
    rid = uuid4().hex
    active = activate(runs, create(runs, rid).record)
    with stream_for(runs, active, [], business=business) as (executor, q):
        seed = executor.recovery_stream
        assert seed.enqueue(root_request(), 3)
        claim = q.claim
        calls = []

        def attempt(*args, **kwargs):
            calls.append(1)
            if len(calls) == 1:
                raise QueueConnectionError("transient")
            if len(calls) > 2:
                executor.stop()
                return []
            if fault == "control":
                runs.stop_run(rid)
            else:
                business.delete(q.key_seed_owner)
            return claim(*args, **kwargs)

        # 保留未消费积压，验证领取失败会主动结束监控。独立投种线程不参与本次失权。
        monkeypatch.setattr(executor, "seed_start_requests", lambda **kwargs: 0)
        monkeypatch.setattr(q, "claim", attempt)
        def factory(**kwargs):
            return executor

        factory.__strider_recovery_plans__ = [PLAN]
        monkeypatch.setattr(worker_entry, "_load_target", lambda spec: factory)
        monkeypatch.setattr(seed, "bind", lambda obj: None)
        code, status, error, result = worker_entry._execute_worker_detailed("demo", rid, {}, recovery=seed)
        expected = control.RunStatus.STOPPED if fault == "control" else control.RunStatus.FAILED
        assert status == expected and code == int(fault != "control")
        assert len(calls) == 2 and isinstance(executor.error, control.RecoveryRejectedError)
        assert business.zrange(q.key_ready, 0, -1) == ["a"]
        store = runs.store
        assert store.record_worker_terminal(
            rid, activation_token="current", owner_epoch=1, status=status, exit_code=code, error=error, run_result=result,
        )[1]
        proof = control.LocalExitProof(rid, 1, "host", "sup", "pid:123", code,
                                       "local_process.poll", store.server_time(), 123, 1.0)
        assert store.record_exit_proof(proof)[1]
        expire(store, rid)
        row, ok = store.reconcile_expired_run(rid, expected_owner_epoch=1)
        assert ok and row.status == expected and row.terminal_receipt["status"] == expected


def test_late_ack_cannot_follow_successor_or_reuse_old_token(runs, business, monkeypatch):
    rid, next_id = uuid4().hex, uuid4().hex
    active = activate(runs, create(runs, rid).record)
    with stream_for(runs, active, [], business=business) as (executor, q):
        assert executor.recovery_stream.enqueue(root_request(), 3)
        lease, = q.claim("worker")
        ack = q._script_ack

        def interleave(**kwargs):
            fail_after_activation(runs, active)
            new = activate(runs, create(runs, next_id, rid).record)
            with stream_for(runs, new, [], business=business) as (_, successor):
                assert not successor.ack("a", lease.lease_token)
                assert not successor.record_pipeline_committed("a", "sink", lease_token=lease.lease_token)
                return ack(**kwargs)

        monkeypatch.setattr(q, "_script_ack", interleave)
        assert not q.ack("a", lease.lease_token)
        assert not business.hlen(q.key_run_results) and not q.has_task_progress("a")
        executor.recovery_stream.abort()
    with stream_for(runs, runs.get_run(next_id), [], business=business) as (executor, successor):
        business.zadd(successor.key_processing, {"a": 1})
        assert successor.reap_expired() == (1, 0)
        new_lease, = successor.claim("worker")
        assert new_lease.lease_token != lease.lease_token and new_lease.attempt == 2
        for action in ("verify", "renew", "progress", "ack"):
            assert mutate(successor, new_lease, action)
        assert business.hlen(successor.key_run_results) == 1


def test_stop_after_business_commit_reconciles_only_frozen_item(runs, business, monkeypatch):
    rid = uuid4().hex
    active = activate(runs, create(runs, rid).record)
    with stream_for(runs, active, [], business=business) as (executor, q):
        send = q.enqueue_recovery_seed

        def stop(*args, **kwargs):
            assert send(*args, **kwargs)
            runs.stop_run(rid)
            return True

        monkeypatch.setattr(q, "enqueue_recovery_seed", stop)
        with pytest.raises(control.RecoveryRejectedError):
            executor.recovery_stream.enqueue(root_request(), 3)
        row = runs.get_run(rid)
        assert not row.seed_cursor and row.seed_intent
        executor.recovery_stream.abort()
        fail_after_activation(runs, active)
        cmd = runs.command_queue.consume()
        assert cmd.action == "stop" and runs.command_queue.ack(cmd.command_id, receipt_token=cmd.receipt_token)
    new = activate(runs, create(runs, uuid4().hex, rid).record)
    with stream_for(runs, new, [], business=business) as (executor, q):
        seed = executor.recovery_stream
        with pytest.raises(control.RecoveryRejectedError):
            seed.enqueue(root_request(body="changed"), 3)
        assert not seed.enqueue(root_request(), 3)
        assert seed.enqueue(root_request("b"), 3)
        seed.finish()
        row = runs.get_run(new.run_id)
        assert row.seed_complete and not row.seed_intent and row.seed_cursor == 2
        assert set(business.hkeys(q.key_payload)) == {"a", "b"}


@pytest.mark.parametrize("split", [False, True])
@pytest.mark.parametrize("phase", ["confirm", "finish"])
def test_fence_loss_prevents_checkpoint_or_finish(runs, business, monkeypatch, split, phase):
    rid = uuid4().hex
    c = business if split else runs.store.redis_client
    active = activate(runs, create(runs, rid, plan=replace(PLAN, seed_count=1)).record)
    with stream_for(runs, active, [], business=c) as (executor, q):
        seed = executor.recovery_stream
        send = q.enqueue_recovery_seed

        def lose_owner(*args, **kwargs):
            assert send(*args, **kwargs)
            c.delete(q.key_seed_owner)
            return True

        if phase == "finish":
            assert seed.enqueue(root_request(), 3)
            c.delete(q.key_seed_owner)
            with pytest.raises(ValueError):
                seed.finish()
        else:
            monkeypatch.setattr(q, "enqueue_recovery_seed", lose_owner)
            with pytest.raises(ValueError):
                seed.enqueue(root_request(), 3)
        row = runs.get_run(rid)
        assert not row.seed_complete and row.seed_cursor == int(phase == "finish")


@pytest.mark.parametrize("wrapped", [False, True])
def test_abort_when_binding_reply_lost(runs, business, monkeypatch, wrapped):
    rid = uuid4().hex
    active = activate(runs, create(runs, rid).record)
    stream = RecoverySeedStream(runs.store, active.run_context, 1, "current", {})
    bind = RecoverySeedStream.bind
    from strider.queue import redis_lease
    from redis.exceptions import WatchError
    original = redis_lease._commit_queued

    def lose_reply(pipe, *args, **kwargs):
        result = original(pipe, *args, **kwargs)
        if (pipe.connection_pool is business.connection_pool and getattr(stream, "queue", None)
                and business.exists(stream.queue.key_seed_owner)):
            if wrapped:
                raise WatchError("ConnectionError while watching")
            raise ConnectionError("applied")
        return result

    with monkeypatch.context() as m:
        m.setattr(RecoverySeedStream, "bind", lambda self, executor: bind(stream, executor))
        m.setattr(redis_lease, "_commit_queued", lose_reply)
        with pytest.raises(QueueConnectionError):
            with stream_for(runs, active, [], business=business):
                pytest.fail("绑定响应已经丢失")
    key = stream.queue.key_seed_owner
    owner = business.get(key)
    stream.abort()
    assert owner and business.get(key) == "!" + owner


def test_abort_when_join_reply_lost(queue_redis, business, monkeypatch):
    p = plan(1)
    group = control.RedisCooperation(business, "demo", p, {})
    group.prepare()
    with stream(queue_redis, p, "seeder", business=business) as a:
        original = a.group._member

        def lose_reply(*args):
            original(*args)
            raise ConnectionError("applied")

        with monkeypatch.context() as m:
            m.setattr(a.group, "_member", lose_reply)
            with pytest.raises(ConnectionError):
                a.arrive()
        a.abort()
        assert group._state().state == "aborted"


def test_control_rollback_while_factory_was_starting_cannot_grant_first_binding(business, tmp_path):
    rid = uuid4().hex
    with tempfile.TemporaryDirectory(dir="/tmp") as short:
        path = short + "/c.sock"
        with server_at(tmp_path, path) as c:
            runs = service(c, rid)
            active = activate(runs, create(runs, rid).record)
            assert c.save()
            runs.stop_run(rid)
        with server_at(tmp_path, path) as restored:
            runs = service(restored, rid)
            assert runs.get_run(rid).status == control.RunStatus.RUNNING
            with pytest.raises(control.RecoveryRejectedError):
                with stream_for(runs, active, [], business=business):
                    pytest.fail("回退到 STOP 前快照后重新获权")
            q = RedisLeaseQueue("demo:" + rid, redis_client=business)
            assert not business.exists(q.key_seed_owner, q.key_seed_proofs, q.key_payload)


@pytest.mark.parametrize("reaped", [False, True])
def test_non_idempotent_uncertainty_parks_only_before_reaping(queue_redis, reaped):
    q = RedisLeaseQueue(uuid4().hex, redis_client=queue_redis)
    assert q.enqueue("a", "{}")
    lease, = q.claim("ordinary")
    queue_redis.zadd(q.key_processing, {"a": 1})
    assert not q.ack("a", lease.lease_token)
    if reaped:
        assert q.reap_expired() == (1, 0)
        current, = q.claim("retry")
        assert not mutate(q, lease, "uncertain")
        assert q.verify_lease("a", current.lease_token)
    else:
        assert mutate(q, lease, "uncertain")
        assert q.reap_expired() == (0, 0)
        assert q.stats().uncertain == 1 and not q.claim("retry")


@pytest.mark.parametrize("fault", ["stop", "expired", "lost_response"])
def test_worker_success_receipt_race_and_business_revocation(runs, business, monkeypatch, tmp_path, fault):
    rid = uuid4().hex
    plan = replace(PLAN, seed_count=0)
    active = activate(runs, create(runs, rid, plan=plan).record)
    receipt = tmp_path / "terminal.json"
    with stream_for(runs, active, [], business=business) as (executor, q):
        seed = executor.recovery_stream
        seed.finish()
        original = runs.store.record_worker_terminal
        stamp = business.get(q.key_seed_owner)

        def interleave(*args, **kwargs):
            if fault == "stop":
                runs.stop_run(rid)
            elif fault == "expired":
                expire(runs.store, rid)
            else:
                assert original(*args, **kwargs)[1]
                raise ConnectionError("lost reply")
            return original(*args, **kwargs)

        monkeypatch.setattr(worker_entry, "_connect_worker_store", lambda cfg: (runs.store, None))
        monkeypatch.setattr(worker_entry, "_perform_activation_handshake", lambda **kwargs: {
            "activation_token": "current", "owner_epoch": 1, "run_context": active.run_context.to_dict(),
        })
        monkeypatch.setattr(worker_entry, "RecoverySeedStream", lambda *args, **kwargs: seed)
        monkeypatch.setattr(worker_entry, "_execute_worker_detailed",
                            lambda *args, **kwargs: (0, control.RunStatus.SUCCEEDED, None, None))
        monkeypatch.setattr(runs.store, "record_worker_terminal", interleave)
        with pytest.raises(SystemExit) as exited:
            worker_entry.main(["--run-id", rid, "--target", "demo", "--activation-handshake",
                               "--ready-file", "unused", "--receipt-file", str(receipt)])
        actual = json.loads(receipt.read_text())
        assert actual["status"] == {"stop": "stopped", "expired": "failed", "lost_response": "succeeded"}[fault]
        assert exited.value.code == actual["exit_code"] == int(fault == "expired")
        assert business.get(q.key_seed_owner) == (stamp if fault == "lost_response" else "!" + stamp)
        assert bool(runs.get_run(rid).terminal_receipt) == (fault == "lost_response")


@pytest.mark.parametrize("fault", ["stop", "damaged"])
def test_stop_while_sealing_is_not_a_delivery_failure(queue_redis, monkeypatch, fault):
    with group_members(queue_redis, 0) as (g, a, b):
        result = {"execution_status": "succeeded", "delivery_status": "complete"}

        def factory(**kwargs):
            return SimpleNamespace(run_blocking=lambda **kwargs: None,
                                   result=SimpleNamespace(to_dict=lambda: result))

        seal = a.seal_acks

        def interleave():
            if fault == "stop":
                service(queue_redis, g.plan.runtime_run_id + "seeder").stop_run("seeder")
            else:
                queue_redis.delete(a.queue.key_cooperative_ack_header)
            return seal()

        factory.__strider_cooperation_binding__ = dict(binding_id="binding", snapshot_id="snapshot", seed_count=0)
        monkeypatch.setattr(worker_entry, "_load_target", lambda spec: factory)
        monkeypatch.setattr(a, "bind", lambda obj: None)
        monkeypatch.setattr(a, "seal_acks", interleave)
        code, status, _, actual = worker_entry._execute_worker_detailed("demo", "seeder", {}, recovery=a)
        assert code == int(fault == "damaged")
        assert status == (control.RunStatus.STOPPED if fault == "stop" else control.RunStatus.FAILED)
        assert actual == result and "cooperation_seal" not in actual


@pytest.mark.parametrize("committed", [False, True])
def test_control_rollback_after_last_grant_cannot_create_new_success(business, tmp_path, committed):
    rid = uuid4().hex
    args = dict(run_id=rid, activation_token="current", owner_epoch=1, status=control.RunStatus.SUCCEEDED, exit_code=0)
    with tempfile.TemporaryDirectory(dir="/tmp") as short:
        path = short + "/control.sock"
        with server_at(tmp_path, path) as c:
            runs = service(c, rid)
            active = activate(runs, create(runs, rid, plan=replace(PLAN, seed_count=0)).record)
            with stream_for(runs, active, [], business=business) as (executor, q):
                executor.recovery_stream.finish()
                if committed:
                    assert runs.store.record_worker_terminal(**args)[1]
                before = runs.get_run(rid)
                assert c.save()
                runs.stop_run(rid)
        with server_at(tmp_path, path) as restored:
            store = service(restored, rid).store
            row, accepted = store.record_worker_terminal(**args)
            assert accepted is committed and row == before == store.get(rid)


def test_low_level_seed_cannot_bypass_cooperative_barrier(queue_redis, business):
    with separated(queue_redis, business) as (group, a, b):
        unbound = RedisLeaseQueue(group.namespace, redis_client=business)
        with pytest.raises(control.RecoveryRejectedError):
            unbound.enqueue_recovery_seed(
                0, "a", "{}", identity="foreign", priority=1, max_retries=1,
                deadline=unbound.recovery_time() + 10, owner_epoch=1, owner_key=None,
                dataset=a.dataset, generation=a.generation,
            )
        assert not business.hlen(unbound.key_payload)
        assert business.hget(unbound.key_seed_proofs, "count") == "0"
