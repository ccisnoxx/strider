"""在独占 Redis 上重放 RDB，验证业务提交、控制回执和后继执行的边界。"""

from dataclasses import replace
import json
import tempfile
import time
from types import SimpleNamespace
from uuid import uuid4

import pytest

from strider import control
from strider.control import worker_entry
from strider.control.execution import ExecutionProbeResult, SpawnedExecution
from strider.control.supervisor import _OwnedWorker
from strider.queue import RedisLeaseQueue
from test_control_cooperation import plan, stream
from test_control_create_once import service
from test_control_recovery import PLAN, activate, create, fail_after_activation, root_request, stream_for
from test_control_recovery import runs  # noqa: F401
from test_cross_redis_authority import business, expire, mutate  # noqa: F401
from test_diagnostics_inventory import local_redis, server_at
from test_review3_stage1_queue import queue_redis  # noqa: F401


@pytest.fixture
def restartable(tmp_path):
    with tempfile.TemporaryDirectory(dir="/tmp") as directory:
        yield lambda: server_at(tmp_path, directory + "/redis.sock")


EMPTY = replace(PLAN, seed_count=0)


def proof(store, rid, code=0):
    return control.LocalExitProof(rid, 1, "host", "sup", "pid:123", code,
                                  "local_process.poll", store.server_time(), 123, 1.0)


def terminal(store, rid, status=control.RunStatus.SUCCEEDED):
    return store.record_worker_terminal(
        rid, activation_token="current", owner_epoch=1, status=status, exit_code=int(status == control.RunStatus.FAILED),
    )


@pytest.mark.parametrize("action", ["ack", "progress", "renew", "nack", "child", "claim", "publish", "finish"])
def test_old_grant_cannot_write_to_restored_business(runs, restartable, action):
    rid = uuid4().hex
    active = activate(runs, create(runs, rid).record)
    with restartable() as c:
        with stream_for(runs, active, [], business=c) as (executor, q):
            seed = executor.recovery_stream
            assert seed.enqueue(root_request(), 2)
            if action == "finish":
                assert seed.enqueue(root_request("b"), 2)
            if action not in {"claim", "publish", "finish"}:
                lease, = q.claim("old")
            assert c.save()
    with restartable() as restored:
        before = runs.get_run(rid)
        if action in {"claim", "publish", "finish"}:
            with pytest.raises(ValueError):
                if action == "claim":
                    q.claim("old")
                elif action == "publish":
                    seed.enqueue(root_request("b"), 2)
                else:
                    seed.finish()
        else:
            assert not mutate(q, lease, action)
        assert not restored.hlen(q.key_run_results) and not restored.hexists(q.key_payload, "child")
        assert not restored.zcard(q.key_dead)
        if action == "claim":
            assert not restored.hlen(q.key_lease)
        row = runs.get_run(rid)
        assert row.seed_cursor == before.seed_cursor and not row.seed_complete
        with pytest.raises(ValueError):
            with stream_for(runs, active, [], business=restored):
                pytest.fail("同一执行不能重新认可换过进程的业务库")


@pytest.mark.parametrize("change", ["deleted", "revoked_and_rolled_back", "changed", "shorter"])
def test_no_blind_rebind_after_losing_business_authority(runs, restartable, change):
    rid = uuid4().hex
    active = activate(runs, create(runs, rid).record)
    with restartable() as c:
        with stream_for(runs, active, [], business=c) as (executor, q):
            seed = executor.recovery_stream
            assert seed.enqueue(root_request(), 2)
            if change == "revoked_and_rolled_back":
                assert c.save()
                seed.abort()
            else:
                if change == "deleted":
                    c.delete(q.key_seed_owner)
                elif change == "changed":
                    c.set(q.key_seed_owner, "foreign")
                else:
                    c.hdel(q.key_seed_proofs, "0", "id:a")
                    c.hset(q.key_seed_proofs, "count", 0)
                fail_after_activation(runs, active)
                active = activate(runs, create(runs, uuid4().hex, rid).record)
                old = c.get(q.key_seed_owner)
                with pytest.raises(ValueError):
                    with stream_for(runs, active, [], business=c):
                        pytest.fail("业务身份或位置缺证，不可接管")
                assert c.get(q.key_seed_owner) == old
                return
    with restartable() as c:
        old = c.get(q.key_seed_owner)
        with pytest.raises(ValueError):
            with stream_for(runs, active, [], business=c):
                pytest.fail("快照回退不应复活同一执行")
        assert c.get(q.key_seed_owner) == old


@pytest.mark.parametrize("reuse_id", [False, True])
def test_control_rollback_cannot_replace_a_sibling_owner(restartable, business, reuse_id):
    root, first = uuid4().hex, uuid4().hex
    with restartable() as c:
        runs = service(c, root)
        active = activate(runs, create(runs, root).record)
        with stream_for(runs, active, [], business=business) as (executor, q):
            assert executor.recovery_stream.enqueue(root_request(), 2)
        fail_after_activation(runs, active)
        assert c.save()
        chosen = activate(runs, create(runs, first, root).record)
        with stream_for(runs, chosen, [], business=business):
            owner = business.get(q.key_seed_owner)
    with restartable() as c:
        runs = service(c, root)
        sibling = activate(runs, create(runs, first if reuse_id else uuid4().hex, root).record)
        with pytest.raises(control.RecoveryRejectedError):
            with stream_for(runs, sibling, [], business=business):
                pytest.fail("后继必须与业务库实际持有者属于同一条恢复链")
        assert business.get(q.key_seed_owner) == owner


@pytest.mark.parametrize("lost", ["before", "after"])
def test_ambiguous_handover_can_continue_after_an_unbound_generation(runs, business, monkeypatch, lost):
    rid = uuid4().hex
    active = activate(runs, create(runs, rid).record)
    with stream_for(runs, active, [], business=business) as (executor, q):
        assert executor.recovery_stream.enqueue(root_request(), 2)
    fail_after_activation(runs, active)
    middle = activate(runs, create(runs, uuid4().hex, rid).record)
    bind = RedisLeaseQueue._bind_recovery_owner

    def interrupted(self, *args, **kwargs):
        if lost == "after":
            bind(self, *args, **kwargs)
        raise ConnectionError("lost binding response")

    with monkeypatch.context() as m:
        m.setattr(RedisLeaseQueue, "_bind_recovery_owner", interrupted)
        with pytest.raises(ConnectionError):
            with stream_for(runs, middle, [], business=business):
                pytest.fail("未确认绑定")
    fail_after_activation(runs, middle)
    next_run = activate(runs, create(runs, uuid4().hex, middle.run_id).record)
    fail_after_activation(runs, next_run)
    last = activate(runs, create(runs, uuid4().hex, next_run.run_id).record)
    with stream_for(runs, last, [root_request("b")], business=business) as (executor, queue):
        assert executor.seed_start_requests() == 1
        assert business.hget(queue.key_seed_proofs, "count") == "2"
        assert runs.get_run(last.run_id).seed_complete


@pytest.mark.parametrize("fault", ["heartbeat", "renew", "failed", "stopped", "claim", "rebind"])
def test_control_rollback_cannot_reanimate_same_db_execution(restartable, fault):
    rid = uuid4().hex
    with restartable() as c:
        runs = service(c, rid)
        active = activate(runs, create(runs, rid).record)
        with stream_for(runs, active, []) as (executor, q):
            assert executor.recovery_stream.enqueue(root_request(), 2)
            assert c.save()
            runs.stop_run(rid)
    with restartable() as restored:
        runs = service(restored, rid)
        store = runs.store
        before = store.get(rid)
        assert before.status == control.RunStatus.RUNNING
        if fault == "renew":
            row, ok = store.renew_owner(rid, "sup", 1, 40)
            assert ok and row.status == control.RunStatus.STOPPING
            return
        if fault == "heartbeat":
            assert not store.record_worker_heartbeat(rid, activation_token="current", owner_epoch=1)
        elif fault in ("failed", "stopped"):
            assert not terminal(store, rid, control.RunStatus(fault))[1]
        else:
            with pytest.raises(ValueError):
                if fault == "claim":
                    q.claim("old")
                else:
                    with stream_for(runs, active, []):
                        pytest.fail("回退后应拒绝激活身份")
        assert store.get(rid) == before and not restored.hlen(q.key_lease)


@pytest.mark.parametrize("route", ["release", "reconcile", "transition"])
@pytest.mark.parametrize("evidence", ["none", "late_file", "committed"])
def test_exit_proof_cannot_create_success_after_rollback(restartable, business, route, evidence):
    rid = uuid4().hex
    with restartable() as c:
        runs = service(c, rid)
        active = activate(runs, create(runs, rid, plan=EMPTY).record)
        with stream_for(runs, active, [], business=business) as (executor, _):
            executor.recovery_stream.finish()
            if evidence == "committed":
                assert terminal(runs.store, rid)[1]
            assert c.save()
            runs.stop_run(rid)
    with restartable() as c:
        store = service(c, rid).store
        receipt = dict(run_id=rid, status="succeeded", exit_code=0, owner_epoch=1) if evidence == "late_file" else None
        row, ok = store.record_exit_proof(proof(store, rid), receipt=receipt)
        assert ok and row.exit_proof
        assert bool(row.terminal_receipt) == (evidence == "committed")
        if route == "release":
            row, ok = store.release_owner(rid, "sup", 1, final_status=control.RunStatus.SUCCEEDED, exit_code=0)
        elif route == "reconcile":
            expire(store, rid)
            row, ok = store.reconcile_expired_run(rid, expected_owner_epoch=1)
        else:
            def succeed():
                return store.transition(rid, expected_statuses=None,
                                        updater=lambda r: setattr(r, "status", control.RunStatus.SUCCEEDED))
            if evidence != "committed":
                with pytest.raises(control.RecoveryRejectedError):
                    succeed()
                assert store.get(rid) == row
                return
            row, ok = succeed()
        assert ok and row.exit_proof
        assert (row.status == control.RunStatus.SUCCEEDED) == (evidence == "committed")


def test_restored_split_cooperation_cannot_use_old_member_votes(queue_redis, restartable):
    p = plan(1)
    with restartable() as c:
        g = control.RedisCooperation(c, "demo", p, {})
        g.prepare()
        with stream(queue_redis, p, "seeder", business=c) as a, stream(queue_redis, p, "consumer", business=c) as b:
            assert not a.arrive() and b.arrive() and a.arrive()
            assert c.save()
            b.abort()
    with restartable() as restored:
        with pytest.raises(ValueError):
            a.maintain_membership()
        group = control.RedisCooperation(restored, "demo", p, {})
        with pytest.raises(ValueError):
            with stream(queue_redis, p, "consumer", business=restored) as replacement:
                replacement.arrive()
        assert group._state().state == "open"


def test_delayed_handoff_is_fenced_before_replacing_pending_owner(runs, business, monkeypatch):
    rid = uuid4().hex
    root = activate(runs, create(runs, rid).record)
    with stream_for(runs, root, [], business=business) as (executor, q):
        assert executor.recovery_stream.enqueue(root_request(), 2)
    fail_after_activation(runs, root)
    second = activate(runs, create(runs, uuid4().hex, rid).record)
    bind = RedisLeaseQueue._bind_recovery_owner
    delayed = []

    def lose(*args, **kwargs):
        delayed.append(lambda: bind(*args, **kwargs))
        raise ConnectionError("already in flight")

    with monkeypatch.context() as m:
        m.setattr(RedisLeaseQueue, "_bind_recovery_owner", lose)
        with pytest.raises(ConnectionError):
            with stream_for(runs, second, [], business=business):
                pytest.fail("响应已丢失")
    fail_after_activation(runs, second)
    last = activate(runs, create(runs, uuid4().hex, second.run_id).record)

    def interleave(*args, **kwargs):
        with pytest.raises(ValueError):
            delayed.pop()()
        return bind(*args, **kwargs)

    monkeypatch.setattr(RedisLeaseQueue, "_bind_recovery_owner", interleave)
    with stream_for(runs, last, [root_request("b")], business=business) as (executor, q):
        assert executor.seed_start_requests() == 1
        assert runs.get_run(last.run_id).seed_complete and not delayed


@pytest.mark.parametrize("damage", ["missing", "blank", "malformed", "other_dataset"])
def test_invalid_binding_never_spends_unique_successor(runs, business, damage):
    rid, next_id = uuid4().hex, uuid4().hex
    active = activate(runs, create(runs, rid).record)
    with stream_for(runs, active, [], business=business):
        pass
    fail_after_activation(runs, active)
    c, key = runs.store.redis_client, runs.store._run_key(rid)
    raw = json.loads(c.get(key))
    if damage == "missing":
        del raw["seed_binding"]
    elif damage == "blank":
        raw["seed_binding"] = ["", ""]
    elif damage == "malformed":
        raw["seed_binding"][1] = "{}"
    else:
        owner = json.loads(raw["seed_binding"][0])
        owner[1] = "other"
        raw["seed_binding"][0] = json.dumps(owner)
    c.set(key, json.dumps(raw))
    with pytest.raises(control.RecoveryRejectedError):
        create(runs, next_id, rid)
    assert json.loads(c.get(key)) == raw and not runs.get_run(next_id)
    assert not c.sismember(runs.store._prefix + ":runs:once", next_id)
    assert runs.command_queue.stats().pending == 0


@pytest.mark.parametrize("route", ["release", "reconcile", "terminal"])
@pytest.mark.parametrize("pending", [False, True])
def test_inherited_exhaustion_does_not_prove_consumer_was_bound(runs, business, monkeypatch, route, pending):
    p = replace(EMPTY, mode="consume_only")
    rid, next_id = uuid4().hex, uuid4().hex
    active = activate(runs, create(runs, rid, plan=p).record)
    with stream_for(runs, active, [], business=business) as (executor, _):
        executor.recovery_stream.finish()
    fail_after_activation(runs, active)
    last = activate(runs, create(runs, next_id, rid, p).record)
    assert last.seed_complete
    if pending:
        def lose(*args, **kwargs):
            raise ConnectionError("pending")

        monkeypatch.setattr(RedisLeaseQueue, "_bind_recovery_owner", lose)
        with pytest.raises(ConnectionError):
            with stream_for(runs, last, [], business=business):
                pytest.fail("响应已丢失")
    store = runs.store
    if route == "terminal":
        assert not terminal(store, next_id)[1]
        assert not store.get(next_id).terminal_receipt
        return
    assert store.record_exit_proof(proof(store, next_id))[1]
    if route == "release":
        row, ok = store.release_owner(next_id, "sup", 1, final_status=control.RunStatus.SUCCEEDED, exit_code=0)
    else:
        expire(store, next_id)
        row, ok = store.reconcile_expired_run(next_id, expected_owner_epoch=1)
    assert ok and row.status == control.RunStatus.FAILED and row.exit_proof


@pytest.mark.parametrize("fault", ["owner", "progress", "backlog"])
def test_worker_rechecks_business_before_success(runs, business, monkeypatch, fault):
    rid = uuid4().hex
    active = activate(runs, create(runs, rid, plan=EMPTY).record)
    with stream_for(runs, active, [], business=business) as (executor, q):
        seed = executor.recovery_stream
        seed.finish()
        result = {"execution_status": "succeeded", "delivery_status": "complete"}

        def finish(**kwargs):
            if fault == "owner":
                business.delete(q.key_seed_owner)
            elif fault == "progress":
                business.delete(q.key_seed_proofs)
            else:
                assert q.enqueue("late", "{}")

        def factory(**kwargs):
            return SimpleNamespace(run_blocking=finish, result=SimpleNamespace(to_dict=lambda: result))

        factory.__strider_recovery_plans__ = [EMPTY]
        monkeypatch.setattr(worker_entry, "_load_target", lambda spec: factory)
        monkeypatch.setattr(seed, "bind", lambda obj: None)
        code, status, _, result = worker_entry._execute_worker_detailed("worker", rid, {}, recovery=seed)
        assert code != 0 and status == control.RunStatus.FAILED


@pytest.mark.parametrize("outage", ["none", "business", "control"])
def test_abort_attempts_both_revoke_paths_and_preserves_failure(runs, business, monkeypatch, outage):
    rid = uuid4().hex
    active = activate(runs, create(runs, rid, plan=EMPTY).record)
    with stream_for(runs, active, [], business=business) as (executor, q):
        seed = executor.recovery_stream
        seed.finish()
        old = business.get(q.key_seed_owner)

        def disconnect(*args, **kwargs):
            raise ConnectionError("unavailable")

        with monkeypatch.context() as m:
            if outage == "business":
                m.setattr(q, "_revoke_recovery_owner", disconnect)
            if outage == "control":
                m.setattr(runs.store, "_script_worker_event", disconnect)
            if outage == "none":
                seed.abort()
            else:
                with pytest.raises(ConnectionError):
                    seed.abort()
        if outage != "business":
            assert business.get(q.key_seed_owner) == "!" + old
        if outage != "control":
            assert not terminal(runs.store, rid)[1]
            assert not runs.store.record_worker_heartbeat(rid, owner_epoch=1, activation_token="current")
            with pytest.raises(control.RecoveryRejectedError):
                with stream_for(runs, active, [], business=business):
                    pytest.fail("撤销后不允许同代重新开始")
        assert terminal(runs.store, rid, control.RunStatus.FAILED)[1]


def test_late_file_cannot_override_committed_stop_or_block_exit_proof(runs, business):
    rid = uuid4().hex
    active = activate(runs, create(runs, rid, plan=EMPTY).record)
    with stream_for(runs, active, [], business=business) as (executor, _):
        executor.recovery_stream.finish()
        runs.stop_run(rid)
        stopped, accepted = terminal(runs.store, rid, control.RunStatus.STOPPED)
        assert accepted
        late = dict(run_id=rid, status="succeeded", exit_code=0, owner_epoch=1)
        row, ok = runs.store.record_exit_proof(proof(runs.store, rid), receipt=late)
        assert ok and row.exit_proof and row.terminal_receipt == stopped.terminal_receipt
        expire(runs.store, rid)
        final, ok = runs.store.reconcile_expired_run(rid, expected_owner_epoch=1)
        assert ok and final.status == control.RunStatus.STOPPED


@pytest.mark.parametrize("route", ["release", "reconcile", "transition"])
def test_zero_exit_without_receipt_never_completes_unconfirmed_cancellation(runs, business, monkeypatch, route):
    rid = uuid4().hex
    active = activate(runs, create(runs, rid, plan=EMPTY).record)
    store = runs.store
    with stream_for(runs, active, [], business=business) as (executor, q):
        seed = executor.recovery_stream
        seed.finish()
        assert q.enqueue("still-pending", "{}")

        def exit_early(**kwargs):
            raise SystemExit(0)

        def factory(**kwargs):
            return SimpleNamespace(run_blocking=exit_early)

        def unavailable(*args, **kwargs):
            raise ConnectionError("control unavailable")

        factory.__strider_recovery_plans__ = [EMPTY]
        monkeypatch.setattr(worker_entry, "_load_target", lambda spec: factory)
        monkeypatch.setattr(seed, "bind", lambda obj: None)
        with pytest.raises(SystemExit) as exited:
            worker_entry._execute_worker_detailed("demo", rid, {}, recovery=seed)
        assert exited.value.code == 0
        with monkeypatch.context() as m:
            m.setattr(store, "_script_worker_event", unavailable)
            worker_entry._abort_recovery(seed)
        assert business.get(q.key_seed_owner).startswith("!") and q.stats().ready == 1
        assert not store.get(rid).terminal_receipt
        assert store.record_exit_proof(proof(store, rid))[1]
        if route == "transition":
            with pytest.raises(control.RecoveryRejectedError):
                store.transition(rid, expected_statuses=None, updater=lambda r: setattr(r, "status", control.RunStatus.SUCCEEDED))
            assert store.get(rid).status == control.RunStatus.RUNNING
            return
        if route == "release":
            row, ok = store.release_owner(rid, "sup", 1, final_status=control.RunStatus.SUCCEEDED, exit_code=0)
        else:
            expire(store, rid)
            row, ok = store.reconcile_expired_run(rid, expected_owner_epoch=1)
        assert ok and row.status == control.RunStatus.FAILED
        assert row.exit_proof and not row.terminal_receipt and not store.count_active_runs()


def test_promoted_replica_refuses_inflight_ack_but_accepts_verified_successor(queue_redis, business, tmp_path):
    rid = uuid4().hex
    runs = service(business, rid)
    active = activate(runs, create(runs, rid).record)
    with stream_for(runs, active, [], business=queue_redis) as (executor, q):
        assert executor.recovery_stream.enqueue(root_request(), 2)
        lease, = q.claim("old")
        grant = q._worker_grant()
    # 两端均为本次 pytest 独占实例。等租约同步后提升副本，再送达旧主签发的在途操作。
    port = queue_redis.connection_pool.connection_kwargs["port"]
    with local_redis(tmp_path, "--replicaof", "127.0.0.1", str(port)) as promoted:
        deadline = time.monotonic() + 12
        while not promoted.hexists(q.key_lease, lease.request_id):
            assert time.monotonic() < deadline, "未同步到租约"
            time.sleep(0.05)
        promoted.replicaof("NO", "ONE")
        assert promoted.info("replication")["role"] == "master"
        assert promoted.get(q.key_seed_owner) == json.loads(grant)["owner"]
        switched = RedisLeaseQueue(q.queue_id, redis_client=promoted)
        switched._bind_cooperation(lambda: grant, None)
        assert not switched.ack(lease.request_id, lease.lease_token)
        assert promoted.hexists(q.key_lease, lease.request_id) and not promoted.hlen(q.key_run_results)
        fail_after_activation(runs, active)
        successor = activate(runs, create(runs, uuid4().hex, rid).record)
        with stream_for(runs, successor, [root_request("b")], business=promoted) as (executor, queue):
            assert executor.seed_start_requests() == 1
            assert promoted.hget(queue.key_seed_proofs, "count") == "2"
            assert promoted.get(queue.key_seed_owner) != json.loads(grant)["owner"]


@pytest.mark.parametrize("committed", [control.RunStatus.STOPPED, control.RunStatus.SUCCEEDED])
def test_supervisor_uses_receipt_committed_during_exit_observation(runs, business, tmp_path, monkeypatch, committed):
    rid = uuid4().hex
    active = activate(runs, create(runs, rid, plan=EMPTY).record)
    with stream_for(runs, active, [], business=business) as (executor, _):
        executor.recovery_stream.finish()
    store = runs.store
    sup = control.WorkerSupervisor(store, runs.command_queue, {}, supervisor_id="sup", host_id="host")
    receipt = tmp_path / "receipt.json"
    conflicting = "succeeded" if committed == control.RunStatus.STOPPED else "stopped"
    receipt.write_text(json.dumps(dict(run_id=rid, owner_epoch=1, status=conflicting, exit_code=0)))
    proc = SimpleNamespace(pid=123, poll=lambda: 0)
    execution = SpawnedExecution("local_process", "pid:123", pid=123, process_birth_time=1.0, proc=proc)
    worker = _OwnedWorker(rid, 1, execution, proc, {"receipt_file": str(receipt)})
    probe = ExecutionProbeResult(False, True, 0)
    save = store.record_exit_proof

    def interleave(*args, **kwargs):
        assert terminal(store, rid, committed)[1]
        return save(*args, **kwargs)

    with monkeypatch.context() as m:
        m.setattr(store, "record_exit_proof", interleave)
        assert not sup._finalize_worker(worker, probe, False)
    assert store.get(rid).exit_proof and not store.get(rid).status.is_terminal
    assert sup._finalize_worker(worker, probe, False)
    assert store.get(rid).status == committed


@pytest.mark.parametrize("action", [
    "inject_both", "late_receipt", "drop_proof", "drop_receipt", "rewrite_receipt", "rewrite_proof", "drop_code",
])
def test_generic_transition_cannot_forge_or_change_final_evidence(runs, business, action):
    rid = uuid4().hex
    active = activate(runs, create(runs, rid, plan=EMPTY).record)
    with stream_for(runs, active, [], business=business) as (executor, _):
        executor.recovery_stream.finish()
    store = runs.store
    observation = proof(store, rid)
    file = dict(run_id=rid, owner_epoch=1, status="succeeded", exit_code=0, run_result={"pending_events": 0})
    if action != "inject_both":
        assert store.record_exit_proof(observation, receipt=None if action == "late_receipt" else file)[1]
    original = store.get(rid)

    def tamper(row):
        if action == "inject_both":
            row.exit_proof, row.exit_code, row.terminal_receipt = observation, 0, file
        elif action == "late_receipt":
            row.terminal_receipt = file
        else:
            row.status = control.RunStatus.SUCCEEDED
            if action == "drop_proof":
                row.exit_proof = None
            elif action == "drop_code":
                row.exit_code = None
            elif action == "drop_receipt":
                row.terminal_receipt = None
            elif action == "rewrite_proof":
                row.exit_proof = replace(observation, observed_at=observation.observed_at + 1)
            else:
                row.terminal_receipt["run_result"]["pending_events"] = 1

    with pytest.raises(control.RecoveryRejectedError):
        store.transition(rid, expected_statuses=None, updater=tamper)
    assert store.get(rid) == original and store.count_active_runs() == 1
    if action != "inject_both":
        final, ok = store.release_owner(rid, "sup", 1, final_status=control.RunStatus.SUCCEEDED, exit_code=0)
        expected = control.RunStatus.FAILED if action == "late_receipt" else control.RunStatus.SUCCEEDED
        assert ok and final.status == expected and final.exit_proof == observation
