"""恢复前缀、协作屏障与组结算的真实 Redis 交错回归。"""
import json
from types import SimpleNamespace
from uuid import uuid4

import pytest
import redis

from strider import control
from strider.control import worker_entry
from strider.diagnostics import queue_inventory
from test_control_cooperation import plan, stream
from test_control_recovery import activate, create, fail_after_activation, root_request, stream_for
from test_control_recovery import runs  # noqa: F401
from test_cooperative_acks import group_members, sealed_records
from test_review3_stage1_queue import queue_redis  # noqa: F401


def test_last_consumer_cannot_start_after_seeder_stop(queue_redis):
    c, p = queue_redis, plan()
    group = control.RedisCooperation(c, "demo", p, {})
    group.prepare()
    with stream(c, p, "seeder") as a, stream(c, p, "consumer") as b:
        assert not a.arrive()
        a.store.transition("seeder", expected_statuses=None, updater=lambda r: setattr(r, "status", control.RunStatus.STOPPING))
        with pytest.raises(ValueError):
            b.arrive()
        assert not b.slots


@pytest.mark.parametrize("damage", ["header", "dataset", "seed_ttl", "member", "arrivals"])
def test_broken_barrier_cannot_publish_after_grant(queue_redis, monkeypatch, damage):
    c, p = queue_redis, plan(1)
    group = control.RedisCooperation(c, "demo", p, {})
    group.prepare()
    with stream(c, p, "seeder") as a, stream(c, p, "consumer") as b:
        assert not a.arrive() and b.arrive() and a.arrive()
        q = a.queue
        enqueue = q.enqueue_recovery_seed

        def damage_then_publish(*args, **kwargs):
            if damage == "header":
                c.delete(q.key_cooperative_ack_header)
            elif damage == "dataset":
                c.hset(q.key_cooperative_ack_header, "dataset", "switched")
            elif damage == "seed_ttl":
                c.expire(q.key_seed_proofs, 60)
            elif damage == "member":
                c.hdel(q.key_cooperation, "seen:2")
            else:
                c.hset(q.key_cooperation, "arrivals", 1)
            return enqueue(*args, **kwargs)

        monkeypatch.setattr(q, "enqueue_recovery_seed", damage_then_publish)
        with pytest.raises(ValueError):
            a.enqueue(root_request(), 3)
        assert c.hlen(q.key_payload) == 0 and c.hget(q.key_seed_proofs, "count") == b"0"


@pytest.mark.parametrize("damage", ["missing_seal", "missing_source", "lost_proposal", "seed_ttl", "pending"])
def test_prepare_does_not_accept_damaged_existing_headers(queue_redis, damage):
    c, p = queue_redis, plan()
    group = control.RedisCooperation(c, "demo", p, {})
    group.prepare()
    q = group._queue
    if damage == "lost_proposal":
        c.hdel(q.key_cooperation, "proposal")
        c.hset(q.key_cooperation, "noise", "")
    elif damage == "seed_ttl":
        c.expire(q.key_seed_proofs, 60)
    elif damage == "pending":
        c.hset(q.key_cooperative_ack_header, "pending", "reference")
    else:
        c.hdel(q.key_cooperative_ack_header, damage.removeprefix("missing_"))
    with pytest.raises(ValueError):
        group.prepare()


def test_delayed_renew_cannot_shorten_member_grant(queue_redis):
    c, p = queue_redis, plan()
    group = control.RedisCooperation(c, "demo", p, {})
    group.prepare()
    with stream(c, p, "consumer") as b:
        assert not b.arrive()
        rec, old = b._current_member()
        assert b.store.renew_owner("consumer", "sup", rec.owner_epoch, 60)[1]
        b._refresh("renew")
        new = c.hget(b.queue.key_cooperation, "until:2")
        assert float(new) > old
        group._member("renew", rec, b.owner_key, old)
        assert c.hget(b.queue.key_cooperation, "until:2") == new


@pytest.mark.parametrize("after_write", [False, True])
def test_lost_cursor_confirmation_retries_same_position(runs, monkeypatch, after_write):
    rid = uuid4().hex
    active = activate(runs, create(runs, rid).record)
    with stream_for(runs, active, []) as (executor, q):
        seed = executor.recovery_stream
        report = seed._report

        def fail_once(*args, **kwargs):
            if kwargs.get("confirmed"):
                if after_write:
                    report(*args, **kwargs)
                raise redis.ConnectionError("cursor reply lost")
            return report(*args, **kwargs)

        with monkeypatch.context() as m:
            m.setattr(seed, "_report", fail_once)
            with pytest.raises(redis.ConnectionError):
                seed.enqueue(root_request("a"), 3)
        assert seed.position == seed.cursor == 0
        assert runs.get_run(rid).seed_cursor == int(after_write)
        with pytest.raises(ValueError):
            seed.enqueue(root_request("a", "changed"), 3)
        assert not seed.enqueue(root_request("a"), 3)
        assert seed.enqueue(root_request("b"), 3)
        seed.finish()
        assert q.stats().ready == 2 and runs.get_run(rid).seed_complete


@pytest.mark.parametrize("damage", ["generation", "ttl", "terminal", "control_generation"])
def test_admission_rechecks_frozen_generation_and_active_control(runs, monkeypatch, damage):
    rid = uuid4().hex
    active = activate(runs, create(runs, rid).record)
    c = runs.store.redis_client
    with stream_for(runs, active, [root_request("a"), root_request("b")]) as (executor, q):
        publish = q.enqueue_recovery_seed

        def interleave(*args, **kwargs):
            if damage == "generation":
                c.hset(q.key_seed_proofs, "generation", "replacement")
            elif damage == "ttl":
                c.expire(q.key_seed_proofs, 60)
            elif damage == "terminal":
                assert runs.store.record_worker_terminal(
                    rid, activation_token="current", owner_epoch=1, status=control.RunStatus.FAILED, exit_code=1,
                )[1]
            else:
                key = runs.store._run_key(rid)
                rec = json.loads(c.get(key))
                c.set(key, json.dumps(dict(rec, seed_generation="other")))
            return publish(*args, **kwargs)

        monkeypatch.setattr(q, "enqueue_recovery_seed", interleave)
        with pytest.raises(ValueError):
            executor.seed_start_requests()
        assert not q.stats().active and runs.get_run(rid).seed_cursor == 0


@pytest.mark.parametrize("damage", ["removed", "replacement", "shorter", "ttl"])
def test_finish_requires_same_complete_seed_index(runs, damage):
    rid = uuid4().hex
    active = activate(runs, create(runs, rid).record)
    with stream_for(runs, active, []) as (executor, q):
        seed = executor.recovery_stream
        for key in ("a", "b"):
            assert seed.enqueue(root_request(key), 3)
        c = runs.store.redis_client
        if damage == "removed":
            c.delete(q.key_seed_proofs)
        elif damage == "replacement":
            c.hset(q.key_seed_proofs, "generation", "replacement")
        elif damage == "shorter":
            c.hdel(q.key_seed_proofs, "id:b", "1")
            c.hset(q.key_seed_proofs, "count", 1)
        else:
            c.expire(q.key_seed_proofs, 60)
        with pytest.raises(ValueError):
            seed.finish()
        assert not seed.complete and not runs.get_run(rid).seed_complete
        assert c.exists(q.key_seed_proofs) == (damage != "removed")


def test_missing_successor_cannot_be_repaired_to_null_by_generic_write(runs):
    fail_after_activation(runs, activate(runs, create(runs, "first").record))
    create(runs, "second", "first")
    c, key = runs.store.redis_client, runs.store._run_key("first")
    raw = json.loads(c.get(key))
    del raw["successor_run_id"]
    c.set(key, json.dumps(raw))
    try:
        runs.store.transition("first", expected_statuses=None, updater=lambda row: setattr(row, "error", "late"))
    except control.RecoveryRejectedError:
        pass
    assert "successor_run_id" not in json.loads(c.get(key))
    with pytest.raises(control.RecoveryRejectedError):
        create(runs, "fork", "first")
    assert runs.command_queue.stats().pending == 1


@pytest.mark.parametrize("damage", ["lost_reservation", "missing_dataset", "wrong_prefix"])
def test_successor_rejects_orphaned_or_inconsistent_checkpoint(runs, damage):
    rid = uuid4().hex
    active = activate(runs, create(runs, rid).record)
    with stream_for(runs, active, []) as (executor, _):
        assert executor.recovery_stream.enqueue(root_request(), 3)
    fail_after_activation(runs, active)
    c, key = runs.store.redis_client, runs.store._run_key(rid)
    if damage == "lost_reservation":
        c.srem(runs.store._prefix + ":runs:once", rid)
    else:
        raw = json.loads(c.get(key))
        if damage == "missing_dataset":
            raw["seed_dataset"] = None
        else:
            raw["seed_verified"] = 2
        c.set(key, json.dumps(raw))
    before = c.get(key)
    with pytest.raises(control.RecoveryRejectedError):
        create(runs, "next", rid)
    assert c.get(key) == before and not runs.get_run("next") and runs.command_queue.stats().pending == 0


@pytest.mark.parametrize("damage", ["owner_lease", "verified", "receipt_epoch", "exit_code", "receipt_code",
                                     "delivery", "events", "incomplete", "malformed"])
def test_settlement_rejects_contradictory_terminal_evidence(queue_redis, damage):
    with group_members(queue_redis, 1) as (group, a, b):
        lease, = a.queue.claim("worker")
        assert a.queue.ack(lease.request_id, lease.lease_token)
        rows = sealed_records(a, b)
        assert group.settle(rows).succeeded == 1
        row = rows[1]
        receipt = row.terminal_receipt
        if damage == "owner_lease":
            row.owner_lease_expires_at = a.store.server_time() + 60
        elif damage == "verified":
            row.seed_verified = 0
        elif damage == "receipt_epoch":
            receipt["owner_epoch"] = True
        elif damage == "exit_code":
            row.exit_code = False
        elif damage == "receipt_code":
            receipt["exit_code"] = False
        elif damage == "malformed":
            row.terminal_receipt = ["not-a-receipt"]
        elif damage == "delivery":
            receipt["run_result"]["delivery_status"] = "partial_failure"
        elif damage == "events":
            receipt["run_result"]["pending_events"] = 1
        else:
            receipt["run_result"]["shutdown_incomplete"] = True
        assert group.settle(rows) is None


@pytest.mark.parametrize("name", ["pending_root_acks", "acknowledged_epochs", "staged_ts", "meta"])
def test_cannot_seal_while_cleanup_is_incomplete(queue_redis, name):
    with group_members(queue_redis, 0) as (_, a, b):
        key = getattr(a.queue, "key_" + name)
        if name == "staged_ts":
            queue_redis.zadd(key, {"pending": 1})
        else:
            queue_redis.hset(key, "pending", "value")
        with pytest.raises(ValueError):
            a.seal_acks()
        assert not queue_redis.hget(a.queue.key_cooperative_ack_header, "seal")


def test_late_pending_ack_invalidates_settlement(queue_redis):
    with group_members(queue_redis, 0) as (group, a, b):
        rows = sealed_records(a, b)
        queue_redis.hset(a.queue.key_pending_root_acks, "late", "pending")
        assert "cooperative_acks" not in queue_inventory(a.queue)
        assert group.settle(rows) is None


@pytest.mark.parametrize("count,damage", [
    (0, "seed_verified"), (1, "seed_verified"), (1, "short"), (0, "seed_intent"), (1, "owner_lease_expires_at"),
])
def test_persisted_member_progress_cannot_be_inferred(queue_redis, count, damage):
    with group_members(queue_redis, count) as (group, a, b):
        if count:
            lease, = a.queue.claim("worker")
            assert a.queue.ack(lease.request_id, lease.lease_token)
        rows = sealed_records(a, b)
        key = b.store._run_key("consumer")
        data = json.loads(queue_redis.get(key))
        if damage == "short":
            data["seed_verified"] = 0
        else:
            del data[damage]
        queue_redis.set(key, json.dumps(data))
        restored = b.store.get("consumer")
        assert restored.has_cooperation and restored.cooperation is None
        assert group.settle([rows[0], restored]) is None


@pytest.mark.parametrize("stage", ["prepare", "bind", "publish"])
def test_seed_does_not_overwrite_pending_epoch(queue_redis, stage):
    c, p = queue_redis, plan(1)
    group = control.RedisCooperation(c, "demo", p, {})
    q = group._queue
    if stage == "publish":
        group.prepare()
        with stream(c, p, "seeder") as a, stream(c, p, "consumer") as b:
            assert not a.arrive() and b.arrive() and a.arrive()
            c.hset(q.key_acknowledged_epochs, "a", "7")
            with pytest.raises(ValueError):
                a.enqueue(root_request(), 3)
            assert c.hget(q.key_seed_proofs, "count") == b"0"
    else:
        c.hset(q.key_acknowledged_epochs, "a", "7")
        with pytest.raises(ValueError):
            if stage == "bind":
                q.bind_recovery_seeds("new", None)
            else:
                group.prepare()
        assert not c.exists(q.key_seed_proofs, q.key_cooperation)
    assert not c.hlen(q.key_payload) and c.hget(q.key_acknowledged_epochs, "a") == b"7"


@pytest.mark.parametrize("lost", ["business", "control"])
def test_same_seeder_can_confirm_lost_exhaustion_reply(queue_redis, monkeypatch, lost):
    c, p = queue_redis, plan(0)
    control.RedisCooperation(c, "demo", p, {}).prepare()
    with stream(c, p, "seeder") as a, stream(c, p, "consumer") as b:
        assert not a.arrive() and b.arrive() and a.arrive()
        target, name = (a.group, "_gate") if lost == "business" else (a, "_report")
        original = getattr(target, name)

        def lose_reply(*args, **kwargs):
            value = original(*args, **kwargs)
            if lost == "business" or args[1]:
                raise redis.ConnectionError("finish reply lost")
            return value

        with monkeypatch.context() as m:
            m.setattr(target, name, lose_reply)
            with pytest.raises(redis.ConnectionError):
                a.finish()
        assert not a.complete and c.hget(a.queue.key_cooperation, "state") == b"seeded"
        assert a.store.get("seeder").seed_complete == (lost == "control")
        a.finish()
        assert a.complete and a.store.get("seeder").seed_complete and b.observed_exhaustion()
        with pytest.raises(ValueError):
            a.enqueue(root_request(), 3)


@pytest.mark.parametrize("damage", ["confirm", "reverse_index", "lost_task", "lost_ready", "finish"])
def test_same_db_rechecks_evidence_at_control_commit(runs, monkeypatch, damage):
    rid = uuid4().hex
    active = activate(runs, create(runs, rid).record)
    with stream_for(runs, active, []) as (executor, q):
        seed = executor.recovery_stream
        c = runs.store.redis_client
        report = seed._report

        if damage == "finish":
            assert seed.enqueue(root_request(), 3) and seed.enqueue(root_request("b"), 3)

        def interleave(*args, **kwargs):
            if kwargs.get("confirmed") or args[1]:
                if damage == "reverse_index":
                    c.hset(q.key_seed_proofs, "id:a", "9")
                elif damage == "lost_task":
                    c.delete(q.key_ready, q.key_payload, q.key_meta)
                elif damage == "lost_ready":
                    c.delete(q.key_ready)
                else:
                    c.delete(q.key_seed_proofs)
            return report(*args, **kwargs)

        monkeypatch.setattr(seed, "_report", interleave)
        with pytest.raises(ValueError):
            if damage == "finish":
                seed.finish()
            else:
                seed.enqueue(root_request(), 3)
        row = runs.get_run(rid)
        assert not row.seed_complete and seed.position == row.seed_cursor == (2 if damage == "finish" else 0)
        assert bool(row.seed_intent) == (damage != "finish")


@pytest.mark.parametrize("expired_at", ["claim", "ack"])
def test_open_group_cannot_use_expired_slot(queue_redis, expired_at):
    c, p = queue_redis, plan(1)
    control.RedisCooperation(c, "demo", p, {}).prepare()
    with stream(c, p, "seeder") as a, stream(c, p, "consumer") as b:
        assert not a.arrive() and b.arrive() and a.arrive()
        assert a.enqueue(root_request(), 3)
        if expired_at == "ack":
            lease, = b.queue.claim("worker")
        c.hset(b.queue.key_cooperation, "until:2", "1")
        if expired_at == "ack":
            assert not b.queue.ack(lease.request_id, lease.lease_token)
        else:
            with pytest.raises(ValueError):
                b.queue.claim("worker")
        assert not c.scard(b.queue.key_cooperative_acks)


@pytest.mark.parametrize("mode", ["deterministic_reseed", "checkpoint"])
def test_successor_rechecks_confirmed_prefix_and_unconfirmed_tail(runs, monkeypatch, mode):
    rid, next_id = uuid4().hex, uuid4().hex
    recovery = control.RecoveryPlan(mode, "binding", "snapshot", 2)
    active = activate(runs, create(runs, rid, plan=recovery).record)
    with stream_for(runs, active, []) as (executor, q):
        seed = executor.recovery_stream
        assert seed.enqueue(root_request(), 3)
        report = seed._report

        def disconnect(*args, **kwargs):
            if kwargs.get("confirmed"):
                raise redis.ConnectionError("queued before control confirmation")
            return report(*args, **kwargs)

        monkeypatch.setattr(seed, "_report", disconnect)
        with pytest.raises(redis.ConnectionError):
            seed.enqueue(root_request("b"), 3)
        assert q.stats().ready == 2 and runs.get_run(rid).seed_cursor == 1
    fail_after_activation(runs, active)
    successor = activate(runs, create(runs, next_id, rid, recovery).record)
    with stream_for(runs, successor, []) as (executor, q):
        seed = executor.recovery_stream
        if mode == "deterministic_reseed":
            assert not seed.enqueue(root_request(), 3)
        with pytest.raises(ValueError):
            seed.enqueue(root_request("b", "changed"), 3)
        assert not seed.enqueue(root_request("b"), 3)
        seed.finish()
        assert q.stats().ready == 2 and runs.get_run(next_id).seed_complete


@pytest.mark.parametrize("state", ["processing", "completed"])
def test_same_db_confirm_accepts_worker_ahead_of_seeder(runs, monkeypatch, state):
    rid = uuid4().hex
    active = activate(runs, create(runs, rid).record)
    with stream_for(runs, active, []) as (executor, q):
        seed = executor.recovery_stream
        report = seed._report

        def interleave(*args, **kwargs):
            if kwargs.get("confirmed"):
                lease, = q.claim("worker")
                if state == "completed":
                    assert q.ack(lease.request_id, lease.lease_token)
            return report(*args, **kwargs)

        monkeypatch.setattr(seed, "_report", interleave)
        assert seed.enqueue(root_request(), 3)
        assert runs.get_run(rid).seed_cursor == 1


def test_cooperative_worker_does_not_accept_partial_success(queue_redis, monkeypatch):
    with group_members(queue_redis, 0) as (_, a, _):
        result = {"execution_status": "succeeded", "delivery_status": "partial_failure", "dead": 1}

        def factory(**kwargs):
            return SimpleNamespace(
                run_blocking=lambda **kwargs: None,
                result=SimpleNamespace(to_dict=lambda: result),
                config=SimpleNamespace(allow_partial_success=True),
            )

        factory.__strider_cooperation_binding__ = dict(binding_id="binding", snapshot_id="snapshot", seed_count=0)
        monkeypatch.setattr(worker_entry, "_load_target", lambda spec: factory)
        monkeypatch.setattr(a, "bind", lambda obj: None)
        code, status, _, actual = worker_entry._execute_worker_detailed("demo", "seeder", {}, recovery=a)
        assert code == 1 and status == control.RunStatus.FAILED and actual == result
        assert not queue_redis.hget(a.queue.key_cooperative_ack_header, "seal")


@pytest.mark.parametrize("field", ["owner_lease_expires_at", "launch_pending", "termination_unverified"])
def test_generic_update_does_not_infer_missing_release_evidence(runs, field):
    rid = uuid4().hex
    fail_after_activation(runs, activate(runs, create(runs, rid).record))
    c, key = runs.store.redis_client, runs.store._run_key(rid)
    raw = json.loads(c.get(key))
    del raw[field]
    c.set(key, json.dumps(raw))
    runs.store.transition(rid, expected_statuses=None, updater=lambda row: setattr(row, "error", "late"))
    assert field not in json.loads(c.get(key))
    with pytest.raises(control.RecoveryRejectedError):
        create(runs, "next", rid)


@pytest.mark.parametrize("path", ["release", "reconcile", "transition"])
def test_final_success_cannot_rely_on_completion_flag_alone(runs, path):
    rid = uuid4().hex
    active = activate(runs, create(runs, rid).record)
    with stream_for(runs, active, [root_request(), root_request("b")]) as (executor, _):
        assert executor.seed_start_requests() == 2
    store = runs.store
    proof = control.LocalExitProof(
        rid, active.owner_epoch, "host", "sup", "pid:123", 0, "local_process.poll", store.server_time(), 123, 1.0,
    )
    assert store.record_exit_proof(proof)[1]
    c, key = store.redis_client, store._run_key(rid)
    raw = json.loads(c.get(key))
    assert raw["seed_complete"] and raw.pop("seed_verified") == 2
    if path == "reconcile":
        raw["owner_lease_expires_at"] = 1
    c.set(key, json.dumps(raw))
    if path == "transition":
        with pytest.raises(control.RecoveryRejectedError):
            store.transition(rid, expected_statuses=None, updater=lambda row: setattr(row, "status", control.RunStatus.SUCCEEDED))
        assert json.loads(c.get(key)) == raw
        return
    if path == "release":
        row, ok = store.release_owner(rid, "sup", active.owner_epoch, final_status=control.RunStatus.SUCCEEDED, exit_code=0)
    else:
        row, ok = store.reconcile_expired_run(rid, expected_owner_epoch=active.owner_epoch)
    assert ok and row.status == control.RunStatus.FAILED and "Incomplete recovery" in row.error
    assert "seed_verified" not in json.loads(c.get(key))


@pytest.mark.parametrize("path", ["release", "reconcile"])
def test_lost_plan_at_exit_does_not_write_terminal_indexes(runs, path):
    rid = uuid4().hex
    active = activate(runs, create(runs, rid).record)
    store = runs.store
    proof = control.LocalExitProof(
        rid, active.owner_epoch, "host", "sup", "pid:123", 0, "local_process.poll", store.server_time(), 123, 1.0,
    )
    assert store.record_exit_proof(proof)[1]
    c, key = store.redis_client, store._run_key(rid)
    raw = json.loads(c.get(key))
    del raw["run_context"]
    if path == "reconcile":
        raw["owner_lease_expires_at"] = 1
    c.set(key, json.dumps(raw))
    before = c.get(key)
    with pytest.raises(control.RecoveryRejectedError, match="缺失冻结恢复上下文"):
        if path == "release":
            store.release_owner(rid, "sup", active.owner_epoch, final_status=control.RunStatus.SUCCEEDED, exit_code=0)
        else:
            store.reconcile_expired_run(rid, expected_owner_epoch=active.owner_epoch)
    assert c.get(key) == before and c.sismember(store._status_keys[control.RunStatus.RUNNING], rid)
    assert not c.sismember(store._status_keys[control.RunStatus.SUCCEEDED], rid)
