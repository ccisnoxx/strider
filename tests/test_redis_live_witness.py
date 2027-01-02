"""见证库主从翻转、回放和执行期间三库分歧。"""

from uuid import uuid4

import pytest

from strider import control
from strider.queue import QueueConnectionError
from test_control_create_once import service
from test_control_recovery import activate, fail_after_activation, root_request, stream_for
from test_cross_redis_authority import business  # noqa: F401
from test_diagnostics_inventory import local_redis
from test_redis_checkpoint_replay import guarded, snapshot, witness  # noqa: F401
from test_redis_continuity import frozen_ack, interrupted, pinned, repromote
from test_review3_stage1_queue import queue_redis  # noqa: F401


@pytest.fixture
def chain(queue_redis, business, witness):
    runs = guarded(queue_redis, uuid4().hex, witness)
    previous, queue = interrupted(runs, business)
    run = uuid4().hex
    token = runs.store.freeze_recovery_checkpoint(previous, run, queue)
    return runs, previous, run, queue, token


def issued_key(runs, rid):
    return f"{runs.store._prefix}:recovery:{runs.get_run(rid).seed_generation}"


@pytest.mark.parametrize("stage", ["publish", "activate", "refund", "active"])
def test_repromoted_witness_cannot_continue_an_old_operation(queue_redis, tmp_path, business, stage):
    with local_redis(tmp_path) as third:
        runs = guarded(queue_redis, uuid4().hex, third)
        prev, q = interrupted(runs, business)
        rid = uuid4().hex
        token = runs.store.freeze_recovery_checkpoint(prev, rid, q)
        store = runs.store
        if stage == "publish":
            repromote(third, queue_redis)
            with pytest.raises((control.RecoveryRejectedError, control.RunCreationUnconfirmedError)):
                pinned(runs, prev, rid, q, token)
            assert runs.get_run(rid) is None
            return
        if stage == "refund":
            generation = runs.get_run(prev).seed_generation
            selected = store._witness.check_source(generation, business, q.key_seed_owner)
            refund = store._witness.consume(generation, prev, token, selected)
            assert refund
            repromote(third, queue_redis)
            with pytest.raises(control.RecoveryRejectedError):
                refund()
            return
        created = pinned(runs, prev, rid, q, token).record
        if stage == "activate":
            assert store.claim_owner(rid, "sup", "host", 30, activation_token="current")[1]
            repromote(third, queue_redis)
            assert not store.confirm_worker_activation(
                rid, "sup", 1, pid=123, process_birth_time=1.0, activation_token="current",
                owner_lease_seconds=30, execution_ref="pid:123",
            )[1]
            return
        active = activate(runs, created)
        with stream_for(runs, active, [], business=business) as (_, queue):
            repromote(third, queue_redis)
            with pytest.raises(control.RecoveryRejectedError):
                queue.claim("late")
            assert not business.hlen(queue.key_lease)


@pytest.mark.parametrize("fault", ["spent", "missing", "revision", "expiry", "no_client"])
def test_worker_requires_exact_live_activation(chain, witness, business, queue_redis, fault):
    runs, prev, rid, q, token = chain
    created = pinned(runs, prev, rid, q, token).record
    rewind = snapshot(witness, runs.store._prefix)
    active = activate(runs, created)
    key = issued_key(runs, rid)
    if fault == "spent":
        rewind()
    elif fault == "missing":
        witness.delete(key)
    elif fault == "revision":
        witness.hset(key, "revision", uuid4().hex)
    elif fault == "expiry":
        witness.expire(key, 120)
    else:
        runs = service(queue_redis, runs.store.namespace)
    assert not runs.store.record_worker_heartbeat(rid, activation_token="current", owner_epoch=1)
    with pytest.raises(control.RecoveryRejectedError):
        with stream_for(runs, active, [], business=business):
            pytest.fail("见证失效后不得开始执行")


@pytest.mark.parametrize("side", ["control_and_queue", "business", "witness"])
def test_rewind_after_activation_blocks_new_writes_and_refreeze(chain, witness, business, queue_redis, side):
    runs, prev, rid, q, token = chain
    active = activate(runs, pinned(runs, prev, rid, q, token).record)
    with stream_for(runs, active, [], business=business) as (_, queue):
        rewind_queue = snapshot(business, f"sq:{{{queue.queue_id}}}")
        rewind_control = snapshot(queue_redis, runs.store._prefix)
        rewind_witness = snapshot(witness, runs.store._prefix)
        assert queue.claim("valid")
        if side == "witness":
            rewind_witness()
        else:
            rewind_queue()
            if side == "control_and_queue":
                rewind_control()
        with pytest.raises(control.RecoveryRejectedError):
            queue.claim("stale")
        if side != "witness":
            fail_after_activation(runs, active)
            with pytest.raises(control.RecoveryRejectedError):
                runs.store.freeze_recovery_checkpoint(rid, uuid4().hex, queue)


def test_stop_survives_both_execution_databases_rewinding(chain, business, queue_redis):
    runs, prev, rid, q, token = chain
    active = activate(runs, pinned(runs, prev, rid, q, token).record)
    with stream_for(runs, active, [], business=business) as (_, queue):
        rewind_queue = snapshot(business, f"sq:{{{queue.queue_id}}}")
        rewind_control = snapshot(queue_redis, runs.store._prefix)
        delayed = frozen_ack(queue)
        runs.stop_run(rid, recovery_queue=queue)
        rewind_queue()
        rewind_control()
        for attempt in (delayed, queue):
            with pytest.raises(control.RecoveryRejectedError):
                attempt.claim("late")
        assert not business.hlen(queue.key_lease)


def test_spent_is_not_an_activated_parent(chain, witness):
    runs, prev, rid, q, token = chain
    record = pinned(runs, prev, rid, q, token).record
    rewind = snapshot(witness, runs.store._prefix)
    active = activate(runs, record)
    fail_after_activation(runs, active)
    rewind()
    with pytest.raises(control.RecoveryRejectedError):
        runs.store.freeze_recovery_checkpoint(rid, uuid4().hex, q)


def test_live_stream_tracks_seed_claim_lease_and_ack_across_handoff(chain, business):
    runs, prev, rid, q, token = chain
    active = activate(runs, pinned(runs, prev, rid, q, token).record)
    with stream_for(runs, active, [], business=business) as (executor, queue):
        assert executor.recovery_stream.enqueue(root_request("b"), 2)
        executor.recovery_stream.finish()
        lease, = queue.claim("first")
        assert queue.renew(lease.request_id, lease.lease_token)
        assert queue.ack(lease.request_id, lease.lease_token)
    fail_after_activation(runs, active)
    last = uuid4().hex
    ticket = runs.store.freeze_recovery_checkpoint(rid, last, q)
    next_run = activate(runs, pinned(runs, rid, last, q, ticket).record)
    with stream_for(runs, next_run, [], business=business) as (_, queue):
        lease, = queue.claim("last")
        assert queue.ack(lease.request_id, lease.lease_token)


def test_direct_exit_proof_closes_witness_even_if_both_databases_rewind(chain, queue_redis, business):
    runs, prev, rid, q, token = chain
    active = activate(runs, pinned(runs, prev, rid, q, token).record)
    with stream_for(runs, active, [], business=business) as (_, queue):
        rewind_control = snapshot(queue_redis, runs.store._prefix)
        rewind_queue = snapshot(business, f"sq:{{{queue.queue_id}}}")
        fail_after_activation(runs, active)
        rewind_control()
        rewind_queue()
        with pytest.raises(control.RecoveryRejectedError):
            queue.claim("stale")


@pytest.mark.parametrize("rotate", [False, True])
def test_partial_issue_can_be_reconciled_without_reopening_prior_license(queue_redis, business, witness, monkeypatch, rotate):
    runs = guarded(queue_redis, uuid4().hex, witness)
    prev, q = interrupted(runs, business)
    rid = uuid4().hex
    old = runs.store.freeze_recovery_checkpoint(prev, rid, q) if rotate else None

    def disconnect(*args):
        raise ConnectionError("issue not delivered")

    with monkeypatch.context() as m:
        m.setattr(runs.store._witness, "issue", disconnect)
        with pytest.raises(ConnectionError):
            runs.store.freeze_recovery_checkpoint(prev, rid, q)
    if old:
        with pytest.raises((control.RecoveryRejectedError, control.RunCreationUnconfirmedError)):
            pinned(runs, prev, rid, q, old)
    current = runs.store.freeze_recovery_checkpoint(prev, rid, q)
    assert pinned(runs, prev, rid, q, current).created


def test_repromotion_requires_fresh_freeze_and_rechecks_authority(tmp_path, queue_redis, business):
    with local_redis(tmp_path) as third:
        runs = guarded(queue_redis, uuid4().hex, third)
        previous, q = interrupted(runs, business)
        rid = uuid4().hex
        token = runs.store.freeze_recovery_checkpoint(previous, rid, q)
        repromote(third, queue_redis)
        fresh = runs.store.freeze_recovery_checkpoint(previous, rid, q)
        with pytest.raises((control.RecoveryRejectedError, control.RunCreationUnconfirmedError)):
            pinned(runs, previous, rid, q, token)
        active = activate(runs, pinned(runs, previous, rid, q, fresh).record)
        with stream_for(runs, active, [], business=business) as (_, queue):
            assert queue.claim("ok")


def test_worker_connection_uses_worker_local_witness(chain, queue_redis, witness, monkeypatch):
    from strider.control.worker_entry import connect_worker_store

    runs, prev, rid, q, token = chain
    activate(runs, pinned(runs, prev, rid, q, token).record)
    cfg = {"type": "redis", "namespace": runs.store.namespace}
    options = queue_redis.connection_pool.connection_kwargs
    if options.get("path"):
        cfg["unix_socket_path"] = options["path"]
    else:
        cfg.update({k: options[k] for k in ("host", "port", "db")})
    path = witness.connection_pool.connection_kwargs["path"]
    monkeypatch.setenv("STRIDER_RECOVERY_WITNESS_URL", f"unix://{path}")
    store, clients = connect_worker_store(cfg)
    try:
        assert store.record_worker_heartbeat(rid, activation_token="current", owner_epoch=1)
        witness.delete(issued_key(runs, rid))
        assert not store.record_worker_heartbeat(rid, activation_token="current", owner_epoch=1)
    finally:
        clients.close()


def test_known_ack_reply_loss_reconciles_without_double_commit(chain, business, monkeypatch):
    runs, prev, rid, q, token = chain
    active = activate(runs, pinned(runs, prev, rid, q, token).record)
    with stream_for(runs, active, [], business=business) as (_, queue):
        lease, = queue.claim("claim")
        from strider.queue import redis_lease
        execute = redis_lease._commit_queued

        def deliver(pipe, *args, **kwargs):
            result = execute(pipe, *args, **kwargs)
            acknowledged, cursor = result
            assert acknowledged == 1 and cursor
            raise ConnectionError("ack reply lost")

        with monkeypatch.context() as m:
            m.setattr(redis_lease, "_commit_queued", deliver)
            with pytest.raises(QueueConnectionError, match="ack reply lost"):
                queue.ack(lease.request_id, lease.lease_token)
        assert queue.claim("after") == []
        assert not queue.ack(lease.request_id, lease.lease_token)
        assert business.zcard(queue.key_completed) == 1


def test_old_lease_commands_cannot_spend_a_captured_grant(chain, business, monkeypatch):
    runs, prev, rid, q, token = chain
    active = activate(runs, pinned(runs, prev, rid, q, token).record)
    with stream_for(runs, active, [], business=business) as (_, queue):
        claim = queue._script_claim
        saved = {}

        def capture(**kwargs):
            saved.update(kwargs)
            return claim(**kwargs)

        with monkeypatch.context() as m:
            m.setattr(queue, "_script_claim", capture)
            lease, = queue.claim("first")
        queue.nack(lease.request_id, lease.lease_token, delay_seconds=0)
        saved.pop("client")
        assert claim(**saved) == -1
        assert queue.claim("normal")


def test_concurrent_witnessed_claims_serialize_the_business_cursor(chain, business):
    from concurrent.futures import ThreadPoolExecutor

    runs, prev, rid, q, token = chain
    active = activate(runs, pinned(runs, prev, rid, q, token).record)
    with stream_for(runs, active, [], business=business) as (executor, queue):
        assert executor.recovery_stream.enqueue(root_request("b"), 2)
        with ThreadPoolExecutor(max_workers=2) as pool:
            claims = list(pool.map(queue.claim, ("a", "b")))
        assert sorted(lease.request_id for batch in claims for lease in batch) == ["a", "b"]


def test_control_revision_must_match_actual_publish_reservation(chain, witness):
    runs, prev, rid, q, token = chain
    pinned(runs, prev, rid, q, token)
    store = runs.store
    assert store.claim_owner(rid, "sup", "host", 30, activation_token="current")[1]
    witness.hset(issued_key(runs, rid), "revision", uuid4().hex)
    assert not store.confirm_worker_activation(
        rid, "sup", 1, pid=123, process_birth_time=1.0,
        activation_token="current", owner_lease_seconds=30, execution_ref="pid:123",
    )[1]


@pytest.mark.parametrize("stage", ["publish", "activate"])
def test_three_store_cursor_disagreement_cannot_advance(chain, witness, business, stage):
    runs, prev, rid, q, token = chain
    active = activate(runs, pinned(runs, prev, rid, q, token).record)
    with stream_for(runs, active, [], business=business) as (executor, _):
        assert executor.recovery_stream.enqueue(root_request("b"), 2)
    fail_after_activation(runs, active)
    last = uuid4().hex
    ticket = runs.store.freeze_recovery_checkpoint(rid, last, q)
    store = runs.store
    if stage == "activate":
        assert pinned(runs, rid, last, q, ticket).created
        assert store.claim_owner(last, "sup", "host", 30, activation_token="current")[1]
    witness.hset(issued_key(runs, rid), "cursor", "")
    if stage == "publish":
        with pytest.raises((control.RecoveryRejectedError, control.RunCreationUnconfirmedError)):
            pinned(runs, rid, last, q, ticket)
        assert not runs.get_run(last)
    else:
        assert not store.confirm_worker_activation(
            last, "sup", 1, pid=123, process_birth_time=1, activation_token="current",
            owner_lease_seconds=30, execution_ref="pid:123",
        )[1]


def test_watched_write_rejects_stop_then_restore_during_dispatch(chain, business, monkeypatch):
    runs, prev, rid, q, token = chain
    active = activate(runs, pinned(runs, prev, rid, q, token).record)
    with stream_for(runs, active, [], business=business) as (_, queue):
        rewind = snapshot(business, f"sq:{{{queue.queue_id}}}")
        script = queue._script_claim

        def delayed(**kwargs):
            runs.stop_run(rid, recovery_queue=queue)
            rewind()
            return script(**kwargs)

        monkeypatch.setattr(queue, "_script_claim", delayed)
        with pytest.raises(control.RecoveryRejectedError):
            queue.claim("late")
        assert not business.hlen(queue.key_lease)
        assert business.zcard(queue.key_ready) == 1


def test_repeated_terminal_retry_closes_original_activation(chain, business, monkeypatch, witness):
    from test_redis_failover import terminal

    runs, prev, rid, q, token = chain
    active = activate(runs, pinned(runs, prev, rid, q, token).record)
    with stream_for(runs, active, [], business=business):
        def disconnect(*args):
            raise ConnectionError("close not delivered")

        with monkeypatch.context() as m:
            m.setattr(runs.store._witness, "close", disconnect)
            with pytest.raises(ConnectionError):
                terminal(runs.store, rid, control.RunStatus.FAILED)
        assert terminal(runs.store, rid, control.RunStatus.FAILED)[1]
        assert witness.hget(issued_key(runs, rid), "state") == "closed:" + token


def test_success_file_cannot_bypass_witness(chain, business):
    from test_redis_failover import proof

    runs, prev, rid, q, token = chain
    active = activate(runs, pinned(runs, prev, rid, q, token).record)
    with stream_for(runs, active, [], business=business) as (executor, _):
        assert executor.recovery_stream.enqueue(root_request("b"), 2)
        executor.recovery_stream.finish()
    record, ok = runs.store.record_exit_proof(
        proof(runs.store, rid), receipt=dict(owner_epoch=1, exit_code=0, status="succeeded"),
    )
    assert ok and not record.terminal_receipt


@pytest.mark.parametrize("stage", ["live", "exit"])
def test_commit_interrupted_after_business_script_reconciles_exact_operation(chain, business, monkeypatch, stage):
    runs, prev, rid, q, token = chain
    active = activate(runs, pinned(runs, prev, rid, q, token).record)
    with stream_for(runs, active, [], business=business) as (executor, queue):
        actual = runs.store._witness.live

        def disconnected(*args, **kwargs):
            if args[3] == "commit":
                raise ConnectionError("witness confirmation not delivered")
            return actual(*args, **kwargs)

        with monkeypatch.context() as m:
            m.setattr(runs.store._witness, "live", disconnected)
            with pytest.raises(ConnectionError):
                executor.recovery_stream.enqueue(root_request("b"), 2)
        assert business.hget(queue.key_seed_proofs, "count") == "2"
        if stage == "live":
            assert not executor.recovery_stream.enqueue(root_request("b"), 2)
            executor.recovery_stream.finish()
            assert queue.claim("current")
            return
    fail_after_activation(runs, active)
    successor = uuid4().hex
    fresh = runs.store.freeze_recovery_checkpoint(rid, successor, q)
    resumed = activate(runs, pinned(runs, rid, successor, q, fresh).record)
    with stream_for(runs, resumed, [], business=business) as (executor, queue):
        assert not executor.recovery_stream.enqueue(root_request("b"), 2)
        executor.recovery_stream.finish()
        assert business.zcard(queue.key_ready) == 2


def interrupt_claim_commit(queue, consumer, monkeypatch):
    # 注册脚本只在未连接的管线中组装命令。必须在开始发送 EXEC 后断连，才属于结果不明。
    pool = queue.get_shared_redis_client().connection_pool
    send = pool.connection_class.send_packed_command

    def interrupted(conn, command, *args, **kwargs):
        if conn.path == pool.connection_kwargs["path"] and command == conn.pack_command("EXEC"):
            conn.disconnect()
            raise ConnectionError("claim delivery uncertain")
        return send(conn, command, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(pool.connection_class, "send_packed_command", interrupted)
        with pytest.raises(QueueConnectionError, match="claim delivery uncertain"):
            queue.claim(consumer)


def test_unconfirmed_command_does_not_repeat_on_missing_evidence(chain, business, monkeypatch):
    runs, prev, rid, q, token = chain
    active = activate(runs, pinned(runs, prev, rid, q, token).record)
    with stream_for(runs, active, [], business=business) as (_, queue):
        interrupt_claim_commit(queue, "original", monkeypatch)
        assert runs.store._witness.client.hget(issued_key(runs, rid), "pending")
        with pytest.raises(control.RecoveryRejectedError):
            queue.claim("retry")
        assert not business.hlen(queue.key_lease)
    fail_after_activation(runs, active)
    with pytest.raises(control.RecoveryRejectedError):
        runs.store.freeze_recovery_checkpoint(rid, uuid4().hex, q)


def test_witnessed_success_survives_receipt_retry_and_release(chain, business):
    from test_redis_failover import proof, terminal

    runs, prev, rid, q, token = chain
    active = activate(runs, pinned(runs, prev, rid, q, token).record)
    with stream_for(runs, active, [], business=business) as (executor, queue):
        stream = executor.recovery_stream
        assert stream.enqueue(root_request("b"), 2)
        stream.finish()
        for lease in queue.claim("consumer", count=2):
            assert queue.ack(lease.request_id, lease.lease_token)
        stream.verify_completion()
        assert terminal(runs.store, rid)[1]
        assert terminal(runs.store, rid)[1]
    assert runs.store.record_exit_proof(proof(runs.store, rid))[1]
    released, ok = runs.store.release_owner(rid, "sup", 1, final_status=control.RunStatus.SUCCEEDED, exit_code=0)
    assert ok and released.status == control.RunStatus.SUCCEEDED


def test_supervisor_keeps_cleanup_lease_after_witness_primary_changes(queue_redis, business, tmp_path):
    with local_redis(tmp_path) as third:
        runs = guarded(queue_redis, uuid4().hex, third)
        prior, q = interrupted(runs, business)
        rid = uuid4().hex
        ticket = runs.store.freeze_recovery_checkpoint(prior, rid, q)
        active = activate(runs, pinned(runs, prior, rid, q, ticket).record)
        with stream_for(runs, active, [], business=business) as (executor, _):
            assert executor.recovery_stream.enqueue(root_request("b"), 2)
        assert runs.store.renew_owner(rid, "sup", 1, 30)[0].status == control.RunStatus.RUNNING
        repromote(third, queue_redis)
        stopping, renewed = runs.store.renew_owner(rid, "sup", 1, 30)
        assert renewed and stopping.status == control.RunStatus.STOPPING
        assert not runs.store.record_worker_heartbeat(rid, activation_token="current", owner_epoch=1)
        fail_after_activation(runs, active)
        following = uuid4().hex
        renewed_ticket = runs.store.freeze_recovery_checkpoint(rid, following, q)
        assert pinned(runs, rid, following, q, renewed_ticket).created


def test_expired_grant_refunds_only_definite_non_execution(chain, business, monkeypatch):
    import json

    runs, prev, rid, q, token = chain
    active = activate(runs, pinned(runs, prev, rid, q, token).record)
    with stream_for(runs, active, [], business=business) as (_, queue):
        grant = json.loads(queue._worker_grant())
        grant["deadline"] = 0
        with monkeypatch.context() as m:
            m.setattr(queue, "_worker_grant", lambda: json.dumps(grant))
            with pytest.raises(control.RecoveryRejectedError):
                queue.claim("expired")
        assert queue.claim("current")


@pytest.mark.parametrize("path", ["verify", "receipt"])
def test_unresolved_last_claim_prevents_success(chain, business, monkeypatch, path):
    from test_redis_failover import terminal

    runs, prev, rid, q, token = chain
    active = activate(runs, pinned(runs, prev, rid, q, token).record)
    with stream_for(runs, active, [], business=business) as (executor, queue):
        stream = executor.recovery_stream
        assert stream.enqueue(root_request("b"), 2)
        stream.finish()
        for lease in queue.claim("consumer", count=2):
            assert queue.ack(lease.request_id, lease.lease_token)
        stream.verify_completion()

        interrupt_claim_commit(queue, "last", monkeypatch)
        assert runs.store._witness.client.hget(issued_key(runs, rid), "pending")
        if path == "verify":
            with pytest.raises(control.RecoveryRejectedError):
                stream.verify_completion()
        else:
            assert not terminal(runs.store, rid)[1]
            assert not runs.get_run(rid).terminal_receipt


@pytest.mark.parametrize("race", ["renew", "stop"])
def test_supervision_during_success_seal(chain, business, monkeypatch, race):
    from test_redis_failover import terminal

    runs, prev, rid, q, token = chain
    active = activate(runs, pinned(runs, prev, rid, q, token).record)
    with stream_for(runs, active, [], business=business) as (executor, queue):
        stream = executor.recovery_stream
        assert stream.enqueue(root_request("b"), 2)
        stream.finish()
        for lease in queue.claim("consumer", count=2):
            assert queue.ack(lease.request_id, lease.lease_token)
        stream.verify_completion()
        store = runs.store
        event = store._script_worker_event
        interleavings = []

        def interleaved(*, keys, args, **kwargs):
            if args[0] == "terminal" and args[-1] and not interleavings:
                interleavings.append(race)
                if race == "renew":
                    current, renewed = store.renew_owner(rid, "sup", 1, 30)
                    assert renewed and current.status == control.RunStatus.RUNNING
                else:
                    runs.stop_run(rid, recovery_queue=queue)
                with pytest.raises(control.RecoveryRejectedError):
                    queue.claim("late")
            return event(keys=keys, args=args, **kwargs)

        monkeypatch.setattr(store, "_script_worker_event", interleaved)
        assert terminal(store, rid)[1] == (race == "renew")
        assert interleavings == [race]
        assert bool(runs.get_run(rid).terminal_receipt) == (race == "renew")
