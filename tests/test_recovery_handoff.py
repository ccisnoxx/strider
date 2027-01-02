"""进程交接、激活悬挂与通用状态迁移的故障回放。"""

import multiprocessing
from uuid import uuid4

import pytest

from strider import control
from test_checkpoint_publication import copy_history, files, history
from test_cross_redis_authority import business, expire  # noqa: F401
from test_recovery_commit_order import claimed  # noqa: F401
from test_recovery_history_crash import run_children
from test_redis_anchor_recovery import confirm
from test_redis_checkpoint_replay import snapshot, witness  # noqa: F401
from test_redis_external_history import rewind_pair, start, stream_for, with_history
from test_review3_stage1_queue import queue_redis  # noqa: F401


def cold_start(config, rid, accepted):
    from strider.control.worker_entry import connect_worker_store

    worker, clients = connect_worker_store(config)
    if clients:
        with clients:
            assert worker.record_worker_heartbeat(rid, owner_epoch=1, activation_token="current")
    assert (worker is not None) == accepted


def test_six_way_replay_after_relocation_and_spawn(queue_redis, business, witness, tmp_path, monkeypatch):
    paths = files(tmp_path)
    log = history(paths, create=True)
    ns = uuid4().hex
    runs = with_history(queue_redis, ns, witness, log)
    active = start(runs, business)
    with stream_for(runs, active, [], business=business) as (_, queue):
        earlier = log.checkpoint()
        old = copy_history(paths, tmp_path / "restart")
        restore = snapshot(queue_redis, runs.store._prefix)
        rewind = rewind_pair(runs, queue, business, witness)
        runs.stop_run(active.run_id, recovery_queue=queue)
        stopped = log.checkpoint()
        rewind()
        restore()
    cfg = dict(type="redis", namespace=ns, host="127.0.0.1", port=queue_redis.connection_pool.connection_kwargs["port"])
    monkeypatch.setenv("STRIDER_RECOVERY_WITNESS_URL", "unix://" + witness.connection_pool.connection_kwargs["path"])
    for name, path in zip(("HISTORY", "ANCHOR", "CHECKPOINT"), old):
        monkeypatch.setenv(f"STRIDER_RECOVERY_{name}_PATH", str(path))
    ctx = multiprocessing.get_context("spawn")
    for local, inherited, accepted in ((earlier, stopped, False), (stopped, earlier, False), (earlier, earlier, True)):
        monkeypatch.setenv("STRIDER_RECOVERY_HISTORY_CHECKPOINT", local)
        config = dict(cfg, recovery_history_checkpoint=inherited)
        run_children([ctx.Process(target=cold_start, args=(config, active.run_id, accepted))], 0)
    with pytest.raises(control.RecoveryRejectedError):
        with_history(queue_redis, ns, witness, history(old, minimum=earlier))


@pytest.mark.parametrize("phase", ["launch", "exit", "terminal"])
def test_generic_transition_cannot_bypass_execution_proofs(claimed, phase):
    store, rid, _, _ = claimed
    if phase == "launch":
        assert store.record_launch_intent(
            rid, "sup", 1, execution_backend="local_process", execution_ref="pending",
        )[1]
    elif phase == "exit":
        assert confirm(store, rid)
    else:
        assert store.release_owner(rid, "sup", 1, final_status=control.RunStatus.FAILED)[1]
    before = store.get(rid)

    def corrupt(rec):
        if phase == "launch":
            rec.launch_pending = False
            rec.execution_ref, rec.pid = "pid:456", 456
        else:
            rec.status = control.RunStatus.STOPPING if phase == "terminal" else control.RunStatus.FAILED

    with pytest.raises(control.RecoveryRejectedError):
        store.transition(rid, expected_statuses=None, updater=corrupt)
    assert store.get(rid) == before


@pytest.mark.parametrize("end", ["release", "reconcile", "stop"])
def test_crash_with_uncommitted_activation_can_be_retired(claimed, queue_redis, witness, monkeypatch, end):
    store, rid, key, token = claimed
    prior = store.get(rid).witness_revision
    restore = snapshot(queue_redis, store._prefix)

    def interrupted(*args):
        raise TimeoutError

    with monkeypatch.context() as patch:
        patch.setattr(store, "_commit_watched", interrupted)
        with pytest.raises(TimeoutError):
            confirm(store, rid)
    if end == "stop":
        runs = control.RunService(store, control.RedisCommandQueue(queue_redis, store.namespace))
        assert runs.stop_run(rid).status == control.RunStatus.STOPPING
    elif end == "release":
        assert store.release_owner(rid, "sup", 1, final_status=control.RunStatus.FAILED)[1]
    else:
        expire(store, rid)
        assert store.reconcile_expired_run(rid, expected_owner_epoch=1)[1]
    assert witness.hmget(key, "state", "revision") == ["closed:" + token, prior]
    restore()
    assert not confirm(store, rid)
    assert not store.record_worker_heartbeat(rid, owner_epoch=1, activation_token="current")


@pytest.mark.parametrize("race", ["newer", "reserved", "expired"])
def test_takeover_cannot_launch_from_a_stale_check(claimed, queue_redis, witness, monkeypatch, race):
    store, rid, key, token = claimed
    supervisor = control.WorkerSupervisor(
        store, control.RedisCommandQueue(queue_redis, store.namespace), {"demo": "demo:run"}, host_id="other",
    )
    expire(store, rid)
    record = store.get(rid)
    claim = store.claim_owner

    def compete(*args, **kwargs):
        if race == "newer":
            assert claim(rid, "peer", "host", 30, activation_token="peer", allow_expired_takeover=True)[1]
            expire(store, rid)
        result = claim(*args, **kwargs)
        if race == "reserved":
            # 旧主在租约过期前通过了控制探测，见证预留在接管后才送达。
            assert store._witness.activate(record.seed_generation, token, record.witness_revision, queue_redis)
        if race == "expired":
            witness.expire(key, 60)
        return result

    def forbidden(**kwargs):
        pytest.fail("接管资格发生变化，不能启动 Worker")

    monkeypatch.setattr(store, "claim_owner", compete)
    monkeypatch.setattr(supervisor.execution_backend, "spawn", forbidden)
    cmd = control.RunCommand(rid, "start")
    if race == "expired":
        with pytest.raises(control.RecoveryRejectedError):
            supervisor._handle_start(cmd)
    else:
        assert supervisor._handle_start(cmd) is (race == "reserved")
    rec = store.get(rid)
    assert rec.owner_epoch == 2 and not rec.launch_pending and not rec.execution_ref
    if race == "newer":
        assert rec.supervisor_id == "peer"
    if race == "reserved":
        assert rec.status == control.RunStatus.FAILED and not store.count_active_runs()
        assert witness.hget(key, "state") == "closed:" + token


@pytest.mark.parametrize("backend,race", [
    ("local", "peer"), ("local", "marker"), ("local", "reserved"),
    ("docker", "expired"), ("docker", "reserved"), ("docker", "marker"),
])
def test_takeover_rechecks_after_planning(claimed, queue_redis, witness, monkeypatch, backend, race):
    from test_control_exit_proof import DockerCLI

    store, rid, key, token = claimed
    docker = control.DockerExecutionBackend("fixture", command_runner=DockerCLI())
    supervisor = control.WorkerSupervisor(
        store, control.RedisCommandQueue(queue_redis, store.namespace), {"demo": "demo:run"}, host_id="other",
        execution_backend=docker if backend == "docker" else None,
    )
    expire(store, rid)
    record = store.get(rid)
    target, name = (store, "record_launch_intent") if backend == "docker" else (supervisor, "_planned_ref")
    original = getattr(target, name)
    seen = []

    def delay(*args, **kwargs):
        result = original(*args, **kwargs)
        if backend == "docker":
            assert result[1] and result[0].launch_pending
        seen.append(True)
        if race == "peer":
            expire(store, rid)
            assert store.claim_owner(rid, "peer", "host", 30, activation_token="peer", allow_expired_takeover=True)[1]
        if race in ("peer", "reserved"):
            assert store._witness.activate(record.seed_generation, token, record.witness_revision, queue_redis)
        elif race == "marker":
            queue_redis.delete(store._activation_key(rid))
        else:
            witness.expire(key, 60)
        return result

    def forbidden(**kwargs):
        pytest.fail("派发前已失权，不能创建执行")

    monkeypatch.setattr(target, name, delay)
    monkeypatch.setattr(supervisor.execution_backend, "spawn", forbidden)
    cmd = control.RunCommand(rid, "start")
    if race == "expired":
        with pytest.raises(control.RecoveryRejectedError):
            supervisor._handle_start(cmd)
    else:
        supervisor._handle_start(cmd)
    rec = store.get(rid)
    assert seen and not rec.launch_pending and not rec.execution_ref
    if race == "peer":
        assert rec.owner_epoch == 3 and rec.supervisor_id == "peer"
        assert witness.hget(key, "state").startswith("reserved:" + token)
    elif race == "reserved":
        assert rec.status == control.RunStatus.FAILED and not store.count_active_runs()
    elif race == "expired":
        assert rec.termination_fenced_epoch == 2
        assert witness.persist(key)
        expire(store, rid)
        # 恢复持久性不能抹去已经记录的断链，不能释放配额或重新激活。
        with pytest.raises(control.RecoveryRejectedError, match="断链撤销"):
            store.reconcile_expired_run(rid, expected_owner_epoch=2)
        assert store.count_active_runs() == 1 and not store._begin_local_worker(rid, rec.activation_token, 2, 123)


@pytest.mark.parametrize("event", ["stop", "renew", "lost", "late"])
def test_control_commit_is_not_worker_admission(claimed, queue_redis, witness, monkeypatch, event):
    store, rid, key, token = claimed
    runs = control.RunService(store, control.RedisCommandQueue(queue_redis, store.namespace))
    original = store._witness.confirm_activation
    before = snapshot(queue_redis, store._prefix)

    def intervene(*args):
        assert witness.hget(key, "state").startswith("reserved:")
        assert not store.record_worker_heartbeat(rid, owner_epoch=1, activation_token="current")
        assert not store._begin_local_worker(rid, "current", 1, 123)
        rec, renewed = store.renew_owner(rid, "sup", 1, 30)
        assert renewed and rec.status == control.RunStatus.RUNNING
        if event == "lost":
            raise TimeoutError
        if event == "stop":
            assert runs.stop_run(rid).status == control.RunStatus.STOPPING
        return original(*args)

    send = witness.eval

    def delayed(*args):
        result = send(*args)
        if event == "late" and args[-1].startswith("active:"):
            assert runs.stop_run(rid).status == control.RunStatus.STOPPING
        return result

    monkeypatch.setattr(store._witness, "confirm_activation", intervene)
    monkeypatch.setattr(witness, "eval", delayed)
    if event == "lost":
        with pytest.raises(TimeoutError):
            confirm(store, rid)
        assert not confirm(store, rid)
        assert runs.stop_run(rid).status == control.RunStatus.STOPPING
    elif event == "late":
        with pytest.raises(control.RecoveryRejectedError):
            confirm(store, rid)
    else:
        assert confirm(store, rid) == (event == "renew")
    if event == "renew":
        assert store.record_worker_heartbeat(rid, owner_epoch=1, activation_token="current")
    else:
        assert witness.hget(key, "state") == "closed:" + token
        before()
        assert not confirm(store, rid)


def test_generic_stop_does_not_survive_as_a_live_witness_after_control_replay(claimed, queue_redis, witness):
    store, rid, key, token = claimed
    assert confirm(store, rid)
    restore = snapshot(queue_redis, store._prefix)
    assert store.transition(
        rid, expected_statuses=None, updater=lambda rec: setattr(rec, "status", control.RunStatus.STOPPING),
    )[1]
    assert witness.hget(key, "state") == "closed:" + token
    restore()
    assert not store.record_worker_heartbeat(rid, owner_epoch=1, activation_token="current")


@pytest.mark.parametrize("backend", ["local", "docker"])
def test_supervisor_passes_the_post_activation_position(queue_redis, business, witness, tmp_path, monkeypatch, backend):
    import json
    from unittest.mock import Mock

    from strider.control import worker_entry
    from strider.control.execution import SpawnedExecution
    from test_control_exit_proof import DockerCLI
    from test_redis_anchor_recovery import setup_permit
    from test_redis_continuity import pinned

    paths = files(tmp_path)
    log = history(paths, create=True)
    runs, prior, q, rid, token = setup_permit(queue_redis, business, witness, (*paths[:2], log))
    assert pinned(runs, prior, rid, q, token).created
    earlier = log.checkpoint()
    cli = DockerCLI()
    docker = control.DockerExecutionBackend("fixture", command_runner=cli)
    supervisor = control.WorkerSupervisor(
        runs.store, runs.command_queue, {"demo": "demo:run"}, host_id="host",
        execution_backend=docker if backend == "docker" else None,
    )
    bootstrap = {}
    proc = Mock()

    def spawn(**kwargs):
        bootstrap.update(kwargs["bootstrap_envelope"])
        return SpawnedExecution("local_process", "pid:123", pid=123, process_birth_time=1.0, proc=proc)

    if backend == "local":
        monkeypatch.setattr(supervisor.execution_backend, "spawn", spawn)
    assert supervisor._handle_start(control.RunCommand(rid, "start"))
    if backend == "local":
        activation = proc.stdin.write.call_args.args[0].decode()
        assert "recovery_history_checkpoint" not in bootstrap["store_config"]
        lines = iter((json.dumps(bootstrap), activation))
        monkeypatch.setattr(worker_entry, "_readline_with_timeout", lambda *a: next(lines))
        envelope = worker_entry._perform_activation_handshake(
            run_id=rid, ready_file=str(tmp_path / "ready"), activation_timeout=1,
        )
    else:
        envelope = cli.envelope
    assert earlier != log.checkpoint() == envelope["store_config"]["recovery_history_checkpoint"]
    assert str(paths[0]) not in json.dumps(envelope)
    assert witness.connection_pool.connection_kwargs["path"] not in json.dumps(envelope)


def test_pool_reroute_after_binding_rejects_an_identical_dataset(queue_redis, business, witness, tmp_path, monkeypatch):
    import redis

    runs = with_history(queue_redis, uuid4().hex, witness, history(files(tmp_path), create=True))
    active = start(runs, business)
    path = business.connection_pool.connection_kwargs["path"]
    with stream_for(runs, active, [], business=business) as (_, q), redis.Redis(
        unix_socket_path=path, db=2, decode_responses=True,
    ) as clone:
        with redis.Redis(unix_socket_path=path) as src, redis.Redis(unix_socket_path=path, db=2) as dst:
            for key in src.scan_iter(f"sq:{{{q.queue_id}}}:*"):
                dst.restore(key, 0, src.dump(key))
        assert clone.get(q.key_seed_owner) == business.get(q.key_seed_owner)
        checkpoint = runs.store.worker_history_checkpoint()
        with monkeypatch.context() as patch:
            patch.setattr(q, "_redis", clone)
            with pytest.raises(control.RecoveryRejectedError, match="逻辑库"):
                q.claim("wrong")
        assert checkpoint == runs.store.worker_history_checkpoint()
        assert not clone.hlen(q.key_lease)
        assert q.claim("real")


@pytest.mark.parametrize("route", ["stop", "release", "reconcile"])
def test_resume_after_control_commit_before_close(claimed, queue_redis, witness, monkeypatch, route):
    from test_redis_failover import proof

    store, rid, key, token = claimed
    assert confirm(store, rid)
    restore = snapshot(queue_redis, store._prefix)

    def stop():
        return store.transition(
            rid, expected_statuses=None, updater=lambda rec: setattr(rec, "status", control.RunStatus.STOPPING),
        )

    def lost(*args):
        raise TimeoutError

    with monkeypatch.context() as patch:
        patch.setattr(store._witness, "close", lost)
        with pytest.raises(TimeoutError):
            if route == "stop":
                stop()
            else:
                store.record_exit_proof(proof(store, rid, 1))
    assert witness.hget(key, "state") == "active:" + token
    if route == "stop":
        assert stop()[1]
    elif route == "release":
        assert store.release_owner(rid, "sup", 1, final_status=control.RunStatus.FAILED, exit_code=1)[1]
    else:
        expire(store, rid)
        assert store.reconcile_expired_run(rid, expected_owner_epoch=1)[1]
    assert witness.hget(key, "state") == "closed:" + token
    restore()
    assert not store.record_worker_heartbeat(rid, owner_epoch=1, activation_token="current")


def receive_history(channel, same):
    try:
        if same:
            log = channel.recv()
            assert log.checkpoint() == channel.recv()
        else:
            with pytest.raises(control.RecoveryRejectedError, match="可信检查点"):
                channel.recv()
    finally:
        channel.close()


@pytest.mark.parametrize("same", [False, True])
def test_spawn_reopens_history_against_the_sent_floor(tmp_path, same):
    from test_redis_history_forks import step

    paths = files(tmp_path)
    log = history(paths, create=True)
    log.advance("root", *step("", "start"))
    prior = copy_history(paths, tmp_path / "prior")
    log.advance("one", *step("", "next"))
    context = multiprocessing.get_context("spawn")
    reader, writer = context.Pipe(duplex=False)
    with reader, writer:
        writer.send(log)
        if same:
            writer.send(log.checkpoint())
        else:
            for path, backup in zip(paths, prior):
                path.write_bytes(backup.read_bytes())
        run_children([context.Process(target=receive_history, args=(reader, same))], 0)


def test_online_copies_share_floor_but_cannot_publish_offline_forks(tmp_path):
    from test_redis_history_forks import step

    paths = files(tmp_path)
    log = history(paths, create=True)
    log.advance("root", *step("", "start"))
    log.bind_witness()
    branch = history(copy_history(paths, tmp_path / "copy"))
    branch.bind_witness()
    other = history(copy_history(paths, tmp_path / "offline"))
    other.advance("fork", *step("", "different"))
    log.advance("root", *step(log.head("root"), "update"))
    with pytest.raises(control.RecoveryRejectedError):
        other.bind_witness()
    with pytest.raises(control.RecoveryRejectedError):
        branch.advance("fork", *step("", "different"))
    assert log.checkpoint() != other.checkpoint()


def test_release_cannot_put_an_owner_back_in_the_queue(claimed):
    store, rid, _, _ = claimed
    assert not store.release_owner(rid, "sup", 1, final_status=control.RunStatus.QUEUED)[1]
    assert confirm(store, rid)


@pytest.mark.parametrize("end", ["release", "reconcile", "stop"])
@pytest.mark.parametrize("reserved", [False, True])
def test_pre_activation_dispute_survives_restoring_both_stores(
    claimed, queue_redis, witness, monkeypatch, end, reserved,
):
    store, rid, key, _ = claimed
    runs = control.RunService(store, control.RedisCommandQueue(queue_redis, store.namespace))
    reset = snapshot(queue_redis, store._prefix)
    rewind = snapshot(witness, store._prefix)
    if reserved:
        def interrupt(*args):
            raise TimeoutError

        with monkeypatch.context() as patch:
            patch.setattr(store, "_commit_watched", interrupt)
            with pytest.raises(TimeoutError):
                confirm(store, rid)
    witness.delete(key)
    with pytest.raises(control.RecoveryRejectedError, match="撤销证据"):
        if end == "stop":
            runs.stop_run(rid)
        elif end == "release":
            store.release_owner(rid, "sup", 1, final_status=control.RunStatus.FAILED)
        else:
            expire(store, rid)
            store.reconcile_expired_run(rid, expected_owner_epoch=1)
    reset()
    rewind()
    with pytest.raises(control.RecoveryRejectedError, match="断链撤销"):
        confirm(store, rid)


@pytest.mark.parametrize("in_flight", [True, False])
@pytest.mark.parametrize("fence", [True, False])
def test_stop_between_exit_proof_and_release_still_accounts_for_pending_write(
    queue_redis, business, witness, tmp_path, monkeypatch, fence, in_flight,
):
    from strider.queue import redis_lease
    from test_redis_failover import proof

    runs = with_history(queue_redis, uuid4().hex, witness, history(files(tmp_path), create=True))
    rec = start(runs, business)
    rid = rec.run_id
    execute = redis_lease._commit_queued
    entered = []
    with stream_for(runs, rec, [], business=business) as (_, q):
        def at_dispatch(pipe, on_dispatch):
            if in_flight:
                on_dispatch()
            if pipe.watching and pipe.connection_pool is business.connection_pool:
                entered.append(True)
                with monkeypatch.context() as patch:
                    def interrupt(*args):
                        raise TimeoutError

                    patch.setattr(runs.store._witness, "close", interrupt)
                    with pytest.raises(TimeoutError):
                        runs.store.record_exit_proof(proof(runs.store, rid, 1))
                saved = runs.get_run(rid)
                assert saved.exit_proof and saved.status == control.RunStatus.RUNNING
                if fence:
                    assert runs.stop_run(rid, recovery_queue=q) == saved
                else:
                    with pytest.raises(control.RecoveryRejectedError, match="在途"):
                        runs.stop_run(rid)
                assert runs.get_run(rid) == saved
            return execute(pipe, None if in_flight else on_dispatch)

        monkeypatch.setattr(redis_lease, "_commit_queued", at_dispatch)
        with pytest.raises(control.RecoveryRejectedError):
            q.claim("late")
        assert entered == [True]
        assert business.hlen(q.key_lease) == int(in_flight and not fence)
        assert runs.stop_run(rid, recovery_queue=q).exit_proof
        assert business.get(q.key_seed_owner).startswith("!")


@pytest.mark.parametrize("backend", ["local", "docker"])
@pytest.mark.parametrize("race", ["shutdown", "late_shutdown", "late_expiry", "last_expiry", "reserved", "ttl", "second_ttl", "last_restored", "elapsed"])
def test_launch_revoked_during_last_control_read(claimed, queue_redis, witness, monkeypatch, backend, race):
    from test_control_exit_proof import DockerCLI

    store, rid, key, token = claimed
    expire(store, rid)
    supervisor = control.WorkerSupervisor(
        store, control.RedisCommandQueue(queue_redis, store.namespace), {"demo": "demo:run"}, host_id="other",
        execution_backend=control.DockerExecutionBackend("fixture", command_runner=DockerCLI()) if backend == "docker" else None,
    )
    check = store._script_check_lease
    seen = []

    def change(*, keys, args, **kwargs):
        result = check(keys=keys, args=args, **kwargs)
        if len(keys) > 1 and race in ("second_ttl", "last_restored"):
            seen.append(True)
            if len(seen) == (2 if race == "second_ttl" else 3):
                witness.expire(key, 30)
                if race == "last_restored":
                    assert witness.persist(key)
        elif len(keys) > 1 and not seen:
            seen.append(True)
            rec = store.get(rid)
            if race in ("late_shutdown", "late_expiry", "last_expiry", "elapsed"):
                replies = []
                available = store._activation_position

                def shutdown(rec):
                    result = available(rec)
                    replies.append(result)
                    if race == "last_expiry":
                        if len(replies) == 2:
                            expire(store, rid)
                    elif race == "late_expiry":
                        expire(store, rid)
                    elif race == "elapsed":
                        from types import SimpleNamespace
                        from strider.control import supervisor as module
                        import time

                        monkeypatch.setattr(module, "time", SimpleNamespace(monotonic=lambda: time.monotonic() + 600))
                    else:
                        supervisor._stop_event.set()
                    return result

                monkeypatch.setattr(store, "_activation_position", shutdown)
            elif race == "shutdown":
                supervisor._stop_event.set()
            elif race == "ttl":
                witness.expire(key, 30)
            else:
                assert store._witness.activate(rec.seed_generation, token, rec.witness_revision, queue_redis)
        return result

    monkeypatch.setattr(store, "_script_check_lease", change)
    monkeypatch.setattr(supervisor.execution_backend, "spawn", lambda **kw: pytest.fail("失权后不能派发"))
    cmd = control.RunCommand(rid, "start")
    if race in ("ttl", "second_ttl", "last_restored"):
        with pytest.raises(control.RecoveryRejectedError):
            supervisor._handle_start(cmd)
    elif race in ("late_expiry", "last_expiry", "elapsed"):
        assert not supervisor._handle_start(cmd)
    else:
        assert supervisor._handle_start(cmd)
    current = store.get(rid)
    assert seen and not current.launch_pending and not current.execution_ref
    if race in ("shutdown", "late_shutdown"):
        assert current.status == control.RunStatus.STOPPED
    if race == "reserved":
        assert current.status == control.RunStatus.FAILED


@pytest.mark.parametrize("race", ["fenced", "restored", "renew"])
def test_launch_control_change_at_final_witness_exec(claimed, monkeypatch, race):
    from strider.queue import redis_lease

    store, rid, key, _ = claimed
    launch = store.get(rid)
    position = store._activation_position(launch)
    evaluate = redis_lease.WatchedCommit.eval
    changed = []

    def interleave(watched, pipe, *args, **kwargs):
        if args[2] == key and args[-1] == "final":
            changed.append(True)
            if race == "renew":
                assert store.renew_owner(rid, "sup", 1, 120)[1]
            elif race == "restored":
                marker = store._activation_key(rid)
                assert store.redis_client.expire(marker, 30)
                assert store.redis_client.persist(marker)
            else:
                monkeypatch.setattr(store, "_close_for_cleanup", lambda rec: None)
                assert store.claim_termination(rid, expected_owner_epoch=1, terminator_id="sup", allow_same_owner=True)[1]
        return evaluate(watched, pipe, *args, **kwargs)

    monkeypatch.setattr(redis_lease.WatchedCommit, "eval", interleave)
    deadline = store._launch_deadline(launch, position)
    assert changed == [True]
    assert (deadline is not None) == (race == "renew")


@pytest.mark.parametrize("phase", ["claim", "launch", "renew", "activation", "launch_exec", "activation_exec", "queued", "takeover"])
def test_repromoted_launch_control_cannot_reuse_grant(tmp_path, queue_redis, business, witness, monkeypatch, phase):
    from test_diagnostics_inventory import local_redis
    from test_redis_anchor_recovery import setup_permit
    from test_redis_continuity import pinned, repromote

    with local_redis(tmp_path) as admin:
        runs, prior, queue, rid, token = setup_permit(admin, business, witness, (None, None, None))
        record = pinned(runs, prior, rid, queue, token).record
        store = runs.store
        key = store._witness.prefix + record.seed_generation

        def claim():
            return store.claim_owner(rid, "sup", "host", 30, activation_token="current")

        if phase in ("queued", "takeover"):
            supervisor = control.WorkerSupervisor(store, runs.command_queue, {"demo": "demo:run"}, host_id="other")
            if phase == "takeover":
                assert claim()[1]
                expire(store, rid)
            repromote(admin, queue_redis)
            assert supervisor._handle_start(control.RunCommand(rid, "start"))
            assert store.get(rid).status == control.RunStatus.FAILED and store.count_active_runs() == 0
            assert witness.hget(key, "state") == "closed:" + token
            return
        if phase == "claim":
            repromote(admin, queue_redis)
            assert not claim()[1]
            assert not admin.exists(store._activation_key(rid))
            return
        launch, held = claim()
        assert held
        changed = []

        def switch():
            changed.append(True)
            repromote(admin, queue_redis)

        if phase.endswith("_exec"):
            cls = admin.connection_pool.connection_class
            send = cls.send_packed_command

            def interleave(conn, packet, *args, **kwargs):
                if (not changed and conn.path == admin.connection_pool.connection_kwargs["path"]
                        and b"\r\nEXEC\r\n" in b"".join(packet)):
                    switch()
                return send(conn, packet, *args, **kwargs)

            monkeypatch.setattr(cls, "send_packed_command", interleave)
        else:
            switch()
        if phase.startswith("launch"):
            position = store._activation_position(launch)
            assert not store._launch_deadline(launch, position)
        elif phase == "renew":
            assert not store.renew_owner(rid, "sup", 1, 60)[1]
        else:
            assert not confirm(store, rid)
            assert not witness.hget(key, "state").startswith("active:")
        assert changed == [True] and store.get(rid).activation_stage == control.ActivationStage.CLAIMED


@pytest.mark.parametrize("operation", ["heartbeat", "claim"])
def test_conflicting_stop_index_blocks_active_worker(queue_redis, business, witness, operation):
    runs = with_history(queue_redis, uuid4().hex, witness, None)
    active = start(runs, business)
    store, rid = runs.store, active.run_id
    with stream_for(runs, active, [], business=business) as (_, queue):
        before = store.get(rid)
        queue_redis.sadd(store._status_keys[control.RunStatus.STOPPING], rid)
        if operation == "heartbeat":
            assert not store.record_worker_heartbeat(rid, activation_token="current", owner_epoch=1)
        else:
            with pytest.raises(control.RecoveryRejectedError):
                queue.claim("late")
            assert not business.hlen(queue.key_lease)
        assert store.get(rid) == before


@pytest.mark.parametrize("reason", ["unregistered", "rejected", "expired"])
def test_failed_start_cannot_retire_concurrent_claim(queue_redis, business, witness, monkeypatch, reason):
    from test_redis_anchor_recovery import setup_permit
    from test_redis_continuity import pinned

    runs, prior, queue, rid, token = setup_permit(queue_redis, business, witness, (None, None, None))
    record = pinned(runs, prior, rid, queue, token).record
    store = runs.store
    registered = {"demo": "demo:run"} if reason == "rejected" else {}
    supervisor = control.WorkerSupervisor(store, runs.command_queue, registered)
    claim = store.claim_owner
    transition = store.transition
    winner = []
    if reason == "expired":
        assert claim(rid, "first", "host", 30, activation_token="first")[1]
        expire(store, rid)

    def race(*args, **kwargs):
        peer, held = claim(rid, "peer", "host", 30, activation_token="peer", allow_expired_takeover=True)
        assert held
        if reason == "expired":
            expire(store, rid)
            peer = store.get(rid)
        winner.append(peer)
        return transition(*args, **kwargs)

    monkeypatch.setattr(store, "transition", race)
    if reason == "rejected":
        monkeypatch.setattr(store, "claim_owner", lambda *args, **kwargs: (record, False))
        monkeypatch.setattr(store, "_launch_source_current", lambda rec: False)
    assert not supervisor._handle_start(control.RunCommand(rid, "start"))
    assert winner == [store.get(rid)] and store.count_active_runs() == 1
    assert witness.hget(store._witness.prefix + record.seed_generation, "state") == "spent:" + token
