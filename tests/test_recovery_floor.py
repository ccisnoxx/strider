"""持久下限、首次报到和中断激活的恢复回放。"""

from contextlib import closing
import json
import multiprocessing
import os
import sqlite3
from uuid import uuid4

import pytest
import redis

from strider import control
from strider.queue import redis_lease
from test_checkpoint_publication import copy_history, files
from test_control_recovery import activate, fail_after_activation
from test_cross_redis_authority import business, expire  # noqa: F401
from test_recovery_commit_order import claimed  # noqa: F401
from test_recovery_history_crash import run_children
from test_redis_anchor_recovery import confirm, setup_permit
from test_redis_checkpoint_replay import snapshot, witness  # noqa: F401
from test_redis_continuity import pinned
from test_redis_external_history import rewind_pair, start, stream_for, with_history
from test_redis_history_forks import step
from test_review3_stage1_queue import queue_redis  # noqa: F401


def durable(paths, *, create=False, minimum=None):
    path, anchor, published, floor = paths
    options = dict(anchor_path=anchor, checkpoint_path=published, floor_path=floor)
    if create:
        return control.RecoveryHistory.create(path, **options)
    return control.RecoveryHistory(path, **options, minimum_checkpoint=minimum)


def service(store):
    return control.RunService(store, control.RedisCommandQueue(store.redis_client, store.namespace))


def test_old_activation_after_control_restore(claimed, queue_redis):
    store, rid, _, _ = claimed
    assert confirm(store, rid)
    rewind = snapshot(queue_redis, store._prefix)
    assert store._begin_local_worker(rid, "current", 1, 123)
    rewind()
    assert not store._begin_local_worker(rid, "current", 1, 123)


@pytest.mark.parametrize("phase", ["reserved", "active"])
@pytest.mark.parametrize("fault", ["fenced", "expired", "rewind"])
def test_control_loss_during_formal_activation(claimed, queue_redis, witness, monkeypatch, fault, phase):
    store, rid, key, token = claimed
    rewind = snapshot(queue_redis, store._prefix)
    target, name = (store, "_commit_watched") if phase == "reserved" else (store._witness, "confirm_activation")
    commit = getattr(target, name)

    def intercept(*args):
        result = commit(*args)
        if fault == "fenced":
            assert store.claim_termination(rid, expected_owner_epoch=1, terminator_id="sup", allow_same_owner=True)[1]
        elif fault == "expired":
            expire(store, rid)
        else:
            rewind()
        return result

    monkeypatch.setattr(target, name, intercept)
    if fault == "rewind" and phase == "active":
        # 正式激活后已跨两次提交。仍要关闭见证，但不补写控制端缺失的历史。
        with pytest.raises(control.RecoveryRejectedError, match="不连续"):
            confirm(store, rid)
    else:
        assert not confirm(store, rid)
    assert witness.hget(key, "state") == "closed:" + token
    rewind()
    assert not confirm(store, rid)


@pytest.mark.parametrize("fault", ["fence", "lease"])
def test_revoked_execution_cannot_return_after_restoring_control(claimed, queue_redis, witness, fault):
    store, rid, key, token = claimed
    assert confirm(store, rid)
    old = snapshot(queue_redis, store._prefix)
    if fault == "fence":
        assert store.claim_termination(rid, expected_owner_epoch=1, terminator_id="sup", allow_same_owner=True)[1]
    else:
        expire(store, rid)
        rec, renewed = store.renew_owner(rid, "sup", 1, 30)
        assert renewed and rec.status == control.RunStatus.STOPPING
    old()
    assert not store.record_worker_heartbeat(rid, activation_token="current", owner_epoch=1)
    assert witness.hget(key, "state") == "closed:" + token


@pytest.mark.parametrize("damage", ["prior", "missing", "different"])
def test_stop_after_rewinding_only_the_binding_still_interrupts_exec(queue_redis, business, witness, monkeypatch, damage):
    runs = with_history(queue_redis, uuid4().hex, witness, None)
    active = start(runs, business)
    prior_binding = runs.get_run(active.run_id).seed_binding
    execute = redis_lease._commit_queued
    called = []
    with stream_for(runs, active, [], business=business) as (_, q):
        original = queue_redis.get(runs.store._run_key(active.run_id))

        def intercept(pipe, *args, **kwargs):
            if pipe.watching and pipe.connection_pool is business.connection_pool:
                called.append(True)
                row = json.loads(original)
                if damage == "prior":
                    row["seed_binding"] = prior_binding
                elif damage == "missing":
                    row.pop("seed_binding")
                else:
                    other = json.loads(row["seed_binding"][0])
                    other[-1] = uuid4().hex
                    row["seed_binding"] = [json.dumps(other), ""]
                queue_redis.set(runs.store._run_key(active.run_id), json.dumps(row))
                with pytest.raises(control.RecoveryRejectedError):
                    runs.stop_run(active.run_id, recovery_queue=q)
            return execute(pipe, *args, **kwargs)

        monkeypatch.setattr(redis_lease, "_commit_queued", intercept)
        with pytest.raises(control.RecoveryRejectedError):
            q.claim("late")
        assert called == [True]
        assert not business.hlen(q.key_lease)
        assert business.get(q.key_seed_owner).startswith("!")


def append_in_process(paths, minimum, name, barrier):
    log = durable(paths, minimum=minimum)
    barrier.wait(timeout=10)
    parent = ""
    for i in range(4):
        row = step(parent, f"{name}-{i}")
        log.advance(name, *row)
        parent = row[-1]


@pytest.mark.parametrize("grouped", [False, True])
def test_concurrent_floor_advancement_and_stale_copy(tmp_path, grouped):
    floor = tuple(tmp_path / f"floor-{i}" for i in range(3)) if grouped else tmp_path / "floor.db"
    paths = (*files(tmp_path), floor)
    log = durable(paths, create=True)
    log.advance("prior", *step("", "prior"))
    old = log.checkpoint()
    stale = copy_history(paths, tmp_path / "stale")
    ctx = multiprocessing.get_context("spawn")
    gate = ctx.Barrier(2)
    run_children([ctx.Process(target=append_in_process, args=(paths, old, name, gate)) for name in ("a", "b")], 0)
    assert json.loads(log.checkpoint())[2][0] == 9
    assert log.checkpoint() == durable(paths, minimum=old).checkpoint()
    with pytest.raises(control.RecoveryRejectedError, match="可信下限"):
        durable((*stale, paths[-1]), minimum=old)
    with pytest.raises(control.RecoveryRejectedError):
        control.RecoveryHistory(*paths[:1], anchor_path=paths[1], checkpoint_path=paths[2])


def exit_during_floor_refresh(paths, phase):
    log = durable(paths)
    insert = log._insert

    def crash(db, *row):
        if phase == "before":
            db.create_function("die", 0, lambda: os._exit(82))
            # 多份下限时先让前面的更新落到事务页，直到最后一份更新前才中断。
            last = next(reversed(log._files.floors))
            db.execute(f"CREATE TEMP TRIGGER abort BEFORE UPDATE ON {last}.floor BEGIN SELECT die(); END")
        for schema in ("main", *log._files.attachments):
            db.execute(f"PRAGMA {schema}.cache_size=2")
            db.execute(f"CREATE TABLE {schema}.spill (data BLOB)")
            db.execute(f"INSERT INTO {schema}.spill VALUES (zeroblob(65536))")
        insert(db, *row)
        os._exit(83)

    if phase != "committed":
        log._insert = crash
    log.advance("after", *step("", "stop"))
    os._exit(84)


@pytest.mark.parametrize("phase,code", [("before", 82), ("after", 83), ("committed", 84)])
@pytest.mark.parametrize("grouped", [False, True])
def test_floor_and_publication_recover_together(tmp_path, phase, code, grouped):
    floor = tuple(tmp_path / f"floor-{i}" for i in range(3)) if grouped else tmp_path / "floor.db"
    paths = (*files(tmp_path), floor)
    log = durable(paths, create=True)
    log.advance("prior", *step("", "start"))
    minimum = log.checkpoint()
    ctx = multiprocessing.get_context("spawn")
    run_children([ctx.Process(target=exit_during_floor_refresh, args=(paths, phase))], code)
    reopened = durable(paths, minimum=minimum)
    assert bool(reopened.head("after")) == (phase == "committed")
    assert (reopened.checkpoint() != minimum) == (phase == "committed")
    reopened.advance("after", *step("", "stop"))
    assert json.loads(reopened.checkpoint())[2][0] == 2


@pytest.mark.parametrize("damage", ["missing", "rollback", "fork", "wal", "ignore"])
def test_floor_loss_or_failed_refresh_never_rewrites_evidence(tmp_path, damage):
    paths = (*files(tmp_path), tmp_path / "floor.db")
    log = durable(paths, create=True)
    log.advance("first", *step("", "first"))
    saved = paths[3].read_bytes()
    log.advance("second", *step("", "second"))
    checkpoint = log.checkpoint()
    if damage == "missing":
        paths[3].unlink()
    elif damage == "rollback":
        paths[3].write_bytes(saved)
    else:
        with closing(sqlite3.connect(paths[3])) as db, db:
            if damage == "fork":
                db.execute("UPDATE floor SET receipt=?", ("0" * 64,))
            elif damage == "wal":
                assert db.execute("PRAGMA journal_mode=WAL").fetchone() == ("wal",)
            else:
                db.execute("CREATE TRIGGER skip BEFORE UPDATE ON floor BEGIN SELECT RAISE(IGNORE); END")
    with pytest.raises(control.RecoveryRejectedError):
        log.advance("third", *step("", "third"))
    if damage == "ignore":
        assert durable(paths).checkpoint() == checkpoint
    else:
        with pytest.raises(control.RecoveryRejectedError):
            durable(paths)
    assert paths[3].exists() == (damage != "missing")


def open_old_envelope(config, rid, gate=None, admissions=None):
    from strider.control.worker_entry import connect_worker_store

    store, resources = connect_worker_store(config)
    if gate is None:
        assert store is None and resources is None
        return
    with resources:
        gate.wait(timeout=10)
        if store._begin_local_worker(rid, "current", 1, 123):
            with admissions.get_lock():
                admissions.value += 1


@pytest.mark.parametrize("action", ["admit", "stop", "dispute"])
def test_cold_start_requires_durable_floor_after_six_way_rollback(
    queue_redis, business, witness, tmp_path, monkeypatch, action,
):
    paths = (*files(tmp_path), tmp_path / "floor.db")
    log = durable(paths, create=True)
    runs = with_history(queue_redis, uuid4().hex, witness, log)
    active = start(runs, business)
    earliest = snapshot(witness, runs.store._prefix)
    if action == "dispute":
        for _ in range(2):
            with stream_for(runs, active, [], business=business) as (_, q):
                assert business.zcard(q.key_ready) == 1
            fail_after_activation(runs, active)
            successor = uuid4().hex
            token = runs.store.freeze_recovery_checkpoint(active.run_id, successor, q)
            active = activate(runs, pinned(runs, active.run_id, successor, q, token).record)
    rid = active.run_id
    cfg = dict(type="redis", namespace=runs.store.namespace, host="127.0.0.1",
               port=queue_redis.connection_pool.connection_kwargs["port"],
               recovery_history_checkpoint=log.worker_checkpoint())
    monkeypatch.setenv("STRIDER_RECOVERY_WITNESS_URL", "unix://" + witness.connection_pool.connection_kwargs["path"])
    for name, path in zip(("HISTORY", "ANCHOR", "CHECKPOINT", "FLOOR"), paths):
        monkeypatch.setenv(f"STRIDER_RECOVERY_{name}_PATH", str(path))
    monkeypatch.setenv("STRIDER_RECOVERY_HISTORY_CHECKPOINT", log.checkpoint())
    ctx = multiprocessing.get_context("spawn")
    with stream_for(runs, active, [], business=business) as (_, q):
        before = copy_history(paths, tmp_path / "prior")
        restore = snapshot(queue_redis, runs.store._prefix)
        rewind = rewind_pair(runs, q, business, witness)
        if action == "admit":
            gate = ctx.Barrier(2)
            admissions = ctx.Value("i", 0)
            run_children([ctx.Process(target=open_old_envelope, args=(cfg, rid, gate, admissions)) for _ in range(2)], 0)
            assert admissions.value == 1
        elif action == "dispute":
            earliest()
            with pytest.raises(control.RecoveryRejectedError, match="撤销证据"):
                runs.stop_run(rid, recovery_queue=q)
        else:
            runs.stop_run(rid, recovery_queue=q)
        rewind()
        restore()
    for target, prior in zip(paths, before):
        target.write_bytes(prior.read_bytes())
    run_children([ctx.Process(target=open_old_envelope, args=(cfg, rid))], 0)


@pytest.mark.parametrize("phase", ["before_commit", "before_start", "after_commit", "after_active"])
def test_expired_supervisor_never_relaunches_consumed_activation(claimed, witness, monkeypatch, phase):
    store, rid, key, token = claimed
    commands = service(store).command_queue
    supervisor = control.WorkerSupervisor(store, commands, {"demo": "demo:run"}, host_id="other")
    complete = store._witness.confirm_activation

    def crash(*args):
        if phase == "after_active":
            assert complete(*args)
        raise TimeoutError

    with monkeypatch.context() as patch:
        if phase.startswith("before"):
            patch.setattr(store, "_commit_watched", crash)
        else:
            patch.setattr(store._witness, "confirm_activation", crash)
        with pytest.raises(TimeoutError):
            confirm(store, rid)
    expire(store, rid)
    monkeypatch.setattr(supervisor.execution_backend, "spawn", lambda **kw: pytest.fail("不能二次启动"))
    if phase == "before_start":
        assert supervisor._handle_start(control.RunCommand(rid, "start"))
    else:
        assert supervisor._reconcile_expired(store.get(rid), store.server_time()) == (True, phase == "before_commit")
    current = store.get(rid)
    assert current.status == (control.RunStatus.FAILED if phase.startswith("before") else control.RunStatus.STOPPING)
    assert current.owner_epoch == 1 and current.exit_proof is None
    assert witness.hget(key, "state") == "closed:" + token
    assert supervisor._handle_start(control.RunCommand(rid, "start"))
    assert not store.record_worker_heartbeat(rid, activation_token="current", owner_epoch=1)


@pytest.mark.parametrize("fault", ["stop", "timeout", "renew", "late_stop"])
def test_first_contact_race_never_consumes_envelope_twice(claimed, queue_redis, monkeypatch, fault):
    store, rid, _, _ = claimed
    assert confirm(store, rid)
    reset = snapshot(queue_redis, store._prefix)
    commit = store._commit_watched
    attempts = []

    def race(*args):
        if args[1] is store._script_renew_owner:
            return commit(*args)
        attempts.append(bool(args[-1][-3]))  # 只有最后的只读复核携带已提交的首报时间。
        if len(attempts) == 1:
            if fault in ("stop", "late_stop"):
                result = commit(*args) if fault == "late_stop" else None
                service(store).stop_run(rid)
                reset()
                if result is not None:
                    return result
            elif fault == "timeout":
                raise TimeoutError
            else:
                assert store.renew_owner(rid, "sup", 1, 60)[1]
        return commit(*args)

    monkeypatch.setattr(store, "_commit_watched", race)
    if fault == "timeout":
        with pytest.raises(TimeoutError):
            store._begin_local_worker(rid, "current", 1, 123)
    else:
        assert bool(store._begin_local_worker(rid, "current", 1, 123)) == (fault == "renew")
    reset()
    assert not store._begin_local_worker(rid, "current", 1, 123)
    assert attempts == ([False, False, True] if fault == "renew" else [False])


@pytest.mark.parametrize("fault", ["crash", "missing_witness", "offline"])
def test_docker_cleanup_after_activation_failure(queue_redis, business, witness, tmp_path, monkeypatch, fault):
    from test_control_exit_proof import DockerCLI

    paths = (*files(tmp_path), tmp_path / "floor.db")
    log = durable(paths, create=True)
    runs, prior, queue, rid, token = setup_permit(queue_redis, business, witness, (*paths[:2], log))
    assert pinned(runs, prior, rid, queue, token).created
    cli = DockerCLI()
    docker = control.DockerExecutionBackend("fixture", command_runner=cli)
    owner = control.WorkerSupervisor(
        runs.store, runs.command_queue, {"demo": "demo:run"}, host_id="host", execution_backend=docker,
    )
    observer = control.WorkerSupervisor(
        runs.store, runs.command_queue, {"demo": "demo:run"}, host_id="host", execution_backend=docker,
    )
    if fault == "crash":
        def crash(*args):
            raise TimeoutError

        with monkeypatch.context() as patch:
            patch.setattr(runs.store, "_commit_watched", crash)
            # 模拟监督进程消失，没有机会本地补偿或发送激活信封。
            patch.setattr(owner, "_abort_unconfirmed", lambda *args: None)
            with pytest.raises(TimeoutError):
                owner._handle_start(control.RunCommand(rid, "start"))
        cli.phase = "running"
        expire(runs.store, rid)
        current = runs.store.get(rid)
        assert current.launch_pending and current.activation_stage == control.ActivationStage.SPAWNED
        key = runs.store._witness.prefix + current.seed_generation
        assert witness.hget(key, "state").startswith("reserved:")
        assert observer._reconcile_expired(current, runs.store.server_time()) == (True, False)
        assert witness.hget(key, "state") == "closed:" + token
        assert runs.store.count_active_runs() == 1
        assert observer._reconcile_expired(runs.store.get(rid), runs.store.server_time()) == (True, True)
        saved = runs.store.get(rid)
        assert saved.status == control.RunStatus.STOPPED and saved.exit_proof.matches(saved)
        assert "exec" not in cli.ops and "stop" in cli.ops
        return
    assert owner._handle_start(control.RunCommand(rid, "start"))
    current = runs.store.get(rid)
    envelope = dict(
        run_id=rid, execution_ref=current.execution_ref, activation_token=current.activation_token,
        owner_epoch=current.owner_epoch, supervisor_id=current.supervisor_id, host_id=current.host_id,
        request_digest=current.request_digest, plan_kind="run_context",
    )
    rewind = snapshot(queue_redis, runs.store._prefix)
    assert runs.store._begin_docker_worker(**envelope)
    rewind()
    assert not runs.store._begin_docker_worker(**envelope)
    if fault == "offline":
        def disconnected(*args):
            raise redis.ConnectionError("offline")

        monkeypatch.setattr(witness, "eval", disconnected)
        expire(runs.store, rid)
        with pytest.raises(redis.ConnectionError):
            observer._reconcile_expired(runs.store.get(rid), runs.store.server_time())
        assert runs.store.get(rid).status == control.RunStatus.STOPPING
    else:
        witness.delete(runs.store._witness.prefix + current.seed_generation)
        with pytest.raises(control.RecoveryRejectedError, match="撤销证据"):
            runs.stop_run(rid)
        expire(runs.store, rid)
    cli.phase = "running"
    with pytest.raises(control.RecoveryRejectedError, match="断链撤销"):
        observer._recover_docker(runs.store.get(rid))
    assert "stop" in cli.ops
    saved = runs.store.get(rid)
    assert saved.exit_proof and saved.exit_proof.matches(saved)
    assert saved.status == control.RunStatus.STOPPING
    assert not runs.store._begin_docker_worker(**envelope)


@pytest.mark.parametrize("fault", ["mismatched_revision", "foreign_generation", "wrong_prior"])
def test_stop_refuses_to_revoke_another_execution(queue_redis, business, witness, fault):
    runs = with_history(queue_redis, uuid4().hex, witness, None)
    active = start(runs, business)
    with stream_for(runs, active, [], business=business) as (_, q):
        run_key = runs.store._run_key(active.run_id)
        original = business.get(q.key_seed_owner)
        row = json.loads(queue_redis.get(run_key))
        if fault == "mismatched_revision":
            row["witness_revision"] = uuid4().hex
        else:
            other = json.loads(original)
            other[2] = uuid4().hex
            original = json.dumps(other)
            row["seed_binding"] = [original, row["seed_binding"][0] if fault == "wrong_prior" else ""]
            business.set(q.key_seed_owner, original)
            business.hset(q.key_seed_proofs, "binding", original)
        queue_redis.set(run_key, json.dumps(row))
        with pytest.raises(control.RecoveryRejectedError):
            runs.stop_run(active.run_id, recovery_queue=q)
        assert business.get(q.key_seed_owner) == original


def test_stop_while_binding_with_a_rewound_prepare_aborts_business_watch(queue_redis, business, witness, monkeypatch):
    from strider.queue.redis_lease import RedisLeaseQueue

    runs = with_history(queue_redis, uuid4().hex, witness, None)
    active = start(runs, business)
    q = RedisLeaseQueue("demo:" + active.run_context.runtime_run_id, redis_client=business)
    key = runs.store._run_key(active.run_id)
    before = business.get(q.key_seed_owner)
    assert before.startswith("!")
    execute = redis_lease._commit_queued
    stops = []

    def intercept(pipe, *args, **kwargs):
        if pipe.watching and pipe.connection_pool is business.connection_pool:
            row = json.loads(queue_redis.get(key))
            assert row["seed_binding"][1]
            row["seed_binding"] = active.seed_binding
            queue_redis.set(key, json.dumps(row))
            stops.append(runs.stop_run(active.run_id, recovery_queue=q).status)
        return execute(pipe, *args, **kwargs)

    monkeypatch.setattr(redis_lease, "_commit_queued", intercept)
    with pytest.raises(control.RecoveryRejectedError):
        with stream_for(runs, active, [], business=business):
            pytest.fail("STOP 后不能完成业务绑定")
    assert stops == [control.RunStatus.STOPPING]
    assert business.get(q.key_seed_owner) == before


def test_takeover_before_reservation_preserves_valid_start(claimed, monkeypatch):
    from unittest.mock import Mock

    from strider.control.execution import SpawnedExecution

    store, rid, _, _ = claimed
    supervisor = control.WorkerSupervisor(store, service(store).command_queue, {"demo": "demo:run"}, host_id="other")
    proc = Mock()

    def spawn(**kwargs):
        return SpawnedExecution("local_process", "pid:456", pid=456, process_birth_time=1713000000.123456, proc=proc)

    monkeypatch.setattr(supervisor.execution_backend, "spawn", spawn)
    expire(store, rid)
    assert supervisor._handle_start(control.RunCommand(rid, "start"))
    current = store.get(rid)
    assert current.owner_epoch == 2 and current.activation_stage == control.ActivationStage.ACTIVATED
    assert not store._begin_local_worker(rid, "current", 1, 123)
    assert store._begin_local_worker(rid, current.activation_token, 2, 456)


@pytest.mark.parametrize("damage", ["missing", "old", "swapped", "cloned", "omitted", "wal", "skip"])
def test_floor_group_rejects_partial_or_misbound_evidence(tmp_path, damage):
    group = tuple(tmp_path / f"lower-{i}" for i in range(3))
    paths = (*files(tmp_path), group)
    log = durable(paths, create=True)
    log.advance("first", *step("", "start"))
    saved = group[1].read_bytes()
    log.advance("second", *step("", "second"))
    checkpoint = log.checkpoint()
    if damage == "missing":
        group[1].unlink()
    elif damage == "old":
        group[1].write_bytes(saved)
    elif damage == "swapped":
        paths = (*paths[:3], tuple(reversed(group)))
    elif damage == "cloned":
        group[1].write_bytes(group[0].read_bytes())
    elif damage == "omitted":
        paths = (*paths[:3], group[:2])
    else:
        with closing(sqlite3.connect(group[1])) as db, db:
            if damage == "wal":
                assert db.execute("PRAGMA journal_mode=WAL").fetchone() == ("wal",)
            else:
                db.execute("CREATE TRIGGER skip BEFORE UPDATE ON floor BEGIN SELECT RAISE(IGNORE); END")
    if damage == "skip":
        # 前序下限与主历史已在当前事务内更新，任一位置拒绝时必须全部撤销。
        with pytest.raises(control.RecoveryRejectedError):
            log.advance("late", *step("", "late"))
        assert durable(paths).checkpoint() == checkpoint
    else:
        with pytest.raises(control.RecoveryRejectedError):
            durable(paths, minimum=checkpoint)
        assert group[1].exists() == (damage != "missing")


def test_floor_group_creation_rejects_unusable_layout_before_writing(tmp_path):
    path, anchor, checkpoint = files(tmp_path)
    options = dict(checkpoint_path=checkpoint, anchor_path=anchor)
    for group in ((), ("",), (path, path), tuple(tmp_path / str(i) for i in range(126))):
        with pytest.raises((control.RecoveryRejectedError, FileExistsError)):
            control.RecoveryHistory.create(path, floor_path=group, **options)
        assert not list(tmp_path.iterdir())
    floor = tmp_path / "floor"
    history = control.RecoveryHistory.create(path, floor_path=(floor,), **options)
    history.advance("first", *step("", "start"))
    assert history.identity.startswith("pinned:tracked:paired:")
    assert durable((path, anchor, checkpoint, floor)).checkpoint() == history.checkpoint()


def test_worker_rejects_ambiguous_or_invalid_floor_group(tmp_path, queue_redis, witness, monkeypatch):
    from strider.control.worker_entry import connect_worker_store

    main, anchor, checkpoint = files(tmp_path)
    floor = tmp_path / "floor.db"
    log = durable((main, anchor, checkpoint, floor), create=True)
    log.advance("first", *step("", "start"))
    config = dict(type="redis", namespace=uuid4().hex, host="127.0.0.1",
                  port=queue_redis.connection_pool.connection_kwargs["port"],
                  recovery_history_checkpoint=log.checkpoint())
    monkeypatch.setenv("STRIDER_RECOVERY_WITNESS_URL", "unix://" + witness.connection_pool.connection_kwargs["path"])
    for name, path in (("HISTORY", main), ("ANCHOR", anchor), ("CHECKPOINT", checkpoint), ("FLOOR", floor)):
        monkeypatch.setenv(f"STRIDER_RECOVERY_{name}_PATH", str(path))
    monkeypatch.delenv("STRIDER_RECOVERY_FLOOR_PATHS", raising=False)
    worker, resources = connect_worker_store(config)
    with resources:
        assert worker is not None
    monkeypatch.setenv("STRIDER_RECOVERY_FLOOR_PATHS", json.dumps([str(floor)]))
    assert connect_worker_store(config) == (None, None)
    monkeypatch.delenv("STRIDER_RECOVERY_FLOOR_PATH")
    for invalid in ("", "[", "[]", "[null]", "[1]", json.dumps(str(floor)), json.dumps([str(floor), ""])):
        monkeypatch.setenv("STRIDER_RECOVERY_FLOOR_PATHS", invalid)
        assert connect_worker_store(config) == (None, None)
