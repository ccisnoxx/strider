"""登记库路由、回执发布交错及关闭后的授权回放。"""

from contextlib import ExitStack
import json
import multiprocessing
import os
import time
from unittest.mock import Mock
from uuid import uuid4

import pytest
import redis

from strider import control
from strider.queue import redis_lease
from strider.control.execution import RemoteLaunchRejected, SpawnedExecution, TerminateResult
from strider.control.receipt_registry import registry_from_environment
from test_cross_redis_authority import business, expire  # noqa: F401
from test_diagnostics_inventory import local_redis
from test_receipt_registry import interrupt_publication, registered  # noqa: F401
from test_recovery_admission import RECEIPT_LAYERS, audit_registry, commit_registry, decision_log_registry, decision_registry, copy_files, fence, guard, locations, logged, publication_log_registry, publication_registry, registry, root_registry, trusted_position_log_registry, trusted_position_registry, unavailable  # noqa: F401
from test_recovery_commit_order import RoutedBusiness, claimed  # noqa: F401
from test_recovery_floor import service
from test_recovery_history_crash import run_children
from test_redis_anchor_recovery import confirm, setup_permit
from test_redis_checkpoint_replay import snapshot, witness  # noqa: F401
from test_redis_continuity import pinned, repromote
from test_redis_external_history import start, stream_for, with_history
from test_redis_history_forks import step
from test_review3_stage1_queue import queue_redis  # noqa: F401


@pytest.mark.parametrize("database", [0, 2])
def test_registry_copy_in_another_logical_database_cannot_publish_a_fork(tmp_path, registry, database):
    paths = locations(tmp_path)
    with ExitStack() as stack:
        def client(db):
            return stack.enter_context(redis.Redis(unix_socket_path=registry.connection_pool.connection_kwargs["path"],
                                                   db=db, decode_responses=True))

        owner, other = client(database), client(2 - database)
        log = logged(paths, create=True, registry=owner)
        log.advance("root", *step("", "root"))
        key = log._registry.key
        other.set(key, owner.get(key))
        replica = copy_files(paths, tmp_path / "fork")
        with pytest.raises(control.RecoveryRejectedError, match="登记"):
            logged(replica, registry=other)
        routed = RoutedBusiness(owner)
        routed.connection_pool = other.connection_pool
        with pytest.raises(control.RecoveryRejectedError, match="逻辑库"):
            logged(paths, registry=routed)
        assert logged(paths, registry=owner).head("root")


@pytest.mark.parametrize("role,leading_log", [
    ("registry", False), ("guard", False), ("fence", False), ("root", False), ("commit", False), ("commit", True),
    ("decision", False), ("decision", True), ("decision_log_registry", False), ("decision_log_registry", True), ("audit", False), ("audit", True), ("publisher", False), ("publisher", True),
    ("publication_log_registry", False), ("publication_log_registry", True), ("trusted_position_registry", False), ("trusted_position_registry", True),
    ("trusted_position_log_registry", False),
])
def test_registry_replica_promoted_after_cas_cannot_confirm_pending_receipt(
    queue_redis, tmp_path, monkeypatch, role, leading_log, request,
):
    paths = locations(tmp_path)
    port = queue_redis.connection_pool.connection_kwargs["port"]
    replica_dir = tmp_path / "replica"
    replica_dir.mkdir()
    with local_redis(replica_dir, "--replicaof", "127.0.0.1", str(port)) as replica:
        # 首次接入副本本身可能改变主库的复制 ID。先等拓扑稳定，才能单独验证登记后的提升。
        deadline = time.monotonic() + 12
        while replica.info("replication")["master_link_status"] != "up":
            assert time.monotonic() < deadline, "登记库主从未完成同步"
            time.sleep(0.05)
        # 按测试合同配置所有前驱，把正在切换的库替换为带真实副本的实例。
        options = {}
        for index, (_, name, fixture, _) in enumerate(RECEIPT_LAYERS):
            if name == role:
                options[name] = queue_redis
                break
            options[name] = request.getfixturevalue(fixture) if fixture else tmp_path / name
        else:
            pytest.fail(f"缺少登记角色 {role}")
        leading = None
        if leading_log or role in ("registry", "guard"):
            _, name, fixture, _ = RECEIPT_LAYERS[index + 1]
            assert fixture is None
            leading = options[name] = tmp_path / name
        log = logged(paths, create=True, **options)
        log.advance("root", *step("", "first"))
        before = {item.path: item.path.read_bytes() for item in log._steps}
        authority = next(item.registry for item in log._steps if item.registry)
        assert authority.client is queue_redis
        compare = authority.confirm

        def switch(progress, prior=None):
            compare(progress, prior)
            if prior is None:
                return
            saved = queue_redis.get(authority.key).decode()
            deadline = time.monotonic() + 12
            while replica.get(authority.key) != saved:
                assert time.monotonic() < deadline, "登记未复制"
                time.sleep(0.05)
            replica.replicaof("NO", "ONE")
            assert replica.info("replication")["role"] == "master"
            authority.client = replica

        monkeypatch.setattr(authority, "confirm", switch)
        with pytest.raises(control.RecoveryRejectedError, match="登记"):
            log.advance("later", *step("", "second"))
        assert authority.client is replica
        options[role] = replica
        with pytest.raises(control.RecoveryRejectedError, match="登记"):
            logged(paths, **options)
        assert replica.get(authority.key) == queue_redis.get(authority.key).decode()
        # 未受更外层登记约束的首份文件可能先于此次 CAS 写入。
        for path, content in before.items():
            if path == leading:
                digest = replica.get(authority.key).rsplit(":", 1)[1]
                assert path.read_bytes() == content + bytes.fromhex(digest)
            else:
                assert path.read_bytes() == content


@pytest.mark.parametrize("when", ["reply", "sync"])
@pytest.mark.parametrize("change", ["rollback", "fork", "repromote"])
def test_registry_must_still_confirm_after_publication(registered, registry, queue_redis, monkeypatch, when, change):
    paths, log = registered
    key = log._registry.key
    old = registry.get(key)
    original = paths[-1].read_bytes()
    publish = log._registry.confirm
    sync = os.fsync
    changed = []

    def lose():
        changed.append(True)
        if change == "repromote":
            repromote(registry, queue_redis)
        else:
            registry.set(key, old if change == "rollback" else old.partition("/")[0] + "/2:" + "0" * 64)

    def reply(progress, prior=None):
        publish(progress, prior)
        if prior is not None:
            lose()

    def synced(fd):
        sync(fd)
        if os.path.samestat(os.fstat(fd), paths[-1].stat()):
            lose()

    with monkeypatch.context() as patch:
        if when == "reply":
            patch.setattr(log._registry, "confirm", reply)
        else:
            patch.setattr(os, "fsync", synced)
        with pytest.raises(control.RecoveryRejectedError, match="登记"):
            log.advance("late", *step("", "final"))
    assert changed == [True]
    if when == "reply":
        assert paths[-1].read_bytes() == original
    with pytest.raises(control.RecoveryRejectedError):
        log.head("late")


@pytest.mark.parametrize("event", ["renew", "heartbeat"])
def test_stale_liveness_cannot_cross_stop_and_control_rewind(claimed, queue_redis, monkeypatch, event):
    store, rid, _, _ = claimed
    assert confirm(store, rid)
    assert store._begin_local_worker(rid, "current", 1, 123)
    rewind = snapshot(queue_redis, store._prefix)
    live = store._live_witness
    fired = []

    def delayed(record, action, *args, **kwargs):
        result = live(record, action, *args, **kwargs)
        if not fired and action in ("supervise", "check"):
            fired.append(action)
            assert service(store).stop_run(rid).status == control.RunStatus.STOPPING
            rewind()
        return result

    monkeypatch.setattr(store, "_live_witness", delayed)
    if event == "renew":
        current, renewed = store.renew_owner(rid, "sup", 1, 60)
        assert renewed and current.status == control.RunStatus.STOPPING
    else:
        assert not store.record_worker_heartbeat(rid, activation_token="current", owner_epoch=1)
    assert len(fired) == 1


@pytest.mark.parametrize("blocked", ["supervise", "check"])
def test_contention_is_not_proof_of_worker_loss(claimed, monkeypatch, blocked):
    store, rid, _, _ = claimed
    assert confirm(store, rid)
    assert store._begin_local_worker(rid, "current", 1, 123)
    supervisor = control.WorkerSupervisor(store, service(store).command_queue, {}, host_id="host", supervisor_id="sup")
    proc = Mock()
    supervisor._executions[rid] = SpawnedExecution("local_process", "pid:123", pid=123, proc=proc)
    supervisor._process_meta[rid] = {"owner_epoch": 1}
    terminate = Mock(return_value=TerminateResult(True, True))
    monkeypatch.setattr(supervisor.execution_backend, "terminate_execution", terminate)
    live = store._live_witness
    attempts = []

    def heartbeat():
        return store.record_worker_heartbeat(rid, activation_token="current", owner_epoch=1)

    def contend(record, action, *args, **kwargs):
        result = live(record, action, *args, **kwargs)
        if action == blocked:
            attempts.append(True)
            if blocked == "supervise":
                assert heartbeat()
            else:
                assert store.renew_owner(rid, "sup", 1, 30)[1]
        return result

    with monkeypatch.context() as patch:
        patch.setattr(store, "_live_witness", contend)
        if blocked == "supervise":
            supervisor._poll_owned_runs()
        else:
            with pytest.raises(redis.WatchError):
                heartbeat()
    assert len(attempts) == 4
    terminate.assert_not_called()
    assert supervisor._executions[rid].proc is proc
    before = store.get(rid)
    assert before.status == control.RunStatus.RUNNING
    supervisor._poll_owned_runs()
    assert store.get(rid).owner_lease_expires_at != before.owner_lease_expires_at
    assert heartbeat()


def test_continuous_renewal_exhaustion_does_not_leave_first_contact_open(claimed, witness, monkeypatch):
    store, rid, key, token = claimed
    assert confirm(store, rid)
    live = store._live_witness
    attempts = []

    def renew(record, action, *args, **kwargs):
        result = live(record, action, *args, **kwargs)
        if action == "admitting":
            attempts.append(True)
            assert store.renew_owner(rid, "sup", 1, 60 + len(attempts))[1]
        return result

    monkeypatch.setattr(store, "_live_witness", renew)
    assert not store._begin_local_worker(rid, "current", 1, 123)
    assert len(attempts) == 4
    assert witness.hget(key, "state") == "closed:" + token
    assert store.renew_owner(rid, "sup", 1, 60)[0].status == control.RunStatus.STOPPING


@pytest.mark.parametrize("route", ["release", "reconcile", "transition"])
def test_unstarted_exit_must_not_free_quota_during_witness_outage(claimed, witness, monkeypatch, route):
    store, rid, _, _ = claimed
    if route == "reconcile":
        expire(store, rid)
    with monkeypatch.context() as patch:
        patch.setattr(witness, "eval", unavailable)
        with pytest.raises(redis.ConnectionError):
            if route == "reconcile":
                store.reconcile_expired_run(rid, expected_owner_epoch=1)
            elif route == "release":
                store.release_owner(rid, "sup", 1, final_status=control.RunStatus.FAILED)
            else:
                store.transition(rid, expected_statuses=None,
                                 updater=lambda rec: setattr(rec, "status", control.RunStatus.FAILED))
    assert store.count_active_runs() == 1
    current = store.get(rid)
    assert current.termination_fenced_epoch == current.owner_epoch
    assert current.exit_proof is None
    expire(store, rid)
    assert not store.claim_owner(rid, "later", "host", 30, activation_token="next", allow_expired_takeover=True)[1]


def test_supervisor_finishes_fenced_claim_even_if_witness_still_allows_takeover(claimed, witness, monkeypatch):
    store, rid, key, token = claimed
    with monkeypatch.context() as patch:
        patch.setattr(store, "_close_for_cleanup", lambda rec: None)
        assert store.claim_termination(rid, expected_owner_epoch=1, terminator_id="sup", allow_same_owner=True)[1]
    expire(store, rid)
    assert store._activation_position(store.get(rid))
    supervisor = control.WorkerSupervisor(store, service(store).command_queue, {"demo": "demo:run"}, host_id="other")
    assert supervisor._handle_start(control.RunCommand(rid, "start"))
    current = store.get(rid)
    assert current.status == control.RunStatus.FAILED and current.owner_epoch == 1
    assert witness.hget(key, "state") == "closed:" + token
    assert not store.count_active_runs()


@pytest.mark.parametrize("route", ["rejected", "redelivered", "expired", "stopped", "normal"])
def test_unclaimed_run_cannot_be_released_or_started_during_close(queue_redis, business, witness, monkeypatch, route):
    runs, prior, q, rid, token = setup_permit(queue_redis, business, witness, (None, None, None))
    assert pinned(runs, prior, rid, q, token).created
    store = runs.store
    supervisor = control.WorkerSupervisor(store, runs.command_queue, {})
    if route == "stopped":
        assert runs.stop_run(rid).status == control.RunStatus.STOPPING
    if route == "normal":
        assert supervisor._handle_start(control.RunCommand(rid, "start"))
        assert store.get(rid).status == control.RunStatus.FAILED
    else:
        with monkeypatch.context() as patch:
            patch.setattr(witness, "eval", unavailable)
            with pytest.raises(redis.ConnectionError):
                supervisor._handle_start(control.RunCommand(rid, "start"))
        assert store.get(rid).status == control.RunStatus.STOPPING and store.count_active_runs() == 1
        assert not store.claim_owner(rid, "sup", "host", 30, activation_token="current")[1]
        if route == "redelivered":
            assert supervisor._handle_start(control.RunCommand(rid, "start"))
        elif route == "expired":
            assert store.reconcile_expired_run(rid, expected_owner_epoch=0)[1]
        else:
            assert supervisor._reconcile_expired(store.get(rid), store.server_time()) == (True, True)
    saved = store.get(rid)
    if route == "stopped":
        assert saved.status == control.RunStatus.STOPPED
    else:
        assert saved.status == control.RunStatus.FAILED and saved.error == "Unregistered spider: 'demo'"
    assert not store.count_active_runs()
    assert witness.hget(store._witness.prefix + store.get(rid).seed_generation, "state") == "closed:" + token


@pytest.mark.parametrize("outcome", ["rejected", "unsent", "unknown", "preflight"])
def test_docker_launch_outage_needs_closure_or_proof(queue_redis, business, witness, monkeypatch, outcome):
    from test_control_exit_proof import DockerCLI

    runs, prior, q, rid, token = setup_permit(queue_redis, business, witness, (None, None, None))
    assert pinned(runs, prior, rid, q, token).created
    store = runs.store
    cli = DockerCLI()
    docker = control.DockerExecutionBackend("fixture", command_runner=cli)
    supervisor = control.WorkerSupervisor(
        store, runs.command_queue, {"demo": "demo:run"}, host_id="host", execution_backend=docker,
    )
    record = store.record_launch_intent

    def intent(*args, **kwargs):
        result = record(*args, **kwargs)
        assert result[1]
        if outcome == "unsent":
            supervisor._stop_event.set()
        return result

    sent = []

    def reject(**kwargs):
        sent.append(True)
        patch.setattr(witness, "eval", unavailable)
        if outcome == "unknown":
            raise TimeoutError
        raise RemoteLaunchRejected("conflict")

    with monkeypatch.context() as patch:
        patch.setattr(store, "record_launch_intent", intent)
        patch.setattr(docker, "spawn", reject)
        if outcome in ("unsent", "preflight"):
            patch.setattr(witness, "eval", unavailable)
        if outcome == "unknown":
            supervisor._handle_start(control.RunCommand(rid, "start"))
        else:
            with pytest.raises(redis.ConnectionError):
                supervisor._handle_start(control.RunCommand(rid, "start"))
    assert sent == ([True] if outcome in ("rejected", "unknown") else [])
    saved = store.get(rid)
    assert store.count_active_runs() == 1 and not saved.status.is_terminal
    if outcome == "unknown":
        assert saved.launch_pending and saved.execution_ref and saved.requires_exit_proof
        return
    assert saved.termination_fenced_epoch == saved.owner_epoch == 1
    assert not saved.execution_ref and not saved.launch_pending and not saved.exit_proof
    expire(store, rid)
    assert supervisor._reconcile_expired(store.get(rid), store.server_time()) == (True, True)
    assert store.get(rid).status == (control.RunStatus.STOPPED if outcome == "unsent" else control.RunStatus.FAILED)
    assert witness.hget(store._witness.prefix + saved.seed_generation, "state") == "closed:" + token
    assert not store.count_active_runs()


def reject_restored_copy(paths, archive):
    with registry_from_environment() as client:
        with pytest.raises(control.RecoveryRejectedError, match="回执日志"):
            logged(paths, registry=client, archive=archive)


@pytest.mark.parametrize("registered", [True], indirect=True)
def test_commit_before_log_interruption_cannot_be_erased_by_restoring_registry(registered, registry, tmp_path):
    paths, log = registered
    archive = log._files.archive
    saved = registry.get(log._registry.key)
    old = copy_files(paths, tmp_path / "old")
    ctx = multiprocessing.get_context("spawn")
    run_children([ctx.Process(target=interrupt_publication, args=(log._files, True))], 76)
    retained = archive.read_bytes()
    assert registry.get(log._registry.key) != saved
    registry.set(log._registry.key, saved)
    run_children([ctx.Process(target=reject_restored_copy, args=(old, archive))], 0)
    assert registry.get(log._registry.key) == saved and archive.read_bytes() == retained
    assert log.head("second") == step("", "update")[-1]
    assert json.loads(log.checkpoint())[2][0] == 2
    assert archive.read_bytes() == retained and paths[-1].read_bytes()[-32:] == retained[-32:]


@pytest.mark.parametrize("registered", [True], indirect=True)
@pytest.mark.parametrize("fault", ["omit", "rollback", "fork", "swap"])
def test_retained_receipts_cannot_be_reconstructed_from_local_state(registered, registry, fault):
    paths, log = registered
    archive = log._files.archive
    before = archive.read_bytes()
    log.advance("second", *step("", "update"))
    if fault == "rollback":
        archive.write_bytes(before)
    elif fault == "fork":
        archive.write_bytes(before[:-32] + bytes(32) + archive.read_bytes()[-32:])
    elif fault == "swap":
        archive.write_bytes(paths[-1].read_bytes())
    observed = archive.read_bytes()
    with pytest.raises(control.RecoveryRejectedError):
        logged(paths, registry=registry, archive=None if fault == "omit" else archive)
    assert archive.read_bytes() == observed


def test_registry_lost_during_dispatch_must_not_leave_a_business_lease(
    registered, registry, queue_redis, business, witness, monkeypatch,
):
    _, log = registered
    runs = with_history(queue_redis, uuid4().hex, witness, log)
    active = start(runs, business)
    with stream_for(runs, active, [], business=business) as (_, q):
        dispatch = []
        original = witness.eval

        def observe(*args):
            reply = original(*args)
            if args[-1].startswith("dispatch:"):
                dispatch.append(args[-1])
                if len(dispatch) == 2:
                    # 末次见证复验刚返回，库外登记失效仍不能派发业务事务。
                    registry.delete(log._registry.key)
            return reply

        with monkeypatch.context() as patch:
            patch.setattr(witness, "eval", observe)
            with pytest.raises(control.RecoveryRejectedError):
                q.claim("late")
        assert len(dispatch) == 2 and dispatch[0] == dispatch[1] and not business.hlen(q.key_lease)
        assert business.zcard(q.key_ready) == 1


@pytest.mark.parametrize("registered", [True, "committed", "indexed", "attested", "decided", "decisions", "arbitrated", "audited", "certified", "audit_logged", "published", "publication_logged", "publication_registered"], indirect=True)
def test_stop_with_registry_loss_interrupts_exec_and_can_confirm_after_repair(
    registered, queue_redis, business, witness, monkeypatch,
):
    _, log = registered
    position = next(step.registry for step in log._steps if step.registry)
    registry = position.client
    runs = with_history(queue_redis, uuid4().hex, witness, log)
    active = start(runs, business)
    with stream_for(runs, active, [], business=business) as (_, queue):
        commit = redis_lease._commit_queued
        interrupted = []

        def stop(pipe, *args, **kwargs):
            if pipe.watching and pipe.connection_pool is business.connection_pool:
                saved = registry.get(position.key)
                registry.delete(position.key)
                with pytest.raises(control.RecoveryRejectedError, match="登记"):
                    runs.stop_run(active.run_id, recovery_queue=queue)
                assert business.get(queue.key_seed_owner).startswith("!")
                assert witness.hget(runs.store._witness.prefix + active.seed_generation, "state").startswith("closed:")
                interrupted.append(saved)
            return commit(pipe, *args, **kwargs)

        with monkeypatch.context() as patch:
            patch.setattr(redis_lease, "_commit_queued", stop)
            with pytest.raises(control.RecoveryRejectedError):
                queue.claim("late")
        assert len(interrupted) == 1 and not business.hlen(queue.key_lease)
        assert business.zcard(queue.key_ready) == 1
        registry.set(position.key, interrupted[0])
        assert runs.stop_run(active.run_id, recovery_queue=queue).status == control.RunStatus.STOPPING
        assert registry.get(position.key) != interrupted[0]
        with pytest.raises(control.RecoveryRejectedError):
            queue.claim("replayed")
