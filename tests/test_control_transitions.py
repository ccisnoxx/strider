"""控制面竞争窗口。用真实的存储迁移和可控的 I/O 返回顺序重放跨代交错。"""
from unittest.mock import Mock, patch
from uuid import uuid4

import pytest

from strider.control import worker_entry
from strider.control.execution import ExecutionProbeResult, SpawnedExecution, TerminateResult
from strider.control.models import RunRecord, RunStatus
from strider.control.store import InMemoryCommandQueue, InMemoryRunStore, RedisRunStore
from strider.control.supervisor import WorkerSupervisor
from test_control_cooperation import plan, stream
from test_review3_stage1_queue import queue_redis  # noqa: F401


@pytest.fixture(params=["memory", "redis"])
def store(request):
    if request.param == "memory":
        return InMemoryRunStore()
    return RedisRunStore(request.getfixturevalue("queue_redis"), namespace=uuid4().hex)


def active(store, rid="run", *, epoch=1, **changes):
    record = RunRecord(
        run_id=rid, spider_name="demo", supervisor_id="sup", host_id="host",
        owner_epoch=epoch, activation_token="current", activation_stage="activated",
        owner_lease_expires_at=store.server_time() + 30, status=RunStatus.RUNNING,
        execution_ref=f"pid:{epoch}", pid=epoch, process_birth_time=1.0,
    )
    for name, value in changes.items():
        setattr(record, name, value)
    store.save(record)
    return record


def track(sup, rid="run", epoch=1):
    active(sup.store, rid, epoch=epoch)
    execution = SpawnedExecution("local_process", f"pid:{epoch}", pid=epoch)
    sup._executions[rid] = execution
    sup._process_meta[rid] = {"owner_epoch": epoch}
    return execution


def supervisor(store):
    return WorkerSupervisor(store, InMemoryCommandQueue(), {}, supervisor_id="sup", host_id="host")


@pytest.mark.parametrize("interleave", ["poll", "fence", "stop", "shutdown"])
def test_old_io_cannot_settle_or_stop_replacement(interleave):
    sup = supervisor(InMemoryRunStore())
    old = track(sup)
    backend = sup.execution_backend
    backend.terminate_execution = Mock(return_value=TerminateResult(False, False))
    backend.cleanup = Mock()
    backend.poll_status = Mock(return_value=None)

    def swap(*args):
        track(sup, epoch=2)
        if interleave == "poll":
            return ExecutionProbeResult(False, True, 0)
        if interleave == "fence":
            return sup.store.get("run"), False
        if interleave == "stop":
            return active_before_stop, True
        return original_get("run")

    original_get = sup.store.get
    active_before_stop = original_get("run")
    active_before_stop.status = RunStatus.STOPPING
    if interleave == "poll":
        backend.poll_status.side_effect = swap
        sup.reap_finished()
    elif interleave == "shutdown":
        with patch.object(sup.store, "get", side_effect=swap):
            sup.stop()
    else:
        with patch.object(sup.store, "renew_owner", side_effect=swap):
            sup._poll_owned_runs()
    assert original_get("run").status == RunStatus.RUNNING
    assert original_get("run").owner_epoch == 2
    assert sup._executions["run"] is not old
    assert "terminal_probe" not in sup._process_meta["run"]
    assert not sup._stop_requested.get("run")
    backend.terminate_execution.assert_not_called()
    backend.cleanup.assert_not_called()


def test_reap_isolates_poll_errors_and_rejects_uncertain_observations():
    sup = supervisor(InMemoryRunStore())
    for key in ("broken", "unknown", "alive", "done"):
        track(sup, key)
    with patch.object(sup.execution_backend, "poll_status", side_effect=[
        OSError("probe"), ExecutionProbeResult(False, False), ExecutionProbeResult(True, True),
        ExecutionProbeResult(False, True, 0),
    ]):
        assert sup.reap_finished() == 1
    assert sup.store.get("done").status == RunStatus.SUCCEEDED
    assert sup.store.count_active_runs() == 3
    assert set(sup._executions) == {"broken", "unknown", "alive"}


def test_fenced_worker_not_forgotten_before_termination_confirmed():
    sup = supervisor(InMemoryRunStore())
    old = track(sup)
    active(sup.store, epoch=2)
    with patch.object(sup.execution_backend, "terminate_execution", side_effect=[
        TerminateResult(False, False), TerminateResult(True, True),
    ]) as terminate, patch.object(sup.execution_backend, "cleanup") as cleanup:
        sup._poll_owned_runs()
        assert sup._executions["run"] is old
        cleanup.assert_not_called()
        sup._poll_owned_runs()
        assert terminate.call_count == 2
        cleanup.assert_called_once_with(old)
    assert "run" not in sup._executions
    assert sup.store.get("run").status == RunStatus.RUNNING


def test_local_orphan_renewal_wins_before_signal(store):
    sup = supervisor(store)
    active(store, supervisor_id="other", status=RunStatus.STOPPING, owner_lease_expires_at=1)

    def renewed(*args, **kwargs):
        assert store.renew_owner("run", "other", 1, 30)[1]
        return True, "verified"

    with patch("strider.control.supervisor.verify_worker_process", renewed), \
            patch.object(sup, "_terminate_orphaned_pid") as terminate:
        assert not sup.reconcile_runs()
        terminate.assert_not_called()
    assert store.get("run").status == RunStatus.STOPPING


def test_first_receipt_is_immutable_before_and_after_release(store):
    active(store)
    event = dict(run_id="run", activation_token="current", owner_epoch=1)
    result = dict(status=RunStatus.SUCCEEDED, exit_code=0, run_result={"ids": [[], 2**60 + 1]})
    first, accepted = store.record_worker_terminal(**event, **result)
    assert accepted and first.terminal_receipt["run_result"] == result["run_result"]
    assert store.record_worker_terminal(**event, **result) == (first, True)
    assert not store.record_worker_heartbeat(**event)
    conflict = dict(status=RunStatus.FAILED, exit_code=1)
    assert not store.record_worker_terminal(**event, **conflict)[1]
    assert store.get("run") == first
    released, ok = store.release_owner("run", "sup", 1, final_status=RunStatus.SUCCEEDED, exit_code=0)
    assert ok
    assert not store.record_worker_terminal(**event, **conflict)[1]
    assert store.get("run") == released


@pytest.mark.parametrize("action", ["intent", "confirm", "takeover"])
def test_activation_identity_cannot_be_rebound(store, action):
    original = active(store)
    if action == "intent":
        _, ok = store.record_launch_intent("run", "sup", 1, execution_backend="job", execution_ref="job:x")
    elif action == "confirm":
        _, ok = store.confirm_worker_activation(
            "run", "sup", 1, pid=456, process_birth_time=2.0, activation_token="current",
            owner_lease_seconds=30, execution_ref="pid:456",
        )
    else:
        _, ok = store.claim_owner(
            "run", "other", "host", 30, expected_statuses=(RunStatus.RUNNING,), allow_expired_takeover=True,
        )
    assert not ok and store.get("run") == original


def test_expired_group_rejects_join_without_mutating_any_slot(queue_redis):
    from strider.control import RedisCooperation

    p = plan()
    group = RedisCooperation(queue_redis, "demo", p, {})
    group.prepare()
    key = group._keys[0]
    with stream(queue_redis, p, "consumer") as peer, stream(queue_redis, p, "seeder") as leader:
        assert not peer.arrive()
        queue_redis.hset(key, "until:2", "1")
        before = queue_redis.hgetall(key)
        with pytest.raises(ValueError):
            leader.arrive()
        assert queue_redis.hgetall(key) == before
        with pytest.raises(ValueError):
            peer.arrive()
        assert queue_redis.hgetall(key) == before


@pytest.mark.parametrize("fault", ["rejected", "expired", "stop", "old_epoch", "wrong_pid"])
def test_redis_local_worker_checks_authority_before_factory(queue_redis, monkeypatch, fault):
    import os

    store = RedisRunStore(queue_redis, namespace=uuid4().hex)
    pid = os.getpid()
    active(
        store, pid=pid, execution_ref=f"pid:{pid}", epoch=2 if fault == "old_epoch" else 1,
        status=RunStatus.STOPPING if fault == "stop" else RunStatus.RUNNING,
        owner_lease_expires_at=1 if fault == "expired" else store.server_time() + 30,
    )
    if fault == "rejected":
        assert store.claim_termination("run", expected_owner_epoch=1, terminator_id="sup", allow_same_owner=True)[1]
    if fault == "wrong_pid":
        active(store, pid=pid + 1, execution_ref=f"pid:{pid + 1}")
    factory = Mock(return_value=None)
    client = Mock()
    monkeypatch.setattr(worker_entry, "_connect_worker_store", lambda _: (store, client))
    monkeypatch.setattr(worker_entry, "_load_target", lambda _: factory)
    monkeypatch.setattr(worker_entry, "_perform_activation_handshake", lambda **_: {
        "activation_token": "current", "owner_epoch": 1, "store_config": {"type": "redis"},
        "local_activation": True,
    })
    with pytest.raises(SystemExit) as exit_info:
        worker_entry.main(["--run-id", "run", "--target", "demo", "--activation-handshake", "--ready-file", "unused"])
    factory.assert_not_called()
    assert exit_info.value.code != 0
    client.close.assert_called_once()
    rec = store.get("run")
    assert rec.worker_heartbeat_at is None and rec.terminal_receipt is None


def test_worker_heartbeat_rejection_stops_once_but_transport_error_is_retryable(monkeypatch):
    from threading import Event

    stopped = Event()
    store, client = Mock(), Mock()
    store.record_worker_heartbeat.side_effect = [ConnectionError("retry"), False]
    store.record_worker_terminal.return_value = None, False

    class Target:
        def run(self):
            assert stopped.wait(2)

        stop = Mock(side_effect=stopped.set)
        close = Mock()

    monkeypatch.setattr(worker_entry, "_connect_worker_store", lambda _: (store, client))
    monkeypatch.setattr(worker_entry, "_load_target", lambda _: lambda **kw: Target())
    monkeypatch.setattr(worker_entry, "_perform_activation_handshake", lambda **_: {
        "activation_token": "current", "owner_epoch": 1, "heartbeat_interval": 0.2,
        "local_activation": True, "store_config": {"type": "redis"},
    })
    with pytest.raises(SystemExit):
        worker_entry.main(["--run-id", "run", "--target", "demo", "--activation-handshake", "--ready-file", "unused"])
    assert store.record_worker_heartbeat.call_count == 2
    Target.stop.assert_called_once()
    Target.close.assert_called_once()
    assert store.record_worker_terminal.call_args.kwargs["status"] != RunStatus.SUCCEEDED
    client.close.assert_called_once()


def test_worker_abnormal_exit_does_not_invent_a_terminal_receipt(monkeypatch, tmp_path):
    receipt = tmp_path / "receipt.json"
    monkeypatch.setattr(worker_entry, "_load_target", lambda _: Mock(side_effect=SystemExit(7)))
    with pytest.raises(SystemExit) as exit_info:
        worker_entry.main(["--run-id", "run", "--target", "demo", "--receipt-file", str(receipt)])
    assert exit_info.value.code == 7 and not receipt.exists()


@pytest.mark.parametrize("index", ["created", "status", "queued", "expiry"])
def test_stale_index_scan_does_not_delete_new_generation(queue_redis, index):
    store = RedisRunStore(queue_redis, namespace=uuid4().hex)
    queued = RunRecord("reused", "demo")
    store.save(queued)
    if index == "expiry":
        active(store, "reused", owner_lease_expires_at=1)
    store.backfill_active_indexes()
    queue_redis.delete(store._run_key("reused"))
    mget = queue_redis.mget

    def recreate(keys):
        stale = mget(keys)
        assert stale == [None]
        store.create_run_record(queued)
        if index == "expiry":
            assert store.claim_owner("reused", "sup", "host", 30)[1]
        return stale

    with patch.object(queue_redis, "mget", recreate):
        if index == "expiry":
            store.scan_expired_active_runs(now=store.server_time(), limit=5)
        elif index == "queued":
            store.list_queued_runs_oldest()
        else:
            store.list_runs(status=RunStatus.QUEUED if index == "status" else None)
    assert store.count_active_runs() == 1
    assert [rec.run_id for rec in store.list_runs()] == ["reused"]
    if index == "expiry":
        assert [rec.run_id for rec in store.list_expired_active_runs(now=store.server_time() + 60)] == ["reused"]
    else:
        assert [rec.run_id for rec in store.list_queued_runs_oldest()] == ["reused"]


def test_stopping_before_dispatch_is_recoverable_without_stop_command(store):
    active(store, status=RunStatus.STOPPING, epoch=0, pid=None, execution_ref=None,
           supervisor_id=None, host_id=None, owner_lease_expires_at=None, activation_stage="unclaimed")
    assert supervisor(store).reconcile_runs() == 1
    assert store.get("run").status == RunStatus.STOPPED and not store.count_active_runs()


def test_stop_publish_reply_lost_keeps_intent_and_does_not_redeliver():
    from strider.control.service import RunService

    store, queue = InMemoryRunStore(), InMemoryCommandQueue()
    svc = RunService(store, queue)
    rid = svc.create_run("demo").run_id
    publish = queue.publish

    def lose_reply(command):
        assert publish(command)
        raise ConnectionError("lost reply")

    with patch.object(queue, "publish", side_effect=lose_reply) as send:
        with pytest.raises(ConnectionError):
            svc.stop_run(rid)
        assert svc.stop_run(rid).status == RunStatus.STOPPING
        assert send.call_count == 1
    assert supervisor(store).reconcile_runs() == 1
    assert store.get(rid).status == RunStatus.STOPPED


def test_blocked_probe_does_not_starve_other_workers_lease():
    from threading import Event

    store = InMemoryRunStore()
    sup = WorkerSupervisor(store, InMemoryCommandQueue(), {}, supervisor_id="sup", host_id="host", owner_lease_seconds=1)
    blocked = track(sup, "blocked")
    track(sup, "healthy")
    entered, release, renewed = Event(), Event(), Event()
    original = store.renew_owner

    def poll(execution):
        if execution is blocked:
            entered.set()
            assert release.wait(4)
        return None

    def renew(rid, *args):
        result = original(rid, *args)
        if rid == "healthy" and entered.is_set() and result[1]:
            renewed.set()
        return result

    with patch.object(sup.execution_backend, "poll_status", poll), patch.object(store, "renew_owner", renew), \
            patch.object(sup.execution_backend, "terminate_execution", return_value=TerminateResult(True, True)):
        try:
            sup.start()
            assert entered.wait(2)
            assert renewed.wait(1.5)
        finally:
            release.set()
            sup.stop()
    assert sup._thread is None


def test_lost_start_reply_keeps_published_command_runnable():
    from strider.control.service import RunService

    store, queue = InMemoryRunStore(), InMemoryCommandQueue()
    publish = queue.publish

    def lose_reply(command):
        assert publish(command)
        raise ConnectionError("lost reply")

    with patch.object(queue, "publish", side_effect=lose_reply), pytest.raises(ConnectionError):
        RunService(store, queue).create_run("demo")
    command = queue.consume(timeout=0)
    assert store.get(command.run_id).status == RunStatus.QUEUED
    assert store.claim_owner(command.run_id, "sup", "host", 30)[1]


def test_recovery_isolates_bad_pid_probe_and_completes_next_record(store):
    sup = supervisor(store)
    for rid in ("broken", "done"):
        active(store, rid, owner_lease_expires_at=1)
    with patch("strider.control.supervisor.verify_worker_process",
               side_effect=[OSError("probe"), (False, "not_running")]):
        assert sup.reconcile_runs() == 1
    assert store.get("broken").status == RunStatus.RUNNING
    assert store.get("done").status == RunStatus.FAILED


def test_manual_dispatch_cannot_enter_twice_or_ack_a_lost_claim():
    from strider.control.models import RunCommand

    sup = supervisor(InMemoryRunStore())
    sup.command_queue.publish(RunCommand("run", "start"))
    sup.command_queue.publish(RunCommand("second", "start"))
    seen = []

    def process(cmd):
        seen.append(cmd.run_id)
        if len(seen) == 1:
            assert not sup.process_once(timeout=0)
            assert sup.command_queue.nack(cmd.command_id, receipt_token=cmd.receipt_token)
        return True

    with patch.object(sup, "_handle_start", process):
        assert not sup.process_once(timeout=0)
    assert seen == ["run"] and sup.command_queue.stats().pending == 2


@pytest.mark.parametrize("committed", [True, False])
def test_confirm_committed_before_response_loss_preserves_local_exit_proof(queue_redis, tmp_path, committed):
    from test_control_exit_proof import Case

    case = Case("local", queue_redis, tmp_path)
    output = tmp_path / "never-ran"
    case.service.create_run_once(case.rid, "demo", {"output_file": str(output)}, "digest")
    confirm = case.store.confirm_worker_activation

    def lose_reply(*args, **kwargs):
        if committed:
            assert confirm(*args, **kwargs)[1]
        raise ConnectionError("confirmation unavailable")

    try:
        with patch.object(case.store, "confirm_worker_activation", lose_reply), pytest.raises(
            ConnectionError, match="confirmation unavailable",
        ):
            case.sup._handle_start(case.queue.consume())
        case.sup.reap_finished()
        record = case.get()
        assert record.status == RunStatus.STOPPED
        if committed:
            assert record.exit_proof.matches(record) and record.exit_proof.supervisor_id == case.sup.supervisor_id
        else:
            assert record.exit_proof is None and record.pid is None
        assert case.store.count_active_runs() == 0 and not output.exists() and not record.terminal_receipt
        assert not case.sup._executions
    finally:
        case.sup.stop()


def test_peer_stop_fences_execution_but_original_handle_can_still_prove_exit(queue_redis, tmp_path):
    from test_control_exit_proof import Case

    case = Case("local", queue_redis, tmp_path)
    try:
        case.start("stop")
        case.service.stop_run(case.rid)
        case.expire()
        peer = case.observer(case.reopen())
        # 对端已取得终止权，信号结果尚未确认。只有原主持有真实 Popen。
        with patch.object(peer, "_terminate_orphaned_pid", return_value=False) as signal:
            assert peer._handle_stop(case.queue.consume())
            signal.assert_called_once()
        active_record = case.get()
        assert active_record.termination_fenced_epoch == active_record.owner_epoch == 1
        assert not case.store.renew_owner(case.rid, case.sup.supervisor_id, 1, 30)[1]
        assert not active_record.exit_proof and case.store.count_active_runs() == 1
        case.sup._poll_owned_runs()
        case.sup.reap_finished()
        final = case.get()
        assert final.status == RunStatus.STOPPED
        assert final.exit_proof.matches(final) and final.exit_proof.supervisor_id == case.sup.supervisor_id
        assert case.store.count_active_runs() == 0 and not case.sup._executions
    finally:
        case.sup.stop()


def test_shutdown_reacquires_expired_lease_after_slow_termination(queue_redis, tmp_path):
    from test_control_exit_proof import Case

    case = Case("local", queue_redis, tmp_path)
    case.start("stop")
    terminate = case.sup.execution_backend.terminate_execution

    def expire_during_grace(*args, **kwargs):
        result = terminate(*args, **kwargs)
        case.expire()
        return result

    with patch.object(case.sup.execution_backend, "terminate_execution", expire_during_grace):
        case.sup.stop()
    record = case.get()
    assert record.status == RunStatus.STOPPED and record.exit_proof.matches(record)
    assert not case.store.count_active_runs() and not case.sup._executions


def test_shutdown_during_manual_command_cannot_restart_before_return():
    sup = supervisor(InMemoryRunStore())

    def stop_and_restart(timeout):
        sup.stop()
        sup.start()
        assert sup._stop_event.is_set() and sup._thread is None
        return False

    try:
        with patch.object(sup, "_process_once", stop_and_restart):
            assert not sup.process_once()
    finally:
        sup.stop()
