"""第六轮 C1–C8：首次终态、配额、跨轮补发和 Worker 回执。"""
import json
from subprocess import CompletedProcess
from types import SimpleNamespace
from unittest.mock import patch
import uuid

import pytest

from test_phase2_control_plane import local_redis_p2 as local_redis_p2
from test_review3_stage3_control import expire_owner, start_job
from test_review4_control import assert_occupied, stores as stores
from strider.control import (
    DockerExecutionBackend, ExecutionProbeResult, InMemoryCommandQueue, KubernetesJobExecutionBackend, RedisRunStore,
    RunCommand, RunRecord, RunService, RunStatus, WorkerSupervisor, worker_entry,
)
from strider.core.runtime import RunResult


class LauncherCrash(BaseException):
    pass


def launch(store, backend):
    queue = InMemoryCommandQueue()
    service = RunService(store, queue, max_active_runs=1)
    rid = service.create_run("example").run_id
    owner = WorkerSupervisor(store, queue, {"example": "example:target"}, host_id="a",
                             execution_backend=backend)
    return rid, service, owner


def takeover(store, backend):
    return WorkerSupervisor(store, InMemoryCommandQueue(), {}, host_id="b",
                            remote_dead_grace_seconds=0, execution_backend=backend)


@pytest.mark.parametrize("mode", ["timeout", "crash", "delete_poll"])
@pytest.mark.parametrize("outcome", ["succeeded", "failed"])
def test_first_terminal_is_saved_before_resource_disappears(stores, mode, outcome):
    store, reopen = stores
    calls = []

    def transport(method, path, body):
        calls.append(method)
        if method == "POST":
            if mode == "crash":
                raise LauncherCrash()
            raise TimeoutError("lost create response")
        if method == "DELETE":
            return 202, {}
        if mode == "delete_poll" and "DELETE" not in calls:
            return 200, {"status": {"active": 1}}
        return 200, {"status": {outcome: 1}}

    backend = KubernetesJobExecutionBackend("unused", api_transport=transport)
    rid, _, owner = launch(store, backend)
    if mode == "crash":
        with pytest.raises(LauncherCrash):
            owner.process_once(0)
        expire_owner(store, rid)
        assert takeover(reopen(), backend).reconcile_runs() == 1
    else:
        assert owner.process_once(0)
    rec = reopen().get(rid)
    assert rec.status.value == rec.terminal_receipt["status"] == outcome
    assert rec.exit_code == rec.execution_exit_code == int(outcome == "failed")
    assert not rec.launch_pending and store.count_active_runs() == 0
    assert calls == (["POST", "GET", "DELETE", "GET"] if mode == "delete_poll" else ["POST", "GET"])


def test_create_timeout_release_retry_needs_no_second_probe(stores):
    store, reopen = stores
    reads = []

    def transport(method, path, body):
        if method == "POST":
            raise TimeoutError()
        reads.append(method)
        return (200, {"status": {"succeeded": 1}}) if len(reads) == 1 else (404, {})

    backend = KubernetesJobExecutionBackend("unused", api_transport=transport)
    rid, service, owner = launch(store, backend)
    with patch.object(store, "release_owner", side_effect=ConnectionError("release failed")), \
            pytest.raises(ConnectionError, match="release failed"):
        owner.process_once(0)
    assert_occupied(store, service)
    assert not reopen().get(rid).launch_pending
    expire_owner(store, rid)
    assert takeover(reopen(), backend).reconcile_runs() == 1
    assert store.get(rid).status == RunStatus.SUCCEEDED and reads == ["GET"]


@pytest.mark.parametrize("rejected", [False, True])
def test_first_write_failure_retries_evidence_not_the_probe(stores, rejected):
    store, reopen = stores
    calls = []
    fail_write = False

    def transport(method, path, body):
        nonlocal fail_write
        calls.append(method)
        if method == "POST" and not rejected:
            raise TimeoutError()
        fail_write = True
        if method == "POST":
            return 422, {"kind": "Status", "status": "Failure", "code": 422, "reason": "Invalid"}
        return (200, {"status": {"succeeded": 1}}) if not rejected and len(calls) == 2 else (404, {})

    def fail_after_observation(*args, **kwargs):
        if fail_write:
            raise ConnectionError("store unavailable")
        return transition(*args, **kwargs)

    transition = store.transition
    rid, _, owner = launch(store, KubernetesJobExecutionBackend("unused", api_transport=transport))
    with patch.object(store, "transition", side_effect=fail_after_observation),             pytest.raises(ConnectionError, match="store unavailable"):
        owner.process_once(0)
    assert reopen().get(rid).launch_pending
    expire_owner(store, rid)
    owner.reconcile_runs()
    assert reopen().get(rid).status == (RunStatus.FAILED if rejected else RunStatus.SUCCEEDED)
    assert calls == (["POST"] if rejected else ["POST", "GET"])


@pytest.mark.parametrize("change", ["stop", "epoch", "ref"])
def test_takeover_compares_identity_and_preserves_outcome_before_late_stop(stores, change):
    store, reopen = stores
    rid, state, _, backend = start_job(store)
    expire_owner(store, rid)
    state["phase"] = "finished"
    probe = backend.probe

    def race(record):
        result = probe(record)
        if change == "stop":
            RunService(store, InMemoryCommandQueue()).stop_run(rid)
        elif change == "ref":
            store.transition(rid, expected_statuses=None,
                             updater=lambda r: setattr(r, "execution_ref", "k8s:default/replacement"))
        else:
            store.transition(rid, expected_statuses=None,
                             updater=lambda r: setattr(r, "owner_epoch", record.owner_epoch + 1))
        return result

    with patch.object(backend, "probe", side_effect=race):
        takeover(reopen(), backend).reconcile_runs()
    rec = store.get(rid)
    if change == "stop":
        assert rec.status == RunStatus.SUCCEEDED and rec.exit_code == 0
    else:
        assert rec.status == RunStatus.RUNNING and rec.terminal_receipt is None
        assert store.count_active_runs() == 1


@pytest.mark.parametrize("code", [422, 409, 503, "unstructured", "timeout"])
def test_only_definite_rejection_frees_quota(stores, code):
    store, reopen = stores
    calls = []

    def transport(method, path, body):
        calls.append(method)
        if method != "POST":
            return 404, {}
        if code == "timeout":
            raise TimeoutError()
        if code == "unstructured":
            return 422, {}
        return code, {"kind": "Status", "status": "Failure", "reason": "Invalid", "code": code}

    backend = KubernetesJobExecutionBackend("unused", api_transport=transport)
    rid, service, owner = launch(store, backend)
    assert owner.process_once(0)
    if code == 422:
        rec = reopen().get(rid)
        assert rec.status == RunStatus.FAILED and "422" in rec.error
        assert calls == ["POST"] and not rec.launch_pending and rec.owner_lease_expires_at is None
        assert service.create_run("example").run_id != rid
    else:
        expire_owner(store, rid)
        other = takeover(reopen(), backend)
        for _ in range(2):
            assert other.reconcile_runs() == 0
        assert reopen().get(rid).launch_pending and "DELETE" not in calls
        assert_occupied(store, service)


@pytest.mark.parametrize("match", [False, True])
def test_creation_conflict_checks_job_identity(stores, match):
    store, _ = stores
    labels, deletes = {}, []

    def transport(method, path, body):
        if method == "POST":
            labels.update(body["metadata"]["labels"])
            if not match:
                labels["strider.io/owner-epoch"] = "99"
            return 409, {}
        if method == "DELETE":
            deletes.append(path)
        return 200, {"metadata": {"labels": labels}, "status": {"active": 1}}

    backend = KubernetesJobExecutionBackend("unused", api_transport=transport)
    rid, service, owner = launch(store, backend)
    assert owner.process_once(0)
    rec = store.get(rid)
    assert rec.launch_pending is not match
    if match:
        assert rec.status == RunStatus.RUNNING
    else:
        expire_owner(store, rid)
        assert takeover(store, backend).reconcile_runs() == 0
    assert not deletes
    assert_occupied(store, service)


@pytest.mark.parametrize("exact", [False, True])
def test_kubectl_rejection_requires_this_job(stores, exact):
    store, _ = stores

    def run(cmd, payload, timeout):
        if payload:
            name = json.loads(payload)["metadata"]["name"] if exact else "another-job"
            return CompletedProcess(cmd, 1, b"", f'The Job "{name}" is invalid: bad spec')
        return CompletedProcess(cmd, 1, b"", b"NotFound")

    rid, service, owner = launch(store, KubernetesJobExecutionBackend("unused", command_runner=run))
    assert owner.process_once(0)
    if exact:
        assert store.get(rid).status == RunStatus.FAILED and store.count_active_runs() == 0
    else:
        assert store.get(rid).launch_pending
        assert_occupied(store, service)


def test_missing_create_executable_frees_quota(stores, tmp_path):
    store, _ = stores
    backend = KubernetesJobExecutionBackend("unused", kubectl_bin=str(tmp_path / "missing-kubectl"))
    rid, _, owner = launch(store, backend)
    assert owner.process_once(0)
    rec = store.get(rid)
    assert rec.status == RunStatus.FAILED and not rec.launch_pending and store.count_active_runs() == 0


def report(store, rid):
    rec = store.get(rid)
    _, accepted = store.record_worker_terminal(
        rid, activation_token=rec.activation_token, owner_epoch=rec.owner_epoch,
        status=RunStatus.SUCCEEDED, exit_code=0, run_result={"delivery_status": "complete"},
    )
    return accepted


@pytest.mark.parametrize("receipt", [False, True])
def test_remote_active_after_grace_retains_quota_until_recovery(stores, receipt):
    store, reopen = stores
    rid, state, _, backend = start_job(store)
    if receipt:
        assert report(store, rid)
    expire_owner(store, rid)
    other = takeover(reopen(), backend)
    service = RunService(store, InMemoryCommandQueue(), max_active_runs=1)
    for _ in range(2):
        assert other.reconcile_runs() == 0
        rec = store.get(rid)
        assert rec.termination_unverified and backend.probe(rec).alive
        assert_occupied(store, service)
    state["delete_ok"] = True
    assert other.reconcile_runs() == 1
    assert store.count_active_runs() == 0
    assert store.get(rid).status == (RunStatus.SUCCEEDED if receipt else RunStatus.FAILED)


@pytest.mark.parametrize("mode", ["owner", "takeover", "during_release"])
def test_worker_receipt_wins_as_a_whole(stores, mode):
    store, reopen = stores
    rid, _, owner, backend = start_job(store)
    if mode != "during_release":
        assert report(store, rid)
    release = store.release_owner

    def race(*args, **kwargs):
        if mode == "during_release":
            assert report(reopen(), rid)
        return release(*args, **kwargs)

    with patch.object(backend, "_api_transport", return_value=(200, {"status": {"failed": 1}})), \
            patch.object(store, "release_owner", side_effect=race):
        if mode == "takeover":
            expire_owner(store, rid)
            assert takeover(reopen(), backend).reconcile_runs() == 1
        else:
            assert owner.reap_finished() == 1
    rec = store.get(rid)
    assert rec.status == RunStatus.SUCCEEDED and rec.exit_code == rec.terminal_receipt["exit_code"] == 0
    assert rec.error is None and rec.terminal_receipt["run_result"]["delivery_status"] == "complete"
    assert rec.to_admin_dict()["execution_exit_code"] == 1
    assert "execution_exit_code" not in rec.to_public_dict()
    assert not report(store, rid)


def test_queued_cursor_survives_ties_and_removed_head_and_wraps(stores):
    store, _ = stores
    q = InMemoryCommandQueue()
    for rid in ("a", "b", "c", "d"):
        store.save(RunRecord(run_id=rid, spider_name="demo", created_at=1))
        if rid <= "b":
            q.publish(RunCommand(run_id=rid, action="start", command_id="cmd_start_" + rid))
    sup = WorkerSupervisor(store, q, {})
    assert sup.reconcile_runs(limit=2, max_pages=1) == 0
    for rid in ("a", "b"):
        store.transition(rid, expected_statuses=(RunStatus.QUEUED,),
                         updater=lambda r: setattr(r, "status", RunStatus.STOPPED))
    store.save(RunRecord(run_id="aa", spider_name="demo", created_at=1))
    assert sup.reconcile_runs(limit=2, max_pages=1) == 2
    assert all(q.get_command_status("cmd_start_" + rid) for rid in ("c", "d"))
    assert sup.reconcile_runs(limit=2, max_pages=1) == 1
    assert q.get_command_status("cmd_start_aa")


@pytest.mark.parametrize("mode", ["return", "late", "flush", "clear"])
def test_adapter_failure_beats_success_snapshot(mode):
    class Adapter:
        result = RunResult("succeeded", "complete")

        def run_blocking(self):
            if mode == "return":
                return RunResult("succeeded", "failed")
            if mode == "clear":
                self.result = RunResult("succeeded", "failed")

        def close(self):
            if mode == "late":
                self.result = RunResult("succeeded", "failed")
            if mode == "flush":
                raise RuntimeError("flush failed")
            if mode == "clear":
                self.result = None

    with patch.object(worker_entry, "_load_target", return_value=lambda **kw: Adapter()):
        code, status, error, result = worker_entry._execute_worker_detailed("app:factory", "rid", {})
    assert code == 1 and status == RunStatus.FAILED
    if mode == "flush":
        assert "flush failed" in error
        assert result["shutdown_incomplete"] and result["delivery_status"] == "incomplete"
    else:
        assert result["delivery_status"] == "failed"


@pytest.mark.parametrize("kind", ["docker", "kubernetes"])
@pytest.mark.parametrize("delivery", ["complete", "partial_failure", "no_channel", "stale"])
def test_container_worker_uses_secret_injected_store_and_epoch(local_redis_p2, monkeypatch, kind, delivery):
    port, client = local_redis_p2
    store = RedisRunStore(client, namespace="container_" + uuid.uuid4().hex)
    commands = []

    def transport(method, path, body):
        if method == "POST":
            commands.append(body["spec"]["template"]["spec"]["containers"][0]["command"])
            return 201, {}
        return 200, {"status": {"active": 1}}

    def runner(cmd, payload, timeout):
        if "run" in cmd:
            commands.append(cmd[cmd.index("strider.control.worker_entry") - 2:])
            return CompletedProcess(cmd, 0, b"container-id", b"")
        return CompletedProcess(cmd, 0, b"true|0", b"")

    backend = (DockerExecutionBackend("unused", command_runner=runner) if kind == "docker"
               else KubernetesJobExecutionBackend("unused", api_transport=transport, env_from_secret_name="worker"))
    rid, _, sup = launch(store, backend)
    cfg = sup._extract_worker_store_config()
    cfg["password"] = "not-for-the-manifest"
    with patch.object(sup, "_extract_worker_store_config", return_value=cfg):
        assert sup.process_once(0)
    rec = store.get(rid)
    command, = commands
    assert cfg["password"] not in str(command) and rec.activation_token not in str(command)
    if delivery == "no_channel":
        monkeypatch.delenv("STRIDER_WORKER_REDIS_CONFIG", raising=False)
    else:
        monkeypatch.setenv("STRIDER_WORKER_REDIS_CONFIG", json.dumps({"host": "127.0.0.1", "port": port}))
    if delivery == "stale":
        store.transition(rid, expected_statuses=None, updater=lambda r: setattr(r, "owner_epoch", 2))
    partial = delivery == "partial_failure"
    adapter = SimpleNamespace(
        config=SimpleNamespace(allow_partial_success=True),
        run_blocking=lambda: RunResult("succeeded", "partial_failure" if partial else "complete",
                                       source_succeeded=1, source_failed=int(partial)),
    )
    with patch.object(worker_entry, "_load_target", return_value=lambda **kw: adapter) as load, \
            pytest.raises(SystemExit) as exit_status:
        worker_entry.main(command[3:])
    if delivery == "stale":
        assert exit_status.value.code != 0
        load.assert_not_called()
        assert not store.get(rid).terminal_receipt
        return
    assert exit_status.value.code == 0
    if delivery == "no_channel":
        assert not store.get(rid).terminal_receipt
        return
    expire_owner(store, rid)
    with patch.object(backend, "probe", return_value=ExecutionProbeResult(alive=False, verified=True, exit_code=0)):
        assert takeover(store, backend).reconcile_runs() == 1
    rec = store.get(rid)
    assert rec.status == RunStatus.SUCCEEDED and rec.exit_code == 0
    result = rec.terminal_receipt["run_result"]
    assert result["delivery_status"] == delivery and result.get("source_failed", 0) == int(partial)
