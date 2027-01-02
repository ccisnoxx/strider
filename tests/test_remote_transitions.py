"""远端执行的提交边界、同名替换、状态观测与停止恢复。"""
from concurrent.futures import ThreadPoolExecutor
import hashlib
import io
import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
from threading import Event
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from strider.control import (
    DockerExecutionBackend, HostAgentExecutionBackend, InMemoryCommandQueue, InMemoryRunStore,
    KubernetesJobExecutionBackend, RunRecord, RunService, RunStatus, WorkerSupervisor,
)
from strider.control import docker_activation
from strider.control.execution import ExecutionState
from test_control_exit_proof import CID, DockerCLI, FINISH
from test_phase2_control_plane import local_redis_p2  # noqa: F401
from test_review3_stage3_control import expire_owner
from test_review4_control import stores  # noqa: F401


def launch(backend, **kwargs):
    return backend.spawn(
        run_id="example", target="demo:run", bootstrap_envelope=kwargs, owner_epoch=1,
        activation_token="current", activation_timeout_seconds=5, env={}, host_id="host",
    )


def setup_run(store, backend):
    queue = InMemoryCommandQueue()
    svc = RunService(store, queue)
    rid = svc.create_run("demo").run_id
    sup = WorkerSupervisor(store, queue, {"demo": "demo:run"}, host_id="host",
                           execution_backend=backend, grace_period_seconds=0)
    return svc, rid, sup


def agent(transport, **kwargs):
    return HostAgentExecutionBackend(shared_secret="test", http_transport=transport, **(
        kwargs or {"endpoint_url": "http://test.invalid"}
    ))


def agent_record():
    return RunRecord("example", "demo", execution_backend="host_agent", execution_ref="agent:example:1",
                     owner_epoch=1, host_id="host", pid=71, process_birth_time=1.0)


@pytest.mark.parametrize("payload", [
    {}, {"alive": "false", "verified": True}, {"alive": False, "exit_code": 0, "verified": "false"},
    {"alive": False, "verified": True, "exit_code": False},
    {"alive": False, "verified": True, "exit_code": 0, "owner_epoch": 2},
    {"alive": False, "verified": True, "exit_code": 0, "execution_ref": "other"},
    {"alive": False, "verified": True, "exit_code": 0, "pid": 72},
    {"alive": False, "verified": True, "exit_code": "invalid"},
])
def test_agent_ambiguous_or_stale_response_never_becomes_exit(payload):
    backend = agent(lambda *_: (200, json.dumps(payload).encode()))
    observed = backend.probe(agent_record())
    assert not observed.verified and observed.resolved_state == ExecutionState.UNKNOWN


@pytest.mark.parametrize("code,body", [
    (202, b"{}"), (204, b""), (200, b"not-json"), (200, b'{"verified":true}'),
    (200, b'{"terminated":"false","verified":true}'), (200, b'{"terminated":true}'),
    (200, b'{"terminated":true,"verified":true,"owner_epoch":2}'),
])
def test_agent_stop_needs_positive_same_execution_evidence(code, body):
    backend = agent(lambda *_: (code, body))
    result = backend.terminate(agent_record())
    assert not result.verified and not result.terminated


def test_agent_handle_pins_spawn_endpoint_and_reports_identity():
    calls, endpoint = [], ["http://first.invalid"]

    def transport(method, url, headers, body, timeout):
        calls.append(url)
        if url.endswith("/spawn"):
            return 201, b'{"execution_ref":"instance","pid":71,"process_birth_time":1.0}'
        if method == "POST":
            return 200, b'{"verified":true,"terminated":true}'
        return 200, b'{"alive":false,"verified":true,"pid":99,"exit_code":0}'

    backend = agent(transport, host_endpoint_resolver=lambda _: endpoint[0])
    handle = launch(backend)
    endpoint[0] = "http://other.invalid"
    observed = backend.poll_status(handle)
    assert backend.terminate_execution(handle, run_id="example").verified
    assert all(url.startswith("http://first.invalid/") for url in calls)
    assert observed is None


def test_agent_actual_ref_survives_interruption_before_confirm(stores):
    store, reopen = stores
    urls = []

    def transport(method, url, headers, body, timeout):
        urls.append(url)
        if url.endswith("/spawn"):
            return 201, b'{"execution_ref":"actual/ref","pid":71,"process_birth_time":1.0}'
        if url.endswith("actual%2Fref"):
            return 200, b'{"alive":true,"verified":true}'
        return 404, b""

    backend = agent(transport)
    _, rid, sup = setup_run(store, backend)

    class Crash(BaseException):
        pass

    with patch.object(store, "confirm_worker_activation", side_effect=Crash), \
            patch.object(sup, "_abort_unconfirmed"), pytest.raises(Crash):
        sup.process_once(timeout=0)
    saved = reopen().get(rid)
    assert saved.execution_ref == "actual/ref" and saved.pid == 71 and saved.process_birth_time == 1.0
    assert not saved.launch_pending
    expire_owner(store, rid)
    peer = WorkerSupervisor(reopen(), InMemoryCommandQueue(), {}, execution_backend=backend, host_id="host")
    assert peer.reconcile_runs() == 0
    assert urls[-1].endswith("actual%2Fref") and store.count_active_runs() == 1


@pytest.mark.parametrize("outcome", ["timeout", "accepted", "invalid"])
def test_unconfirmed_create_does_not_delete_or_release_on_missing_probe(outcome):
    calls = []

    def transport(method, url, headers, body, timeout):
        calls.append((method, url))
        if url.endswith("/spawn"):
            if outcome == "timeout":
                raise TimeoutError
            return (202, b"{}") if outcome == "accepted" else (200, b"bad")
        return 404, b""

    svc, rid, sup = setup_run(InMemoryRunStore(), agent(transport))
    assert sup.process_once(timeout=0)
    saved = svc.get_run(rid)
    assert saved.status == RunStatus.STOPPING and saved.launch_pending and svc.store.count_active_runs() == 1
    assert not any(url.endswith("/terminate") for _, url in calls)


def test_job_name_conflict_cannot_delete_other_job():
    calls = []

    def api(method, path, body):
        calls.append(method)
        if method == "POST":
            return 409, {"reason": "AlreadyExists"}
        if method == "GET":
            return 200, {"status": {"active": 1}}
        return 200, {}

    svc, rid, sup = setup_run(InMemoryRunStore(), KubernetesJobExecutionBackend("fixture", api_transport=api))
    assert sup.process_once(timeout=0)
    assert calls == ["POST"]
    rec = svc.get_run(rid)
    assert rec.status == RunStatus.FAILED and not rec.launch_pending and not rec.execution_ref


@pytest.mark.parametrize("body", [
    {}, {"status": "broken"}, {"status": {"succeeded": True}}, {"status": {"failed": "invalid"}},
    {"status": {"active": -1, "succeeded": 1}},
    {"status": {"succeeded": 1, "terminating": 1}},
    {"status": {"failed": 1, "conditions": [{"type": "FailureTarget", "status": "True"}]}},
    {"status": {"succeeded": 1, "failed": 1}},
])
def test_job_counts_are_not_always_terminal(body):
    job = dict(body, metadata={"uid": "uid-one"}) if body else body
    backend = KubernetesJobExecutionBackend("fixture", api_transport=lambda *_: (200, job))
    rec = RunRecord("example", "demo", execution_backend=backend.backend_name, execution_ref="k8s:default/job#uid-one")
    result = backend.probe(rec)
    assert result.alive or not result.verified
    if body == {}:
        assert not result.verified
    assert result.exit_code is None


class Jobs:
    def __init__(self):
        self.job = None
        self.deletes = []

    def __call__(self, method, path, body):
        if method == "POST":
            self.job = {"metadata": {**body["metadata"], "uid": "uid-one"}, "status": {"active": 1}}
            return 201, self.job
        if method == "DELETE":
            self.deletes.append(body)
            if body.get("preconditions") != {"uid": "uid-one"} or self.job["metadata"]["uid"] != "uid-one":
                return 409, {}
            self.job = None
            return 202, {}
        return (200, self.job) if self.job else (404, {})


def test_uid_preconditions_protect_replacement_before_probe_and_delete(stores):
    store, reopen = stores
    api = Jobs()
    backend = KubernetesJobExecutionBackend("fixture", api_transport=api)
    svc, rid, sup = setup_run(store, backend)
    assert sup.process_once(timeout=0)
    current = reopen().get(rid)
    api.job["metadata"]["uid"] = "uid-two"
    api.job["status"] = {"succeeded": 1, "conditions": [{"type": "Complete", "status": "True"}]}
    assert not backend.probe(current).verified
    assert not sup.reap_finished()
    svc.stop_run(rid)
    sup._poll_owned_runs()
    assert svc.get_run(rid).status == RunStatus.STOPPING and store.count_active_runs() == 1
    assert all(d.get("preconditions") == {"uid": "uid-one"} for d in api.deletes)
    assert api.job["metadata"]["uid"] == "uid-two"


def test_job_delete_uses_bound_uid_and_foreground_then_confirms_absence():
    api = Jobs()
    backend = KubernetesJobExecutionBackend("fixture", api_transport=api)
    handle = launch(backend)
    result = backend.terminate_execution(handle, run_id="example", grace_period_seconds=0)
    assert result.terminated and result.verified
    assert api.deletes[0]["preconditions"] == {"uid": "uid-one"}
    assert api.deletes[0]["propagationPolicy"] == "Foreground"


def docker_handle(cli):
    backend = DockerExecutionBackend("fixture", command_runner=cli)
    handle = launch(backend, request_digest="digest", store_config={"type": "redis"}, supervisor_id="owner",
                    host_id="host", owner_epoch=1, activation_token="current", heartbeat_interval=1.0)
    return backend, handle


@pytest.mark.parametrize("wrong", ["token", "ref", "epoch"])
def test_docker_activation_cannot_deliver_to_a_changed_identity(wrong):
    cli = DockerCLI()
    backend, handle = docker_handle(cli)
    if wrong == "ref":
        handle.execution_ref = "docker:" + "d" * 64
    with pytest.raises(ValueError):
        backend.activate(handle, activation_token="wrong" if wrong == "token" else "current",
                         owner_epoch=2 if wrong == "epoch" else 1)
    assert "exec" not in cli.ops


@pytest.mark.parametrize("stderr", [b"docker: credential helper not found", b"no such file or directory"])
def test_docker_cli_error_is_not_container_disappearance(stderr):
    backend = DockerExecutionBackend("fixture", command_runner=lambda *a: subprocess.CompletedProcess(a[0], 1, b"", stderr))
    rec = RunRecord("example", "demo", execution_backend="docker", execution_ref=f"docker:{CID}")
    assert not backend.probe(rec).verified


def test_docker_pending_name_does_not_authorize_forced_removal():
    calls = []

    def runner(cmd, *args):
        calls.append(cmd[1])
        return subprocess.CompletedProcess(cmd, 0, json.dumps([CID, "running", True, 0, FINISH, {}]).encode())

    backend = DockerExecutionBackend("fixture", command_runner=runner)
    rec = RunRecord("example", "demo", execution_backend="docker", execution_ref="docker:planned",
                    launch_pending=True, owner_epoch=1, activation_token="current")
    assert not backend.terminate(rec).verified
    assert not {"stop", "rm"}.intersection(calls)


def test_agent_async_lookup_ref_is_pending_until_visible(stores):
    store, reopen = stores
    requests = []
    visible = False

    def transport(method, url, headers, body, timeout):
        requests.append(url)
        if url.endswith("/spawn"):
            return 202, b'{"execution_ref":"new/ref"}'
        if url.endswith("/terminate"):
            assert json.loads(body)["pid"] == 71
            return 200, b'{"terminated":true,"verified":true}'
        if visible and url.endswith("/new%2Fref"):
            return 200, b'{"alive":true,"verified":true,"pid":71}'
        return 404, b""

    backend = agent(transport)
    _, rid, sup = setup_run(store, backend)
    assert sup.process_once(timeout=0)
    rec = reopen().get(rid)
    assert rec.launch_pending and rec.execution_ref == "new/ref"
    assert not any(url.endswith("/terminate") for url in requests)
    expire_owner(store, rid)
    visible = True
    peer = WorkerSupervisor(reopen(), InMemoryCommandQueue(), {}, host_id="peer", execution_backend=backend)
    assert peer.reconcile_runs() == 1
    assert requests[-1].endswith("/new%2Fref/terminate")
    assert store.get(rid).status == RunStatus.STOPPED


@pytest.mark.parametrize("field", ["execution_ref", "pid", "process_birth_time"])
def test_late_confirm_cannot_change_bound_execution(stores, field):
    store, reopen = stores
    _, rid, sup = setup_run(store, agent(lambda *_: (201, b'{"execution_ref":"actual","pid":71,"process_birth_time":1}')))
    with patch.object(store, "confirm_worker_activation", return_value=(None, False)), \
            patch.object(sup, "_abort_unconfirmed"):
        assert sup.process_once(timeout=0)
    saved = reopen().get(rid)
    identity = dict(execution_ref="actual", pid=71, process_birth_time=1)
    identity[field] = "replacement" if field == "execution_ref" else 2
    _, confirmed = store.confirm_worker_activation(
        rid, saved.supervisor_id, saved.owner_epoch, activation_token=saved.activation_token,
        owner_lease_seconds=5, execution_backend="host_agent", **identity,
    )
    assert not confirmed and reopen().get(rid).activation_stage == "spawned"


@pytest.mark.parametrize("race", ["wrong_launch", "renewed", "valid"])
def test_job_late_creation_requires_matching_launch_and_expired_owner(stores, race):
    store, reopen = stores
    api = Jobs()

    class Crash(BaseException):
        pass

    def transport(method, path, body):
        result = api(method, path, body)
        if method == "POST":
            raise Crash
        if method == "GET" and race == "renewed":
            store.renew_owner(rid, sup.supervisor_id, 1, 30)
        return result

    backend = KubernetesJobExecutionBackend("fixture", api_transport=transport)
    _, rid, sup = setup_run(store, backend)
    with pytest.raises(Crash):
        sup.process_once(timeout=0)
    if race == "wrong_launch":
        api.job["metadata"]["annotations"]["strider.io/launch"] = "different"
    expire_owner(store, rid)
    peer = WorkerSupervisor(reopen(), InMemoryCommandQueue(), {}, host_id="peer", execution_backend=backend,
                            remote_dead_grace_seconds=0)
    assert peer.reconcile_runs() == int(race == "valid")
    saved = store.get(rid)
    if race == "valid":
        assert saved.execution_ref.endswith("#uid-one") and saved.status == RunStatus.FAILED
        assert api.deletes[0]["preconditions"] == {"uid": "uid-one"}
    else:
        assert saved.launch_pending and not api.deletes and store.count_active_runs() == 1


def test_job_replaced_between_probe_and_delete_does_not_release_quota(stores):
    store, reopen = stores
    api = Jobs()

    def transport(method, path, body):
        if method == "DELETE":
            api.job["metadata"]["uid"] = "uid-two"
        return api(method, path, body)

    backend = KubernetesJobExecutionBackend("fixture", api_transport=transport)
    _, rid, sup = setup_run(store, backend)
    assert sup.process_once(timeout=0)
    expire_owner(store, rid)
    peer = WorkerSupervisor(reopen(), InMemoryCommandQueue(), {}, host_id="peer", execution_backend=backend,
                            remote_dead_grace_seconds=0)
    assert not peer.reconcile_runs()
    assert api.deletes[0]["preconditions"] == {"uid": "uid-one"}
    assert api.job["metadata"]["uid"] == "uid-two" and store.count_active_runs() == 1


def test_job_terminal_condition_and_async_delete_are_distinct():
    api = Jobs()

    def transport(method, path, body):
        return (202, {}) if method == "DELETE" else api(method, path, body)

    backend = KubernetesJobExecutionBackend("fixture", api_transport=transport)
    handle = launch(backend)
    api.job["status"] = {"failed": 1}
    assert backend.poll_local(handle) is None
    api.job["status"]["conditions"] = [{"type": "Failed", "status": "True"}]
    assert backend.poll_local(handle) == 1
    assert not backend.terminate_execution(handle, run_id="example", grace_period_seconds=0).verified


def test_kubectl_create_and_delete_are_identity_bound():
    requests = []

    def runner(argv, stdin, timeout):
        requests.append((argv, json.loads(stdin) if stdin else None, timeout))
        if argv[1] == "create":
            meta = requests[-1][1]["metadata"]
            return subprocess.CompletedProcess(argv, 0, json.dumps({"metadata": dict(meta, uid="uid-one")}))
        if argv[1] == "delete":
            return subprocess.CompletedProcess(argv, 0)
        name = argv[5]
        return subprocess.CompletedProcess(argv, 1, "", f'Error from server (NotFound): jobs.batch "{name}" not found')

    backend = KubernetesJobExecutionBackend("fixture", command_runner=runner)
    handle = launch(backend)
    assert backend.terminate_execution(handle, run_id="example", grace_period_seconds=0).verified
    assert requests[0][0][1:] == ["create", "-f", "-", "-o", "json"]
    assert requests[1][0][1:] == ["delete", "--raw", "/apis/batch/v1/namespaces/default/jobs/strider-run-example-e1",
                                  "-f", "-"]
    assert requests[1][1]["preconditions"] == {"uid": "uid-one"}
    assert 0 < requests[-1][2] <= 0.5


def test_docker_concurrent_activation_and_lost_reply_do_not_replay():
    cli = DockerCLI()
    backend, handle = docker_handle(cli)
    entered, release = Event(), Event()

    def lost_reply(cmd, data, timeout):
        cli(cmd, data, timeout)
        entered.set()
        assert release.wait(2)
        raise subprocess.TimeoutExpired(cmd, timeout)

    def activate():
        backend.activate(handle, activation_token="current", owner_epoch=1)

    with patch.object(backend, "_runner", side_effect=lost_reply), ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(activate)
        try:
            assert entered.wait(2)
            pool.submit(activate).result(timeout=1)
        finally:
            release.set()
        first.result(timeout=2)
        activate()
    assert cli.ops == ["run", "inspect", "exec"]


def test_docker_expired_activation_does_not_open_exec():
    cli = DockerCLI()
    backend, handle = docker_handle(cli)
    with patch("strider.control.execution.time.monotonic", return_value=handle.activation_deadline):
        with pytest.raises(TimeoutError):
            backend.activate(handle, activation_token="current", owner_epoch=1)
    assert "exec" not in cli.ops


def test_docker_activation_real_socket_is_one_shot():
    payload = {"activation_token": "current", "run_id": "example"}
    digest = hashlib.sha256(b"current").hexdigest()
    # macOS 的 AF_UNIX 路径上限可能短于 pytest 的临时目录。
    with TemporaryDirectory(dir="/tmp") as directory:
        address = Path(directory) / "worker.sock"
        stream = SimpleNamespace(buffer=io.BytesIO(json.dumps(payload).encode()))
        with patch.object(docker_activation, "_address", return_value=str(address)), \
                patch.object(docker_activation.sys, "stdin", stream), ThreadPoolExecutor(max_workers=1) as pool:
            receiver = pool.submit(docker_activation.receive, digest, 2)
            docker_activation._deliver(digest, 2)
            assert receiver.result(timeout=3) == payload
        assert not address.exists()


def test_docker_partial_reads_share_one_deadline():
    server, stream = MagicMock(), MagicMock()
    server.__enter__.return_value = server
    server.accept.return_value = stream, None
    stream.recv.side_effect = [b"{", b" "]
    clock = SimpleNamespace(monotonic=MagicMock(side_effect=[0, 0, 0.2, 0.9, 1.1]))
    with patch.object(docker_activation.socket, "socket", return_value=server), \
            patch.object(docker_activation, "time", clock), patch.object(docker_activation.os, "unlink") as unlink:
        with pytest.raises(TimeoutError):
            docker_activation.receive("test", 1)
    assert stream.recv.call_count == 2
    unlink.assert_called_once()


def test_docker_cleanup_lost_reply_rechecks_same_id_only():
    calls = []

    def runner(argv, stdin, timeout):
        calls.append(argv)
        if len(calls) == 1:
            raise subprocess.TimeoutExpired(argv, timeout)
        return subprocess.CompletedProcess(argv, 1, b"", b"No such container")

    DockerExecutionBackend("fixture", command_runner=runner).remove_exited(CID)
    assert calls == [["docker", "rm", CID]] * 2


def test_status_alone_cannot_authorize_kubernetes_delete_after_timeout():
    calls = []

    def api(method, path, body):
        calls.append(method)
        if method == "POST":
            raise TimeoutError
        return 200, {"status": {"active": 1}}

    svc, rid, sup = setup_run(InMemoryRunStore(), KubernetesJobExecutionBackend("fixture", api_transport=api))
    assert sup.process_once(timeout=0)
    assert calls == ["POST", "GET"]
    assert svc.get_run(rid).launch_pending and svc.store.count_active_runs() == 1


@pytest.mark.parametrize("phase", ["post", "activated"])
def test_agent_recovery_after_endpoint_change_does_not_use_new_host_404(stores, phase):
    store, reopen = stores
    urls = []
    url = ["http://first.invalid"]

    class Crash(BaseException):
        pass

    def transport(method, target, headers, body, timeout):
        urls.append(target)
        if target.endswith("/spawn"):
            if phase == "post":
                raise Crash
            return 201, b'{"pid":71}'
        if target.startswith("http://first.invalid/"):
            return 200, b'{"alive":true,"verified":true}'
        return 404, b""

    backend = agent(transport, host_endpoint_resolver=lambda _: url[0])
    _, rid, sup = setup_run(store, backend)
    if phase == "post":
        with pytest.raises(Crash):
            sup.process_once(timeout=0)
    else:
        assert sup.process_once(timeout=0)
    expire_owner(store, rid)
    before = list(urls)
    assert store.count_active_runs() == 1
    url[0] = "http://replacement.invalid"
    peer = WorkerSupervisor(reopen(), InMemoryCommandQueue(), {}, host_id="peer", execution_backend=backend,
                            remote_dead_grace_seconds=0)
    assert not peer.reconcile_runs()
    assert not backend.terminate(reopen().get(rid)).verified
    assert urls == before and store.count_active_runs() == 1
    assert "http://" not in str(store.get(rid).to_internal_dict())


def test_agent_pending_response_cannot_rebind_to_another_pid(stores):
    store, reopen = stores
    urls = []

    def transport(method, url, headers, body, timeout):
        urls.append(url)
        if url.endswith("/spawn"):
            return 202, b'{"execution_ref":"pending","pid":71,"process_birth_time":1.0}'
        if method == "GET":
            return 200, b'{"pid":99,"alive":true,"verified":true}'
        return 200, b'{"terminated":true,"verified":true}'

    backend = agent(transport)
    _, rid, sup = setup_run(store, backend)
    assert sup.process_once(timeout=0)
    expire_owner(store, rid)
    peer = WorkerSupervisor(reopen(), InMemoryCommandQueue(), {}, host_id="peer", execution_backend=backend)
    assert not peer.reconcile_runs()
    saved = store.get(rid)
    assert saved.launch_pending and saved.pid == 71
    assert not any(url.endswith("/terminate") for url in urls)


def test_agent_birth_time_survives_redis_lua_renewal_and_takeover(stores):
    store, reopen = stores
    stopped = []
    birth = 1700000000.123456

    def transport(method, url, headers, body, timeout):
        if url.endswith("/terminate"):
            stopped.append(json.loads(body)["process_birth_time"])
            return 200, b'{"terminated":true,"verified":true}'
        info = {"pid": 71, "process_birth_time": birth}
        if method == "GET":
            info.update(alive=True, verified=True)
        return 200, json.dumps(info).encode()

    backend = agent(transport)
    _, rid, sup = setup_run(store, backend)
    assert sup.process_once(timeout=0)
    assert store.renew_owner(rid, sup.supervisor_id, 1, 20)[1]
    assert reopen().get(rid).process_birth_time == birth
    expire_owner(store, rid)
    peer = WorkerSupervisor(reopen(), InMemoryCommandQueue(), {}, host_id="peer", execution_backend=backend,
                            remote_dead_grace_seconds=0)
    assert peer.reconcile_runs() == 1
    assert stopped == [birth]


def test_agent_early_probe_cannot_overwrite_pending_pid_from_late_202(stores):
    store, reopen = stores
    calls = []

    def transport(method, url, headers, body, timeout):
        calls.append(method)
        if method == "GET":
            # 原主在这次 GET 尚未返回时收到 202，回执沿用计划引用。
            def accepted(current):
                current.status = RunStatus.STOPPING
                current.pid = 71
                current.process_birth_time = 1.0

            store.transition("run", expected_statuses=(RunStatus.RUNNING,), updater=accepted)
            return 200, b'{"alive":true,"verified":true,"pid":99,"process_birth_time":2.0}'
        return 200, b'{"terminated":true,"verified":true}'

    store.save(RunRecord("run", "demo", status=RunStatus.RUNNING, execution_backend="host_agent",
                         supervisor_id="original", host_id="host", owner_epoch=1, owner_lease_expires_at=1,
                         execution_ref="agent:run:1", activation_stage="spawned", launch_pending=True))
    peer = WorkerSupervisor(reopen(), InMemoryCommandQueue(), {}, host_id="peer", execution_backend=agent(transport),
                            remote_dead_grace_seconds=0)
    assert not peer.reconcile_runs()
    rec = store.get("run")
    assert rec.launch_pending and rec.pid == 71 and rec.process_birth_time == 1.0 and calls == ["GET"]


def test_legacy_job_uid_survives_replacement_between_get_and_termination(stores):
    store, reopen = stores
    uid = ["one"]
    deletes = []

    def api(method, path, body):
        if method == "GET":
            meta = {"uid": uid[0], "labels": {"strider.io/run-id": "run", "strider.io/owner-epoch": "1"}}
            uid[0] = "two"
            return 200, {"metadata": meta, "status": {"active": 1}}
        deletes.append(body["preconditions"]["uid"])
        return 409, {}

    store.save(RunRecord("run", "demo", status=RunStatus.RUNNING, execution_backend="kubernetes_job",
                         supervisor_id="original", host_id="host", owner_epoch=1, owner_lease_expires_at=1,
                         execution_ref="k8s:default/example"))
    backend = KubernetesJobExecutionBackend("fixture", api_transport=api)
    peer = WorkerSupervisor(reopen(), InMemoryCommandQueue(), {}, host_id="peer", execution_backend=backend,
                            remote_dead_grace_seconds=0)
    assert not peer.reconcile_runs()
    assert not peer.reconcile_runs()
    assert deletes == ["one"] and store.get("run").execution_ref == "k8s:default/example#one"
    assert store.count_active_runs() == 1
