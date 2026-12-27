"""F03。真实 Redis 及本地子进程，提供测试镜像时加跑真实 Docker Worker。"""

from dataclasses import asdict, replace
import json
import os
from pathlib import Path
import subprocess
import sys
import time
from unittest.mock import patch
from uuid import uuid4

import pytest

from test_review3_stage1_queue import queue_redis  # noqa: F401
from strider import control as c


ROOT = Path(__file__).resolve().parents[1]
IMAGE = os.getenv("STRIDER_TEST_DOCKER_IMAGE")
BACKENDS = ["local", "inspect"] + (["docker"] if IMAGE else [])
CID = "c" * 64
FINISH = "2026-12-27T03:45:12.123456789Z"


class DockerCLI:
    def __init__(self):
        self.phase = "exited"
        self.code = 0
        self.actual = CID
        self.finish = FINISH
        self.timeout = False
        self.labels = {}
        self.ops = []

    def __call__(self, cmd, stdin, timeout):
        op = cmd[1]
        self.ops.append(op)
        if op == "run":
            self.labels = dict(cmd[i + 1].split("=", 1) for i, v in enumerate(cmd) if v == "--label")
            if self.timeout:
                raise subprocess.TimeoutExpired(cmd, timeout)
            return subprocess.CompletedProcess(cmd, 0, CID.encode())
        if op == "exec":
            assert cmd[2:4] == ["-i", CID]
            self.envelope = json.loads(stdin)
            return subprocess.CompletedProcess(cmd, 0)
        if op == "inspect":
            if self.ops == ["run", "inspect"] and not self.timeout:
                data = [self.actual, "running", True, 0, "", self.labels]
                return subprocess.CompletedProcess(cmd, 0, json.dumps(data).encode())
            if self.phase == "missing":
                return subprocess.CompletedProcess(cmd, 1, b"", b"No such container")
            if self.phase == "unavailable":
                raise subprocess.TimeoutExpired(cmd, timeout)
            data = [self.actual, self.phase, self.phase == "running", self.code, self.finish, self.labels]
            return subprocess.CompletedProcess(cmd, 0, json.dumps(data).encode())
        assert op in ("stop", "rm") and cmd[-1] == CID
        self.phase = "exited" if op == "stop" else "missing"
        return subprocess.CompletedProcess(cmd, 0, b"")


class Case:
    def __init__(self, kind, redis, tmp):
        self.kind = kind
        self.redis = redis
        self.tmp = tmp
        self.rid = "f03_" + uuid4().hex
        self.store = self.reopen()
        self.queue = c.RedisCommandQueue(redis, self.rid)
        self.service = c.RunService(self.store, self.queue, max_active_runs=1)
        self.cli = DockerCLI()
        self.backend = None
        if kind == "inspect":
            self.backend = c.DockerExecutionBackend("fixture", command_runner=self.cli)
        if kind == "docker":
            # 与测试控制端共享本轮专用的 loopback Redis。
            args = ["--network", os.environ["STRIDER_TEST_DOCKER_NETWORK"]]
            if source := os.getenv("STRIDER_TEST_DOCKER_SOURCE"):
                args.extend(["-v", f"{source}:/src:ro", "-v", "f03libs:/libs:ro",
                             "-e", "PYTHONPATH=/src:/libs", "-e", "PYTHONDONTWRITEBYTECODE=1"])
            self.backend = c.DockerExecutionBackend(IMAGE, extra_run_args=args)
        self.sup = self.observer(self.store)

    def reopen(self):
        return c.RedisRunStore(self.redis, self.rid)

    def observer(self, store):
        return c.WorkerSupervisor(
            store, self.queue, {"demo": "tests.fixtures_worker_targets:quick_run_target"},
            execution_backend=self.backend, python_executable=sys.executable,
            env={"PYTHONPATH": str(ROOT), "PYTHONDONTWRITEBYTECODE": "1"}, cwd=str(ROOT),
        )

    def start(self, outcome="normal"):
        target = "quick_run_target"
        base = self.tmp if self.kind == "local" else Path("/tmp")
        params = {"output_file": str(base / "worker")}
        if outcome == "stop":
            target = "graceful_sigterm_target"
            params = {"ready_file": str(base / "ready"), "cleanup_file": str(base / "cleanup")}
            self.cli.phase = "running"
        if outcome == "failed":
            params = {}
            self.cli.code = 1
        self.sup.spider_registry["demo"] = "tests.fixtures_worker_targets:" + target
        self.service.create_run_once(self.rid, "demo", params, "a" * 64)
        cmd = self.queue.consume()
        assert self.sup._handle_start(cmd)
        assert self.queue.ack(cmd.command_id, receipt_token=cmd.receipt_token)
        if self.cli.timeout:
            return
        execution = self.sup._executions[self.rid]
        if outcome != "stop":
            if self.kind == "local":
                assert execution.proc.wait(timeout=10) == self.cli.code
            if self.kind == "docker":
                assert int(docker("wait", execution.execution_ref[7:])) == self.cli.code
        elif self.kind == "local":
            wait_for(lambda: Path(params["ready_file"]).exists())
        elif self.kind == "docker":
            wait_for(lambda: subprocess.run(
                ["docker", "exec", execution.execution_ref[7:], "test", "-f", "/tmp/ready"],
                capture_output=True, timeout=5,
            ).returncode == 0)

    def expire(self):
        self.store.transition(self.rid, expected_statuses=None,
                              updater=lambda r: setattr(r, "owner_lease_expires_at", 1))

    def get(self):
        return self.reopen().get(self.rid)


def wait_for(predicate):
    until = time.monotonic() + 12
    while not predicate():
        assert time.monotonic() < until
        time.sleep(0.08)


def docker(*args):
    return subprocess.check_output(["docker", *args], timeout=20, text=True).strip()


@pytest.fixture
def case(request, queue_redis, tmp_path):
    item = Case(request.param, queue_redis, tmp_path)
    try:
        yield item
    finally:
        item.sup.stop()
        if item.kind == "docker":
            for cid in docker("ps", "-aq", "--no-trunc", "--filter", f"label=strider.run_id={item.rid}").splitlines():
                docker("rm", "-f", cid)


def check_proof(item, status, *, injected_receipt=False):
    rec = item.get()
    proof = rec.exit_proof
    assert rec.status.value == status and rec.owner_lease_expires_at is None
    assert not rec.launch_pending and not rec.termination_unverified
    assert proof.matches(rec) and proof.owner_epoch == 1 and proof.supervisor_id == item.sup.supervisor_id
    assert proof.exit_code == rec.exit_code == item.cli.code
    assert c.RunRecord.from_dict(json.loads(json.dumps(rec.to_internal_dict()))) == rec
    assert c.AdminRunView(rec)["exit_proof"] == asdict(proof)
    assert "exit_proof" not in c.PublicRunView(rec)
    assert not item.store.count_active_runs()
    if item.kind == "local":
        assert isinstance(proof, c.LocalExitProof) and rec.terminal_receipt["exit_code"] == proof.exit_code
    else:
        assert isinstance(proof, c.DockerExitProof) and rec.execution_ref.startswith("docker:")
        if injected_receipt or (item.kind == "docker" and not item.cli.timeout):
            assert rec.terminal_receipt["exit_code"] == proof.exit_code
            assert rec.terminal_receipt["status"] == status
            assert rec.terminal_receipt["owner_epoch"] == rec.owner_epoch
        else:
            assert rec.terminal_receipt is None
    return proof


@pytest.mark.parametrize("case", BACKENDS, indirect=True)
@pytest.mark.parametrize("outcome", ["normal", "failed", "stop"])
def test_actual_exit(case, outcome):
    case.start(outcome)
    if outcome == "stop":
        case.service.stop_run(case.rid)
        case.sup.process_once()
    wait_for(lambda: case.sup.reap_finished() or case.get().status.is_terminal)
    check_proof(case, {"normal": "succeeded", "failed": "failed", "stop": "stopped"}[outcome])
    assert case.rid not in case.sup._executions
    if case.kind == "inspect":
        assert case.cli.ops[-1] == "rm"
    if case.kind == "docker":
        assert not docker("ps", "-aq", "--filter", f"label=strider.run_id={case.rid}")


@pytest.mark.parametrize("case", BACKENDS, indirect=True)
@pytest.mark.parametrize("point", ["before_save", "before_release", "before_reread"])
def test_interrupt_and_takeover(case, point):
    case.start()
    interrupt_and_takeover(case, point)


def interrupt_and_takeover(case, point):
    original_get = case.store.get

    def fail_after_release(rid):
        rec = original_get(rid)
        if rec.status.is_terminal:
            raise ConnectionError("after release")
        return rec

    method = {"before_save": "record_exit_proof", "before_release": "release_owner",
              "before_reread": "get"}[point]
    with patch.object(case.store, method, side_effect=(
        fail_after_release if point == "before_reread" else ConnectionError(point)
    )) as failure:
        assert case.sup.reap_finished() == 1
        assert failure.called
    rec = case.get()
    assert case.rid in case.sup._executions
    assert (rec.exit_proof is None) == (point == "before_save")
    assert rec.status.is_terminal == (point == "before_reread")
    other = case.observer(case.reopen())
    if point != "before_reread":
        assert rec.owner_lease_expires_at and case.store.count_active_runs() == 1
        case.expire()
        if point == "before_save" and case.kind == "local":
            assert rec.terminal_receipt and not other.reconcile_runs()
            assert case.get().exit_proof is None and case.store.count_active_runs() == 1
            assert case.store.renew_owner(case.rid, rec.supervisor_id, 1, 30)[1]
        else:
            if case.kind == "inspect" and rec.exit_proof:
                case.cli.phase = "unavailable"
            assert other.reconcile_runs() == 1
    assert not other.reconcile_runs()
    assert case.sup.reap_finished() == 1
    proof = check_proof(case, "succeeded")
    if rec.exit_proof:
        assert rec.exit_proof == proof
    assert not case.sup.reap_finished()


@pytest.mark.parametrize("case", ["inspect"], indirect=True)
@pytest.mark.parametrize("bad", ["missing", "unavailable", "created", "wrong_id", "zero_time", "bad_time"])
def test_docker_unknown_retains_slot(case, bad):
    case.start()
    case.cli.phase = bad if bad in ("missing", "unavailable", "created") else "exited"
    if bad == "wrong_id":
        case.cli.actual = "e" * 64
    if bad in ("zero_time", "bad_time"):
        case.cli.finish = "0001-01-01T00:00:00Z" if bad == "zero_time" else "2026-02-31T01:02:03Z"
    case.sup.reap_finished()
    assert case.get().exit_proof is None and case.store.count_active_runs() == 1
    assert not case.store.release_owner(case.rid, case.sup.supervisor_id, 1, final_status=c.RunStatus.SUCCEEDED)[1]
    assert "rm" not in case.cli.ops
    case.cli.phase, case.cli.actual, case.cli.finish = "exited", CID, FINISH
    case.sup.reap_finished()
    check_proof(case, "succeeded")


@pytest.mark.parametrize("case", ["inspect"], indirect=True)
def test_ambiguous_create_requires_matching_launch_and_id(case):
    case.cli.timeout = True
    case.cli.phase = "missing"
    case.start()
    rec = case.get()
    assert rec.launch_pending and rec.execution_ref != f"docker:{CID}" and not rec.exit_proof
    assert "stop" not in case.cli.ops and "rm" not in case.cli.ops
    case.expire()
    peer = case.observer(case.reopen())
    case.cli.phase = "exited"
    for key in list(case.cli.labels):
        with patch.dict(case.cli.labels, {key: "different"}):
            assert not peer.reconcile_runs()
            assert not case.get().exit_proof and case.get().launch_pending
    assert peer.reconcile_runs() == 1
    assert check_proof(case, "stopped").execution_ref == f"docker:{CID}"


@pytest.mark.parametrize("case", ["local", "inspect"], indirect=True)
def test_reject_changed_identity_stale_and_late_writers(case):
    case.start()
    rec = case.get()
    with patch.object(case.store, "release_owner", side_effect=ConnectionError("pending")):
        case.sup.reap_finished()
    saved = case.get()
    proof = saved.exit_proof
    assert proof is not None and case.store.record_exit_proof(proof)[1]
    assert not case.store.record_worker_terminal(
        case.rid, activation_token=rec.activation_token, owner_epoch=1,
        status=c.RunStatus.FAILED, exit_code=1,
    )[1]
    assert not case.store.release_owner(case.rid, rec.supervisor_id, 1, final_status=c.RunStatus.FAILED, exit_code=1)[1]
    for change in ({"owner_epoch": 2}, {"host_id": "other"}, {"supervisor_id": "other"}, {"exit_code": 9}):
        assert not case.store.record_exit_proof(replace(proof, **change))[1]
    assert case.get() == saved
    case.sup.reap_finished()
    assert not case.store.record_exit_proof(proof)[1]
    assert check_proof(case, "succeeded") == proof


@pytest.mark.parametrize("case", ["local"], indirect=True)
@pytest.mark.parametrize("change", ["birth", "epoch", "host", "receipt"])
def test_invalid_local_observation_cannot_release(case, change):
    case.start()
    rec = case.get()
    if change == "birth":
        rec.process_birth_time -= 300
    if change == "epoch":
        rec.owner_epoch += 1
    if change == "host":
        rec.host_id = "other"
    if change == "receipt":
        rec.terminal_receipt["exit_code"] = 2
    case.store.save(rec)
    case.sup.reap_finished()
    assert not case.get().exit_proof and case.store.count_active_runs() == 1
    assert case.get().owner_epoch == rec.owner_epoch
    case.expire()
    assert not case.observer(case.reopen()).reconcile_runs()
    assert not case.get().exit_proof and case.store.count_active_runs() == 1


def test_old_record_and_strict_types():
    old = c.RunRecord("old", "demo").to_internal_dict()
    assert "exit_proof" not in old and c.AdminRunView(c.RunRecord.from_dict(old))["exit_proof"] is None
    proof = c.LocalExitProof("r", 1, "h", "s", "pid:1", 0, "local_process.poll", 2, 1, 1)
    for field, value in [("pid", True), ("owner_epoch", False), ("observed_at", float("inf")),
                         ("exit_code", True), ("process_birth_time", 3), ("source", "receipt")]:
        with pytest.raises(ValueError):
            replace(proof, **{field: value})


@pytest.mark.parametrize("case", ["inspect", "local"] + (["docker"] if IMAGE else []), indirect=True)
def test_first_terminal_read_fails_in_process_once(case):
    case.start()
    read = case.store.get
    failures = []

    def fail_once(rid):
        rec = read(rid)
        if rec.status.is_terminal and not failures:
            failures.append(rid)
            raise ConnectionError("first read after release")
        return rec

    with patch.object(case.store, "get", side_effect=fail_once), patch.object(
        case.sup.execution_backend, "terminate_execution",
        wraps=case.sup.execution_backend.terminate_execution,
    ) as terminate:
        case.sup.process_once(timeout=0)
        assert failures == [case.rid]
        terminate.assert_not_called()
    assert case.rid not in case.sup._executions
    check_proof(case, "succeeded")
    if case.kind == "inspect":
        assert case.cli.ops[-1] == "rm"
    if case.kind == "docker":
        assert not docker("ps", "-aq", "--filter", f"label=strider.run_id={case.rid}")


@pytest.mark.parametrize("case", ["inspect"], indirect=True)
def test_legacy_docker_receipt_is_not_upgraded(case):
    rec = c.RunRecord(
        case.rid, "demo", c.RunStatus.RUNNING, host_id="original", supervisor_id="owner",
        owner_epoch=1, execution_ref=f"docker:{CID}", execution_backend="docker",
        owner_lease_expires_at=1, terminal_receipt={"status": "succeeded", "owner_epoch": 1, "exit_code": 0},
    )
    case.store.save(rec)
    case.cli.phase = "missing"
    assert case.sup.reconcile_runs() == 1
    assert case.get().status == c.RunStatus.SUCCEEDED and case.get().exit_proof is None


@pytest.mark.parametrize("case", ["inspect"], indirect=True)
@pytest.mark.parametrize("late", ["activation", "intent", "stop", "peer_stop"])
def test_persisted_exit_precedes_late_actions(case, late):
    case.start()
    with patch.object(case.store, "release_owner", side_effect=ConnectionError("pending")):
        case.sup.reap_finished()
    saved = case.get()
    assert saved.exit_proof
    if late == "activation":
        assert not case.store.confirm_worker_activation(
            case.rid, saved.supervisor_id, 1, pid=None, process_birth_time=None,
            activation_token=saved.activation_token, owner_lease_seconds=30,
            execution_backend="docker", execution_ref="docker:" + "f" * 64,
        )[1]
    if late == "intent":
        assert not case.store.record_launch_intent(
            case.rid, saved.supervisor_id, 1, execution_backend="docker", execution_ref="docker:planned",
        )[1]
    if late == "stop":
        case.service.stop_run(case.rid)
        assert case.get().status == c.RunStatus.RUNNING and not case.queue.stats().pending
    case.expire()
    other = case.observer(case.reopen())
    if late == "peer_stop":
        assert other._handle_stop(c.RunCommand(case.rid, "stop"))
    else:
        assert other.reconcile_runs() == 1
    assert check_proof(case, "succeeded") == saved.exit_proof
    assert case.cli.ops[-1] == "rm"
    assert "stop" not in case.cli.ops


def test_in_memory_bound_proof_blocks_late_writes():
    store = c.InMemoryRunStore()
    rec = c.RunRecord(
        "run", "demo", c.RunStatus.RUNNING, host_id="host", supervisor_id="owner", owner_epoch=1,
        owner_lease_expires_at=store.server_time() + 60, pid=1, execution_ref="pid:1",
        process_birth_time=1, activation_token="token", request_digest="digest",
    )
    store.save(rec)
    proof = c.LocalExitProof("run", 1, "host", "owner", "pid:1", 0, "local_process.poll", 2, 1, 1)
    assert not store.release_owner("run", "owner", 1, final_status=c.RunStatus.SUCCEEDED)[1]
    assert store.record_exit_proof(proof)[1]
    assert not store.record_launch_intent(
        "run", "owner", 1, execution_backend="docker", execution_ref="docker:planned",
    )[1]
    assert not store.confirm_worker_activation(
        "run", "owner", 1, pid=2, process_birth_time=1,
        activation_token="token", owner_lease_seconds=30, execution_ref="pid:2",
    )[1]
    assert store.record_exit_proof(replace(proof, observed_at=3))[1]
    assert store.release_owner("run", "owner", 1, final_status=c.RunStatus.SUCCEEDED, exit_code=0)[1]
    assert store.get("run").exit_proof == proof


@pytest.mark.parametrize("case", ["inspect"] + (["docker"] if IMAGE else []), indirect=True)
def test_recover_docker_after_losing_create_response(case):
    case.cli.timeout = True
    real = case.backend._runner
    actual = []

    def lose_result(cmd, data, timeout):
        if cmd[1] == "run":
            case.cli.timeout = False
            run = real(cmd, data, timeout)
            case.cli.timeout = True
            assert run.returncode == 0
            actual.append(run.stdout.decode().strip())
        raise subprocess.TimeoutExpired(cmd, timeout)

    with patch.object(case.backend, "_runner", side_effect=lose_result):
        case.start()
    assert case.get().launch_pending and not case.get().exit_proof
    assert case.store.count_active_runs() == 1
    if case.kind == "docker":
        # docker run 的响应丢失，未发 ACTIVATE，容器等到超时退出而不执行工厂。
        case.cli.code = 2
        assert int(docker("wait", actual[0])) == case.cli.code
        assert case.get().worker_heartbeat_at is None
    case.expire()
    assert case.observer(case.reopen()).reconcile_runs() == 1
    assert check_proof(case, "stopped").execution_ref == "docker:" + actual[0]


@pytest.mark.parametrize("case", ["inspect"], indirect=True)
def test_renewal_during_docker_inspect_prevents_takeover(case):
    case.start()
    rec = case.get()
    case.expire()
    other = case.observer(case.reopen())
    inspect = case.backend.probe

    def renew(record):
        probe = inspect(record)
        assert case.store.renew_owner(case.rid, rec.supervisor_id, rec.owner_epoch, 30)[1]
        return probe

    with patch.object(case.backend, "probe", side_effect=renew):
        assert other.reconcile_runs() == 0
    assert case.get().exit_proof is None and case.store.count_active_runs() == 1
    assert "stop" not in case.cli.ops and "rm" not in case.cli.ops
    case.sup.reap_finished()
    check_proof(case, "succeeded")


@pytest.mark.parametrize("case", ["inspect"], indirect=True)
def test_lease_expires_between_read_and_proof_cas(case):
    case.start()
    rec = case.get()
    rec.owner_lease_expires_at = case.store.server_time() + 0.2
    case.store.save(rec)
    transition = case.store._script_transition

    def delayed(**kwargs):
        while case.store.server_time() < rec.owner_lease_expires_at:
            time.sleep(0.01)
        return transition(**kwargs)

    with patch.object(case.store, "_script_transition", side_effect=delayed):
        assert case.sup.reap_finished() == 1
    assert case.get().exit_proof is None and case.store.count_active_runs() == 1
    assert case.observer(case.reopen()).reconcile_runs() == 1
    check_proof(case, "succeeded")


@pytest.mark.parametrize("case", ["inspect"] + (["docker"] if IMAGE else []), indirect=True)
def test_disappeared_container_cannot_release_even_with_receipt(case):
    case.start()
    rec = case.get()
    if case.kind == "docker":
        assert rec.terminal_receipt and rec.terminal_receipt["exit_code"] == 0
        assert docker("rm", rec.execution_ref[7:]) == rec.execution_ref[7:]
    else:
        assert case.store._begin_docker_worker(**activation(case))
        assert case.store.record_worker_terminal(
            rec.run_id, activation_token=rec.activation_token, owner_epoch=rec.owner_epoch,
            status=c.RunStatus.SUCCEEDED, exit_code=0, execution_ref=rec.execution_ref,
        )[1]
        case.cli.phase = "missing"
    case.sup.process_once(timeout=0)
    case.expire()
    assert not case.observer(case.reopen()).reconcile_runs()
    assert case.get().exit_proof is None and case.store.count_active_runs() == 1
    assert not case.store.reconcile_expired_run(case.rid, expected_owner_epoch=1)[1]


@pytest.mark.parametrize("case", ["inspect"], indirect=True)
@pytest.mark.parametrize("invalid_response", [False, True])
def test_f04_explicit_name_conflict_cannot_stop_existing_container(case, invalid_response):
    case.backend.extra_run_args = ("--name", "shared-worker")
    real = case.backend._runner

    def conflict(cmd, data, timeout):
        if cmd[1] == "run":
            if invalid_response:
                return subprocess.CompletedProcess(cmd, 0, b"shared-worker")
            return subprocess.CompletedProcess(cmd, 1, b"", b"name conflict")
        return real(cmd, data, timeout)

    case.cli.timeout = True
    case.cli.phase = "running"
    with patch.object(case.backend, "_runner", side_effect=conflict):
        case.start()
    rec = case.get()
    assert rec.launch_pending and rec.execution_ref == "docker:shared-worker"
    assert not rec.exit_proof and case.store.count_active_runs() == 1
    assert "stop" not in case.cli.ops and "rm" not in case.cli.ops


def activation(case):
    return {k: v for k, v in case.cli.envelope.items() if k not in ("store_config", "heartbeat_interval")}


@pytest.mark.parametrize("case", ["inspect"], indirect=True)
def test_docker_one_activation_and_immutable_receipt(case):
    case.start()
    rec = case.get()
    assert rec.worker_heartbeat_at is None
    auth = activation(case)
    assert auth["execution_ref"] == f"docker:{CID}"
    assert case.cli.envelope["store_config"]["namespace"] == case.rid
    for key, value in (("owner_epoch", 2), ("owner_epoch", True), ("activation_token", "wrong"),
                       ("request_digest", "different"), ("execution_ref", "docker:" + "e" * 64),
                       ("host_id", "other"), ("supervisor_id", "other")):
        assert case.store._begin_docker_worker(**{**auth, key: value}) is None
    event = {k: auth[k] for k in ("activation_token", "owner_epoch", "execution_ref", "run_id")}
    result = dict(status=c.RunStatus.SUCCEEDED, exit_code=0,
                  run_result={"succeeded": 2, "missing": [], "counter": 2**60 + 1})
    assert not case.store.record_worker_heartbeat(**event)
    assert not case.store.record_worker_terminal(**event, **result)[1]
    assert case.store._begin_docker_worker(**auth).parameters == rec.parameters
    assert case.store._begin_docker_worker(**auth) is None
    assert case.store.record_worker_heartbeat(**event)
    assert not case.store.record_launch_intent(
        case.rid, rec.supervisor_id, 1, execution_backend="docker", execution_ref="docker:late",
    )[1]
    for field, value in (("activation_token", "old"), ("owner_epoch", 2), ("execution_ref", "docker:other"),
                         ("owner_epoch", True), ("owner_epoch", 1.5), ("owner_epoch", "1")):
        old = {**event, field: value}
        assert not case.store.record_worker_heartbeat(**old)
        assert not case.store.record_worker_terminal(**old, **result)[1]
    for field, value in (("exit_code", False), ("exit_code", 0.5), ("exit_code", 1),
                         ("status", c.RunStatus.RUNNING), ("status", c.RunStatus.FAILED)):
        assert not case.store.record_worker_terminal(**event, **{**result, field: value})[1]
    assert case.get().terminal_receipt is None
    first, ok = case.store.record_worker_terminal(**event, **result)
    assert ok and first.terminal_receipt["run_result"] == result["run_result"]
    assert case.store.record_worker_terminal(**event, **result) == (first, True)
    assert not case.store.record_worker_terminal(**event, status=c.RunStatus.FAILED, exit_code=1)[1]
    assert not case.store.record_worker_heartbeat(**event)
    assert case.get() == first
    case.sup.reap_finished()
    assert case.get().terminal_receipt == first.terminal_receipt
    assert not case.store.record_worker_terminal(**event, **result)[1]


@pytest.mark.parametrize("case", ["inspect"] + (["docker"] if IMAGE else []), indirect=True)
@pytest.mark.parametrize("outcome", ["normal", "failed"])
@pytest.mark.parametrize("observer", ["original", "restart", "takeover"])
def test_docker_receipt_precedes_late_stop(case, observer, outcome):
    case.start(outcome)
    status = c.RunStatus.FAILED if outcome == "failed" else c.RunStatus.SUCCEEDED
    if case.kind == "inspect":
        auth = activation(case)
        assert case.store._begin_docker_worker(**auth)
        assert case.store.record_worker_terminal(
            case.rid, activation_token=auth["activation_token"], execution_ref=auth["execution_ref"],
            owner_epoch=1, status=status, exit_code=case.cli.code, error="failure" if case.cli.code else None,
        )[1]
    receipt = case.get().terminal_receipt
    assert receipt and receipt["status"] == status.value
    case.service.stop_run(case.rid)
    if observer == "original":
        case.sup.reap_finished()
    else:
        other = case.observer(case.reopen())
        if observer == "restart":
            other.supervisor_id = case.sup.supervisor_id
            assert other._handle_stop(case.queue.consume())
        else:
            case.expire()
            assert other.reconcile_runs() == 1
    check_proof(case, status.value, injected_receipt=case.kind == "inspect")
    assert case.get().terminal_receipt == receipt
    assert case.get().error == receipt["error"]


@pytest.mark.parametrize("case", ["inspect"], indirect=True)
def test_docker_no_control_connection_never_records_intent(case):
    case.service.create_run_once(case.rid, "demo", {}, "a" * 64)
    with patch.object(case.sup, "_extract_worker_store_config", return_value=None):
        assert case.sup._handle_start(case.queue.consume())
    rec = case.get()
    assert rec.status == c.RunStatus.FAILED and rec.execution_ref is None
    assert not case.store.count_active_runs() and not case.cli.ops


@pytest.mark.parametrize("case", ["inspect"], indirect=True)
def test_docker_valid_looking_id_with_other_launch_never_activates(case):
    real = case.backend._runner

    def unrelated(cmd, data, timeout):
        result = real(cmd, data, timeout)
        if cmd[1] == "run":
            case.cli.labels["strider.launch"] = "other"
        return result

    case.service.create_run_once(case.rid, "demo", {}, "a" * 64)
    with patch.object(case.backend, "_runner", side_effect=unrelated):
        assert case.sup._handle_start(case.queue.consume())
    assert case.get().launch_pending and case.store.count_active_runs() == 1
    assert not {"exec", "stop", "rm"}.intersection(case.cli.ops)


@pytest.mark.parametrize("case", ["inspect"], indirect=True)
@pytest.mark.parametrize("fault", ["stop", "expired", "fenced", "unverified"])
def test_docker_cannot_start_after_loss_of_authority(case, fault):
    case.start()
    rec = case.get()
    if fault == "expired":
        case.expire()
    elif fault == "stop":
        case.service.stop_run(case.rid)
    elif fault == "fenced":
        assert case.store.claim_termination(
            case.rid, expected_owner_epoch=1, expected_execution_ref=rec.execution_ref,
            terminator_id=rec.supervisor_id, allow_same_owner=True,
        )[1]
    else:
        case.store.save(replace(rec, termination_unverified=True))
    assert case.store._begin_docker_worker(**activation(case)) is None
    assert case.get().worker_heartbeat_at is None
