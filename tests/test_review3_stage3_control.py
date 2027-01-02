"""第三轮控制面门禁：终止确认、终态持久化、后端隔离与快照隔离。"""
from unittest.mock import patch
import uuid

import pytest

from fixtures_kubernetes import job_transport
from test_phase2_control_plane import local_redis_p2  # noqa: F401
from strider.control.execution import KubernetesJobExecutionBackend
from strider.control.models import RunRecord, RunStatus
from strider.control.service import RunService
from strider.control.store import InMemoryCommandQueue, InMemoryRunStore, RedisRunStore
from strider.control.supervisor import WorkerSupervisor


@pytest.fixture(params=["memory", "redis"])
def store(request):
    if request.param == "memory":
        return InMemoryRunStore()
    _, client = request.getfixturevalue("local_redis_p2")
    return RedisRunStore(client, namespace="review3_" + uuid.uuid4().hex)


def start_job(store, *, stop_during_spawn=False):
    queue = InMemoryCommandQueue()
    svc = RunService(store, queue)
    run_id = svc.create_run("example").run_id
    state = {"phase": "running", "delete_ok": False, "activations": 0, "read_ok": True}

    def transport(method, path, body):
        if method == "POST":
            if stop_during_spawn:
                svc.stop_run(run_id)
            return 201, {}
        if method == "DELETE":
            if not state["delete_ok"]:
                return 503, {}
            state["phase"] = "missing"
            return 200, {}
        if state["phase"] == "missing":
            return 404, {}
        if not state["read_ok"]:
            return 503, {}
        field = "succeeded" if state["phase"] == "finished" else "active"
        return 200, {"status": {field: 1}}

    backend = KubernetesJobExecutionBackend("unused-image", api_transport=job_transport(transport))
    supervisor = WorkerSupervisor(
        store, queue, {"example": "example:target"}, host_id="same-host",
        execution_backend=backend, owner_lease_seconds=2, grace_period_seconds=0,
    )
    with patch.object(backend, "activate", wraps=backend.activate) as activate:
        assert supervisor.process_once(timeout=0)
        state["activations"] = activate.call_count
    return run_id, state, supervisor, backend


def expire_owner(store, run_id):
    def expire(record):
        record.owner_lease_expires_at = store.server_time() - 120
        record.worker_heartbeat_at = store.server_time() - 120
    store.transition(run_id, expected_statuses=None, updater=expire)


def test_c1_spawn_stop_keeps_quota_until_verified_exit(store):
    run_id, state, sup, backend = start_job(store, stop_during_spawn=True)
    assert state["activations"] == 0
    assert backend.probe(store.get(run_id)).alive
    assert store.get(run_id).status == RunStatus.STOPPING
    assert store.get(run_id).termination_unverified
    assert store.count_active_runs() == 1
    assert run_id in sup._executions
    sup._poll_owned_runs()
    assert store.get(run_id).status == RunStatus.STOPPING
    state["delete_ok"] = True
    sup._poll_owned_runs()
    assert store.get(run_id).status == RunStatus.STOPPED
    assert not store.get(run_id).termination_unverified
    assert store.count_active_runs() == 0
    assert run_id not in sup._executions


@pytest.mark.parametrize("read_ok", [True, False])
def test_c1_cross_host_restart_cannot_release_unverified_stop_after_grace(store, read_ok):
    run_id, state, _, backend = start_job(store, stop_during_spawn=True)
    expire_owner(store, run_id)
    state["read_ok"] = read_ok
    other = WorkerSupervisor(
        store, InMemoryCommandQueue(), {}, host_id="other-host",
        execution_backend=backend, remote_dead_grace_seconds=60, grace_period_seconds=0,
    )
    for _ in range(2):
        assert other.reconcile_runs() == 0
        record = store.get(run_id)
        assert record.status == RunStatus.STOPPING
        assert record.termination_unverified
        assert store.count_active_runs() == 1
    state["read_ok"] = True
    assert backend.probe(store.get(run_id)).alive
    state["delete_ok"] = True
    assert other.reconcile_runs() == 1
    assert store.get(run_id).status == RunStatus.STOPPED
    assert not store.get(run_id).termination_unverified
    assert store.count_active_runs() == 0


@pytest.mark.parametrize("restart", [False, True])
def test_c2_success_observation_survives_final_write_failure(store, restart):
    run_id, state, sup, backend = start_job(store)
    execution = sup._executions[run_id]
    state["phase"] = "finished"
    with patch.object(store, "release_owner", side_effect=ConnectionError("write unavailable")), \
         patch.object(backend, "cleanup", wraps=backend.cleanup) as cleanup:
        assert sup.reap_finished() == 1
        assert store.get(run_id).status == RunStatus.RUNNING
        receipt = store.get(run_id).terminal_receipt
        assert receipt["status"] == "succeeded" and receipt["exit_code"] == 0
        assert sup._executions[run_id] is execution
        cleanup.assert_not_called()
    state["phase"] = "missing"
    if restart:
        expire_owner(store, run_id)
        other = WorkerSupervisor(store, InMemoryCommandQueue(), {}, host_id="same-host",
                                 execution_backend=backend)
        assert other.reconcile_runs() == 1
    else:
        assert sup.reap_finished() == 1
        assert run_id not in sup._executions
    assert store.get(run_id).status == RunStatus.SUCCEEDED
    assert store.get(run_id).exit_code == 0
    assert store.count_active_runs() == 0


def test_c2_failed_observation_write_retains_probe_for_retry(store):
    run_id, state, sup, backend = start_job(store)
    state["phase"] = "finished"
    with patch.object(store, "transition", side_effect=ConnectionError("receipt unavailable")):
        assert sup.reap_finished() == 1
    assert run_id in sup._executions
    state["phase"] = "missing"
    assert sup.reap_finished() == 1
    assert store.get(run_id).status == RunStatus.SUCCEEDED
    assert store.get(run_id).exit_code == 0


@pytest.mark.parametrize("host", ["same-host", "different-host"])
def test_c3_other_backend_cannot_settle_active_remote_job(store, host):
    run_id, state, sup, backend = start_job(store)
    expire_owner(store, run_id)
    other = WorkerSupervisor(store, InMemoryCommandQueue(), {}, host_id=host)
    assert other.reconcile_runs() == 0
    assert backend.probe(store.get(run_id)).alive
    assert store.get(run_id).status == RunStatus.RUNNING
    assert store.count_active_runs() == 1
    # Matching, persisted terminal evidence is still usable across backend changes.
    current = store.get(run_id)
    assert store.record_worker_terminal(run_id, activation_token=current.activation_token,
                                       owner_epoch=current.owner_epoch, status=RunStatus.SUCCEEDED,
                                       exit_code=0)[1]
    expire_owner(store, run_id)
    assert other.reconcile_runs() == 1
    assert store.get(run_id).status == RunStatus.SUCCEEDED


def test_c4_nested_snapshots_and_rejected_transitions_are_isolated(store):
    record = RunRecord(run_id="nested", spider_name="example", parameters={"filters": {"pages": [1]}},
                       terminal_receipt={"run_result": {"items": [1]}})
    store.save(record)
    record.parameters["filters"]["pages"].append(9)
    returned = store.get("nested")
    returned.parameters["filters"]["pages"].append(2)
    returned.terminal_receipt["run_result"]["items"].append(2)
    listed = store.list_runs()[0]
    listed.parameters["filters"]["pages"].append(3)

    def reject(candidate):
        candidate.parameters["filters"]["pages"].append(4)
        candidate.terminal_receipt["run_result"]["items"].append(4)
        return False

    _, changed = store.transition("nested", expected_statuses=None, updater=reject)
    assert not changed
    assert store.get("nested").parameters == {"filters": {"pages": [1]}}
    assert store.get("nested").terminal_receipt == {"run_result": {"items": [1]}}
