"""C1–C4: remote resources, quota, and epoch-matched final evidence agree."""
from threading import Event, Thread
import time
from unittest.mock import patch
import uuid

import pytest

from fixtures_kubernetes import job_transport
from test_phase2_control_plane import local_redis_p2  # noqa: F401
from test_review3_stage3_control import expire_owner
from strider.control.execution import KubernetesJobExecutionBackend
from strider.control.models import RunRecord, RunStatus
from strider.control.service import RunService
from strider.control.store import InMemoryCommandQueue, InMemoryRunStore, QuotaExceededError, RedisRunStore
from strider.control.supervisor import WorkerSupervisor


@pytest.fixture(params=['memory', 'redis'])
def stores(request):
    if request.param == 'memory':
        store = InMemoryRunStore()
        return store, lambda: store
    _, client = request.getfixturevalue('local_redis_p2')
    ns = 'review4_control_' + uuid.uuid4().hex
    return RedisRunStore(client, namespace=ns), lambda: RedisRunStore(client, namespace=ns)


def assert_occupied(store, service):
    assert store.count_active_runs() == 1
    with pytest.raises(QuotaExceededError):
        service.create_run('example')


def test_slow_create_missing_probe_cannot_release_quota(stores):
    store, reopen = stores
    queue = InMemoryCommandQueue()
    svc = RunService(store, queue, max_active_runs=1)
    rid = svc.create_run('example').run_id
    alive, observations = [False], []
    def transport(method, path, body):
        if method == 'POST':
            rec = reopen().get(rid)
            assert rec.launch_pending and rec.execution_ref
            expire_owner(store, rid)
            assert other.reconcile_runs() == 0
            assert_occupied(store, svc)
            assert reopen().get(rid).termination_fenced_epoch == 0
            alive[0] = True
            return 201, {}
        if method == 'DELETE':
            observations.append('delete')
            return 503, {}
        return (200, {'status': {'active': 1}}) if alive[0] else (404, {})
    be = KubernetesJobExecutionBackend('unused', api_transport=job_transport(transport))
    first = WorkerSupervisor(store, queue, {'example': 'example:target'}, host_id='h1',
                             execution_backend=be, owner_lease_seconds=1)
    other = WorkerSupervisor(reopen(), InMemoryCommandQueue(), {}, host_id='h2', execution_backend=be)
    assert first.process_once(timeout=0)
    final = reopen().get(rid)
    assert final.status == RunStatus.RUNNING and not final.launch_pending
    assert be.probe(final).alive and not observations
    assert_occupied(store, svc)


def test_blocking_create_renews_owner_lease(stores):
    store, reopen = stores
    queue = InMemoryCommandQueue()
    svc = RunService(store, queue)
    rid = svc.create_run('example').run_id
    entered, finish = Event(), Event()
    def transport(method, path, body):
        if method == 'POST':
            entered.set()
            assert finish.wait(4)
            return 201, {}
        return 200, {'status': {'active': 1}}
    be = KubernetesJobExecutionBackend('unused', api_transport=job_transport(transport))
    sup = WorkerSupervisor(store, queue, {'example': 'example:target'}, owner_lease_seconds=1,
                           execution_backend=be)
    errors = []
    def start():
        try:
            assert sup.process_once(timeout=0)
        except BaseException as exc:
            errors.append(exc)
    t = Thread(target=start)
    t.start()
    try:
        assert entered.wait(2)
        initial = reopen().get(rid).owner_lease_expires_at
        time.sleep(1.1)
        rec, active = reopen().check_owner_lease_active(rid)
        assert active and rec.owner_lease_expires_at > initial and rec.launch_pending
    finally:
        finish.set()
        t.join(timeout=3)
    assert not t.is_alive() and not errors
    assert not reopen().get(rid).launch_pending


def test_crashed_pending_create_recovers_only_after_positive_resource_evidence(stores):
    store, reopen = stores
    queue = InMemoryCommandQueue()
    svc = RunService(store, queue, max_active_runs=1)
    rid = svc.create_run('example').run_id
    state, deletes = ['missing'], []
    class Crash(BaseException):
        pass
    def transport(method, path, body):
        if method == 'POST':
            raise Crash()
        if method == 'DELETE':
            deletes.append(path)
            state[0] = 'missing'
            return 200, {}
        return (404, {}) if state[0] == 'missing' else (200, {'status': {'active': 1}})
    be = KubernetesJobExecutionBackend('unused', api_transport=job_transport(transport))
    first = WorkerSupervisor(store, queue, {'example': 'example:target'}, host_id='h1',
                             execution_backend=be)
    with pytest.raises(Crash):
        first.process_once(timeout=0)
    expire_owner(store, rid)
    other = WorkerSupervisor(reopen(), InMemoryCommandQueue(), {}, host_id='h2',
                             execution_backend=be, remote_dead_grace_seconds=0)
    for _ in range(3):
        assert other.reconcile_runs() == 0
    assert reopen().get(rid).launch_pending and not deletes
    assert_occupied(store, svc)
    assert not store.resolve_launch_intent(rid, expected_owner_epoch=2,
                                          expected_execution_ref=store.get(rid).execution_ref)[1]
    # The late server-side create arrives after the launching process has exited.
    state[0] = 'active'
    assert other.reconcile_runs() == 1
    assert len(deletes) == 1
    assert store.get(rid).status == RunStatus.FAILED and not store.get(rid).launch_pending
    assert store.count_active_runs() == 0


@pytest.mark.parametrize('stop_before', [False, True])
def test_failed_delete_racing_stop_preserves_current_state_and_quota(stores, stop_before):
    store, reopen = stores
    queue = InMemoryCommandQueue()
    svc = RunService(store, queue, max_active_runs=1)
    other_svc = RunService(reopen(), queue, max_active_runs=1)
    rid = svc.create_run('example').run_id
    state = ['active']
    def transport(method, path, body):
        if method == 'POST':
            return 201, {}
        if method == 'DELETE':
            other_svc.stop_run(rid)
            return 503, {}
        return 200, {'status': {state[0]: 1}}
    be = KubernetesJobExecutionBackend('unused', api_transport=job_transport(transport))
    first = WorkerSupervisor(store, queue, {'example': 'example:target'}, host_id='h1', execution_backend=be)
    assert first.process_once(timeout=0)
    expire_owner(store, rid)
    if stop_before:
        other_svc.stop_run(rid)
    other = WorkerSupervisor(reopen(), InMemoryCommandQueue(), {}, host_id='h2',
                             remote_dead_grace_seconds=0, execution_backend=be)
    assert other.reconcile_runs() == 0
    assert store.get(rid).status == RunStatus.STOPPING
    assert be.probe(store.get(rid)).alive
    assert_occupied(store, svc)
    state[0] = 'succeeded'
    assert other.reconcile_runs() == 1
    assert store.count_active_runs() == 0


@pytest.mark.parametrize('outcome', ['succeeded', 'failed'])
@pytest.mark.parametrize('action', ['shutdown', 'same-host', 'other-host'])
def test_final_receipt_precedes_shutdown_and_backend_probe(stores, outcome, action):
    store, reopen = stores
    queue = InMemoryCommandQueue()
    rid = RunService(store, queue).create_run('example').run_id
    phase, deletes, reads = ['active'], [], []
    def transport(method, path, body):
        if method == 'POST':
            return 201, {}
        if method == 'DELETE':
            deletes.append(1)
            return 404, {}
        reads.append(1)
        return (503, {}) if phase[0] == 'unknown' else (200, {'status': {phase[0]: 1}})
    be = KubernetesJobExecutionBackend('unused', api_transport=job_transport(transport))
    first = WorkerSupervisor(store, queue, {'example': 'example:target'}, host_id='same-host', execution_backend=be)
    assert first.process_once(timeout=0)
    phase[0] = outcome
    with patch.object(store, 'release_owner', side_effect=ConnectionError('write failed')), \
         patch.object(store, 'server_time', return_value=int(store.server_time())):
        assert first.reap_finished() == 1
    receipt = reopen().get(rid).terminal_receipt
    assert receipt['status'] == outcome
    phase[0] = 'unknown'
    before_reads = len(reads)
    if action == 'shutdown':
        first.stop()
    else:
        expire_owner(store, rid)
        other = WorkerSupervisor(reopen(), InMemoryCommandQueue(), {}, host_id=action, execution_backend=be)
        assert other.reconcile_runs() == 1
    rec = reopen().get(rid)
    assert rec.status.value == outcome and rec.terminal_receipt == receipt
    assert rec.exit_code == int(outcome == 'failed')
    assert not deletes and len(reads) == before_reads
    assert store.count_active_runs() == 0


def test_old_epoch_receipt_cannot_release_current_execution(stores):
    store, reopen = stores
    store.save(RunRecord(run_id='old', spider_name='example', owner_epoch=2,
                         owner_lease_expires_at=1, status=RunStatus.RUNNING,
                         execution_backend='kubernetes_job', execution_ref='k8s:default/job',
                         host_id='same-host', terminal_receipt={'owner_epoch': 1, 'status': 'succeeded', 'exit_code': 0}))
    be = KubernetesJobExecutionBackend('unused', api_transport=lambda *args: (503, {}))
    sup = WorkerSupervisor(reopen(), InMemoryCommandQueue(), {}, host_id='same-host', execution_backend=be)
    assert sup.reconcile_runs() == 0
    assert reopen().get('old').status == RunStatus.RUNNING and store.count_active_runs() == 1
    assert not store.reconcile_expired_run('old', expected_owner_epoch=1)[1]


@pytest.mark.parametrize('delete_ok', [False, True])
@pytest.mark.parametrize('confirm', ['raises', 'rejected'])
def test_confirm_failure_keeps_completed_launch_recoverable(stores, delete_ok, confirm):
    store, reopen = stores
    queue = InMemoryCommandQueue()
    svc = RunService(store, queue, max_active_runs=1)
    rid = svc.create_run('example').run_id
    active, deletes = [False], []
    def transport(method, path, body):
        if method == 'POST':
            active[0] = True
            return 201, {}
        if method == 'DELETE':
            deletes.append(path)
            if delete_ok:
                active[0] = False
                return 200, {}
            return 503, {}
        return (200, {'status': {'active': 1}}) if active[0] else (404, {})
    be = KubernetesJobExecutionBackend('unused', api_transport=job_transport(transport))
    first = WorkerSupervisor(store, queue, {'example': 'example:target'}, host_id='h1', execution_backend=be)
    with patch.object(store, 'confirm_worker_activation', **(
        {'side_effect': ConnectionError('confirmation write failed')} if confirm == 'raises'
        else {'return_value': (None, False)}
    )):
        if confirm == 'raises':
            with pytest.raises(ConnectionError, match='confirmation write failed'):
                first.process_once(timeout=0)
        else:
            assert first.process_once(timeout=0)
    rec = reopen().get(rid)
    assert not rec.launch_pending and rec.status == RunStatus.STOPPING and deletes
    expire_owner(store, rid)
    other = WorkerSupervisor(reopen(), InMemoryCommandQueue(), {}, host_id='h2',
                             execution_backend=be, remote_dead_grace_seconds=0)
    if delete_ok:
        assert other.reconcile_runs() == 1
        assert store.get(rid).status == RunStatus.STOPPED and store.count_active_runs() == 0
    else:
        assert other.reconcile_runs() == 0
        assert be.probe(rec).alive and store.get(rid).status == RunStatus.STOPPING
        assert_occupied(store, svc)


def test_launch_completion_write_failure_does_not_delete_only_positive_evidence(stores):
    store, reopen = stores
    queue = InMemoryCommandQueue()
    svc = RunService(store, queue, max_active_runs=1)
    rid = svc.create_run('example').run_id
    active, deletes = [False], []
    def transport(method, path, body):
        if method == 'POST':
            active[0] = True
            return 201, {}
        if method == 'DELETE':
            deletes.append(path)
            active[0] = False
            return 200, {}
        return (200, {'status': {'active': 1}}) if active[0] else (404, {})
    be = KubernetesJobExecutionBackend('unused', api_transport=job_transport(transport))
    first = WorkerSupervisor(store, queue, {'example': 'example:target'}, host_id='h1', execution_backend=be)
    with patch.object(store, 'resolve_launch_intent', side_effect=ConnectionError('launch result write failed')):
        with pytest.raises(ConnectionError, match='launch result write failed'):
            first.process_once(timeout=0)
    assert not deletes and active[0] and reopen().get(rid).launch_pending
    assert_occupied(store, svc)
    expire_owner(store, rid)
    other = WorkerSupervisor(reopen(), InMemoryCommandQueue(), {}, host_id='h2',
                             execution_backend=be, remote_dead_grace_seconds=0)
    assert other.reconcile_runs() == 1
    assert len(deletes) == 1 and not active[0] and store.count_active_runs() == 0
