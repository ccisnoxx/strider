"""C5: lease reconciliation makes bounded progress across supervisor ticks."""
from dataclasses import replace
from unittest.mock import patch
import uuid

import pytest

from test_review2_stage2_fixes import local_redis_stage2 as local_redis_stage2
from strider.control.models import RunRecord, RunStatus
from strider.control.store import InMemoryCommandQueue, InMemoryRunStore, RedisRunStore
from strider.control.supervisor import WorkerSupervisor


@pytest.fixture(params=["memory", "redis"])
def peers(request):
    if request.param == "memory":
        store = InMemoryRunStore(clock=lambda: 1000.0)
        return store, store
    client = request.getfixturevalue("local_redis_stage2")
    namespace = "cursor_" + uuid.uuid4().hex
    return RedisRunStore(client, namespace), RedisRunStore(client, namespace)


def record(num, *, expiry=100, finished=False):
    return RunRecord(
        run_id=f"job-{num:05}", spider_name="demo", status=RunStatus.RUNNING,
        created_at=10, owner_epoch=1, owner_lease_expires_at=expiry,
        execution_backend="kubernetes_job", execution_ref=f"k8s:default/job-{num}",
        supervisor_id="prior", host_id="other",
        terminal_receipt={"status": "succeeded", "exit_code": 0, "owner_epoch": 1}
        if finished else None,
    )


def supervisor(store):
    return WorkerSupervisor(store, InMemoryCommandQueue(), {}, host_id="local")


def test_default_budget_reaches_tail_without_raising_page_limit(peers):
    store, other = peers
    for i in range(2000):
        other.save(record(i))
    tail = record(2000, expiry=200, finished=True)
    other.save(tail)
    sup = supervisor(store)
    with patch.object(store, "scan_expired_active_runs", wraps=store.scan_expired_active_runs) as scan:
        assert sup.reconcile_runs() == 0
        assert scan.call_count == 10
        assert other.get(tail.run_id).status == RunStatus.RUNNING
        assert sup.reconcile_runs() == 1
        assert scan.call_count == 11
        assert all(c.kwargs["limit"] == 200 for c in scan.call_args_list)
    assert other.get(tail.run_id).status == RunStatus.SUCCEEDED
    assert other.count_active_runs() == 2000
    assert sup.reconcile_runs() == 0


@pytest.mark.parametrize("mutation", ["settle", "renew"])
def test_same_score_cursor_survives_index_changes_and_wraps(peers, mutation):
    store, other = peers
    sup = supervisor(store)
    for index in (2, 3, 4, 5):
        other.save(record(index, finished=index > 3))
    assert sup.reconcile_runs(limit=2, max_pages=1) == 0
    anchor = record(3)
    if mutation == "settle":
        other.save(replace(anchor, status=RunStatus.STOPPED))
    else:
        other.save(replace(anchor, owner_lease_expires_at=store.server_time() + 1000))
    # Insert more than a page ahead of the saved key, not just a fixed offset.
    for index in (0, 1, 2):
        other.save(record(index, finished=True))
    assert sup.reconcile_runs(limit=2, max_pages=1) == 2
    assert [other.get(record(i).run_id).status for i in (4, 5)] == [RunStatus.SUCCEEDED] * 2
    assert other.get(record(0).run_id).status == RunStatus.RUNNING
    assert sup.reconcile_runs(limit=2, max_pages=1) == 2
    assert sup.reconcile_runs(limit=2, max_pages=1) == 1
    assert other.count_active_runs() == int(mutation == "renew")


def test_advancing_clock_does_not_extend_current_pass_indefinitely():
    now = [1000.0]
    store = InMemoryRunStore(clock=lambda: now[0])
    sup = supervisor(store)
    store.save(record(1))
    store.save(record(2))
    assert sup.reconcile_runs(limit=1, max_pages=1) == 0
    store.save(record(1, finished=True))
    for i in range(3, 12):
        store.save(record(i, expiry=1000 + i))
    now[0] += 100
    assert sup.reconcile_runs(limit=1, max_pages=1) == 0
    assert sup.reconcile_runs(limit=1, max_pages=1) == 1
    assert store.get(record(1).run_id).status == RunStatus.SUCCEEDED


def test_offset_only_custom_store_resumes_between_calls():
    from unittest.mock import Mock
    from strider.control.store import RunStore

    original = InMemoryRunStore(clock=lambda: 1000.0)
    for index in range(3):
        original.save(record(index, finished=index == 2))
    legacy = Mock(spec=RunStore, wraps=original)
    sup = supervisor(legacy)
    assert sup.reconcile_runs(limit=2, max_pages=1) == 0
    assert sup.reconcile_runs(limit=2, max_pages=1) == 1
    assert original.get(record(2).run_id).status == RunStatus.SUCCEEDED
