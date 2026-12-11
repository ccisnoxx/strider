# -*- coding: utf-8 -*-
"""
Phase 3 Core Review Regression Tests (Control Plane Reliability):
- 7.1: Remote execution backends (Kubernetes / Docker / HostAgent) missing exit codes
       report ExecutionState.LOST and never falsely succeed unless an epoch-matched
       worker terminal_receipt proves success.
- 7.2: Atomic same-slot Redis Run creation + start-command publish, plus QUEUED
       missing-command republish and dead-command quota recovery in reconcile_runs().
- 7.3: Structured RunResult separating execution_status vs delivery_status
       (complete / partial_failure / failed / uncertain / incomplete), allow_partial_success
       policy, and worker_entry terminal_receipt propagation.
- Paginated reconciliation indexes (`list_expired_active_runs`, `list_queued_runs_oldest`)
  never starve older expired runs behind >1 page of newer active runs or deferred remotes.
- Explicit ActivationStage (`unclaimed` -> `claimed` -> `activated`) & same-host restart
  pre-activation takeover through the real `process_once()` main loop with `owner_epoch` fencing.
"""

from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from unittest.mock import patch

import pytest
import redis

from strider.control.execution import (
    DockerExecutionBackend,
    ExecutionState,
    HostAgentExecutionBackend,
    KubernetesJobExecutionBackend,
    SpawnedExecution,
)
from strider.control.models import (
    ActivationStage,
    CommandStatus,
    RunCommand,
    RunRecord,
    RunStatus,
)
from strider.control.service import QuotaExceededError, RunService
from strider.control.store import (
    InMemoryCommandQueue,
    InMemoryRunStore,
    RedisCommandQueue,
    RedisRunStore,
)
from strider.control.supervisor import WorkerSupervisor
from strider.control.worker_entry import _execute_worker_detailed
from strider.core.base_parser import BaseParser
from strider.core.events import PostCommitEvent
from strider.core.runtime import (
    RetryConfig,
    RunResult,
    RuntimeConfig,
    RuntimeContext,
    RuntimeExecutor,
)
from strider.core.serialization import ParserRegistry
from strider.network.downloader.base import Downloader
from strider.network.request import Request
from strider.network.response import Response
from strider.queue.base import InMemoryLeaseQueue, UncertaintyRecord

REPO_ROOT = Path(__file__).resolve().parent.parent


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


@pytest.fixture(scope="module")
def local_redis_p3_review():
    redis_bin = shutil.which("redis-server")
    if not redis_bin:
        pytest.skip("redis-server not found in PATH")
    port = _free_port()
    tmpdir = tempfile.mkdtemp(prefix="strider_p3_review_redis_")
    proc = subprocess.Popen(
        [
            redis_bin,
            "--port",
            str(port),
            "--bind",
            "127.0.0.1",
            "--save",
            "",
            "--appendonly",
            "no",
            "--dir",
            tmpdir,
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    client = redis.Redis(host="127.0.0.1", port=port, db=0, decode_responses=True)
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline:
        try:
            if client.ping():
                break
        except Exception:
            time.sleep(0.05)
    else:
        proc.terminate()
        pytest.fail("Failed to start local redis-server")
    try:
        yield port, client
    finally:
        client.close()
        proc.terminate()
        try:
            proc.wait(timeout=3)
        except subprocess.TimeoutExpired:
            proc.kill()
        shutil.rmtree(tmpdir, ignore_errors=True)


# ===========================================================================
# 7.1 Remote Execution Missing Exit Code Never Falsely Succeeds
# ===========================================================================


def test_p3_7_1_remote_backends_missing_exit_code_never_succeed_unless_epoch_matched_receipt():
    # 1. Kubernetes 404 without terminal receipt -> FAILED (exit_code=None), LOST state
    k8s_404 = KubernetesJobExecutionBackend("strider:test", api_transport=lambda *_: (404, {}))
    handle_k8s = SpawnedExecution(k8s_404.backend_name, "k8s:default/missing-job")
    ps_k8s = k8s_404.poll_status(handle_k8s)
    assert ps_k8s is not None
    assert ps_k8s.resolved_state == ExecutionState.LOST
    assert ps_k8s.exit_code is None
    assert k8s_404.poll_local(handle_k8s) != 0

    store = InMemoryRunStore()
    cmds = InMemoryCommandQueue()
    sup = WorkerSupervisor(store, cmds, {}, execution_backend=k8s_404)
    store.create_run_record(RunRecord(run_id="r_k8s_404", spider_name="demo"))
    claimed, ok = store.claim_owner(
        "r_k8s_404", sup.supervisor_id, sup.host_id, 30.0, execution_backend=k8s_404.backend_name
    )
    assert ok and claimed is not None
    sup._executions["r_k8s_404"] = handle_k8s
    sup._process_meta["r_k8s_404"] = {"owner_epoch": claimed.owner_epoch}
    assert sup.reap_finished() == 1
    fin = store.get("r_k8s_404")
    assert fin is not None
    assert fin.status == RunStatus.FAILED
    assert fin.exit_code is None
    assert "lost" in (fin.error or "").lower()

    # 2. Docker container disappeared without exit code -> FAILED (exit_code=None)
    docker_404 = DockerExecutionBackend(
        "strider:test",
        command_runner=lambda cmd, inp, to: subprocess.CompletedProcess(
            cmd, 1, b"", b"Error: No such object: cid_gone"
        ),
    )
    handle_docker = SpawnedExecution(docker_404.backend_name, "docker:cid_gone")
    assert docker_404.poll_status(handle_docker).resolved_state == ExecutionState.LOST
    assert docker_404.poll_local(handle_docker) != 0
    sup_d = WorkerSupervisor(store, cmds, {}, execution_backend=docker_404)
    store.create_run_record(RunRecord(run_id="r_docker_404", spider_name="demo"))
    cl_d, ok_d = store.claim_owner(
        "r_docker_404", sup_d.supervisor_id, sup_d.host_id, 30.0, execution_backend=docker_404.backend_name
    )
    assert ok_d and cl_d is not None
    sup_d._executions["r_docker_404"] = handle_docker
    sup_d._process_meta["r_docker_404"] = {"owner_epoch": cl_d.owner_epoch}
    assert sup_d.reap_finished() == 1
    assert store.get("r_docker_404").status == RunStatus.FAILED
    assert store.get("r_docker_404").exit_code is None

    # 3. HostAgent 404 without exit code -> FAILED (exit_code=None)
    agent_404 = HostAgentExecutionBackend(
        shared_secret="s3cr3t",
        endpoint_url="http://node.invalid:8787",
        http_transport=lambda *_: (404, b"{}"),
    )
    handle_agent = SpawnedExecution(agent_404.backend_name, "agent:r_agent_404:1")
    assert agent_404.poll_status(handle_agent).resolved_state == ExecutionState.LOST
    assert agent_404.poll_local(handle_agent) != 0
    sup_a = WorkerSupervisor(store, cmds, {}, execution_backend=agent_404)
    store.create_run_record(RunRecord(run_id="r_agent_404", spider_name="demo"))
    cl_a, ok_a = store.claim_owner(
        "r_agent_404", sup_a.supervisor_id, sup_a.host_id, 30.0, execution_backend=agent_404.backend_name
    )
    assert ok_a and cl_a is not None
    sup_a._executions["r_agent_404"] = handle_agent
    sup_a._process_meta["r_agent_404"] = {"owner_epoch": cl_a.owner_epoch}
    assert sup_a.reap_finished() == 1
    assert store.get("r_agent_404").status == RunStatus.FAILED
    assert store.get("r_agent_404").exit_code is None

    # 4. Kubernetes 404 WITH stale-epoch receipt -> stale receipt ignored -> FAILED!
    store.create_run_record(RunRecord(run_id="r_k8s_stale_receipt", spider_name="demo"))
    cl_s, _ = store.claim_owner(
        "r_k8s_stale_receipt", sup.supervisor_id, sup.host_id, 30.0, activation_token="tok_2"
    )
    # Bump owner_epoch to 2 while attaching receipt from epoch 1
    store.save(
        RunRecord(
            run_id="r_k8s_stale_receipt",
            spider_name="demo",
            status=RunStatus.RUNNING,
            supervisor_id=sup.supervisor_id,
            host_id=sup.host_id,
            owner_epoch=2,
            activation_token="tok_2",
            execution_backend=k8s_404.backend_name,
            execution_ref="k8s:default/job-stale",
            terminal_receipt={"status": "succeeded", "exit_code": 0, "owner_epoch": 1},
        )
    )
    sup._executions["r_k8s_stale_receipt"] = SpawnedExecution(
        k8s_404.backend_name, "k8s:default/job-stale"
    )
    sup._process_meta["r_k8s_stale_receipt"] = {"owner_epoch": 2}
    assert sup.reap_finished() == 1
    assert store.get("r_k8s_stale_receipt").status == RunStatus.FAILED

    # 5. Kubernetes 404 WITH valid epoch-matched terminal_receipt (e.g. TTL GC after clean finish) -> SUCCEEDED!
    store.save(
        RunRecord(
            run_id="r_k8s_valid_receipt",
            spider_name="demo",
            status=RunStatus.RUNNING,
            supervisor_id=sup.supervisor_id,
            host_id=sup.host_id,
            owner_epoch=3,
            activation_token="tok_3",
            execution_backend=k8s_404.backend_name,
            execution_ref="k8s:default/job-gc",
            terminal_receipt={"status": "succeeded", "exit_code": 0, "owner_epoch": 3},
        )
    )
    sup._executions["r_k8s_valid_receipt"] = SpawnedExecution(
        k8s_404.backend_name, "k8s:default/job-gc"
    )
    sup._process_meta["r_k8s_valid_receipt"] = {"owner_epoch": 3}
    assert sup.reap_finished() == 1
    rec_ok = store.get("r_k8s_valid_receipt")
    assert rec_ok.status == RunStatus.SUCCEEDED
    assert rec_ok.exit_code == 0


# ===========================================================================
# 7.2 Atomic Same-Slot Redis Create+Publish & QUEUED Publish-Gap Recovery
# ===========================================================================


def test_p3_7_2_atomic_redis_create_publish_and_queued_recovery(local_redis_p3_review):
    _, rclient = local_redis_p3_review
    rclient.flushdb()

    # 1. Same-slot RedisRunStore + RedisCommandQueue atomically create record & publish start in ONE Lua call
    r_store = RedisRunStore(rclient, namespace="p3_atomic")
    r_cmds = RedisCommandQueue(rclient, namespace="p3_atomic")
    svc_r = RunService(r_store, r_cmds, allowed_spiders={"demo"}, max_active_runs=1)
    rec1 = svc_r.create_run("demo", parameters={"k": "v"})
    assert rec1.status == RunStatus.QUEUED
    assert r_store.count_active_runs() == 1
    assert r_cmds.stats().pending == 1
    assert r_cmds.get_command_status(f"cmd_start_{rec1.run_id}") == CommandStatus.PENDING

    # Quota exceeded rejects atomically without publishing any extra command!
    with pytest.raises(QuotaExceededError):
        svc_r.create_run("demo")
    assert r_store.count_active_runs() == 1
    assert r_cmds.stats().pending == 1

    # 2. Simulate process interruption (BaseException) between create_run_record and publish on BOTH backends
    class _Crash(BaseException):
        pass

    for label, store, cmds in (
        ("memory", InMemoryRunStore(), InMemoryCommandQueue()),
        (
            "redis",
            RedisRunStore(rclient, namespace="p3_gap"),
            RedisCommandQueue(rclient, namespace="p3_gap"),
        ),
    ):
        svc = RunService(store, cmds, allowed_spiders={"demo"}, max_active_runs=1)
        with patch.object(cmds, "publish", side_effect=_Crash):
            try:
                svc.create_run("demo")
            except _Crash:
                pass
        assert len(store.list_runs(status=RunStatus.QUEUED)) == 1
        assert cmds.stats().pending == 0

        sup = WorkerSupervisor(store, cmds, {})
        # First reconcile republishes missing start command idempotently
        assert sup.reconcile_runs() == 1, label
        assert cmds.stats().pending == 1, label
        # Second reconcile is a strict no-op (never duplicates)
        assert sup.reconcile_runs() == 0, label
        assert cmds.stats().pending == 1, label

        # 3. Dead-lettered start command while run stays QUEUED -> reconcile marks FAILED & frees quota!
        c = cmds.consume(timeout=0.1)
        assert c is not None
        assert cmds.nack(c.command_id, requeue=False, receipt_token=c.receipt_token, error="dead") is True
        assert cmds.get_command_status(c.command_id) == CommandStatus.DEAD
        assert sup.reconcile_runs() == 1, label
        failed_rec = store.get(c.run_id)
        assert failed_rec is not None and failed_rec.status == RunStatus.FAILED
        assert store.count_active_runs() == 0


# ===========================================================================
# 7.3 Structured RunResult & Worker Entry Delivery Outcome Propagation
# ===========================================================================


class _StubOutcomeDownloader(Downloader):
    def download(self, request):
        if "fail" in request.url:
            raise RuntimeError("simulated crawl failure")
        return Response(url=request.url, status_code=200, content=b"ok")


def _build_worker_target(mode: str):
    def _factory(*, run_id, parameters, stop_event):
        class OutcomeParser(BaseParser):
            name = "outcome_parser"

            def start_requests(self):
                if mode in ("complete", "partial_strict", "partial_allow", "dead_event"):
                    yield Request("https://example.invalid/ok")
                if mode in ("partial_strict", "partial_allow", "all_dead"):
                    yield Request("https://example.invalid/fail")

            def parse(self, request, response):
                if mode == "dead_event":
                    yield PostCommitEvent("missing_handler", {"id": 1}, max_attempts=1)
                return []

        q = InMemoryLeaseQueue()
        cfg = RuntimeConfig(
            spider_name=f"outcome_{mode}",
            thread_count=1,
            retry=RetryConfig(max_retries=0, retry_delay_seconds=0.0),
            allow_partial_success=(mode == "partial_allow"),
            event_outbox_retry_backoff_seconds=0.0,
            event_outbox_drain_timeout_seconds=1.0,
        )
        ctx = RuntimeContext(
            cfg,
            queue=q,
            pipelines=[],
            parser_registry=ParserRegistry([OutcomeParser()]),
            downloader_factory=lambda _u: _StubOutcomeDownloader(),
            run_id=run_id,
        )
        return RuntimeExecutor(ctx)

    return _factory


def test_p3_7_3_run_result_distinguishes_execution_and_delivery_outcomes():
    # 1. Invalid payload in queue -> execution succeeded, delivery failed, executor.status == "failed"
    q_bad = InMemoryLeaseQueue()
    ctx_bad = RuntimeContext(RuntimeConfig(spider_name="bad_probe"), queue=q_bad, pipelines=[])
    q_bad.enqueue("bad", "{}")
    ex_bad = RuntimeExecutor(ctx_bad)
    ex_bad.run_blocking(seed=False)
    assert isinstance(ex_bad.result, RunResult)
    assert ex_bad.result.execution_status == "succeeded"
    assert ex_bad.result.delivery_status == "failed"
    assert ex_bad.result.dead == 1
    assert ex_bad.result.succeeded == 0
    assert ex_bad.status == "failed"

    # 2. Uncertain write parked in queue -> delivery_status == "uncertain", executor.status == "uncertain"
    q_unc = InMemoryLeaseQueue()
    q_unc.enqueue("r_unc", "{}")
    lease_u = q_unc.claim("w")[0]
    q_unc.record_uncertainty(
        "r_unc",
        lease_u.lease_token,
        UncertaintyRecord(
            request_id="r_unc",
            run_id="r",
            pipeline_id="sink",
            progress_key="pk_1",
            table="items",
            chunk_digest="d1",
            reason="timeout_in_flight",
        ),
    )
    ctx_unc = RuntimeContext(RuntimeConfig(spider_name="unc_probe"), queue=q_unc, pipelines=[])
    ex_unc = RuntimeExecutor(ctx_unc)
    ex_unc.run_blocking(seed=False)
    assert ex_unc.result is not None
    assert ex_unc.result.execution_status == "succeeded"
    assert ex_unc.result.delivery_status == "uncertain"
    assert ex_unc.result.uncertain == 1
    assert ex_unc.status == "uncertain"

    # 3. Worker entry propagates RunResult and enforces strict vs allow_partial_success
    with patch("strider.control.worker_entry._load_target", return_value=_build_worker_target("complete")):
        rc, st, err, rr = _execute_worker_detailed("fake:complete", "r1", {})
        assert rc == 0 and st == RunStatus.SUCCEEDED and err is None
        assert rr is not None and rr["delivery_status"] == "complete" and rr["succeeded"] == 1

    with patch("strider.control.worker_entry._load_target", return_value=_build_worker_target("partial_strict")):
        rc, st, err, rr = _execute_worker_detailed("fake:partial_strict", "r2", {})
        assert rc == 1 and st == RunStatus.FAILED and "partial_failure" in (err or "")
        assert rr is not None and rr["succeeded"] == 1 and rr["dead"] == 1

    with patch("strider.control.worker_entry._load_target", return_value=_build_worker_target("partial_allow")):
        rc, st, err, rr = _execute_worker_detailed("fake:partial_allow", "r3", {})
        assert rc == 0 and st == RunStatus.SUCCEEDED and err is None
        assert rr is not None and rr["delivery_status"] == "partial_failure"
        assert rr["succeeded"] == 1 and rr["dead"] == 1

    with patch("strider.control.worker_entry._load_target", return_value=_build_worker_target("dead_event")):
        rc, st, err, rr = _execute_worker_detailed("fake:dead_event", "r4", {})
        assert rc == 1 and st == RunStatus.FAILED
        assert rr is not None and rr["failed_events"] == 1


# ===========================================================================
# Paginated Reconciliation Indexes (Lease-Expiry & Queued-Time)
# ===========================================================================


def test_p3_reconcile_paginated_lease_expiry_and_queued_indexes(local_redis_p3_review):
    _, rclient = local_redis_p3_review
    rclient.flushdb()

    for label, store, cmds in (
        ("memory", InMemoryRunStore(), InMemoryCommandQueue()),
        (
            "redis",
            RedisRunStore(rclient, namespace="p3_paged"),
            RedisCommandQueue(rclient, namespace="p3_paged"),
        ),
    ):
        now = store.server_time()
        # 1. Oldest expired run buried behind 200 newer healthy active runs -> reconciled on 1st call!
        old_expired = RunRecord(
            run_id="run_old_expired",
            spider_name="demo",
            status=RunStatus.RUNNING,
            created_at=now - 5000.0,
            pid=99999991,
            supervisor_id="sup_dead",
            host_id="host_paged",
            owner_epoch=1,
            owner_lease_expires_at=now - 60.0,
            activation_stage=ActivationStage.ACTIVATED.value,
        )
        store.save(old_expired)
        for i in range(200):
            store.save(
                RunRecord(
                    run_id=f"run_healthy_{i:03d}",
                    spider_name="demo",
                    status=RunStatus.RUNNING,
                    created_at=now - 100.0 + i * 0.1,
                    pid=99990000 + i,
                    supervisor_id="sup_live",
                    host_id="host_paged",
                    owner_epoch=1,
                    owner_lease_expires_at=now + 3600.0,
                    activation_stage=ActivationStage.ACTIVATED.value,
                )
            )
        sup = WorkerSupervisor(store, cmds, {}, host_id="host_paged", remote_dead_grace_seconds=60.0)
        assert sup.reconcile_runs(limit=200) == 1, label
        assert store.get("run_old_expired").status == RunStatus.FAILED, label

        # 2. Multi-page expired backlog where page 1 is deferred remote runs (within grace period)
        #    and page 2 holds dead local runs -> pagination reaches and reconciles all page 2 runs!
        for i in range(12):
            store.save(
                RunRecord(
                    run_id=f"run_deferred_remote_{i:02d}",
                    spider_name="demo",
                    status=RunStatus.RUNNING,
                    created_at=now - 1000.0 + i,
                    pid=88880000 + i,
                    supervisor_id="sup_rem",
                    host_id="other_host",
                    owner_epoch=1,
                    owner_lease_expires_at=now - 30.0 + i * 0.1,
                    worker_heartbeat_at=now - 1.0,  # still within 60s remote grace!
                    activation_stage=ActivationStage.ACTIVATED.value,
                )
            )
        for i in range(4):
            store.save(
                RunRecord(
                    run_id=f"run_page2_dead_{i:02d}",
                    spider_name="demo",
                    status=RunStatus.RUNNING,
                    created_at=now - 500.0 + i,
                    pid=99999800 + i,
                    supervisor_id="sup_dead",
                    host_id="host_paged",
                    owner_epoch=1,
                    owner_lease_expires_at=now - 5.0 + i * 0.1,
                    activation_stage=ActivationStage.ACTIVATED.value,
                )
            )
        assert sup.reconcile_runs(limit=10, max_pages=5) == 4, label
        for i in range(4):
            assert store.get(f"run_page2_dead_{i:02d}").status == RunStatus.FAILED, label
        for i in range(12):
            assert store.get(f"run_deferred_remote_{i:02d}").status == RunStatus.RUNNING, label

        # 3. Queued pagination across >1 page republishes all missing start commands
        for i in range(12):
            store.save(
                RunRecord(
                    run_id=f"run_q_paged_{i:02d}",
                    spider_name="demo",
                    status=RunStatus.QUEUED,
                    created_at=now - 200.0 + i,
                )
            )
        assert sup.reconcile_runs(limit=5, max_pages=5) == 12, label
        assert cmds.stats().pending == 12, label


# ===========================================================================
# Same-Host Restart Pre-Activation Takeover Through Main Loop & Epoch Fencing
# ===========================================================================


def test_p3_same_host_restart_pre_activation_takeover_through_main_loop(
    local_redis_p3_review, tmp_path
):
    _, rclient = local_redis_p3_review
    rclient.flushdb()

    store = RedisRunStore(rclient, namespace="p3_samehost")
    cmds = RedisCommandQueue(rclient, namespace="p3_samehost")
    registry = {"quick": "tests.fixtures_worker_targets:quick_run_target"}
    svc = RunService(store, cmds, allowed_spiders=registry.keys())
    out_file = tmp_path / "same_host_takeover.json"
    rec = svc.create_run("quick", parameters={"output_file": str(out_file), "tag": "same_host"})

    # Supervisor A on host_same claims ownership (activation_stage="claimed", pid=None, owner_epoch=1)
    # then crashes BEFORE spawning/activating worker!
    cmd_a = cmds.consume(timeout=0.2)
    assert cmd_a is not None
    claimed_a, ok_a = store.claim_owner(
        rec.run_id,
        "sup_A_dead",
        "host_same",
        owner_lease_seconds=0.25,
        activation_token="tok_dead_a",
    )
    assert ok_a and claimed_a is not None
    assert claimed_a.activation_stage == ActivationStage.CLAIMED.value
    assert claimed_a.owner_epoch == 1
    assert claimed_a.pid is None

    # Wait until BOTH owner lease AND command visibility expire
    time.sleep(0.35)

    # Supervisor B restarts on the SAME host ("host_same") and enters the REAL main loop (process_once),
    # which runs reclaim_stale() + reconcile_runs() BEFORE consume()!
    sup_b = WorkerSupervisor(
        store,
        cmds,
        spider_registry=registry,
        python_executable=sys.executable,
        env={"PYTHONPATH": str(REPO_ROOT)},
        cwd=str(REPO_ROOT),
        supervisor_id="sup_B_restarted",
        host_id="host_same",
        owner_lease_seconds=10.0,
        command_visibility_timeout=0.2,
    )
    # Force reclaim & reconcile to run on the very first process_once() call (mirroring start() / periodic loop)
    sup_b._last_reclaim = 0.0
    sup_b._last_reconcile = 0.0
    try:
        # Calling reconcile_runs() directly on same host MUST NOT kill the unactivated CLAIMED run!
        assert cmds.reclaim_stale(visibility_timeout=0.2) == 1
        assert sup_b.reconcile_runs() == 0
        mid = store.get(rec.run_id)
        assert mid is not None and mid.status == RunStatus.RUNNING
        assert mid.activation_stage == ActivationStage.CLAIMED.value

        # Now process_once() runs reconcile_runs() -> consume() -> _handle_start() takeover -> activates worker!
        sup_b._last_reconcile = 0.0
        assert sup_b.process_once(timeout=0.5) is True

        deadline = time.time() + 10.0
        while time.time() < deadline:
            sup_b.reap_finished()
            cur = store.get(rec.run_id)
            if cur is not None and cur.status.is_terminal:
                break
            time.sleep(0.05)

        final_rec = store.get(rec.run_id)
        assert final_rec is not None
        assert final_rec.status == RunStatus.SUCCEEDED
        assert final_rec.owner_epoch == 2
        assert final_rec.activation_stage == ActivationStage.ACTIVATED.value
        assert final_rec.supervisor_id == "sup_B_restarted"
        assert final_rec.exit_code == 0
        assert out_file.exists()

        # Scenario B: Missing/prematurely-acked start command while unactivated CLAIMED ->
        # reconcile_runs() publishes an owner_epoch-fenced takeover command, AND stale epoch commands are ignored!
        out_file2 = tmp_path / "epoch_fenced_takeover.json"
        rec2 = svc.create_run("quick", parameters={"output_file": str(out_file2), "tag": "fenced"})
        cmd2 = cmds.consume(timeout=0.2)
        assert cmd2 is not None
        cmds.ack(cmd2.command_id, receipt_token=cmd2.receipt_token)  # prematurely acked!
        cl2, ok2 = store.claim_owner(
            rec2.run_id,
            "sup_A_dead",
            "host_same",
            owner_lease_seconds=0.2,
            activation_token="tok_dead_2",
        )
        assert ok2 and cl2 is not None and cl2.owner_epoch == 1
        time.sleep(0.28)

        # reconcile_runs() sees unactivated CLAIMED + acked original command -> republishes epoch-1 fenced takeover!
        assert sup_b.reconcile_runs() == 1
        assert cmds.stats().pending == 1
        # Process via main loop -> takes over to epoch 2 and succeeds!
        assert sup_b.process_once(timeout=0.5) is True

        deadline = time.time() + 10.0
        while time.time() < deadline:
            sup_b.reap_finished()
            cur2 = store.get(rec2.run_id)
            if cur2 is not None and cur2.status.is_terminal:
                break
            time.sleep(0.05)

        final_rec2 = store.get(rec2.run_id)
        assert final_rec2 is not None
        assert final_rec2.status == RunStatus.SUCCEEDED
        assert final_rec2.owner_epoch == 2
        assert out_file2.exists()

        # Verify stale expected_owner_epoch=1 command is safely ignored once epoch advanced
        stale_cmd = RunCommand(
            run_id=rec2.run_id,
            action="start",
            command_id=f"cmd_stale_{rec2.run_id}",
            expected_owner_epoch=1,
        )
        assert sup_b._handle_start(stale_cmd) is True
        assert store.get(rec2.run_id).owner_epoch == 2
    finally:
        sup_b.stop()
