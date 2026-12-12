# -*- coding: utf-8 -*-
"""
Phase 2 regression tests: Control-plane process safety, server-time leases,
owner_epoch fencing, worker activation handshake, OS birth-time PID verification,
worker heartbeats & terminal receipts, per-run RedisRunStore, RunService stop
compensation & 128-bit IDs, Command Queue state machine + DLQ, and PublicRunView redaction.
"""

import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import time

import pytest
import redis

from strider.control import (
    CommandQueueStats,
    CommandStatus,
    DEFAULT_WORKER_ENV_ALLOWLIST,
    InMemoryCommandQueue,
    InMemoryRunStore,
    InternalRunView,
    PublicRunView,
    QuotaExceededError,
    RedisCommandQueue,
    RedisRunStore,
    RunAlreadyExistsError,
    RunCommand,
    RunRecord,
    RunService,
    RunStatus,
    WorkerSupervisor,
    create_control_app,
    get_process_birth_time,
    verify_worker_process,
)

REPO_ROOT = Path(__file__).resolve().parent.parent


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest.fixture(scope="module")
def local_redis_p2():
    redis_bin = shutil.which("redis-server")
    if not redis_bin:
        pytest.skip("redis-server binary not available")
    port = _free_port()
    proc = subprocess.Popen(
        [
            redis_bin,
            "--port",
            str(port),
            "--save",
            "",
            "--appendonly",
            "no",
            "--bind",
            "127.0.0.1",
            "--loglevel",
            "warning",
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    client = redis.Redis(host="127.0.0.1", port=port, decode_responses=True)
    deadline = time.time() + 5.0
    while time.time() < deadline:
        try:
            if client.ping():
                break
        except Exception:
            time.sleep(0.05)
    else:
        proc.terminate()
        pytest.fail("redis-server failed to start for Phase 2 tests")
    try:
        yield port, client
    finally:
        try:
            client.close()
        except Exception:
            pass
        proc.terminate()
        try:
            proc.wait(timeout=3)
        except subprocess.TimeoutExpired:
            proc.kill()


# ===========================================================================
# P0-5.1: Server-time owner leases (clock-skew immune) & owner_epoch fencing
# ===========================================================================


def test_p0_server_time_owner_lease_and_epoch_fencing(local_redis_p2, monkeypatch):
    _, client = local_redis_p2
    client.flushdb()

    store = RedisRunStore(client, namespace="p2_lease")
    rec = RunRecord(run_id="run_clock_skew_test", spider_name="demo")
    store.create_run_record(rec)

    # Claim owner -> owner_epoch increments to 1 using Redis server TIME
    claimed, ok = store.claim_owner(
        rec.run_id,
        "sup_A",
        "host_1",
        owner_lease_seconds=0.35,
        activation_token="tok_epoch_1",
    )
    assert ok is True
    assert claimed is not None
    assert claimed.owner_epoch == 1
    assert claimed.supervisor_id == "sup_A"
    assert claimed.activation_token == "tok_epoch_1"

    # Skew local Python time.time() forward by +10,000s -> Redis server TIME still sees lease ACTIVE!
    real_time = time.time
    monkeypatch.setattr(time, "time", lambda: real_time() + 10_000.0)
    _, is_active = store.check_owner_lease_active(rec.run_id)
    assert is_active is True

    # Stale epoch or wrong supervisor CANNOT renew, confirm, or release
    _, bad_renew = store.renew_owner(rec.run_id, "sup_A", owner_epoch=0, owner_lease_seconds=30.0)
    assert bad_renew is False
    _, bad_sup = store.renew_owner(rec.run_id, "sup_B", owner_epoch=1, owner_lease_seconds=30.0)
    assert bad_sup is False
    _, bad_confirm = store.confirm_worker_activation(
        rec.run_id,
        "sup_A",
        owner_epoch=1,
        pid=12345,
        process_birth_time=1000.0,
        activation_token="wrong_token",
        owner_lease_seconds=30.0,
    )
    assert bad_confirm is False

    # Takeover MUST be rejected while lease is active per Redis server TIME
    _, early_takeover = store.claim_owner(
        rec.run_id,
        "sup_B",
        "host_2",
        owner_lease_seconds=30.0,
        activation_token="tok_epoch_2",
        expected_statuses=(RunStatus.QUEUED,),
        allow_expired_takeover=True,
    )
    assert early_takeover is False

    # Restore clock & wait for real Redis server TIME lease expiry
    monkeypatch.setattr(time, "time", real_time)
    time.sleep(0.42)
    _, is_active_after = store.check_owner_lease_active(rec.run_id)
    assert is_active_after is False

    # Now Supervisor B takes over atomically -> owner_epoch increments to 2
    taken, ok2 = store.claim_owner(
        rec.run_id,
        "sup_B",
        "host_2",
        owner_lease_seconds=30.0,
        activation_token="tok_epoch_2",
        expected_statuses=(RunStatus.QUEUED,),
        allow_expired_takeover=True,
    )
    assert ok2 is True
    assert taken.owner_epoch == 2
    assert taken.supervisor_id == "sup_B"

    # Old Supervisor A (epoch=1) is fenced out of renew & release!
    _, stale_rel = store.release_owner(
        rec.run_id, "sup_A", owner_epoch=1, final_status=RunStatus.FAILED
    )
    assert stale_rel is False
    # Current owner Supervisor B (epoch=2) releases cleanly
    final, ok_rel = store.release_owner(
        rec.run_id,
        "sup_B",
        owner_epoch=2,
        final_status=RunStatus.SUCCEEDED,
        exit_code=0,
    )
    assert ok_rel is True
    assert final.status == RunStatus.SUCCEEDED
    assert final.exit_code == 0


# ===========================================================================
# P0-5.2: Worker activation handshake prevents orphan execution on supervisor crash
# ===========================================================================


def test_p0_worker_activation_handshake_prevents_orphan_on_supervisor_crash(tmp_path):
    ready_file = tmp_path / "ready.json"
    receipt_file = tmp_path / "receipt.json"
    output_file = tmp_path / "should_never_exist.json"

    env = dict(os.environ)
    env["PYTHONPATH"] = str(REPO_ROOT)

    # Spawn worker_entry with --activation-handshake, deliver Line 1, then simulate supervisor crash
    # by closing stdin WITHOUT sending ACTIVATE!
    proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "strider.control.worker_entry",
            "--target",
            "tests.fixtures_worker_targets:quick_run_target",
            "--run-id",
            "run_abort_before_activate",
            "--params-stdin",
            "--activation-handshake",
            "--ready-file",
            str(ready_file),
            "--receipt-file",
            str(receipt_file),
            "--activation-timeout",
            "5.0",
        ],
        stdin=subprocess.PIPE,
        cwd=str(REPO_ROOT),
        env=env,
    )
    try:
        bootstrap = {
            "parameters": {"output_file": str(output_file), "tag": "must_not_run"},
            "activation_token": "tok_abort_1",
            "owner_epoch": 1,
        }
        proc.stdin.write((json.dumps(bootstrap) + "\n").encode("utf-8"))
        proc.stdin.flush()

        # Wait until worker publishes ready_file with its PID & OS birth time
        deadline = time.time() + 5.0
        while not ready_file.exists() and time.time() < deadline:
            time.sleep(0.02)
        assert ready_file.exists()
        ready_data = json.loads(ready_file.read_text(encoding="utf-8"))
        assert ready_data["pid"] == proc.pid
        assert ready_data["activation_token"] == "tok_abort_1"
        assert ready_data["owner_epoch"] == 1
        assert ready_data["birth_time"] is not None

        # Simulate Supervisor crash BEFORE persisting PID / sending ACTIVATE -> close stdin!
        proc.stdin.close()
        rc = proc.wait(timeout=5.0)
        assert rc == 2
        # Target spider MUST NEVER have executed!
        assert not output_file.exists()
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=2.0)


# ===========================================================================
# P0-5.3: Worker heartbeat + terminal receipt recovers SUCCEEDED after supervisor crash
# ===========================================================================


def test_p0_worker_terminal_receipt_survives_supervisor_crash_reconciliation(
    local_redis_p2, tmp_path
):
    _, client = local_redis_p2
    client.flushdb()

    store = RedisRunStore(client, namespace="p2_receipt")
    cmd_q = RedisCommandQueue(client, namespace="p2_receipt")
    registry = {
        "quick_spider": "tests.fixtures_worker_targets:quick_run_target",
    }
    svc = RunService(store, cmd_q, allowed_spiders=registry.keys())
    out_file = tmp_path / "worker_done.json"
    rec = svc.create_run(
        "quick_spider",
        parameters={"output_file": str(out_file), "tag": "crash_recover"},
    )

    sup_a = WorkerSupervisor(
        store,
        cmd_q,
        spider_registry=registry,
        python_executable=sys.executable,
        env={"PYTHONPATH": str(REPO_ROOT)},
        cwd=str(REPO_ROOT),
        supervisor_id="sup_A_crash",
        host_id="host_crash",
        owner_lease_seconds=1.0,
    )
    sup_b = WorkerSupervisor(
        store,
        cmd_q,
        spider_registry=registry,
        python_executable=sys.executable,
        env={"PYTHONPATH": str(REPO_ROOT)},
        cwd=str(REPO_ROOT),
        supervisor_id="sup_B_recover",
        host_id="host_crash",
        owner_lease_seconds=10.0,
    )

    # Supervisor A spawns and activates worker
    cmd = cmd_q.consume(timeout=0.5)
    assert cmd is not None
    assert sup_a._handle_start(cmd) is True
    cmd_q.ack(cmd.command_id, receipt_token=cmd.receipt_token)

    # Grab spawned proc and simulate Supervisor A crashing BEFORE reap_finished()!
    proc = sup_a._processes.pop(rec.run_id)
    meta = sup_a._process_meta.pop(rec.run_id, {})
    sup_a._cleanup_temp_dir(meta.get("temp_dir"))

    # Wait for the real worker process to finish cleanly on its own
    assert proc.wait(timeout=10.0) == 0
    assert out_file.exists()

    # Worker MUST have persisted its OS birth_time, heartbeat, and terminal_receipt to RedisRunStore!
    mid_rec = store.get(rec.run_id)
    assert mid_rec is not None
    assert mid_rec.status == RunStatus.RUNNING  # Supervisor A never reaped it
    assert mid_rec.process_birth_time is not None
    assert mid_rec.worker_heartbeat_at is not None
    assert mid_rec.terminal_receipt is not None
    assert mid_rec.terminal_receipt["status"] == "succeeded"
    assert mid_rec.terminal_receipt["exit_code"] == 0

    # Wait for Supervisor A's owner lease (1.0s) to expire on Redis server TIME
    time.sleep(1.15)
    assert sup_b.reconcile_runs() == 1

    # Supervisor B reconciles using Worker's terminal receipt -> SUCCEEDED (NOT falsely FAILED!)
    recovered = store.get(rec.run_id)
    assert recovered.status == RunStatus.SUCCEEDED
    assert recovered.exit_code == 0
    assert recovered.error is None


# ===========================================================================
# P0-5.4: OS process birth time & cmdline guard prevents killing reused PIDs
# ===========================================================================


def test_p0_pid_reuse_protection_refuses_to_kill_unrelated_process():
    # Spawn a real unrelated long-lived process simulating a reused OS PID
    unrelated = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
    try:
        real_birth = get_process_birth_time(unrelated.pid)
        assert real_birth is not None

        # Direct verification rejects mismatched birth time AND mismatched cmdline
        ok_bt, reason_bt = verify_worker_process(
            unrelated.pid,
            expected_birth_time=real_birth - 3600.0,
            expected_run_id="run_old_worker",
        )
        assert ok_bt is False
        assert reason_bt == "birth_time_mismatch"

        ok_cmd, reason_cmd = verify_worker_process(
            unrelated.pid,
            expected_birth_time=real_birth,
            expected_run_id="run_old_worker",
        )
        assert ok_cmd is False
        assert reason_cmd == "cmdline_mismatch"

        # Save an expired STOPPING RunRecord whose PID now belongs to `unrelated`
        store = InMemoryRunStore()
        cmd_q = InMemoryCommandQueue()
        stale_rec = RunRecord(
            run_id="run_reused_pid_test",
            spider_name="demo",
            status=RunStatus.STOPPING,
            pid=unrelated.pid,
            process_birth_time=real_birth - 3600.0,
            supervisor_id="sup_dead",
            host_id="host_reuse",
            owner_lease_expires_at=time.time() - 60.0,
            owner_epoch=1,
        )
        store.save(stale_rec)

        sup = WorkerSupervisor(
            store, cmd_q, spider_registry={}, host_id="host_reuse"
        )
        assert sup.reconcile_runs() == 1

        # Record finalized to STOPPED, while the unrelated process is STILL ALIVE!
        assert store.get(stale_rec.run_id).status == RunStatus.STOPPED
        assert unrelated.poll() is None
    finally:
        unrelated.terminate()
        try:
            unrelated.wait(timeout=3.0)
        except subprocess.TimeoutExpired:
            unrelated.kill()


# ===========================================================================
# P1: RunService stop compensation, 128-bit IDs, per-run RedisRunStore & PublicRunView
# ===========================================================================


def test_p1_run_service_stop_compensation_128bit_ids_per_run_store_and_public_view(
    local_redis_p2,
):
    _, client = local_redis_p2
    client.flushdb()

    store = RedisRunStore(client, namespace="p2_svc", terminal_run_ttl_seconds=0.35)
    cmd_q = RedisCommandQueue(client, namespace="p2_svc")
    svc = RunService(
        store,
        cmd_q,
        allowed_spiders={"demo"},
        max_active_runs=2,
    )

    # 1. Full 128-bit IDs (run_<32 hex>, cmd_<...>) & per-run Redis key layout
    r1 = svc.create_run(
        "demo",
        parameters={"target_url": "https://example.com", "api_key": "SUPER_SECRET_KEY_999"},
    )
    assert len(r1.run_id) == len("run_") + 32
    assert client.exists(f"sc:{{p2_svc}}:run:{r1.run_id}") == 1
    assert client.type(f"sc:{{p2_svc}}:runs:created") == "zset"
    assert client.sismember(f"sc:{{p2_svc}}:runs:status:queued", r1.run_id) == 1

    # Duplicate run_id creation raises RunAlreadyExistsError (never silently overwrites)
    with pytest.raises(RunAlreadyExistsError):
        store.create_run_record(RunRecord(run_id=r1.run_id, spider_name="demo"))

    # 2. Atomic distributed quota across two separate RunService instances sharing RedisRunStore
    svc_replica = RunService(
        store, cmd_q, allowed_spiders={"demo"}, max_active_runs=2
    )
    r2 = svc_replica.create_run("demo")
    assert store.count_active_runs() == 2
    with pytest.raises(QuotaExceededError):
        svc_replica.create_run("demo")

    # Pagination & status filter
    all_desc = svc.list_runs(limit=10)
    assert len(all_desc) == 2
    assert len(svc.list_runs(limit=1, offset=1)) == 1
    assert len(svc.list_runs(limit=10, status=RunStatus.QUEUED)) == 2
    assert svc.list_runs(limit=10, status=RunStatus.RUNNING) == []

    # 3. Repeated stop_run() on already STOPPING run does NOT publish duplicate stop commands
    # Drain the 2 start commands first
    c_s1 = cmd_q.consume(timeout=0.1)
    c_s2 = cmd_q.consume(timeout=0.1)
    assert c_s1 is not None and c_s2 is not None
    cmd_q.ack(c_s1.command_id, receipt_token=c_s1.receipt_token)
    cmd_q.ack(c_s2.command_id, receipt_token=c_s2.receipt_token)

    stopped_1 = svc.stop_run(r1.run_id)
    assert stopped_1.status == RunStatus.STOPPING
    stopped_2 = svc.stop_run(r1.run_id)
    assert stopped_2.status == RunStatus.STOPPING

    stop_cmd = cmd_q.consume(timeout=0.1)
    assert stop_cmd is not None and stop_cmd.action == "stop"
    cmd_q.ack(stop_cmd.command_id, receipt_token=stop_cmd.receipt_token)
    # Exactly ONE stop command published, NOT two!
    assert cmd_q.consume(timeout=0.05) is None

    # 4. stop_run() publish failure compensates status back to previous status (no STOPPING wedge)
    class _BrokenStopQueue(InMemoryCommandQueue):
        def publish(self, command):
            if command.action == "stop":
                raise RuntimeError("broker down during stop")
            return super().publish(command)

    store_comp = InMemoryRunStore()
    svc_comp = RunService(store_comp, _BrokenStopQueue(), allowed_spiders={"demo"})
    r_comp = svc_comp.create_run("demo")
    with pytest.raises(RuntimeError, match="broker down during stop"):
        svc_comp.stop_run(r_comp.run_id)
    # Compensated cleanly back to QUEUED!
    assert store_comp.get(r_comp.run_id).status == RunStatus.QUEUED

    # 5. Public API view omits activation_token & redacts secret parameters; fail-closed auth by default
    with pytest.raises(ValueError, match="requires authentication"):
        create_control_app(svc)
    with pytest.raises(ValueError, match="non-empty string"):
        create_control_app(svc, auth_token="   ")

    app = create_control_app(svc, auth_token="adm_tok")
    http = app.test_client()
    hdrs = {"Authorization": "Bearer adm_tok"}
    resp = http.get(f"/runs/{r1.run_id}", headers=hdrs)
    assert resp.status_code == 200
    body = resp.get_json()
    assert "activation_token" not in body
    assert "SUPER_SECRET_KEY_999" not in json.dumps(body)
    assert body["parameters"]["target_url"] == "https://example.com"

    # Query with status & offset params
    q_resp = http.get("/runs?status=stopping&offset=0&limit=10", headers=hdrs)
    assert q_resp.status_code == 200
    assert [r["run_id"] for r in q_resp.get_json()["runs"]] == [r1.run_id]

    # 6. Terminal Run TTL expires finished per-run key and list_runs cleans stale index entries
    store.transition(
        r2.run_id,
        expected_statuses=(RunStatus.QUEUED,),
        updater=lambda r: setattr(r, "status", RunStatus.SUCCEEDED),
    )
    time.sleep(0.45)
    assert store.get(r2.run_id) is None
    remaining_ids = [r.run_id for r in store.list_runs(limit=10)]
    assert r2.run_id not in remaining_ids


# ===========================================================================
# P1: Command Queue formal state machine (idempotency, heartbeat, delayed, DLQ)
# ===========================================================================


@pytest.mark.parametrize("backend_kind", ["memory", "redis"])
def test_p1_command_queue_state_machine_idempotency_heartbeat_delayed_and_dlq(
    backend_kind, local_redis_p2
):
    if backend_kind == "redis":
        _, client = local_redis_p2
        client.flushdb()
        q = RedisCommandQueue(client, namespace="p2_cmd_sm")
    else:
        q = InMemoryCommandQueue()

    # 1. Publish idempotency: duplicate command_id is rejected & never overwrites in-flight token
    cmd1 = RunCommand(
        run_id="run_1", action="start", command_id="cmd_idem_1", max_attempts=2
    )
    assert q.publish(cmd1) is True
    assert q.publish(cmd1) is False  # duplicate while PENDING

    claimed1 = q.consume(timeout=0.1)
    assert claimed1 is not None
    assert claimed1.attempts == 1
    assert claimed1.status == CommandStatus.CLAIMED
    assert q.publish(cmd1) is False  # duplicate while CLAIMED (never clobbers token!)

    # 2. Visibility heartbeat keeps command from being reclaimed past visibility_timeout
    time.sleep(0.08)
    assert q.renew_visibility(claimed1.command_id, receipt_token=claimed1.receipt_token) is True
    time.sleep(0.08)
    # Total elapsed = 0.16s > 0.12s, but heartbeat 0.08s ago keeps it alive!
    assert q.reclaim_stale(visibility_timeout=0.12) == 0

    # Wrong receipt_token cannot renew
    assert q.renew_visibility(claimed1.command_id, receipt_token="wrong_tok") is False

    # 3. Backpressure deferral (consume_attempt=False) NEVER exhausts max_attempts
    for _ in range(4):
        assert (
            q.nack(
                claimed1.command_id,
                requeue=True,
                receipt_token=claimed1.receipt_token,
                delay_seconds=0.0,
                error="busy",
                consume_attempt=False,
            )
            is True
        )
        claimed1 = q.consume(timeout=0.1)
        assert claimed1 is not None
        assert claimed1.attempts == 1  # attempt was NOT burned by deferral!

    # 4. Delayed retry via nack(delay_seconds=0.15)
    assert (
        q.nack(
            claimed1.command_id,
            requeue=True,
            receipt_token=claimed1.receipt_token,
            delay_seconds=0.15,
            error="transient_err",
        )
        is True
    )
    assert q.consume(timeout=0.04) is None  # Still delayed
    time.sleep(0.16)
    claimed2 = q.consume(timeout=0.1)
    assert claimed2 is not None
    assert claimed2.attempts == 2  # max_attempts=2 now reached!

    # 5. Exhausting max_attempts moves command to Command DLQ (`DEAD`)
    assert (
        q.nack(
            claimed2.command_id,
            requeue=True,
            receipt_token=claimed2.receipt_token,
            error="fatal_attempt_2",
        )
        is True
    )
    assert q.consume(timeout=0.05) is None
    dead = q.get_dead_commands()
    assert len(dead) == 1
    assert dead[0].command_id == "cmd_idem_1"
    assert dead[0].attempts == 2
    assert dead[0].last_error == "fatal_attempt_2"

    # 6. Replay from Command DLQ resets attempts and allows clean ACK (+ acked tombstone blocks re-publish)
    assert q.replay_dead_command("cmd_idem_1", reset_attempts=True) is True
    assert q.get_dead_commands() == []
    replayed = q.consume(timeout=0.1)
    assert replayed is not None
    assert replayed.attempts == 1
    assert q.ack(replayed.command_id, receipt_token=replayed.receipt_token) is True
    assert q.publish(cmd1) is False  # acked idempotency tombstone prevents duplicate re-publish!
    assert q.stats() == CommandQueueStats(pending=0, delayed=0, inflight=0, dead=0)


# ===========================================================================
# Phase-2 Gap Closures: Default env isolation, pre-activation crash takeover,
# remote dead-host reconcile, poison command DLQ, TTL over-fetch, & redaction/503
# ===========================================================================


def test_p2_supervisor_default_env_allowlist_blocks_parent_secrets(monkeypatch):
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "aws_super_secret_123")
    monkeypatch.setenv("CONTROL_API_TOKEN", "ctrl_secret_456")
    monkeypatch.setenv("DATABASE_PASSWORD", "db_secret_789")

    store = InMemoryRunStore()
    cmd_q = InMemoryCommandQueue()

    # Default (env_allowlist=None, inherit_parent_env=False) uses DEFAULT_WORKER_ENV_ALLOWLIST
    sup_default = WorkerSupervisor(store, cmd_q, spider_registry={})
    env_default = sup_default._build_proc_env()
    assert "AWS_SECRET_ACCESS_KEY" not in env_default
    assert "CONTROL_API_TOKEN" not in env_default
    assert "DATABASE_PASSWORD" not in env_default
    assert set(env_default.keys()).issubset(DEFAULT_WORKER_ENV_ALLOWLIST)

    # Explicit opt-in inherit_parent_env=True inherits full environment
    sup_inherit = WorkerSupervisor(
        store, cmd_q, spider_registry={}, inherit_parent_env=True
    )
    env_inherit = sup_inherit._build_proc_env()
    assert env_inherit["AWS_SECRET_ACCESS_KEY"] == "aws_super_secret_123"


def test_p2_pre_activation_supervisor_crash_recovery_via_reclaimed_start_command(
    local_redis_p2, tmp_path
):
    _, client = local_redis_p2
    client.flushdb()

    store = RedisRunStore(client, namespace="p2_preact")
    cmd_q = RedisCommandQueue(client, namespace="p2_preact")
    registry = {"quick": "tests.fixtures_worker_targets:quick_run_target"}
    svc = RunService(store, cmd_q, allowed_spiders=registry.keys())
    out_file = tmp_path / "recovered_run.json"
    rec = svc.create_run("quick", parameters={"output_file": str(out_file), "tag": "takeover"})

    # Supervisor A claims ownership (RUNNING, pid=None, owner_epoch=1) then crashes BEFORE Popen/ACTIVATE!
    claimed_cmd = cmd_q.consume(timeout=0.2)
    assert claimed_cmd is not None
    claimed_rec, ok = store.claim_owner(
        rec.run_id,
        "sup_A_crashed",
        "host_1",
        owner_lease_seconds=0.3,
        activation_token="tok_dead_sup_a",
    )
    assert ok is True and claimed_rec.owner_epoch == 1 and claimed_rec.pid is None

    # Command visibility expires -> reclaimed for Supervisor B
    time.sleep(0.15)
    assert cmd_q.reclaim_stale(visibility_timeout=0.1) == 1

    sup_b = WorkerSupervisor(
        store,
        cmd_q,
        spider_registry=registry,
        python_executable=sys.executable,
        env={"PYTHONPATH": str(REPO_ROOT)},
        cwd=str(REPO_ROOT),
        supervisor_id="sup_B_takeover",
        host_id="host_2",
        owner_lease_seconds=10.0,
    )
    try:
        # While sup_A's lease (0.3s) is STILL active: sup_B defers without burning attempts or double-spawning!
        cmd_b1 = cmd_q.consume(timeout=0.2)
        assert cmd_b1 is not None
        assert sup_b._handle_start(cmd_b1) is False
        cmd_q.nack(
            cmd_b1.command_id,
            requeue=True,
            receipt_token=cmd_b1.receipt_token,
            consume_attempt=False,
        )

        # Wait until sup_A's owner lease expires on Redis server TIME -> sup_B takes over (owner_epoch=2)!
        time.sleep(0.25)
        cmd_b2 = cmd_q.consume(timeout=0.2)
        assert cmd_b2 is not None
        assert sup_b._handle_start(cmd_b2) is True
        cmd_q.ack(cmd_b2.command_id, receipt_token=cmd_b2.receipt_token)

        deadline = time.time() + 10.0
        while time.time() < deadline:
            sup_b.reap_finished()
            cur = store.get(rec.run_id)
            if cur.status.is_terminal:
                break
            time.sleep(0.05)

        final_rec = store.get(rec.run_id)
        assert final_rec.status == RunStatus.SUCCEEDED
        assert final_rec.owner_epoch == 2
        assert final_rec.supervisor_id == "sup_B_takeover"
        assert final_rec.exit_code == 0
        assert out_file.exists()
    finally:
        sup_b.stop()


def test_p2_remote_dead_host_and_remote_terminal_receipt_reconciliation(local_redis_p2):
    _, client = local_redis_p2
    client.flushdb()

    store = RedisRunStore(client, namespace="p2_remote")
    cmd_q = RedisCommandQueue(client, namespace="p2_remote")
    now = store.server_time()

    # 1. Remote host worker finished & persisted terminal_receipt + owner lease expired
    rec_receipt = RunRecord(
        run_id="run_remote_receipt",
        spider_name="demo",
        status=RunStatus.RUNNING,
        pid=54321,
        supervisor_id="sup_remote_dead",
        host_id="host_remote_1",
        owner_lease_expires_at=now - 1.0,
        owner_epoch=1,
        terminal_receipt={
            "status": "succeeded",
            "exit_code": 0,
            "error": None,
            "finished_at": now - 0.5,
            "owner_epoch": 1,
        },
    )
    store.save(rec_receipt)

    # 2. Remote host with fresh worker heartbeat -> MUST NOT be killed/failed prematurely
    rec_alive_hb = RunRecord(
        run_id="run_remote_live_hb",
        spider_name="demo",
        status=RunStatus.RUNNING,
        pid=54322,
        supervisor_id="sup_remote_dead",
        host_id="host_remote_2",
        owner_lease_expires_at=now - 2.0,
        worker_heartbeat_at=now - 0.05,
        owner_epoch=1,
    )
    store.save(rec_alive_hb)

    # 3. Remote host dead past remote_dead_grace_seconds (both owner lease & heartbeat expired)
    rec_dead_run = RunRecord(
        run_id="run_remote_vanished_run",
        spider_name="demo",
        status=RunStatus.RUNNING,
        pid=54323,
        supervisor_id="sup_remote_dead",
        host_id="host_remote_3",
        owner_lease_expires_at=now - 5.0,
        worker_heartbeat_at=now - 5.0,
        owner_epoch=1,
    )
    rec_dead_stop = RunRecord(
        run_id="run_remote_vanished_stop",
        spider_name="demo",
        status=RunStatus.STOPPING,
        pid=54324,
        supervisor_id="sup_remote_dead",
        host_id="host_remote_3",
        owner_lease_expires_at=now - 5.0,
        worker_heartbeat_at=now - 5.0,
        owner_epoch=1,
        activation_token="remote-stop-token",
    )
    store.save(rec_dead_run)
    store.save(rec_dead_stop)
    assert store.count_active_runs() == 4

    sup_host2 = WorkerSupervisor(
        store,
        cmd_q,
        spider_registry={},
        host_id="host_local_survivor",
        remote_dead_grace_seconds=0.5,
    )
    assert sup_host2.reconcile_runs() == 2

    assert store.get("run_remote_receipt").status == RunStatus.SUCCEEDED
    assert store.get("run_remote_receipt").exit_code == 0
    assert store.get("run_remote_live_hb").status == RunStatus.RUNNING  # untouched!
    assert store.get("run_remote_vanished_run").status == RunStatus.FAILED
    assert "Remote host" in (store.get("run_remote_vanished_run").error or "")
    # A timeout proves loss of contact, not that a requested stop has completed.
    assert store.get("run_remote_vanished_stop").status == RunStatus.STOPPING
    assert store.count_active_runs() == 2
    # A later epoch-matched worker receipt supplies the missing exit evidence.
    _, recorded = store.record_worker_terminal(
        "run_remote_vanished_stop",
        activation_token="remote-stop-token",
        owner_epoch=1,
        status=RunStatus.STOPPED,
        exit_code=143,
    )
    assert recorded
    assert sup_host2.reconcile_runs() == 1
    assert store.get("run_remote_vanished_stop").status == RunStatus.STOPPED
    assert store.get("run_remote_vanished_stop").exit_code == 143
    assert store.count_active_runs() == 1


def test_p2_poison_command_dlq_stats_ttl_pagination_and_error_redaction(local_redis_p2):
    _, client = local_redis_p2
    client.flushdb()

    # 1. Poison command payload in Redis is isolated to Command DLQ (never crashes consumer loop)
    q = RedisCommandQueue(client, namespace="p2_poison")
    client.hset(q._payload_key, "cmd_poison_1", "{not valid json!!!")
    client.hset(
        q._meta_key,
        "cmd_poison_1",
        json.dumps({"status": "pending", "attempts": 0, "max_attempts": 3, "last_error": None}),
    )
    client.rpush(q._key, "cmd_poison_1")
    good_cmd = RunCommand(run_id="run_good", action="start", command_id="cmd_good_1")
    assert q.publish(good_cmd) is True

    consumed = q.consume(timeout=0.2)
    assert consumed is not None
    assert consumed.command_id == "cmd_good_1"
    assert q.stats() == CommandQueueStats(pending=0, delayed=0, inflight=1, dead=1)

    dead_list = q.get_dead_commands()
    assert len(dead_list) == 1
    assert dead_list[0].command_id == "cmd_poison_1"
    assert "Poison command payload" in (dead_list[0].last_error or "")
    assert q.delete_dead_command("cmd_poison_1") is True
    assert q.stats().dead == 0

    # Secret redaction in nack error & param validation
    q.nack(
        consumed.command_id,
        requeue=False,
        receipt_token=consumed.receipt_token,
        error="failed connecting redis://admin:topsecret99@10.0.0.1:6379/0 Bearer tok_abc",
    )
    dead_secret = q.get_dead_commands()[0]
    assert "topsecret99" not in (dead_secret.last_error or "")
    assert "tok_abc" not in (dead_secret.last_error or "")
    with pytest.raises(ValueError):
        q.reclaim_stale(visibility_timeout=float("nan"))
    with pytest.raises(ValueError):
        q.nack("x", delay_seconds=float("inf"))

    # 2. RedisRunStore.list_runs over-fetches past TTL-expired runs to return full `limit`
    store = RedisRunStore(client, namespace="p2_ttl_page", terminal_run_ttl_seconds=0.15)
    base_ts = store.server_time()
    for i in range(3):
        store.save(
            RunRecord(
                run_id=f"run_live_{i}",
                spider_name="demo",
                status=RunStatus.QUEUED,
                created_at=base_ts + i,
            )
        )
    for i in range(2):
        store.save(
            RunRecord(
                run_id=f"run_exp_{i}",
                spider_name="demo",
                status=RunStatus.SUCCEEDED,
                created_at=base_ts + 10 + i,
            )
        )
    time.sleep(0.22)
    page = store.list_runs(limit=3)
    assert [r.run_id for r in page] == ["run_live_2", "run_live_1", "run_live_0"]

    # 3. Flask API returns 503 (never unhandled 500) on broker failure, scrubs secrets, sets security headers
    class _SecretFailingQueue(InMemoryCommandQueue):
        def publish(self, command):
            raise RuntimeError("redis://:broker_pw_secret@127.0.0.1:6379/0 refused")

    store_api = InMemoryRunStore()
    svc_api = RunService(store_api, _SecretFailingQueue(), allowed_spiders={"demo"})
    app = create_control_app(svc_api, auth_token="sec_tok", require_auth=True)
    http = app.test_client()
    hdrs = {"Authorization": "Bearer sec_tok"}

    resp = http.post("/runs", headers=hdrs, json={"spider_name": "demo"})
    assert resp.status_code == 503
    assert resp.headers.get("Cache-Control") == "no-store"
    assert resp.headers.get("X-Content-Type-Options") == "nosniff"
    assert "broker_pw_secret" not in resp.get_data(as_text=True)

    # Stored RunRecord.error ALSO scrubbed broker password; PublicRunView vs InternalRunView work cleanly
    failed_rec = store_api.list_runs()[0]
    assert failed_rec.status == RunStatus.FAILED
    assert "broker_pw_secret" not in (failed_rec.error or "")
    failed_rec.activation_token = "internal_tok_xyz"
    assert "activation_token" not in PublicRunView(failed_rec)
    assert InternalRunView(failed_rec)["activation_token"] == "internal_tok_xyz"


def test_p2_atomic_reconcile_toctou_reap_fencing_pre_activate_stop_windows_and_dlq_ttl(
    local_redis_p2, tmp_path
):
    import ctypes
    from strider.control.process_identity import (
        _WINDOWS_EPOCH_DIFF_100NS,
        _WINDOWS_STILL_ACTIVE,
        _get_windows_process_identity,
    )

    _, client = local_redis_p2
    client.flushdb()

    # 1. Atomic reconcile_expired_run rejects stale owner_epoch & renewed leases (zero TOCTOU)
    for store in (InMemoryRunStore(), RedisRunStore(client, namespace="p2_toctou")):
        now = store.server_time()
        r = RunRecord(
            run_id="run_toctou_1",
            spider_name="demo",
            status=RunStatus.RUNNING,
            supervisor_id="sup_old",
            host_id="h1",
            owner_epoch=1,
            owner_lease_expires_at=now - 5.0,
        )
        store.save(r)

        # Suppose sup_new takes over before stale reconciler commits -> owner_epoch becomes 2
        taken, ok_take = store.claim_owner(
            r.run_id,
            "sup_new",
            "h2",
            owner_lease_seconds=30.0,
            activation_token="tok_2",
            expected_statuses=(RunStatus.QUEUED,),
            allow_expired_takeover=True,
        )
        assert ok_take is True and taken.owner_epoch == 2

        # Stale reconciler carrying expected_owner_epoch=1 MUST be atomically rejected!
        _, reconciled = store.reconcile_expired_run(
            r.run_id, expected_owner_epoch=1, orphan_reason="stale_reconcile"
        )
        assert reconciled is False
        assert store.get(r.run_id).status == RunStatus.RUNNING
        assert store.get(r.run_id).owner_epoch == 2

        # Even with matching epoch=2, active (non-expired) lease MUST be rejected!
        _, reconciled_active = store.reconcile_expired_run(
            r.run_id, expected_owner_epoch=2, orphan_reason="premature"
        )
        assert reconciled_active is False
        assert store.get(r.run_id).status == RunStatus.RUNNING

    # 2. reap_finished() NEVER overwrites a run after losing owner_epoch fence
    store_f = InMemoryRunStore()
    cmd_f = InMemoryCommandQueue()
    sup_f = WorkerSupervisor(store_f, cmd_f, spider_registry={}, supervisor_id="sup_old")
    store_f.save(
        RunRecord(
            run_id="run_fenced_reap",
            spider_name="demo",
            status=RunStatus.RUNNING,
            supervisor_id="sup_new",
            host_id="h2",
            owner_epoch=2,
            owner_lease_expires_at=time.time() + 60.0,
        )
    )

    class _ExitedProc:
        def poll(self):
            return 1

    sup_f._processes["run_fenced_reap"] = _ExitedProc()
    sup_f._process_meta["run_fenced_reap"] = {"owner_epoch": 1}
    assert sup_f.reap_finished() == 1
    # Newer owner's RUNNING run MUST remain completely untouched!
    assert store_f.get("run_fenced_reap").status == RunStatus.RUNNING
    assert store_f.get("run_fenced_reap").supervisor_id == "sup_new"
    assert store_f.get("run_fenced_reap").owner_epoch == 2

    # 3. Concurrent STOPPING during handshake aborts BEFORE ACTIVATE (Spider NEVER runs)
    cmd_st = RedisCommandQueue(client, namespace="p2_prestop")
    out_never = tmp_path / "never_run_on_stop.json"

    class _StopDuringConfirmStore(RedisRunStore):
        def confirm_worker_activation(self, run_id, *args, **kwargs):
            # Simulate API stop_run arriving right before confirmation completes
            self.transition(
                run_id,
                expected_statuses=(RunStatus.RUNNING,),
                updater=lambda r: setattr(r, "status", RunStatus.STOPPING),
            )
            return super().confirm_worker_activation(run_id, *args, **kwargs)

    racing_store = _StopDuringConfirmStore(client, namespace="p2_prestop")
    svc_st = RunService(racing_store, cmd_st, allowed_spiders={"quick"})
    rec_st = svc_st.create_run("quick", parameters={"output_file": str(out_never)})
    sup_st = WorkerSupervisor(
        racing_store,
        cmd_st,
        spider_registry={"quick": "tests.fixtures_worker_targets:quick_run_target"},
        python_executable=sys.executable,
        env={"PYTHONPATH": str(REPO_ROOT)},
        cwd=str(REPO_ROOT),
    )
    assert sup_st.process_once(timeout=0.2) is True
    assert racing_store.get(rec_st.run_id).status == RunStatus.STOPPED
    assert not out_never.exists()  # Worker exited before ACTIVATE -> Spider NEVER ran!

    # 4. Windows OpenProcess + GetProcessTimes FILETIME conversion & exited-process check
    target_unix = 1765400000.25
    ticks_100ns = int(target_unix * 10_000_000) + _WINDOWS_EPOCH_DIFF_100NS

    class _FakeKernel32:
        def __init__(self, exit_code_val: int):
            self.exit_code_val = exit_code_val
            self.closed = False

        def OpenProcess(self, access, inherit, pid):
            return 42

        def GetExitCodeProcess(self, handle, out_ptr):
            ctypes.cast(out_ptr, ctypes.POINTER(ctypes.c_uint32)).contents.value = (
                self.exit_code_val
            )
            return 1

        def GetProcessTimes(self, handle, c_ptr, e_ptr, k_ptr, u_ptr):
            ft = ctypes.cast(c_ptr, ctypes.POINTER(ctypes.c_uint32))
            ft[0] = ticks_100ns & 0xFFFFFFFF
            ft[1] = (ticks_100ns >> 32) & 0xFFFFFFFF
            return 1

        def CloseHandle(self, handle):
            self.closed = True
            return 1

    k_alive = _FakeKernel32(_WINDOWS_STILL_ACTIVE)
    win_ident = _get_windows_process_identity(1234, kernel32=k_alive)
    assert win_ident is not None
    assert win_ident.pid == 1234
    assert abs(win_ident.birth_time - target_unix) < 1e-4
    assert k_alive.closed is True

    k_dead = _FakeKernel32(0)
    assert _get_windows_process_identity(1234, kernel32=k_dead) is None
    assert k_dead.closed is True

    # 5. Command DLQ TTL purge works on BOTH Memory & Redis
    for cq in (
        InMemoryCommandQueue(dead_command_ttl_seconds=0.1),
        RedisCommandQueue(client, namespace="p2_dlq_ttl", dead_command_ttl_seconds=0.1),
    ):
        c = RunCommand(run_id="r_dlq", action="start", command_id="cmd_ttl_1", max_attempts=1)
        assert cq.publish(c) is True
        claimed = cq.consume(timeout=0.1)
        assert claimed is not None
        assert cq.nack(claimed.command_id, requeue=False, receipt_token=claimed.receipt_token, error="err") is True
        assert cq.stats().dead == 1
        time.sleep(0.15)
        assert cq.purge_expired_dead_commands() == 1
        assert cq.stats().dead == 0


